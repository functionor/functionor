"""Company and Source management (Requirements 37, 20.1, 20.3, 19.6)."""

from __future__ import annotations

import csv
import io
import json
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncConnection

from app.config.merge import SourceConfigError, effective_source_config
from app.config.models import WebsiteExtractionConfig
from app.onboarding.adapters import authorized as adapter_authorized
from app.onboarding.adapters import info as adapter_info
from app.queue.tasks import cancel_open_tasks, upsert_waiting_task
from app.security.url_guard import UrlBlocked, UrlGuard
from app.utilities.urls import InvalidUrl, domain_of, normalize_url

# Scanning strategies and extraction methods that this build can execute. Others are rejected at assignment
# time instead of producing tasks that no worker can run.
SUPPORTED_EXTRACTION_TYPES = frozenset({1, 2, 3, 4, 5})
SUPPORTED_EXTRACTION_METHODS = frozenset({"http_json", "http_html", "public_api", "json_ld", "browser"})
_HISTORY_LIMIT = 20


class ServiceError(Exception):
    status = 400
    code = "bad_request"

    def __init__(self, message: str, details: dict[str, Any] | None = None):
        super().__init__(message)
        self.message, self.details = message, details or {}


class NotFound(ServiceError):
    status, code = 404, "not_found"


class Conflict(ServiceError):
    status, code = 409, "conflict"


class Unprocessable(ServiceError):
    status, code = 422, "invalid_configuration"


@dataclass
class ImportResult:
    line: int
    status: str
    company_id: uuid.UUID | None = None
    source_id: uuid.UUID | None = None
    reason: str | None = None


async def get_company(conn: AsyncConnection, company_id: uuid.UUID) -> dict[str, Any]:
    row = (await conn.execute(text("SELECT * FROM companies WHERE id = :i"), {"i": company_id})).mappings().first()
    if row is None:
        raise NotFound("company not found", {"company_id": str(company_id)})
    return dict(row)


async def create_company(conn: AsyncConnection, data: dict[str, Any]) -> dict[str, Any]:
    params = {k: data.get(k) for k in ("company_name", "company_website", "company_logo", "industry",
                                       "headquarters", "country")}
    params["metadata"] = json.dumps(data.get("metadata") or {})
    try:
        async with conn.begin_nested():
            row = (await conn.execute(
                text("INSERT INTO companies (company_name, company_website, company_logo, industry, headquarters, "
                     "country, metadata) VALUES (:company_name, :company_website, :company_logo, :industry, "
                     ":headquarters, :country, CAST(:metadata AS jsonb)) RETURNING *"), params)).mappings().one()
    except IntegrityError as exc:
        existing = (await conn.execute(
            text("SELECT id FROM companies WHERE lower(company_name) = lower(:n) "
                 "AND lower(coalesce(company_website, '')) = lower(coalesce(:w, ''))"),
            {"n": params["company_name"], "w": params["company_website"]})).scalar_one_or_none()
        raise Conflict("company already exists", {"company_id": str(existing)}) from exc
    return dict(row)


async def update_company(conn: AsyncConnection, company_id: uuid.UUID, changes: dict[str, Any]) -> dict[str, Any]:
    await get_company(conn, company_id)
    allowed = ("company_name", "company_website", "company_logo", "industry", "headquarters", "country",
               "metadata", "is_active")
    sets, params = [], {"i": company_id}
    for key in allowed:
        if key in changes:
            if key == "metadata":
                sets.append("metadata = CAST(:metadata AS jsonb)")
                params[key] = json.dumps(changes[key] or {})
            else:
                sets.append(f"{key} = :{key}")
                params[key] = changes[key]
    if sets:
        try:
            async with conn.begin_nested():
                await conn.execute(text(f"UPDATE companies SET {', '.join(sets)}, updated_at = now() WHERE id = :i"),
                                   params)
        except IntegrityError as exc:
            raise Conflict("another company has this name and website") from exc
    return await get_company(conn, company_id)


async def get_source(conn: AsyncConnection, source_id: uuid.UUID, *, lock: bool = False) -> dict[str, Any]:
    row = (await conn.execute(text("SELECT * FROM career_sources WHERE id = :i" + (" FOR UPDATE" if lock else "")),
                              {"i": source_id})).mappings().first()
    if row is None:
        raise NotFound("source not found", {"source_id": str(source_id)})
    return dict(row)


async def register_source(conn: AsyncConnection, guard: UrlGuard, shared: WebsiteExtractionConfig,
                          company_id: uuid.UUID, career_url: str, monitoring_scope: str = "all",
                          priority: int = 100) -> dict[str, Any]:
    """Register a career URL and queue its website-learning task (Requirement 20.1)."""
    await get_company(conn, company_id)
    denylist = shared.url_normalization["tracking_param_denylist"]
    try:
        guard.check_syntax(career_url)
        normalized = normalize_url(career_url, denylist=denylist)
        domain = domain_of(normalized)
    except (UrlBlocked, InvalidUrl) as exc:
        raise ServiceError(str(exc), {"career_url": career_url}) from exc
    existing = (await conn.execute(
        text("SELECT id FROM career_sources WHERE normalized_url = :u AND monitoring_scope = :sc"),
        {"u": normalized, "sc": monitoring_scope})).scalar_one_or_none()
    if existing is not None:
        raise Conflict("career URL already registered", {"source_id": str(existing)})
    try:
        async with conn.begin_nested():
            row = (await conn.execute(
                text("INSERT INTO career_sources (company_id, career_url, normalized_url, domain, monitoring_scope, "
                     "priority) VALUES (:c, :u, :n, :d, :sc, :p) RETURNING *"),
                {"c": company_id, "u": career_url, "n": normalized, "d": domain, "sc": monitoring_scope,
                 "p": priority})).mappings().one()
    except IntegrityError as exc:
        existing = (await conn.execute(
            text("SELECT id FROM career_sources WHERE normalized_url = :u AND monitoring_scope = :sc"),
            {"u": normalized, "sc": monitoring_scope})).scalar_one_or_none()
        raise Conflict("career URL already registered", {"source_id": str(existing)}) from exc
    limits = shared.runtime_defaults.host_limit_defaults
    await conn.execute(
        text("INSERT INTO host_limits (domain, max_parallel_requests, minimum_request_interval_ms, "
             "requests_per_minute) VALUES (:d, :p, :i, :r) ON CONFLICT (domain) DO NOTHING"),
        {"d": domain, "p": limits.max_parallel_requests, "i": limits.minimum_request_interval_ms,
         "r": limits.requests_per_minute})
    await upsert_waiting_task(conn, source_id=row["id"], operations=["learn"], origin="system",
                              priority=priority, idempotency_key=f"learn:{row['id']}:registration")
    return dict(row)


async def activate_configuration(conn: AsyncConnection, shared: WebsiteExtractionConfig, source_id: uuid.UUID,
                                 settings: dict[str, Any], *, reason: str, queue_initial_extraction: bool,
                                 validation_report: dict[str, Any] | None = None) -> dict[str, Any]:
    """Validate and activate a Source configuration in one transaction (design.md section 11, step 7).

    ``validation_report`` is the onboarding or repair validation of the candidate; a manual assignment records the
    schema check only. Either way the history entry says what the activation rested on."""
    source = await get_source(conn, source_id, lock=True)
    merged = {**{k: source[k] for k in ("extraction_type", "extraction_method", "pagination_type", "sorting_mode",
                                        "extraction_parameters", "identity_strategy", "change_detection_strategy",
                                        "recruitment_platform")}, **settings}
    extraction_type = merged["extraction_type"]
    if extraction_type not in SUPPORTED_EXTRACTION_TYPES:
        raise Unprocessable(f"extraction type {extraction_type} is not supported by this build yet",
                            {"supported_types": sorted(SUPPORTED_EXTRACTION_TYPES)})
    if merged["extraction_method"] not in SUPPORTED_EXTRACTION_METHODS:
        raise Unprocessable(f"extraction method {merged['extraction_method']} is not supported by this build yet",
                            {"supported_methods": sorted(SUPPORTED_EXTRACTION_METHODS)})
    if (extraction_type == 5) != (merged["extraction_method"] == "browser"):
        raise Unprocessable("extraction type 5 needs the browser method" if extraction_type == 5
                            else "the browser method is extraction type 5")
    try:
        effective = effective_source_config(shared, merged["extraction_method"], merged["pagination_type"],
                                            merged["extraction_parameters"] or {})
    except SourceConfigError as exc:
        raise Unprocessable("extraction parameters are invalid", {"errors": str(exc)[:2000]}) from exc
    strategy = _check_strategy(extraction_type, merged["extraction_method"], effective)
    adapter_name = (effective.adapter or {}).get("name")
    if not adapter_authorized(adapter_name, source["access_policy"]):
        raise Conflict(f"the {adapter_name} adapter relies on an undocumented endpoint and stays disabled for this "
                       "Source until an administrator records authorization (access_policy.undocumented_adapters)",
                       {"adapter": adapter_name})
    if adapter_name and not merged.get("recruitment_platform"):
        merged["recruitment_platform"] = adapter_info(adapter_name).platform  # type: ignore[union-attr]
    merged["change_detection_strategy"] = dict(merged["change_detection_strategy"] or {})
    if strategy == 1 and effective.sort_field == "posted_at":
        # sorted by creation only: edits of older jobs are found by reconciliation and rolling verification (12.6)
        merged["change_detection_strategy"]["older_modifications"] = "reconcile"
    if strategy == 4 and effective.sync is not None:
        merged["change_detection_strategy"]["incremental"] = {
            "kind": effective.sync.kind, "param": effective.sync.param, "verified_at": effective.sync.verified_at}
        merged["change_detection_strategy"]["closure_feed"] = effective.sync.closure_feed
    version = int(source["configuration_version"]) + 1
    now = datetime.now(UTC).isoformat()
    history = [dict(entry, status="superseded") if entry.get("status") == "active" else entry
               for entry in (source["configuration_history"] or [])]
    snapshot = {k: merged[k] for k in ("extraction_type", "extraction_method", "pagination_type", "sorting_mode",
                                       "extraction_parameters", "identity_strategy", "change_detection_strategy",
                                       "recruitment_platform")}
    history.append({"version": version, "status": "active", "reason": reason, "at": now, "snapshot": snapshot,
                    "validation_report": {"schema": "passed", **(validation_report or {}),
                                          "effective": effective.model_dump(mode="json")}})
    await conn.execute(
        text("UPDATE career_sources SET extraction_type = :et, extraction_method = :em, pagination_type = :pt, "
             "sorting_mode = :sm, recruitment_platform = :rp, extraction_parameters = CAST(:ep AS jsonb), "
             "identity_strategy = CAST(:ids AS jsonb), change_detection_strategy = CAST(:cd AS jsonb), "
             "configuration_version = :v, configuration_status = 'active', "
             "configuration_history = CAST(:h AS jsonb), sorting_verified = :sv, sorting_field = :sf, "
             "date_available = :da, updated_at = now() WHERE id = :i"),
        {"et": extraction_type, "em": merged["extraction_method"], "pt": merged["pagination_type"],
         "sm": merged["sorting_mode"], "rp": merged["recruitment_platform"],
         "ep": json.dumps(merged["extraction_parameters"] or {}), "ids": json.dumps(merged["identity_strategy"] or {}),
         "cd": json.dumps(merged["change_detection_strategy"] or {}), "v": version,
         "h": json.dumps(history[-_HISTORY_LIMIT:]), "i": source_id,
         # Activating a sorted strategy records the sorting as verified: by onboarding, or by the administrator
         # who assigned it. Drift clears the flag again (Requirement 13.4).
         "sv": strategy in (1, 2), "sf": effective.sort_field if strategy == 1 else None, "da": strategy == 1})
    await conn.execute(text("DELETE FROM page_cache WHERE source_id = :i AND configuration_version <> :v"),
                       {"i": source_id, "v": version})
    await cancel_open_tasks(conn, source_id, task_types=("website_learning",),
                            reason="superseded_by_manual_configuration")
    if queue_initial_extraction:
        await upsert_waiting_task(conn, source_id=source_id, operations=["initial_full"], origin="system",
                                  priority=source["priority"], idempotency_key=f"initial:{source_id}:{version}")
    if strategy == 4 and not (effective.sync and effective.sync.closure_feed):
        await _ensure_reconciliation_reminder(conn, source)  # Requirement 15.4
    return await get_source(conn, source_id)


def _check_strategy(extraction_type: int, method: str | None, effective: Any) -> int:
    """The scanning strategy the Source will run, after the per-type rules (design.md section 8)."""
    if extraction_type == 5:
        if method != "browser" or not effective.requires_browser:
            raise Unprocessable("extraction type 5 needs the browser method")
        if effective.scan_strategy is None:
            raise Unprocessable("extraction type 5 needs extraction_parameters.scan_strategy (1 to 4)")
        strategy = effective.scan_strategy
    else:
        if method == "browser":
            raise Unprocessable("the browser method is extraction type 5")
        strategy = extraction_type
    if strategy == 4 and effective.sync is None:
        # Requirement 11.3: Type 4 needs a verified synchronization capability; ordinary pagination is not one.
        raise Unprocessable("extraction type 4 needs a verified incremental capability (extraction_parameters.sync)",
                            {"hint": "an API with only page, offset or cursor pagination is Type 1, 2 or 3"})
    return strategy


async def _ensure_reconciliation_reminder(conn: AsyncConnection, source: dict[str, Any]) -> None:
    from app.services.reminders import create_reminders

    exists = (await conn.execute(text(
        "SELECT 1 FROM reminders WHERE source_id = :s AND reminder_type = 'complete_reconciliation' AND is_active"),
        {"s": source["id"]})).first()
    if exists:
        return
    interval = source["reconciliation_interval"] or (await conn.execute(text(
        "SELECT default_reconciliation_interval FROM system_config WHERE id = 1"))).scalar_one()
    await create_reminders(conn, source["id"], reminder_type="complete_reconciliation", schedule_type="interval",
                           interval_seconds=max(60, int(interval.total_seconds())), local_times=[], timezone="UTC",
                           priority=int(source["priority"]), start_at=None)


async def set_source_active(conn: AsyncConnection, source_id: uuid.UUID, active: bool) -> dict[str, Any]:
    await get_source(conn, source_id, lock=True)
    await conn.execute(text("UPDATE career_sources SET is_active = :a, updated_at = now() WHERE id = :i"),
                       {"a": active, "i": source_id})
    if not active:
        await cancel_open_tasks(conn, source_id, reason="source_disabled")
    return await get_source(conn, source_id)


async def request_extraction(conn: AsyncConnection, source_id: uuid.UUID, *, complete: bool,
                             request_id: str) -> int | None:
    source = await get_source(conn, source_id)
    if not source["is_active"] or source["configuration_status"] != "active":
        raise Conflict("source must be active and configured before extraction")
    return await upsert_waiting_task(conn, source_id=source_id, operations=["reconcile" if complete else "discover"],
                                     origin="manual", priority=max(int(source["priority"]), 500),
                                     idempotency_key=f"manual:{request_id}",
                                     extra={"manual_request_ids": [request_id]})


async def request_learning(conn: AsyncConnection, source_id: uuid.UUID, *, request_id: str) -> int | None:
    """Queue a website-learning run (``POST /sources/{id}:learn``); an active configuration stays active until a
    learned one passes validation."""
    source = await get_source(conn, source_id)
    if not source["is_active"]:
        raise Conflict("source is disabled")
    return await upsert_waiting_task(conn, source_id=source_id, operations=["learn"], origin="manual",
                                     priority=max(int(source["priority"]), 500), idempotency_key=f"learn:{request_id}",
                                     extra={"manual_request_ids": [f"learn:{request_id}"]})


async def request_validation(conn: AsyncConnection, shared: WebsiteExtractionConfig, source_id: uuid.UUID,
                             settings: dict[str, Any], *, activate: bool, requested_by: str) -> dict[str, Any]:
    """Record a candidate configuration for validation (``POST /sources/{id}:validate``) and queue the learning
    task that validates it. It becomes active only if validation passes and ``activate`` was requested."""
    source = await get_source(conn, source_id, lock=True)
    try:
        effective_source_config(shared, settings["extraction_method"], settings.get("pagination_type"),
                                settings["extraction_parameters"] or {})
    except SourceConfigError as exc:
        raise Unprocessable("extraction parameters are invalid", {"errors": str(exc)[:2000]}) from exc
    candidate_id = str(uuid.uuid4())
    history = list(source["configuration_history"] or [])
    history.append({"status": "pending_validation", "candidate_id": candidate_id, "reason": "validation_request",
                    "at": datetime.now(UTC).isoformat(), "requested_by": requested_by, "activate": activate,
                    "snapshot": settings})
    await conn.execute(text("UPDATE career_sources SET configuration_history = CAST(:h AS jsonb), updated_at = now() "
                            "WHERE id = :i"), {"h": json.dumps(history[-_HISTORY_LIMIT:], default=str), "i": source_id})
    task_id = await upsert_waiting_task(conn, source_id=source_id, operations=["learn"], origin="manual",
                                        priority=max(int(source["priority"]), 500),
                                        idempotency_key=f"validate:{candidate_id}",
                                        extra={"manual_request_ids": [f"validate:{candidate_id}"]})
    return {"candidate_id": candidate_id, "task_id": task_id}


async def record_access_authorization(conn: AsyncConnection, source_id: uuid.UUID, policy: dict[str, Any],
                                      authorized_by: str) -> dict[str, Any]:
    await get_source(conn, source_id, lock=True)
    record = {**policy, "authorized_by": authorized_by, "authorized_at": datetime.now(UTC).isoformat()}
    await conn.execute(text("UPDATE career_sources SET access_policy = CAST(:p AS jsonb), updated_at = now() "
                            "WHERE id = :i"), {"p": json.dumps(record), "i": source_id})
    return await get_source(conn, source_id)


_CSV_COLUMNS = ("company_name", "company_website", "career_url")


async def import_csv(conn: AsyncConnection, guard: UrlGuard, shared: WebsiteExtractionConfig,
                     body: str) -> list[ImportResult]:
    """Import companies and career URLs. Valid rows are imported; each invalid row is reported."""
    reader = csv.DictReader(io.StringIO(body))
    if reader.fieldnames is None or not set(_CSV_COLUMNS[::2]) <= set(reader.fieldnames):
        raise ServiceError("CSV needs the columns company_name and career_url",
                           {"columns": list(reader.fieldnames or [])})
    results: list[ImportResult] = []
    for line, row in enumerate(reader, start=2):
        name = (row.get("company_name") or "").strip()
        url = (row.get("career_url") or "").strip()
        website = (row.get("company_website") or "").strip() or None
        scope = (row.get("monitoring_scope") or "").strip() or "all"
        if not name or not url:
            results.append(ImportResult(line, "invalid", reason="company_name and career_url are required"))
            continue
        try:
            async with conn.begin_nested():
                company_id = (await conn.execute(
                    text("SELECT id FROM companies WHERE lower(company_name) = lower(:n) "
                         "AND lower(coalesce(company_website, '')) = lower(coalesce(:w, ''))"),
                    {"n": name, "w": website})).scalar_one_or_none()
                if company_id is None:
                    company_id = (await create_company(conn, {"company_name": name,
                                                              "company_website": website}))["id"]
                source = await register_source(conn, guard, shared, company_id, url, scope)
            results.append(ImportResult(line, "created", company_id, source["id"]))
        except Conflict as exc:
            existing = exc.details.get("source_id")
            results.append(ImportResult(line, "already_registered", company_id,
                                        uuid.UUID(existing) if existing else None, exc.message))
        except ServiceError as exc:
            results.append(ImportResult(line, "invalid", reason=exc.message))
    return results
