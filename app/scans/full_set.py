"""Source scan task handler for Types 1 to 5 (design.md sections 8 and 9, Requirements 12 to 16).

A run reads the complete listing (Type 3, an initial full extraction, a reconciliation, or an incremental
Source without a usable checkpoint) or reads it incrementally: Type 1 and Type 2 walk the pages in order until
the checkpoint boundary, and Type 4 requests the changes since its synchronization checkpoint. Type 5 renders
the pages in a browser context and then follows the strategy named in ``scan_strategy``.

Order of work, so that no transaction is open during network calls (Requirement 34.4):
1. read the Source and its cached pages (short reads);
2. fetch every listing page (no transaction);
3. load memberships and company keys with two bulk queries, then match and classify in memory
   (Requirements 14.2 and 34.2);
4. fetch descriptions only for new and detectably modified listings (no transaction, Requirement 14.3);
5. write everything in fenced chunks; the final chunk completes the task (Requirements 24.4 and 35.5).

The scan never calls the LLM provider (Requirement 11.7): enrichment tasks are created for new and
modified snapshots and run separately.
"""

from __future__ import annotations

import asyncio
import logging
import math
import uuid
from collections import Counter
from dataclasses import dataclass
from typing import Any
from urllib.parse import urljoin

from sqlalchemy import text

from app.agents.runtime import TaskContext
from app.config.merge import SourceConfigError, effective_source_config
from app.config.system_config import load_system_config
from app.config.models import SourceConfig
from app.extraction.host_limiter import HostLimiter
from app.extraction.http import AccessContext, FetchError, FetchStats, HttpFetcher
from app.extraction.listing import ListingScanner
from app.extraction.page_cache import load_entries
from app.extraction.parsing import StructuralError, parse_description, render_template
from app.intelligence.change import (
    classify_described,
    identity_drift,
    modification_signal,
    observed_updated_at,
    timestamp_newer,
)
from app.intelligence.fingerprints import content_hash, description_hash, normalize_description
from app.intelligence.identity import (
    Membership,
    Observation,
    listing_keys,
    load_company_keys,
    load_memberships,
    load_similar_candidates,
    match,
)
from app.intelligence.lifecycle import ReconcilePlan
from app.onboarding.adapters import authorized as adapter_authorized
from app.persistence.scan_commit import Capture, Failure, Refresh, ScanPlan, persist_scan
from app.queue.lease import fail_task, release_task
from app.queue.occurrences import plan_operations
from app.scans.strategies import (
    SortedDatedRule,
    SortedUndatedRule,
    dated_checkpoint,
    deleted_identifiers,
    extra_paths,
    next_sync_checkpoint,
    sync_query,
    undated_checkpoint,
)

log = logging.getLogger(__name__)

SCAN_TASK_TYPES = ("initial_full_extraction", "incremental_discovery", "complete_reconciliation",
                   "expiration_verification", "description_verification")
                   "expiration_verification", "description_verification")
THROTTLED = frozenset({"rate_limited", "domain_blocked"})
TIME_BUDGET = "time_budget"
PERMANENT_FETCH_ERRORS = frozenset({"access_denied", "blocked", "robots_disallowed"})
# Review records get ids derived from the conflict, so a conflict seen by every scan is stored once.
REVIEW_NAMESPACE = uuid.UUID("6f1c2a52-8e0b-4c7e-9a43-1f0d4b8e2c11")


class ScanServices:
    def __init__(self, fetcher: HttpFetcher, limiter: HostLimiter, shared: Any, config: Any = None,
                 browser: Any = None):
        self.fetcher, self.limiter, self.shared, self.config = fetcher, limiter, shared, config
        self.browser = browser  # a BrowserPool when this Worker_Runtime runs browser tasks (Type 5)


@dataclass
class Described:
    markup: str | None
    etag: str | None = None
    last_modified: str | None = None


async def _load_source(ctx: TaskContext) -> tuple[dict[str, Any], Any]:
    """The Source row and the database time before any listing request (the Type 4 ``updated_since`` mark)."""
    async with ctx.engine.connect() as conn:
        row = (await conn.execute(text("SELECT *, clock_timestamp() AS jm_started_at FROM career_sources "
                                       "WHERE id = :s"), {"s": ctx.claim.source_id})).mappings().one()
    source = dict(row)
    return source, source.pop("jm_started_at")


async def _fail(ctx: TaskContext, error: str, *, retryable: bool, kind: str, fields: dict[str, Any]) -> None:
    fields = {**fields, "error_details": {"classification": kind}}
    await fail_task(ctx.engine, ctx.lease, error, retryable=retryable, run_fields=fields,
                    throttled=kind == "rate_limited")


def select_targets(observations: list[Observation], config: SourceConfig, *, read_all: bool = False,
                   ) -> tuple[list[Observation], list[Observation], list[Refresh]]:
    """Split observations into those whose description is read, those that are unchanged, and unchanged
    memberships whose stored signals move without a request (a first modification timestamp, or a
    changed URL).

    New, linked and review listings always need their description. A matched listing needs it only
    when a modification signal says it changed, when the listing itself carries the description, or when
    the run is an initial full extraction (``read_all``), which reads every description.
    """
    targets: list[Observation] = []
    unchanged: list[Observation] = []
    adopted: list[Refresh] = []
    in_listing = config.description.source == "listing"
    for obs in observations:
        member = obs.membership
        if obs.status != "matched" or member is None or in_listing or read_all or modification_signal(member, obs):
            targets.append(obs)
        elif ((member.source_updated_at is None and observed_updated_at(obs) is not None)
              or identity_drift(member, obs)):
            adopted.append(Refresh(obs, member.description_hash or "", verified=False))
        else:
            unchanged.append(obs)
    return targets, unchanged, adopted


async def read_descriptions(fetcher: HttpFetcher, config: SourceConfig, targets: list[Observation],
                            access: AccessContext, stats: FetchStats, *, concurrency: int,
                            max_bytes: int, deadline: float | None = None,
                            render: Any = None, base_url: str | None = None) -> tuple[dict[int, Described], list[str]]:
    """Description markup by target index, and the errors of listings whose description could not be read.

    A throttling response (429, 503 or a blocked domain) stops the scan by raising ``FetchError``. After
    ``deadline`` (event-loop time) no further description is requested; the skipped ones are reported with
    the ``time_budget`` error prefix.
    """
    results: dict[int, Described] = {}
    errors: list[str] = []
    if config.description.source == "listing":
        for index, obs in enumerate(targets):
            results[index] = Described(obs.item.get("description"))
        return results, errors
    semaphore = asyncio.Semaphore(max(1, concurrency))

    async def one(index: int, obs: Observation) -> None:
        template = config.description.url_template
        url = render_template(template, obs.item) if template else obs.item.get(config.description.url_field)
        if url and base_url:
            url = urljoin(base_url, url)
        if not url:
            errors.append(f"{obs.occurrence_key}: listing has no description URL")
            return
        async with semaphore:
            if deadline is not None and asyncio.get_running_loop().time() >= deadline:
                errors.append(f"{TIME_BUDGET}: {obs.occurrence_key} not read")
                return
            try:
                if render is not None:  # a JavaScript description page, rendered in the assignment's browser context
                    markup = parse_description(config.description, await render(url))
                    results[index] = Described(markup)
                    return
                result = await fetcher.get(url, access=access, max_bytes=max_bytes, stats=stats)
                markup = parse_description(config.description, result.body)
            except FetchError as exc:
                if exc.kind in THROTTLED:
                    raise
                errors.append(f"{obs.occurrence_key}: {exc}")
                return
            except StructuralError as exc:
                errors.append(f"{obs.occurrence_key}: {exc}")
                return
        results[index] = Described(markup, result.headers.get("etag"), result.headers.get("last-modified"))

    await asyncio.gather(*(one(i, o) for i, o in enumerate(targets)))
    return results, errors


def review_ids(source_id: uuid.UUID, obs: Observation) -> tuple[uuid.UUID, uuid.UUID]:
    conflict = ",".join(obs.evidence.get("conflicting_jobs", []))
    seed = f"{source_id}|{obs.occurrence_key}|{conflict}"
    return uuid.uuid5(REVIEW_NAMESPACE, f"job|{seed}"), uuid.uuid5(REVIEW_NAMESPACE, f"membership|{seed}")


def build_captures(source_id: uuid.UUID, targets: list[Observation], described: dict[int, Described],
                   boilerplate: list[str], *, record_verification: bool = False,
                   ) -> tuple[list[Capture], list[Refresh], list[Observation], Counter[str]]:
    """Classify the listings whose description was read (design.md section 9, Writes per classification).

    Returns the captures (new, modified, linked and review), the refreshed memberships, the matched
    listings that stay unchanged, and the counts per class.
    """
    captures: list[Capture] = []
    refreshed: list[Refresh] = []
    unchanged: list[Observation] = []
    counts: Counter[str] = Counter()
    for index, obs in enumerate(targets):
        body = described.get(index)
        if body is None:  # the description could not be read; the listing was still observed
            if obs.status == "matched":
                unchanged.append(obs)
            continue
        normalized = normalize_description(body.markup, boilerplate)
        digest = description_hash(normalized)
        changed: list[str] = []
        member = obs.membership
        if obs.status == "matched" and member is not None:
            kind, changed = classify_described(member, obs, digest)
            if kind == "unchanged":
                counts["unchanged"] += 1
                if record_verification or timestamp_newer(member, obs) or identity_drift(member, obs):
                    refreshed.append(Refresh(obs, digest, body.etag, body.last_modified))
                else:
                    unchanged.append(obs)
                continue
            job_id, membership_id = member.job_id, member.id
        elif obs.status == "linked" and obs.linked_job_id is not None:
            kind, job_id, membership_id = "linked", obs.linked_job_id, uuid.uuid4()
        elif obs.status == "review":
            kind = "review"
            job_id, membership_id = review_ids(source_id, obs)
        else:
            kind, job_id, membership_id = "new", uuid.uuid4(), uuid.uuid4()
        counts[kind] += 1
        captures.append(Capture(obs, kind, job_id, membership_id, normalized, body.markup, digest,
                                content_hash(digest, obs.item), body.etag, body.last_modified, changed))
    return captures, refreshed, unchanged, counts


def is_scheduled(payload: dict[str, Any]) -> bool:
    """Work is scheduled monitoring when it came from a reminder or carries a reminder's Occurrence. A manual
    request stays manual when it is carried over (Requirement 19.9)."""
    return payload.get("origin") == "reminder" or any(o.get("reminder_id") for o in payload.get("occurrences", []))


@dataclass
class ScanMode:
    """How one run reads the listing (design.md section 8)."""

    strategy: int  # 1 to 4; a Type 5 Source uses the strategy named in extraction_parameters.scan_strategy
    incremental: bool
    rule: SortedDatedRule | SortedUndatedRule | None = None  # Types 1 and 2
    query: dict[str, str] | None = None  # Type 4 synchronization parameter
    reason: str = ""


def source_strategy(source: dict[str, Any], config: SourceConfig) -> int:
    if source["extraction_type"] == 5:
        return int(config.scan_strategy or (source["extraction_parameters"] or {}).get("scan_strategy") or 3)
    return int(source["extraction_type"] or 3)


def choose_mode(source: dict[str, Any], config: SourceConfig, operations: set[str], defaults: Any) -> ScanMode:
    """An incremental run needs the ``discover`` operation only, a strategy with incremental support, verified
    sorting (Types 1 and 2) and a usable checkpoint; otherwise the run reads the complete listing."""
    strategy = source_strategy(source, config)
    checkpoint = (source["previous_checkpoint"] or {}).get("incremental")
    complete_ops = {"initial_full", "reconcile"} & operations
    if strategy == 1:
        usable = checkpoint if (checkpoint or {}).get("type") == 1 and checkpoint.get("field") == config.sort_field \
            else None
        rule: Any = SortedDatedRule(field_name=config.sort_field, checkpoint=usable,
                                    inversion_tolerance=defaults.type1.inversion_tolerance)
    elif strategy == 2:
        usable = checkpoint if (checkpoint or {}).get("type") == 2 else None
        rule = SortedUndatedRule(checkpoint=usable, k_store=defaults.type2.k_store, k_stop=defaults.type2.k_stop)
    else:
        usable, rule = None, None
    if strategy in (1, 2):
        if complete_ops:
            return ScanMode(strategy, False, rule, reason="complete_requested")
        if not source["sorting_verified"]:
            return ScanMode(strategy, False, rule, reason="sorting_not_verified")
        if usable is None:
            return ScanMode(strategy, False, rule, reason="no_checkpoint")
        return ScanMode(strategy, True, rule, reason="incremental")
    if strategy == 4 and config.sync is not None:
        query = sync_query(config.sync, checkpoint)
        if complete_ops or query is None:
            return ScanMode(4, False, reason="complete_requested" if complete_ops else "no_checkpoint")
        return ScanMode(4, True, query=query, reason="incremental")
    return ScanMode(strategy, False, reason="full_set")


def _incremental_checkpoint(mode: ScanMode, config: SourceConfig, defaults: Any, outcome: Any,
                            items: list[dict[str, Any]], started_at: Any, complete: bool) -> dict[str, Any] | None:
    """The next incremental checkpoint of a validated run (Requirements 12, 13.5, 15.2 and 24.2)."""
    if mode.strategy == 1 and mode.rule is not None:
        return mode.rule.next_checkpoint() if mode.incremental else (
    strategy = source_strategy(source, config)
    # An expiration verification re-runs the complete listing scan (design.md section 9, Reconciler).
    complete_ops = {"initial_full", "reconcile", "verify_expiration"} & operationsncremental")
    # An expiration verification re-runs the complete listing scan (design.md section 9, Reconciler).
    complete_ops = {"initial_full", "reconcile", "verify_expiration"} & operationsl else (
            None if mode.rule.drift else undated_checkpoint(items, defaults.type2.k_store))
    if mode.strategy == 4 and config.sync is not None:
        return next_sync_checkpoint(config.sync, outcome.pages, started_at)
    return None


async def run_scan(ctx: TaskContext) -> None:
    """One Source scan of any type (Types 1 to 5), in the order given in the module docstring."""
    services: ScanServices = ctx.services["scan"]
    snapshot = services.shared.current
    shared = snapshot.website
    defaults = shared.runtime_defaults
    loop = asyncio.get_running_loop()
    runtime_settings = (await services.config.get()).runtime_settings if services.config else None
    deadline = loop.time() + runtime_settings.max_task_duration_s if runtime_settings else None
    source, started_at = await _load_source(ctx)
    fields: dict[str, Any] = {"performance_metrics": {"config_versions": {
        **snapshot.versions, "source_configuration_version": source["configuration_version"]}}}
    try:
        config = effective_source_config(shared, source["extraction_method"], source["pagination_type"],
                                         source["extraction_parameters"] or {})
    except SourceConfigError as exc:
        await _fail(ctx, f"invalid source configuration: {exc}", retryable=False, kind="configuration", fields=fields)
        return
    adapter_name = (config.adapter or {}).get("name")
    if not adapter_authorized(adapter_name, source["access_policy"]):  # Requirement 19.5, checked again per run
        await _fail(ctx, f"the {adapter_name} adapter is disabled for this Source until authorization is recorded",
                    retryable=False, kind="access", fields=fields)
        return
    payload = ctx.claim.execution_payload
    run_now, _ = plan_operations(payload.get("operations", []))
    read_all = "initial_full" in run_now  # an initial full extraction reads every description
    mode = choose_mode(source, config, set(run_now), defaults)
    access = AccessContext.from_source(source["access_policy"], scheduled=is_scheduled(payload))
    renderer = None
    if config.requires_browser:
        if getattr(services, "browser", None) is None:  # this process runs no browser: another one will
            await release_task(ctx.engine, ctx.lease, "no_browser_in_this_worker")
            return
        renderer = await services.browser.session(config, access)
    try:
        await _scan(ctx, services, source, started_at, config, mode, access, renderer, fields, payload, run_now,
                    read_all, deadline)
    finally:
        if renderer is not None:
            await renderer.close()  # a new context per assignment; no cookies or storage carry over (16.5)


run_full_set_scan = run_scan  # the Milestone 1 name, kept for the handlers and tests that use it


async def _scan(ctx: TaskContext, services: ScanServices, source: dict[str, Any], started_at: Any,
                config: SourceConfig, mode: ScanMode, access: AccessContext, renderer: Any, fields: dict[str, Any],
                payload: dict[str, Any], run_now: list[str], read_all: bool, deadline: float | None) -> None:
    defaults = services.shared.current.website.runtime_defaults
    shared = services.shared.current.website
    cache = await load_entries(ctx.engine, source["id"], int(source["configuration_version"]))
    scanner = ListingScanner(services.fetcher, config, source["normalized_url"], access, defaults, cache,
                             source_id=source["id"], deadline=deadline, extra_paths=extra_paths(config.sync),
                             renderer=renderer)
    # 2. listing pages, no transaction open
    outcome = await scanner.scan(stop=mode.rule if mode.incremental else None, query=mode.query)
    if mode.rule is not None and not mode.incremental:  # complete read: still check the order and build the
        for page in sorted(outcome.pages, key=lambda p: p.ref.number):  # next checkpoint from every listing
            mode.rule.observe(page.listing.items)
    if mode.strategy == 4 and mode.incremental and outcome.coverage == "complete":
        outcome.coverage = "incremental"  # the complete list of changes, not of the Source's jobs
    drift = mode.rule.drift if mode.rule is not None else None
    metrics = fields["performance_metrics"]
    metrics.update(end_reason=outcome.end_reason, max_in_flight=outcome.max_in_flight,
                   pagination_duplicates=outcome.duplicate_listings,
                   scan_mode={"strategy": mode.strategy, "incremental": mode.incremental, "reason": mode.reason,
                              "drift": drift})
    fields.update(pages_processed=len(outcome.pages), expected_job_count=outcome.expected_total,
                  observed_job_count=len(outcome.items))

    def network() -> None:
        fields.update(http_requests=scanner.stats.requests, bytes_downloaded=scanner.stats.bytes)
        metrics["network"] = scanner.stats.as_dict()
        if renderer is not None:  # requests allowed and blocked per resource type (Requirement 16.3)
            metrics["browser"] = renderer.metrics()

    network()
    out_of_time = any(e.get("kind") == TIME_BUDGET for e in outcome.errors)
    if outcome.errors and not out_of_time:
        error = outcome.errors[0]
        kind = error.get("kind")
        if kind in THROTTLED:
            if kind == "rate_limited":
                await services.limiter.block(source["domain"], error.get("status"), error.get("retry_after"))
            await _fail(ctx, error["message"], retryable=True, kind="rate_limited", fields=fields)
            return
        if kind in PERMANENT_FETCH_ERRORS:
            await _fail(ctx, error["message"], retryable=False, kind="access", fields=fields)
            return
        if not outcome.pages:
            await _fail(ctx, error["message"], retryable=True,
                        kind="structural" if kind == "structural" else "temporary", fields=fields)
            return
    # 3. identity: two bulk reads, then matching in memory
    identity = config.identity
    denylist = shared.url_normalization["tracking_param_denylist"]
    items = [(page.ref.number, item) for page in outcome.pages for item in page.listing.items]
    pairs = sorted({pair for _, item in items for pair in listing_keys(
        item, url_allowlist=identity.url_param_allowlist, denylist=denylist, platform=identity.platform).items()})
    async with ctx.engine.connect() as conn:
        observed_at = (await conn.execute(text("SELECT clock_timestamp()"))).scalar_one()
        memberships = await load_memberships(conn, source["id"])
        company_keys = await load_company_keys(conn, source["company_id"], pairs)
        values = await load_system_config(conn)
        recent_runs = int((await conn.execute(text(
            "SELECT count(*) FROM runs WHERE source_id = :s AND execution_status IN ('fully_processed', "
            "'extracted_pending_enrichment') AND ended_at > clock_timestamp() - interval '7 days'"),
            {"s": source["id"]})).scalar_one())
    options = dict(company_id=source["company_id"], fingerprint_fields=identity.fingerprint_fields,
                   url_allowlist=identity.url_param_allowlist, denylist=denylist, platform=identity.platform)
    result = match(items, memberships, company_keys, **options)
    if any(o.status == "new" for o in result.observations):  # similarity review needs recent closed jobs
        async with ctx.engine.connect() as conn:
            similar = await load_similar_candidates(conn, source["company_id"])
        if similar:
            result = match(items, memberships, company_keys, similar=similar, **options)
    # A Type 4 synchronization lists only what changed, so each of its listings is a modification candidate.
    delta = mode.strategy == 4 and mode.incremental
    targets, unchanged, adopted = select_targets(result.observations, config, read_all=read_all or delta)
    # Rolling description verification (Requirement 26): the oldest-verified memberships of this run's listings.
    interval = source["verification_interval"] or values.default_verification_interval
    verify, batch = [], 0
    if "verify_descriptions" in run_now and config.description.source != "listing":
        active = sum(1 for m in memberships if m.status == "active")
        runs_per_interval = max(1, math.floor(recent_runs * interval.total_seconds() / (7 * 86400)))
        batch = math.ceil(active / runs_per_interval)
        pool = sorted((o for o in unchanged if o.membership is not None and o.membership.status == "active"),
                      key=lambda o: (o.membership.next_verification_at is not None,  # type: ignore[union-attr]
                                     o.membership.next_verification_at or observed_at))  # type: ignore[union-attr]
        verify = pool[:batch]
        chosen = {id(o) for o in verify}
        unchanged = [o for o in unchanged if id(o) not in chosen]
    # 4. descriptions of new and detectably modified listings only, no transaction open
    render = renderer.render_description if renderer is not None and config.browser \
        and config.browser.render_descriptions else None
    try:
        described, description_errors = await read_descriptions(
            services.fetcher, config, targets, access, scanner.stats,
            concurrency=defaults.description_concurrency, max_bytes=defaults.max_description_bytes,
            deadline=deadline, render=render, base_url=scanner.listing_url)
        verified, verification_errors = await read_descriptions(
            services.fetcher, config, verify, access, scanner.stats,
            concurrency=defaults.description_concurrency, max_bytes=defaults.max_description_bytes,
            deadline=deadline, render=render, base_url=scanner.listing_url) if verify else ({}, [])
    except FetchError as exc:
        network()
        if exc.kind == "rate_limited":
            await services.limiter.block(source["domain"], exc.status, exc.retry_after)
        await _fail(ctx, str(exc), retryable=True, kind="rate_limited", fields=fields)
        return
    network()
    captures, refreshed, still, counts = build_captures(source["id"], targets, described, config.boilerplate,
                                                        record_verification=read_all)
    unchanged += still
    refreshed += adopted
    v_captures, v_refreshed, v_still, v_counts = build_captures(source["id"], verify, verified, config.boilerplate,
                                                                record_verification=True)
    captures += v_captures
    refreshed += v_refreshed
    unchanged += v_still
    counts.update(v_counts)
    complete = outcome.coverage == "complete" and not description_errors
    incremental = outcome.coverage == "incremental" and not description_errors
    # Run validation (design.md section 9, Reconciler): required fields on 95 percent of listings, and no drop of
    # the observed count beyond the mass-drop threshold against the previous validated reconciliation.
    listed = [item for _, item in items]
    structure_ok = not listed or sum(1 for i in listed if i.get("title") and (
        i.get("url") or i.get("external_job_id") or i.get("platform_job_id"))) >= 0.95 * len(listed)
    previous = ((source["previous_checkpoint"] or {}).get("reconciliation") or {}).get("observed_count")
    suspect = bool(complete and previous and len(listed) < previous * (1 - defaults.mass_drop_threshold))
    confirmation: dict[str, Any] | None = None
    if suspect and "verify_expiration" in run_now:  # the queued expiration verification: sample the absent jobs
        confirmation = await confirm_absences(services.fetcher, result.unmatched_memberships, access, defaults)
        suspect = not confirmation["confirmed"]
    if (complete or incremental) and not structure_ok:
        complete = incremental = False
        description_errors = [*description_errors, "structural: required fields missing on listings"]
    coverage = "complete" if complete else "incremental" if incremental else "partial"
    validation = "suspect" if suspect else "valid" if complete or incremental else "invalid"
    # Operations performed and validated by this run (design.md section 3). Anything not performed is carried over
    # at completion; a suspect run performs discovery only and queues an expiration verification.
    performed = set()
    if complete and not suspect:
        performed = {"discover", "reconcile"}
    elif complete or incremental:
        performed = {"discover"}
    if complete and read_all and not suspect:
        performed.add("initial_full")
    if suspect and "verify_expiration" in run_now:  # verified once, still unconfirmed: reported, not repeated
        performed |= {"reconcile", "verify_expiration"}
    elif confirmation is not None:
        performed.add("verify_expiration")
    if verify and not verification_errors and (complete or incremental):
        performed.add("verify_descriptions")
    fields.update(new_jobs_count=counts["new"], modified_jobs_count=counts["modified"],
                  unchanged_jobs_count=len(unchanged) + len(refreshed), duplicate_jobs_count=result.duplicates,
                  scan_coverage=coverage, validation_status=validation, validated_complete=complete and not suspect)
    metrics.update(linked=counts["linked"], review=counts["review"], refreshed=len(refreshed),
                   description_requests=len(targets) if config.description.source != "listing" else 0,
                   description_errors=description_errors[:20], absent_memberships=len(result.unmatched_memberships),
                   group_reviews=len(result.group_reviews))
    if verify or "verify_descriptions" in run_now:
        active = sum(1 for m in memberships if m.status == "active")
        per_day = max(recent_runs / 7, 1e-9)
        achieved = len(verify) - len(verification_errors)
        overdue = sum(1 for m in memberships if m.status == "active" and m.next_verification_at is not None
                      and m.next_verification_at < observed_at)
        metrics["verification"] = {
            "batch": batch, "verified": achieved, "errors": verification_errors[:10],
            "target_interval_s": interval.total_seconds(),
            "achievable_interval_s": (active / (achieved * per_day) * 86400) if achieved else None,
            "backlog": overdue, "runs_last_7_days": recent_runs}
    if confirmation is not None:
        metrics["expiration_verification"] = confirmation
    validated = (complete or incremental) and not suspect
    checkpoint: dict[str, Any] = {}
    if complete and not suspect:
        checkpoint["reconciliation"] = {"run_id": ctx.claim.run_id, "completed_at": observed_at.isoformat(),
                                        "observed_count": len(items)}
    if validated:  # the incremental checkpoint is separate from the reconciliation one (24.2, 24.3)
        nxt = _incremental_checkpoint(mode, config, defaults, outcome, [i for _, i in items], started_at, complete)
        if nxt is not None:
            checkpoint["incremental"] = {**nxt, "run_id": ctx.claim.run_id, "completed_at": observed_at.isoformat()}
    closures: list[tuple[uuid.UUID, uuid.UUID]] = []
    if mode.strategy == 4 and validated:  # explicit deletions reported by the Source (15.3)
        deleted = set(deleted_identifiers(outcome.pages))
        seen = {o.membership.id for o in result.observations if o.membership is not None}
        closures = [(m.id, m.job_id) for m in memberships if m.external_job_id in deleted
                    and m.status in ("active", "missing") and m.id not in seen]
        metrics["reported_deletions"] = len(deleted)
    closed = {m for m, _ in closures}
    reconcile_plan = None
    if complete or incremental:
        reconcile_plan = ReconcilePlan(
            observed=[o.membership for o in result.observations if o.membership is not None],
            absent=[m for m in result.unmatched_memberships if m.id not in closed] if complete and not suspect else [],
            group_reviews=result.group_reviews if complete and not suspect else [],
            missing_threshold=int(source["missing_threshold"] or values.default_missing_threshold),
            apply_absence=complete and not suspect)
    plan = ScanPlan(source=source, company_id=source["company_id"], run_id=ctx.claim.run_id or 0,
                    observed_at=observed_at, captures=captures, unchanged=unchanged, refreshed=refreshed,
                    coverage=coverage, validated_complete=complete and not suspect, performed=performed,
                    run_fields=fields, cache_entries=scanner.new_cache_entries, checkpoint=checkpoint,
                    closures=closures, reconcile=reconcile_plan, suspect=suspect,
                    verification_interval_s=interval.total_seconds(),
                    sorting_drift={"reason": drift, "run_id": ctx.claim.run_id, "at": observed_at.isoformat()}
                    if drift and mode.strategy in (1, 2) else None,
                    last_seen_granularity_s=defaults.last_seen_granularity_s, chunk_rows=defaults.persist_chunk_rows,
                    page_cache_ttl_s=defaults.page_cache_ttl_s)
    failure = None
    out_of_time = out_of_time or any(e.startswith(TIME_BUDGET) for e in description_errors)
    if out_of_time:  # max_task_duration: commit the finished work, end partial, carry the Occurrences over
        metrics["time_budget_reached"] = True
        plan.checkpoint, plan.closures, plan.coverage, plan.reconcile = {}, [], "partial", None
        failure = Failure("max_task_duration reached; remaining work carried over", mode="carry_over")
    elif not (complete or incremental):  # keep what was observed, advance nothing, retry (Requirement 24.5)
        reason = description_errors[0] if description_errors else f"listing scan incomplete: {outcome.end_reason}"
        failure = Failure(f"partial scan: {reason}")
    await persist_scan(ctx.engine, ctx.lease, plan, payload=payload, failure=failure,
                       committing=lambda state: setattr(ctx.worker, "committing", state))
