"""Job search, detail and history queries over ``current_jobs`` (design.md section 13; Requirements 39.1 to 39.3).

Every filter is optional and all of them combine with AND. Array filters use the GIN indexes of ``job_versions``,
range and equality filters their B-tree indexes. Results are ordered by the chosen sort column (NULL values last)
and then by job ID, and pages are cut with keyset cursors, so concatenating all pages returns every match exactly
once in sort order even while other rows change.

Filter semantics:
* ``country``, ``state``, ``city``: the job lists any of the given values (``&&``).
* ``skills``: every given skill is a required or a preferred skill of the job.
* ``qualification``: the job's minimum qualification, or one of its eligible degrees, equals the value.
* ``graduation_year``: the year is one of the job's eligible graduation years.
* ``experience_min``/``experience_max`` and ``salary_min``/``salary_max``: the job's range overlaps the requested
  range (a job without the value does not match); ``salary_currency`` is compared as given.
* ``employment_type``, ``work_mode``, ``job_category``, ``fresher_eligible``: equality.
* ``posted_from``/``posted_to`` and ``deadline_from``/``deadline_to``: inclusive bounds.
* ``status``: ``active`` by default; ``any`` returns every status.
"""

from __future__ import annotations

import base64
import json
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from typing import Any, Literal

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from app.database.catalogue import JOB_FIELD_NAMES
from app.services.sources import NotFound, ServiceError

SORTS = ("posted_at", "application_deadline", "salary_max", "last_seen_at")
JOB_COLUMNS = ("job_id", "company_id", "company_name", "status", "first_seen_at", "last_seen_at", "closed_at",
               "reopened_at", "version_id", "version_number", "schema_version", "model_name", "generated_at",
               *JOB_FIELD_NAMES)
EVENT_LISTS = {"new": "new", "modified": "modified", "expired": "expired", "reopened": "reopened"}


@dataclass
class JobFilters:
    company_id: uuid.UUID | None = None
    country: list[str] = field(default_factory=list)
    state: list[str] = field(default_factory=list)
    city: list[str] = field(default_factory=list)
    skills: list[str] = field(default_factory=list)
    qualification: str | None = None
    graduation_year: int | None = None
    experience_min: Decimal | None = None
    experience_max: Decimal | None = None
    salary_min: Decimal | None = None
    salary_max: Decimal | None = None
    salary_currency: str | None = None
    employment_type: str | None = None
    work_mode: str | None = None
    fresher_eligible: bool | None = None
    job_category: str | None = None
    posted_from: datetime | None = None
    posted_to: datetime | None = None
    deadline_from: datetime | None = None
    deadline_to: datetime | None = None
    status: str = "active"


def where_clause(f: JobFilters) -> tuple[list[str], dict[str, Any]]:
    """SQL conditions on ``current_jobs`` (alias ``c``) and their parameters."""
    conditions: list[str] = []
    params: dict[str, Any] = {}
    if f.status != "any":
        conditions.append("c.status = :status")
        params["status"] = f.status
    if f.company_id is not None:
        conditions.append("c.company_id = :company_id")
        params["company_id"] = f.company_id
    for name, column in (("country", "countries"), ("state", "states"), ("city", "cities")):
        values = getattr(f, name)
        if values:
            conditions.append(f"c.{column} && CAST(:{name} AS text[])")
            params[name] = list(values)
    for n, skill in enumerate(f.skills):
        conditions.append(f"(c.required_skills @> ARRAY[CAST(:skill{n} AS text)] "
                          f"OR c.preferred_skills @> ARRAY[CAST(:skill{n} AS text)])")
        params[f"skill{n}"] = skill
    if f.qualification is not None:
        conditions.append("(c.minimum_qualification = :qualification "
                          "OR c.eligible_degrees @> ARRAY[CAST(:qualification AS text)])")
        params["qualification"] = f.qualification
    if f.graduation_year is not None:
        conditions.append("c.eligible_graduation_years @> ARRAY[CAST(:graduation_year AS int)]")
        params["graduation_year"] = f.graduation_year
    if f.experience_min is not None:
        conditions.append("coalesce(c.experience_max_years, c.experience_min_years) >= :experience_min")
        params["experience_min"] = f.experience_min
    if f.experience_max is not None:
        conditions.append("coalesce(c.experience_min_years, c.experience_max_years) <= :experience_max")
        params["experience_max"] = f.experience_max
    if f.salary_min is not None:
        conditions.append("coalesce(c.salary_max, c.salary_min) >= :salary_min")
        params["salary_min"] = f.salary_min
    if f.salary_max is not None:
        conditions.append("coalesce(c.salary_min, c.salary_max) <= :salary_max")
        params["salary_max"] = f.salary_max
    for name in ("salary_currency", "employment_type", "work_mode", "job_category", "fresher_eligible"):
        value = getattr(f, name)
        if value is not None:
            conditions.append(f"c.{name} = :{name}")
            params[name] = value
    for name, column, op in (("posted_from", "posted_at", ">="), ("posted_to", "posted_at", "<="),
                             ("deadline_from", "application_deadline", ">="),
                             ("deadline_to", "application_deadline", "<=")):
        value = getattr(f, name)
        if value is not None:
            conditions.append(f"c.{column} {op} :{name}")
            params[name] = value
    if len(conditions) > (f.status != "any") + (f.company_id is not None):
        # A filter on a version field excludes jobs without a version anyway. Saying so lets PostgreSQL turn the
        # view's outer join into an inner join and start from the version indexes (coalesce is not strict).
        conditions.append("c.version_id IS NOT NULL")
    return conditions, params


def _plain(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, uuid.UUID):
        return str(value)
    return value


def encode_keyset(sort: str, order: str, value: Any, job_id: Any) -> str:
    raw = json.dumps([sort, order, _plain(value), str(job_id)]).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def decode_keyset(cursor: str, sort: str, order: str) -> tuple[Any, uuid.UUID]:
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        cursor_sort, cursor_order, value, job_id = json.loads(base64.urlsafe_b64decode(padded))
        if (cursor_sort, cursor_order) != (sort, order):
            raise ValueError("the cursor belongs to another sort order")
        if value is not None:
            value = datetime.fromisoformat(value) if sort != "salary_max" else Decimal(value)
        return value, uuid.UUID(job_id)
    except (ValueError, TypeError) as exc:
        raise ServiceError("invalid cursor") from exc


def search_sql(filters: JobFilters, *, sort: str = "posted_at", order: str = "desc", limit: int = 50,
               cursor: str | None = None) -> tuple[str, dict[str, Any]]:
    """The statement and parameters of one search page (``limit + 1`` rows, to know whether a next page exists)."""
    if sort not in SORTS:
        raise ServiceError(f"sort must be one of {', '.join(SORTS)}")
    if order not in ("asc", "desc"):
        raise ServiceError("order must be asc or desc")
    conditions, params = where_clause(filters)
    direction = "DESC" if order == "desc" else "ASC"
    compare = "<" if order == "desc" else ">"
    if cursor:
        value, after_id = decode_keyset(cursor, sort, order)
        params["after_id"] = after_id
        if value is None:  # inside the trailing NULL group: only the ids after the cursor remain
            conditions.append(f"(c.{sort} IS NULL AND c.job_id {compare} :after_id)")
        else:
            params["after_value"] = value
            conditions.append(f"(c.{sort} IS NULL OR c.{sort} {compare} :after_value "
                              f"OR (c.{sort} = :after_value AND c.job_id {compare} :after_id))")
    where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
    params["limit"] = limit + 1
    sql = f"""
        SELECT {", ".join(f"c.{column}" for column in JOB_COLUMNS)}
          FROM current_jobs c {where}
         ORDER BY c.{sort} IS NULL, c.{sort} {direction}, c.job_id {direction}
         LIMIT :limit"""
    return sql, params


async def search_jobs(conn: AsyncConnection, filters: JobFilters, *, sort: str = "posted_at",
                      order: Literal["asc", "desc"] = "desc", limit: int = 50,
                      cursor: str | None = None) -> tuple[list[dict[str, Any]], str | None]:
    """One page of matching jobs and the cursor of the next page (None on the last page)."""
    sql, params = search_sql(filters, sort=sort, order=order, limit=limit, cursor=cursor)
    result = await conn.execute(text(sql), params)
    found = [dict(r) for r in result.mappings()]
    more = len(found) > limit
    found = found[:limit]
    next_cursor = encode_keyset(sort, order, found[-1][sort], found[-1]["job_id"]) if more and found else None
    return found, next_cursor


async def job_detail(conn: AsyncConnection, job_id: uuid.UUID) -> dict[str, Any]:
    """The job with its current version (also for a job that is not active, or was merged into another job)."""
    row = (await conn.execute(text("""
        SELECT j.id AS job_id, j.company_id, c.company_name, j.status, j.first_seen_at, j.last_seen_at, j.closed_at,
               j.reopened_at, j.merged_into_job_id, j.current_version_id AS version_id, v.version_number,
               v.schema_version, v.model_name, v.generated_at, {fields}
          FROM jobs j JOIN companies c ON c.id = j.company_id
          LEFT JOIN job_versions v ON v.id = j.current_version_id
         WHERE j.id = :j""".format(fields=", ".join(f"v.{n}" for n in JOB_FIELD_NAMES))), {"j": job_id})
           ).mappings().first()
    if row is None:
        raise NotFound("job not found", {"job_id": str(job_id)})
    detail = dict(row)
    detail["memberships"] = await memberships(conn, job_id)
    return detail


async def memberships(conn: AsyncConnection, job_id: uuid.UUID) -> list[dict[str, Any]]:
    rows = await conn.execute(text("""
        SELECT m.id AS membership_id, m.source_id, s.career_url, m.status, m.external_job_id, m.canonical_job_url,
               m.application_url, m.matching_method, m.first_seen_at, m.last_seen_at, m.last_verified_at,
               m.next_verification_at, m.consecutive_missing_count, m.expiration_at
          FROM source_jobs m JOIN career_sources s ON s.id = m.source_id
         WHERE m.job_id = :j ORDER BY m.first_seen_at, m.id"""), {"j": job_id})
    return [dict(r) for r in rows.mappings()]


async def _exists(conn: AsyncConnection, job_id: uuid.UUID) -> None:
    if (await conn.execute(text("SELECT 1 FROM jobs WHERE id = :j"), {"j": job_id})).first() is None:
        raise NotFound("job not found", {"job_id": str(job_id)})


async def job_versions(conn: AsyncConnection, job_id: uuid.UUID, *, limit: int = 50,
                       before: int | None = None) -> tuple[list[dict[str, Any]], int | None]:
    """Versions newest first, with every catalogue field; the cursor is the last version number returned."""
    await _exists(conn, job_id)
    rows = await conn.execute(text(f"""
        SELECT id AS version_id, version_number, raw_job_id, schema_version, model_name, processing_pipeline_version,
               validation_status, generated_at, created_at, {", ".join(JOB_FIELD_NAMES)}
          FROM job_versions WHERE job_id = :j AND (CAST(:b AS int) IS NULL OR version_number < :b)
         ORDER BY version_number DESC LIMIT :n"""), {"j": job_id, "b": before, "n": limit + 1})
    found = [dict(r) for r in rows.mappings()]
    more = len(found) > limit
    found = found[:limit]
    return found, (found[-1]["version_number"] if more and found else None)


async def job_events(conn: AsyncConnection, job_id: uuid.UUID, *, limit: int = 50,
                     before: int | None = None) -> tuple[list[dict[str, Any]], int | None]:
    """Lifecycle events newest first; the cursor is the last event id returned."""
    await _exists(conn, job_id)
    rows = await conn.execute(text("""
        SELECT e.id AS event_id, e.event_type, e.event_timestamp, e.previous_status, e.new_status, e.source_id,
               e.source_job_id, e.run_id, e.changed_fields, e.event_evidence, e.previous_version_id,
               e.new_version_id, pv.version_number AS previous_version_number,
               nv.version_number AS new_version_number
          FROM job_events e
          LEFT JOIN job_versions pv ON pv.id = e.previous_version_id
          LEFT JOIN job_versions nv ON nv.id = e.new_version_id
         WHERE e.job_id = :j AND (CAST(:b AS bigint) IS NULL OR e.id < :b)
         ORDER BY e.id DESC LIMIT :n"""), {"j": job_id, "b": before, "n": limit + 1})
    found = [dict(r) for r in rows.mappings()]
    more = len(found) > limit
    found = found[:limit]
    return found, (found[-1]["event_id"] if more and found else None)


async def job_history(conn: AsyncConnection, job_id: uuid.UUID) -> dict[str, Any]:
    """The whole history in one response: the job, its Source memberships, a summary of every version and every
    event, oldest first."""
    detail = await job_detail(conn, job_id)
    versions = await conn.execute(text("""
        SELECT id AS version_id, version_number, raw_job_id, validation_status, generated_at
          FROM job_versions WHERE job_id = :j ORDER BY version_number"""), {"j": job_id})
    events, _ = await job_events(conn, job_id, limit=10_000)
    job = {k: v for k, v in detail.items() if k in ("job_id", "company_id", "company_name", "status",
                                                    "first_seen_at", "last_seen_at", "closed_at", "reopened_at",
                                                    "merged_into_job_id", "version_id")}
    return {"job": job, "memberships": detail["memberships"], "versions": [dict(r) for r in versions.mappings()],
            "events": list(reversed(events))}


async def jobs_with_event(conn: AsyncConnection, kind: str, *, since: datetime, limit: int = 50,
                          before: int | None = None) -> tuple[list[dict[str, Any]], int | None]:
    """Jobs with a NEW, MODIFIED, EXPIRED or REOPENED event since ``since``, newest event first (one row per
    event); the cursor is the last event id returned."""
    rows = await conn.execute(text(f"""
        SELECT e.id AS event_id, e.event_timestamp, e.source_id, {", ".join(f"c.{column}" for column in JOB_COLUMNS)}
          FROM job_events e JOIN current_jobs c ON c.job_id = e.job_id
         WHERE e.event_type = :k AND e.event_timestamp >= :since
           AND (CAST(:b AS bigint) IS NULL OR e.id < :b)
         ORDER BY e.id DESC LIMIT :n"""), {"k": EVENT_LISTS[kind], "since": since, "b": before, "n": limit + 1})
    found = [dict(r) for r in rows.mappings()]
    more = len(found) > limit
    found = found[:limit]
    return found, (found[-1]["event_id"] if more and found else None)
