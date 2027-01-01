"""Version storage in the batch transaction (design.md section 10, Storing a version; Requirements 30.3,
30.12, 31.11, 31.12 and 33.9).

Every affected ``jobs`` row is locked in id order first (lock order D-13). A result is stored only for
the job's latest snapshot, the row with the greatest ``(captured_at, id)``; a result for an older
snapshot is superseded and never touches ``current_version_id``. Versions are insert-only and
idempotent through ``ux_job_versions_idem``.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from app.database.catalogue import JOB_FIELD_NAMES, JOB_FIELDS

_SQL_TYPES = {"text": "text", "bool": "boolean", "numeric": "numeric", "text[]": "text[]", "int[]": "int[]",
              "jsonb": "jsonb", "timestamptz": "timestamptz"}


@dataclass
class Snapshot:
    """The enrichment task's raw snapshot, read before any network call."""

    task_id: int
    raw_job_id: int
    job_id: uuid.UUID
    source_job_id: uuid.UUID
    run_id: int | None
    retry_count: int
    payload: dict[str, Any]
    description: str
    metadata: dict[str, Any]


@dataclass
class Stored:
    """A version to make current, or a validated record to store as a new version."""

    snapshot: Snapshot
    job: dict[str, Any] | None = None  # None: reuse ``version_id``
    version_id: uuid.UUID | None = None
    warnings: list[str] = field(default_factory=list)
    item_id: int | None = None


async def existing_versions(conn: AsyncConnection, raw_ids: list[int], schema_version: str,
                            pipeline_version: str) -> dict[int, uuid.UUID]:
    rows = await conn.execute(text("""
        SELECT raw_job_id, id FROM job_versions
         WHERE raw_job_id = ANY(CAST(:raws AS bigint[])) AND schema_version = :sv
           AND processing_pipeline_version = :pv"""), {"raws": raw_ids, "sv": schema_version, "pv": pipeline_version})
    return {int(r.raw_job_id): r.id for r in rows}


async def lock_jobs(conn: AsyncConnection, job_ids: list[uuid.UUID]) -> dict[str, uuid.UUID | None]:
    """Lock order step 3: the jobs rows by id. Returns each job's current version."""
    rows = await conn.execute(text("SELECT id, current_version_id FROM jobs WHERE id = ANY(CAST(:ids AS uuid[])) "
                                   "ORDER BY id FOR UPDATE"), {"ids": sorted({str(j) for j in job_ids})})
    return {str(r.id): r.current_version_id for r in rows}


async def latest_snapshots(conn: AsyncConnection, job_ids: list[uuid.UUID]) -> dict[str, int]:
    rows = await conn.execute(text("""
        SELECT DISTINCT ON (job_id) job_id, id FROM raw_jobs
         WHERE job_id = ANY(CAST(:ids AS uuid[]))
         ORDER BY job_id, captured_at DESC, id DESC"""), {"ids": sorted({str(j) for j in job_ids})})
    return {str(r.job_id): int(r.id) for r in rows}


def _jsonable(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    return value


async def insert_versions(conn: AsyncConnection, records: list[Stored], *, schema_version: str,
                          pipeline_version: str, model_name: str, generated_at: datetime) -> dict[int, uuid.UUID]:
    """Insert one version per record (at most one per job); an existing version with the same key is reused.
    Returns version ids by raw snapshot id."""
    if not records:
        return {}
    columns = ", ".join(JOB_FIELD_NAMES)
    typed = ", ".join(f"{name} {_SQL_TYPES[kind]}" for name, kind in JOB_FIELDS)
    rows = [{"job_id": str(r.snapshot.job_id), "raw_job_id": r.snapshot.raw_job_id,
             "status": "valid_with_warnings" if r.warnings else "valid",
             **{name: _jsonable(r.job.get(name)) for name in JOB_FIELD_NAMES}} for r in records if r.job is not None]
    await conn.execute(text(f"""
        INSERT INTO job_versions (job_id, raw_job_id, version_number, schema_version, model_name,
                                  processing_pipeline_version, validation_status, generated_at, {columns})
        SELECT x.job_id, x.raw_job_id,
               (SELECT coalesce(max(v.version_number), 0) FROM job_versions v WHERE v.job_id = x.job_id) + 1,
               :sv, :model, :pv, x.status, :at, {", ".join(f"x.{n}" for n in JOB_FIELD_NAMES)}
          FROM jsonb_to_recordset(CAST(:rows AS jsonb)) AS x(job_id uuid, raw_job_id bigint, status text, {typed})
        ON CONFLICT (raw_job_id, schema_version, processing_pipeline_version) DO NOTHING"""),
        {"sv": schema_version, "model": model_name, "pv": pipeline_version, "at": generated_at,
         "rows": json.dumps(rows, default=str)})
    return await existing_versions(conn, [r.snapshot.raw_job_id for r in records], schema_version, pipeline_version)


async def make_current(conn: AsyncConnection, entries: list[tuple[Snapshot, uuid.UUID, str]],
                       previous: dict[str, uuid.UUID | None]) -> None:
    """Point each job at its new version, mark the snapshot, and complete the capture's event.

    ``entries`` holds (snapshot, version id, raw status) for latest snapshots only. The event update fills
    ``new_version_id`` and the structured differences; it is the only update ever made to an event row.
    """
    if not entries:
        return
    olds = [v for v in {previous.get(str(s.job_id)) for s, _, _ in entries} if v is not None]
    news = [v for _, v, _ in entries]
    values = await _version_values(conn, [*olds, *news])
    rows = []
    for snapshot, version_id, raw_status in entries:
        before = previous.get(str(snapshot.job_id))
        diff = ([name for name in JOB_FIELD_NAMES if values[str(before)].get(name) != values[str(version_id)].get(name)]
                if before is not None and before != version_id else [])
        rows.append({"job": str(snapshot.job_id), "raw": snapshot.raw_job_id, "v": str(version_id),
                     "prev": str(before) if before is not None and before != version_id else None,
                     "sj": str(snapshot.source_job_id), "run": snapshot.run_id, "status": raw_status,
                     "diff": [{"structured": diff}] if diff else []})
    payload = {"rows": json.dumps(rows)}
    await conn.execute(text("""
        UPDATE jobs j SET current_version_id = x.v, updated_at = clock_timestamp()
          FROM jsonb_to_recordset(CAST(:rows AS jsonb)) AS x(job uuid, v uuid)
         WHERE j.id = x.job"""), payload)
    await conn.execute(text("""
        UPDATE raw_jobs r SET processing_status = x.status
          FROM jsonb_to_recordset(CAST(:rows AS jsonb)) AS x(raw bigint, status text)
         WHERE r.id = x.raw"""), payload)
    await conn.execute(text("""
        UPDATE job_events e
           SET new_version_id = x.v, previous_version_id = x.prev, changed_fields = e.changed_fields || x.diff
          FROM jsonb_to_recordset(CAST(:rows AS jsonb)) AS x(job uuid, v uuid, prev uuid, sj uuid, run bigint,
               diff jsonb)
         WHERE e.job_id = x.job AND e.source_job_id = x.sj AND e.run_id = x.run
           AND e.event_type IN ('new', 'modified', 'linked') AND e.new_version_id IS NULL"""), payload)


async def _version_values(conn: AsyncConnection, ids: list[uuid.UUID]) -> dict[str, dict[str, Any]]:
    if not ids:
        return {}
    rows = await conn.execute(text(f"SELECT id, {', '.join(JOB_FIELD_NAMES)} FROM job_versions "
                                   f"WHERE id = ANY(CAST(:ids AS uuid[]))"), {"ids": [str(i) for i in ids]})
    return {str(r.id): dict(r._mapping) for r in rows}
