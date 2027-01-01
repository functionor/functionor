"""The fenced batch transaction of an enrichment claim (design.md section 10, Response handling).

Lock order D-13: the batch's task rows (the fence), then every affected ``jobs`` row by id. In one
transaction it stores versions for the latest snapshots, marks stale results superseded, records
every item's outcome and the call's usage, and completes, retries or releases each task.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from app.enrichment.versions import (
    Snapshot,
    Stored,
    insert_versions,
    latest_snapshots,
    lock_jobs,
    make_current,
)
from app.llm.provider import Usage
from app.queue.lease import Lease, StaleLease, _retry_settings, backoff_seconds, fenced

TERMINAL_ITEM = ("succeeded", "superseded")


@dataclass
class ItemOutcome:
    item_id: int
    snapshot: Snapshot
    status: str  # an llm_call_items.processing_status
    errors: list[str] = field(default_factory=list)
    record: dict[str, Any] | None = None
    warnings: list[str] = field(default_factory=list)


@dataclass
class CallOutcome:
    call_id: int
    status: str  # succeeded, failed or uncertain
    usage: Usage | None
    provider_request_id: str | None
    duration_ms: int
    error_details: dict[str, Any] | None = None
    cost: Decimal | None = None  # from the reported usage and the configured prices (Property 22)


@dataclass
class TaskDecision:
    """What happens to one task of the batch: ``complete``, ``retry`` (counted), ``release`` (not counted)
    or ``unresolved`` (failed permanently)."""

    snapshot: Snapshot
    action: str
    single: bool = False
    backoff: bool = False
    at: datetime | None = None
    error: str | None = None
    patch: dict[str, Any] | None = None  # merged into the task's payload on a retry (``reduced_output``)


@dataclass
class BatchResult:
    decisions: dict[int, TaskDecision] = field(default_factory=dict)
    items: list[ItemOutcome] = field(default_factory=list)
    reused: dict[int, Any] = field(default_factory=dict)  # task id -> existing version id
    calls: list[CallOutcome] = field(default_factory=list)  # one per provider request; halves add more
    release_at: datetime | None = None  # why and until when the rest of a stopped batch waits
    release_reason: str | None = None

    def decide(self, snapshot: Snapshot, action: str, **options: Any) -> None:
        self.decisions[snapshot.task_id] = TaskDecision(snapshot, action, **options)


async def commit_batch(engine: AsyncEngine, lease: Lease, result: BatchResult, *, schema_version: str,
                       pipeline_version: str, model_name: str) -> dict[str, int]:
    """Apply ``result`` in one fenced transaction. Raises ``StaleLease`` if the lease was lost."""
    async with fenced(engine, lease) as conn:
        now = (await conn.execute(text("SELECT clock_timestamp()"))).scalar_one()
        valid = [i for i in result.items if i.status == "valid"]
        jobs = [i.snapshot.job_id for i in valid] + [d.snapshot.job_id for d in result.decisions.values()
                                                       if d.snapshot.task_id in result.reused]
        previous = await lock_jobs(conn, jobs) if jobs else {}
        latest = await latest_snapshots(conn, jobs) if jobs else {}
        fresh = [i for i in valid if latest.get(str(i.snapshot.job_id)) == i.snapshot.raw_job_id]
        stale = [i for i in valid if i not in fresh]
        versions = await insert_versions(conn, [Stored(i.snapshot, i.record, warnings=i.warnings) for i in fresh],
                                         schema_version=schema_version, pipeline_version=pipeline_version,
                                         model_name=model_name, generated_at=now)
        current = [(i.snapshot, versions[i.snapshot.raw_job_id], "processed") for i in fresh]
        superseded = [i.snapshot.raw_job_id for i in stale]
        for task_id, version_id in result.reused.items():
            snapshot = result.decisions[task_id].snapshot
            if latest.get(str(snapshot.job_id)) == snapshot.raw_job_id:
                current.append((snapshot, version_id, "reused"))
            else:
                superseded.append(snapshot.raw_job_id)
        await make_current(conn, current, previous)
        if superseded:
            await conn.execute(text("UPDATE raw_jobs SET processing_status = 'superseded' "
                                    "WHERE id = ANY(CAST(:ids AS bigint[]))"), {"ids": superseded})
        for item in valid:
            item.status = "succeeded" if item in fresh else "superseded"
        await _record_items(conn, result.items, versions)
        for call in result.calls:
            await _record_call(conn, call)
        counts = await _apply_decisions(conn, lease, result, now)
        await conn.execute(text("UPDATE agent_workers SET worker_status = 'available', current_task_id = NULL, "
                                "last_active_at = clock_timestamp() WHERE worker_id = :w AND worker_status = 'busy'"),
                           {"w": lease.worker_id})
        await conn.execute(text("SELECT pg_notify('jm_capacity', 'enrichment')"))
    counts["versions"] = len(fresh)
    counts["superseded"] = len(superseded)
    return counts


async def _record_items(conn: AsyncConnection, items: list[ItemOutcome], versions: dict[int, Any]) -> None:
    if not items:
        return
    rows = [{"id": i.item_id, "status": i.status,
             "validation": None if i.status in ("missing", "request_failed", "uncertain", "truncated",
                                                "context_limit") else
             ("invalid" if i.status in ("invalid", "duplicate_conflict") else "valid"),
             "errors": i.errors[:20], "version": str(versions[i.snapshot.raw_job_id])
             if i.status == "succeeded" else None} for i in items]
    await conn.execute(text("""
        UPDATE llm_call_items c
           SET processing_status = x.status, validation_status = x.validation, validation_errors = x.errors,
               resulting_job_version_id = x.version, completed_at = clock_timestamp()
          FROM jsonb_to_recordset(CAST(:rows AS jsonb)) AS x(id bigint, status text, validation text, errors jsonb,
               version uuid)
         WHERE c.id = x.id"""), {"rows": json.dumps(rows)})


async def record_call(conn: AsyncConnection, call: CallOutcome) -> None:
    """The call's final status and reported usage. Written as soon as the response is handled, so that a claim that
    sends the halves of a batch does not hold its finished calls in flight (and again, unchanged, at commit)."""
    await _record_call(conn, call)


async def _record_call(conn: AsyncConnection, call: CallOutcome) -> None:
    usage = call.usage
    await conn.execute(text("""
        UPDATE llm_calls
           SET request_status = :status, provider_request_id = :pid, completed_at = clock_timestamp(),
               duration_ms = :ms, error_details = CAST(:details AS jsonb),
               input_tokens = coalesce(CAST(:i AS int), input_tokens),
               output_tokens = coalesce(CAST(:o AS int), output_tokens),
               cached_input_tokens = coalesce(CAST(:ci AS int), cached_input_tokens),
               estimated_cost = coalesce(CAST(:cost AS numeric), estimated_cost)
         WHERE id = :id"""), {"status": call.status, "pid": call.provider_request_id, "ms": call.duration_ms,
                              "cost": call.cost,
                              "details": json.dumps(call.error_details) if call.error_details else None,
                              "i": usage.input_tokens if usage else None, "o": usage.output_tokens if usage else None,
                              "ci": usage.cached_input_tokens if usage else None, "id": call.call_id})


async def _apply_decisions(conn: AsyncConnection, lease: Lease, result: BatchResult, now: datetime) -> dict[str, int]:
    max_retries, base, cap = await _retry_settings(conn)
    rows, unresolved = [], []
    counts = {"completed": 0, "retried": 0, "released": 0, "unresolved": 0}
    for decision in result.decisions.values():
        snapshot = decision.snapshot
        action = decision.action
        if action == "retry" and snapshot.retry_count >= max_retries:
            action = "unresolved"
        status, add, delay, patch = "completed", 0, 0.0, {}
        if action == "retry":
            status, add = "retry_waiting", 1
            delay = backoff_seconds(snapshot.retry_count, base, cap) if decision.backoff else 0.0
            patch = {"retry_mode": "single" if decision.single else "batch", **(decision.patch or {})}
        elif action == "release":
            status = "queued"
        elif action == "unresolved":
            status = "failed_permanent"
            unresolved.append(snapshot.raw_job_id)
        counts[{"complete": "completed", "retry": "retried", "release": "released",
                "unresolved": "unresolved"}[action]] += 1
        rows.append({"id": snapshot.task_id, "status": status, "add": add, "delay": delay,
                     "at": decision.at.isoformat() if decision.at else None, "patch": patch,
                     "error": (decision.error or "")[:2000] or None})
    done = await conn.execute(text("""
        UPDATE agent_tasks t
           SET task_status = x.status,
               completed_at = CASE WHEN x.status IN ('completed', 'failed_permanent') THEN clock_timestamp() END,
               worker_id = CASE WHEN x.status IN ('queued', 'retry_waiting') THEN NULL ELSE t.worker_id END,
               lease_token = NULL, lease_expires_at = NULL, retry_count = t.retry_count + x.add,
               available_at = coalesce(x.at, clock_timestamp() + make_interval(secs => x.delay)),
               execution_payload = t.execution_payload || x.patch, error_message = x.error,
               updated_at = clock_timestamp()
          FROM jsonb_to_recordset(CAST(:rows AS jsonb)) AS x(id bigint, status text, add int, delay float8,
               at timestamptz, patch jsonb, error text)
         WHERE t.id = x.id AND t.lease_token = :k AND t.task_status = 'running'
           AND t.lease_expires_at > clock_timestamp()
     RETURNING t.id"""), {"rows": json.dumps(rows), "k": lease.lease_token})
    if len(done.all()) != len(rows):  # final guard: a lease that expired during the transaction
        raise StaleLease(f"enrichment lease {lease.lease_token} expired before completion")
    reset = [d.snapshot.raw_job_id for d in result.decisions.values() if d.action in ("retry", "release")]
    if reset:
        await conn.execute(text("UPDATE raw_jobs SET processing_status = 'pending' "
                                "WHERE id = ANY(CAST(:ids AS bigint[])) AND processing_status = 'processing'"),
                           {"ids": reset})
    if unresolved:
        await conn.execute(text("UPDATE raw_jobs SET processing_status = 'unresolved' "
                                "WHERE id = ANY(CAST(:ids AS bigint[])) AND processing_status IN ('pending', "
                                "'processing')"), {"ids": unresolved})
    return counts
