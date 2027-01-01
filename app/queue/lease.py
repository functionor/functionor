"""Leases, heartbeats and fenced commits (design.md section 7, Requirement 35).

A worker may write only while its lease is valid. Every write transaction first locks the task
row and checks the owner, the lease token, the running status, the current attempt and the lease
expiry against ``clock_timestamp()`` (the wall clock, not the transaction start). Completion
repeats the expiry check at the end of the transaction, so a lease that expires while the
transaction runs is still rejected.
"""

from __future__ import annotations

import json
import random
import uuid
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from app.queue.tasks import merge_payload, task_type_for


class StaleLease(Exception):
    """The lease is no longer valid; nothing was written."""


@dataclass(frozen=True)
class Lease:
    """A worker's hold on one task, or on an enrichment batch whose tasks share one lease token."""

    task_id: int
    worker_id: str
    lease_token: uuid.UUID
    run_id: int | None
    batch: tuple[int, ...] = ()

    @property
    def task_ids(self) -> tuple[int, ...]:
        return self.batch or (self.task_id,)


_LOCK = text("""
    SELECT id FROM agent_tasks
     WHERE id = ANY(CAST(:ids AS bigint[])) AND worker_id = :w AND lease_token = :k AND task_status = 'running'
       AND lease_expires_at > clock_timestamp()
     ORDER BY id
       FOR UPDATE""")

_CURRENT_RUN = text("""
    SELECT 1 FROM runs
     WHERE id = :r AND task_id = :t AND execution_status = 'running'
       AND NOT EXISTS (SELECT 1 FROM runs r2 WHERE r2.task_id = :t AND r2.id > :r)""")


async def lock_lease(conn: AsyncConnection, lease: Lease) -> None:
    """Lock the task rows (by id) and verify ownership of every one of them, or raise ``StaleLease``."""
    ids = sorted(lease.task_ids)
    held = (await conn.execute(_LOCK, {"ids": ids, "w": lease.worker_id, "k": lease.lease_token})).all()
    if len(held) != len(ids):
        raise StaleLease(f"lease for task {lease.task_id} is not valid")
    if lease.run_id is not None and (await conn.execute(_CURRENT_RUN, {"r": lease.run_id, "t": lease.task_id})
                                     ).first() is None:
        raise StaleLease(f"run {lease.run_id} is not the current attempt of task {lease.task_id}")


@asynccontextmanager
async def fenced(engine: AsyncEngine, lease: Lease) -> AsyncIterator[AsyncConnection]:
    """A transaction that may write only while ``lease`` is valid."""
    async with engine.begin() as conn:
        await lock_lease(conn, lease)
        yield conn


async def renew_leases(engine: AsyncEngine, leases: Sequence[Lease]) -> set[int]:
    """Batched heartbeat. Returns the ids of tasks whose lease is still held."""
    if not leases:
        return set()
    async with engine.begin() as conn:
        rows = await conn.execute(text("""
            UPDATE agent_tasks t
               SET last_heartbeat_at = clock_timestamp(),
                   lease_expires_at = clock_timestamp() + (SELECT lease_duration FROM system_config WHERE id = 1)
              FROM unnest(CAST(:ids AS bigint[]), CAST(:tokens AS uuid[]), CAST(:workers AS text[]))
                   AS x(id, token, worker)
             WHERE t.id = x.id AND t.lease_token = x.token AND t.worker_id = x.worker
               AND t.task_status = 'running' AND t.lease_expires_at > clock_timestamp()
         RETURNING t.id"""), {"ids": [lease.task_id for lease in leases],
                              "tokens": [str(lease.lease_token) for lease in leases],
                              "workers": [lease.worker_id for lease in leases]})
        return {int(r[0]) for r in rows}


async def record_source_failure(conn: AsyncConnection, source_id: Any, error: str, base_s: float,
                                cap_s: float) -> int:
    """Failure isolation per Source (Requirements 8.5 and 36.6): count consecutive failures and hold back every
    task of this Source until ``backoff_until_epoch``; other Sources are not affected. A successful run
    resets both. Returns the new failure count."""
    row = (await conn.execute(text(
        "SELECT coalesce((scan_statistics ->> 'consecutive_failures')::int, 0) FROM career_sources "
        "WHERE id = :s FOR UPDATE"), {"s": source_id})).first()
    failures = (int(row[0]) if row else 0) + 1
    delay = backoff_seconds(failures - 1, base_s, cap_s)
    await conn.execute(text("""
        UPDATE career_sources
           SET scan_statistics = coalesce(scan_statistics, '{}'::jsonb) || jsonb_build_object(
                   'consecutive_failures', CAST(:n AS int),
                   'backoff_until_epoch', extract(epoch FROM clock_timestamp()) + CAST(:d AS float8),
                   'last_failure', jsonb_build_object('at', clock_timestamp(), 'error', CAST(:e AS text))),
               updated_at = clock_timestamp()
         WHERE id = :s"""), {"n": failures, "d": delay, "e": error[:500], "s": source_id})
    return failures


async def notify_capacity(conn: AsyncConnection, reason: str) -> None:
    """Delivered at commit: waiting Worker_Runtimes revalidate their capacity estimate (design.md section 4)."""
    await conn.execute(text("SELECT pg_notify('jm_capacity', :r)"), {"r": reason})


async def _worker_available(conn: AsyncConnection, worker_id: str) -> None:
    await conn.execute(text("UPDATE agent_workers SET worker_status = 'available', current_task_id = NULL, "
                            "last_active_at = clock_timestamp() WHERE worker_id = :w AND worker_status = 'busy'"),
                       {"w": worker_id})


async def complete_task(conn: AsyncConnection, lease: Lease, *, run_status: str = "fully_processed",
                        run_fields: dict[str, Any] | None = None) -> None:
    """Final step of a fenced transaction: complete the task and its run, re-checking the lease expiry."""
    done = (await conn.execute(text("""
        UPDATE agent_tasks SET task_status = 'completed', completed_at = clock_timestamp(), lease_token = NULL,
               lease_expires_at = NULL, updated_at = clock_timestamp()
         WHERE id = :t AND lease_token = :k AND task_status = 'running' AND lease_expires_at > clock_timestamp()
     RETURNING id"""), {"t": lease.task_id, "k": lease.lease_token})).first()
    if done is None:
        raise StaleLease(f"lease for task {lease.task_id} expired before completion")
    if lease.run_id is not None:
        await finish_run(conn, lease.run_id, run_status, run_fields or {})
    await _worker_available(conn, lease.worker_id)
    await notify_capacity(conn, "completed")


async def finish_run(conn: AsyncConnection, run_id: int, status: str, fields: dict[str, Any]) -> None:
    allowed = {"scan_coverage", "expected_job_count", "observed_job_count", "pages_processed", "http_requests",
               "bytes_downloaded", "new_jobs_count", "modified_jobs_count", "unchanged_jobs_count",
               "missing_jobs_count", "expired_jobs_count", "reopened_jobs_count", "duplicate_jobs_count",
               "validation_status", "validated_complete", "performance_metrics", "error_details"}
    unknown = set(fields) - allowed
    if unknown:
        raise ValueError(f"unknown run fields: {sorted(unknown)}")
    sets = ["execution_status = :status", "ended_at = clock_timestamp()",
            "execution_duration_ms = (extract(epoch from clock_timestamp() - started_at) * 1000)::int"]
    params: dict[str, Any] = {"status": status, "r": run_id}
    for key, value in fields.items():
        if key in ("performance_metrics", "error_details"):
            sets.append(f"{key} = CAST(:{key} AS jsonb)")
            params[key] = json.dumps(value, default=str) if value is not None else None
        else:
            sets.append(f"{key} = :{key}")
            params[key] = value
    await conn.execute(text(f"UPDATE runs SET {', '.join(sets)} WHERE id = :r"), params)


def backoff_seconds(retry_count: int, base_s: float, max_s: float, rng: random.Random | None = None) -> float:
    """Exponential backoff with jitter: min(base * 2^n, max) x uniform(0.5, 1.5) (Property 13)."""
    jitter = (rng or random).uniform(0.5, 1.5)
    return min(base_s * (2 ** retry_count), max_s) * jitter


async def _retry_settings(conn: AsyncConnection) -> tuple[int, float, float]:
    row = (await conn.execute(text("""
        SELECT max_retries, coalesce((runtime_settings ->> 'backoff_base_s')::float, 30) AS base,
               coalesce((runtime_settings ->> 'backoff_max_s')::float, 3600) AS cap
          FROM system_config WHERE id = 1"""))).mappings().one()
    return int(row["max_retries"]), float(row["base"]), float(row["cap"])


async def requeue(conn: AsyncConnection, task: dict[str, Any], *, count_retry: bool, error: str | None,
                  delay_s: float = 0.0) -> str:
    """Return a task that left ``running`` to the queue, merging it into the Source's waiting task when one
    exists. Returns the resulting status of ``task``: ``queued``, ``retry_waiting`` or ``cancelled`` (merged).
    """
    retry_count = int(task["retry_count"]) + (1 if count_retry else 0)
    if task["task_type"] != "llm_enrichment":
        waiting = (await conn.execute(text("""
            SELECT id, execution_payload, retry_count FROM agent_tasks
             WHERE source_id = :s AND task_status IN ('queued', 'retry_waiting') AND task_type <> 'llm_enrichment'
               AND id <> :t
               FOR UPDATE"""), {"s": task["source_id"], "t": task["id"]})).mappings().first()
        if waiting is not None:
            payload = merge_payload(waiting["execution_payload"],
                                    {**task["execution_payload"], "merged_from": [int(task["id"])]})
            await conn.execute(text("""
                UPDATE agent_tasks SET execution_payload = CAST(:p AS jsonb), task_type = :tt,
                       retry_count = GREATEST(retry_count, :rc), updated_at = clock_timestamp() WHERE id = :w"""),
                               {"p": json.dumps(payload), "tt": task_type_for(payload["operations"]),
                                "rc": retry_count, "w": waiting["id"]})
            await conn.execute(text("""
                UPDATE agent_tasks SET task_status = 'cancelled', error_message = :m, lease_token = NULL,
                       lease_expires_at = NULL, completed_at = clock_timestamp(), updated_at = clock_timestamp()
                 WHERE id = :t"""), {"m": f"merged_into:{waiting['id']}", "t": task["id"]})
            from app.queue.occurrences import record_outcomes

            await record_outcomes(conn, int(task["id"]), {o["key"]: "carried_over"
                                                          for o in task["execution_payload"].get("occurrences", [])},
                                  carried_to=int(waiting["id"]))
            return "cancelled"
    status = "retry_waiting" if count_retry else "queued"
    await conn.execute(text("""
        UPDATE agent_tasks SET task_status = :st, worker_id = NULL, lease_token = NULL, lease_expires_at = NULL,
               retry_count = :rc, available_at = clock_timestamp() + make_interval(secs => :d),
               error_message = :e, updated_at = clock_timestamp()
         WHERE id = :t"""), {"st": status, "rc": retry_count, "d": delay_s, "e": error, "t": task["id"]})
    return status


async def fail_permanently(conn: AsyncConnection, task: dict[str, Any], error: str) -> None:
    """The task used its retries: each Occurrence is recorded as failed and its reminder returns to its schedule
    (a paused reminder stays paused). The CEO report lists the failure (Requirement 28.6)."""
    from app.queue.occurrences import record_outcomes

    await conn.execute(text("""
        UPDATE agent_tasks SET task_status = 'failed_permanent', lease_token = NULL, lease_expires_at = NULL,
               completed_at = clock_timestamp(), error_message = :e, updated_at = clock_timestamp() WHERE id = :t"""),
                       {"e": error[:2000], "t": task["id"]})
    occurrences = task["execution_payload"].get("occurrences", [])
    reminder_ids = sorted({o["reminder_id"] for o in occurrences if o.get("reminder_id")})
    if reminder_ids:
        await conn.execute(text("UPDATE reminders SET status = 'scheduled', updated_at = now() "
                                "WHERE id = ANY(CAST(:ids AS uuid[])) AND status = 'dispatched'"), {"ids": reminder_ids})
    await record_outcomes(conn, int(task["id"]), {o["key"]: "failed" for o in occurrences})


async def _locked_task(conn: AsyncConnection, task_id: int) -> dict[str, Any]:
    return dict((await conn.execute(text(
        "SELECT id, source_id, task_type, retry_count, execution_payload, worker_id FROM agent_tasks WHERE id = :t"),
        {"t": task_id})).mappings().one())


async def fail_in(conn: AsyncConnection, lease: Lease, error: str, *, retryable: bool = True,
                  run_fields: dict[str, Any] | None = None, run_status: str = "failed",
                  throttled: bool = False) -> str:
    """Inside a fenced transaction: record the attempt's outcome, then retry with backoff or fail permanently.

    ``run_status`` is ``failed`` for a failed attempt and ``partial`` for an attempt that stored part of its
    results without advancing any checkpoint (Requirement 24.1).

    ``throttled`` marks an attempt stopped by HTTP 429 or 503 or a blocked domain. The domain block already
    defers every task of that domain until ``blocked_until`` (Requirements 8.3 and 17.6), so the attempt counts a
    retry but adds no retry delay and no Source failure: throttling is not a failure of the Source (8.5).
    """
    max_retries, base, cap = await _retry_settings(conn)
    if lease.run_id is not None:
        fields = dict(run_fields or {})
        details = {**(fields.get("error_details") or {}), "error": error[:2000], "retryable": retryable}
        await finish_run(conn, lease.run_id, run_status, {**fields, "error_details": details})
    await _worker_available(conn, lease.worker_id)
    await notify_capacity(conn, "failed")
    outcome = "failed_permanent"
    for task_id in lease.task_ids:
        task = await _locked_task(conn, task_id)
        if not throttled and task["task_type"] != "llm_enrichment" and task["source_id"] is not None:
            await record_source_failure(conn, task["source_id"], error, base, cap)
        if retryable and task["retry_count"] < max_retries:
            outcome = await requeue(conn, task, count_retry=True, error=error[:2000],
                                    delay_s=0.0 if throttled else backoff_seconds(task["retry_count"], base, cap))
        else:
            await fail_permanently(conn, task, error)
            outcome = "failed_permanent"
    return outcome


async def fail_task(engine: AsyncEngine, lease: Lease, error: str, *, retryable: bool = True,
                    run_fields: dict[str, Any] | None = None, run_status: str = "failed",
                    throttled: bool = False) -> str:
    """Record a failed attempt and retry with backoff, or fail permanently after ``max_retries``."""
    async with fenced(engine, lease) as conn:
        return await fail_in(conn, lease, error, retryable=retryable, run_fields=run_fields, run_status=run_status,
                             throttled=throttled)


async def release_task(engine: AsyncEngine, lease: Lease, reason: str = "graceful_release") -> str:
    """Return a task to the queue without counting a retry (graceful shutdown, Requirement 36.5)."""
    async with fenced(engine, lease) as conn:
        if lease.run_id is not None:
            await finish_run(conn, lease.run_id, "released", {"error_details": {"reason": reason}})
        await _worker_available(conn, lease.worker_id)
        await notify_capacity(conn, "released")
        outcome = "queued"
        for task_id in lease.task_ids:
            outcome = await requeue(conn, await _locked_task(conn, task_id), count_retry=False, error=None)
        return outcome
