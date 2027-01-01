"""Recovery sweep for expired leases (design.md section 7, Requirements 4.6 and 35.6)."""

from __future__ import annotations

import logging

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from app.queue.lease import _retry_settings, backoff_seconds, fail_permanently, requeue

log = logging.getLogger(__name__)


async def recover_expired_leases(engine: AsyncEngine, *, limit: int = 100) -> int:
    """Mark the current run of each expired task ``lost`` and return the task to the queue.

    Tasks being committed hold their row lock, so ``SKIP LOCKED`` leaves them alone.
    """
    async with engine.begin() as conn:
        tasks = (await conn.execute(text("""
            SELECT id, source_id, task_type, retry_count, execution_payload, worker_id
              FROM agent_tasks
             WHERE task_status = 'running' AND lease_expires_at < clock_timestamp()
             ORDER BY lease_expires_at
             LIMIT :limit
               FOR UPDATE SKIP LOCKED"""), {"limit": limit})).mappings().all()
        if not tasks:
            return 0
        max_retries, base, cap = await _retry_settings(conn)
        for task in tasks:
            await conn.execute(text("""
                UPDATE runs SET execution_status = 'lost', ended_at = clock_timestamp(),
                       execution_duration_ms = (extract(epoch from clock_timestamp() - started_at) * 1000)::int,
                       error_details = CAST(:e AS jsonb)
                 WHERE task_id = :t AND execution_status = 'running'"""),
                               {"t": task["id"], "e": '{"reason": "lease_expired"}'})
            await conn.execute(text("UPDATE agent_workers SET current_task_id = NULL WHERE current_task_id = :t"),
                               {"t": task["id"]})
            if task["retry_count"] < max_retries:
                await requeue(conn, dict(task), count_retry=True, error="lease_expired",
                              delay_s=backoff_seconds(task["retry_count"], base, cap))
            else:
                await fail_permanently(conn, dict(task), "lease_expired after the maximum number of retries")
        await conn.execute(text("SELECT pg_notify('jm_capacity', 'recovered')"))
    log.warning("expired leases recovered", extra={"tasks": [int(t["id"]) for t in tasks]})
    return len(tasks)
