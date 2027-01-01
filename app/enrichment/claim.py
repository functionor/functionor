"""Enrichment claim transaction (design.md section 4, Requirements 30.11, 36.3 and 42.1).

Same pattern as the monitoring claim, under its own advisory lock ``jm:cap:enrichment`` and limited by
``max_enrichment_workers``: each worker claims one batch of up to ``llm_batch_size`` enrichment tasks,
all sharing one lease token. Enrichment tasks are independent of each other and of the Source's
monitoring task. A task marked ``retry_mode = single`` (an invalid or missing record) is always
claimed alone.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from app.queue.claim import Claim

ENRICHMENT_LOCK = "jm:cap:enrichment"

_LIMITS = text("""
    SELECT max_enrichment_workers, llm_batch_size, lease_duration,
           coalesce((runtime_settings ->> 'allocation_paused')::boolean, false) AS paused
      FROM system_config WHERE id = 1""")

# Every enrichment worker holding a running batch counts, including an expired lease not yet recovered (D-12).
_BUSY = text("""
    SELECT count(DISTINCT worker_id) FROM agent_tasks
     WHERE task_type = 'llm_enrichment' AND task_status = 'running'""")

_CANDIDATES = text("""
    SELECT t.id, t.raw_job_id, coalesce(t.execution_payload ->> 'retry_mode', 'batch') AS mode
      FROM agent_tasks t
     WHERE t.task_type = 'llm_enrichment' AND t.task_status IN ('queued', 'retry_waiting')
       AND t.available_at <= clock_timestamp()
     ORDER BY t.task_priority DESC, t.created_at, t.id
     LIMIT :n
       FOR UPDATE OF t SKIP LOCKED""")

_TAKE = text("""
    UPDATE agent_tasks
       SET task_status = 'running', worker_id = :w, lease_token = :k, started_at = clock_timestamp(),
           lease_expires_at = clock_timestamp() + :lease, last_heartbeat_at = clock_timestamp(),
           updated_at = clock_timestamp()
     WHERE id = ANY(CAST(:ids AS bigint[]))
 RETURNING id, raw_job_id, source_id, execution_payload, retry_count, lease_expires_at""")

_REGISTRY_BUSY = text("""
    INSERT INTO agent_workers (worker_id, instance_id, worker_status, current_task_id, last_heartbeat_at)
    VALUES (:w, :instance, 'busy', :t, clock_timestamp())
    ON CONFLICT (worker_id) DO UPDATE
       SET worker_status = 'busy', current_task_id = EXCLUDED.current_task_id,
           last_heartbeat_at = EXCLUDED.last_heartbeat_at""")


async def claim_enrichment_batches(engine: AsyncEngine, worker_ids: Sequence[str], *, instance_id: str,
                                   batch_size: int | None = None) -> list[Claim]:
    """Claim at most one batch per offered worker; claim ``i`` goes to ``worker_ids[i]``."""
    if not worker_ids:
        return []
    claims: list[Claim] = []
    async with engine.begin() as conn:
        await conn.execute(text("SELECT pg_advisory_xact_lock(hashtext(:k))"), {"k": ENRICHMENT_LOCK})
        limits = (await conn.execute(_LIMITS)).mappings().one()
        if limits["paused"]:
            return []
        busy = int((await conn.execute(_BUSY)).scalar_one())
        capacity = min(len(worker_ids), int(limits["max_enrichment_workers"]) - busy)
        size = max(1, min(batch_size or limits["llm_batch_size"], limits["llm_batch_size"]))
        for index in range(max(0, capacity)):
            rows = (await conn.execute(_CANDIDATES, {"n": size})).all()
            if not rows:
                break
            if rows[0].mode == "single":
                chosen = [int(rows[0].id)]
            else:
                chosen = [int(r.id) for r in rows if r.mode != "single"][:size]
            worker_id = worker_ids[index]
            token = uuid.uuid4()
            taken = sorted((await conn.execute(_TAKE, {"ids": chosen, "w": worker_id, "k": token,
                                                       "lease": limits["lease_duration"]})).mappings().all(),
                           key=lambda r: r["id"])
            await conn.execute(_REGISTRY_BUSY, {"w": worker_id, "instance": instance_id, "t": taken[0]["id"]})
            first = taken[0]
            claims.append(Claim(task_id=int(first["id"]), source_id=first["source_id"], raw_job_id=first["raw_job_id"],
                                task_type="llm_enrichment", execution_payload=dict(first["execution_payload"]),
                                retry_count=int(first["retry_count"]), worker_id=worker_id, lease_token=token,
                                lease_expires_at=first["lease_expires_at"], run_id=None, requires_browser=False,
                                configuration_version=0, batch=tuple(int(r["id"]) for r in taken),
                                raw_job_ids=tuple(int(r["raw_job_id"]) for r in taken)))
    return claims
