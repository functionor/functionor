"""Monitoring claim transaction (design.md section 4, Requirements 7.1, 9.1 to 9.3, 35.1).

One short transaction under a transaction-level advisory lock per capacity pool. It never
performs network I/O. Every running monitoring task counts against ``max_agents``, including a
lease that expired but was not recovered yet (design decision D-12).
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

MONITORING_LOCK = "jm:cap:monitoring"


@dataclass(frozen=True)
class Claim:
    task_id: int
    source_id: uuid.UUID | None
    raw_job_id: int | None
    task_type: str
    execution_payload: dict[str, Any]
    retry_count: int
    worker_id: str
    lease_token: uuid.UUID
    lease_expires_at: datetime
    run_id: int | None
    requires_browser: bool
    configuration_version: int
    batch: tuple[int, ...] = ()  # enrichment: every task of the batch, sharing this lease token
    raw_job_ids: tuple[int, ...] = ()

    @property
    def task_ids(self) -> tuple[int, ...]:
        return self.batch or (self.task_id,)


@dataclass(frozen=True)
class CapacityView:
    max_agents: int
    running: int
    running_browser: int
    max_browser_workers: int
    paused: bool

    @property
    def free(self) -> int:
        return 0 if self.paused else max(0, self.max_agents - self.running)


_LIMITS = text("""
    SELECT max_agents, max_browser_workers, lease_duration,
           coalesce((runtime_settings ->> 'allocation_paused')::boolean, false) AS paused
      FROM system_config WHERE id = 1""")

_RUNNING = text("""
    SELECT count(*) AS running, count(*) FILTER (WHERE s.requires_browser) AS running_browser
      FROM agent_tasks t JOIN career_sources s ON s.id = t.source_id
     WHERE t.task_status = 'running' AND t.task_type <> 'llm_enrichment'""")

# Candidates of one kind (browser or not), so that browser tasks at the head of the queue can never
# crowd HTTP tasks out of the LIMIT while browser slots are full (Requirement 8.2, Property 3).
_CANDIDATES = text("""
    SELECT t.id, s.requires_browser, t.task_priority, t.available_at
      FROM agent_tasks t
      JOIN career_sources s ON s.id = t.source_id AND s.is_active
      JOIN companies c ON c.id = s.company_id AND c.is_active
      LEFT JOIN host_limits h ON h.domain = s.domain
     WHERE t.task_status IN ('queued', 'retry_waiting')
       AND t.task_type <> 'llm_enrichment'
       AND t.task_type = ANY(:types)
       AND t.available_at <= clock_timestamp()
       AND (h.blocked_until IS NULL OR h.blocked_until <= clock_timestamp())
       AND (jsonb_typeof(s.scan_statistics -> 'backoff_until_epoch') IS DISTINCT FROM 'number'
            OR (s.scan_statistics ->> 'backoff_until_epoch')::float8 <= extract(epoch FROM clock_timestamp()))
       AND s.requires_browser = :browser
       AND NOT EXISTS (SELECT 1 FROM agent_tasks r
                        WHERE r.source_id = t.source_id AND r.task_status = 'running'
                          AND r.task_type <> 'llm_enrichment')
     ORDER BY t.task_priority DESC, t.available_at, t.id
     LIMIT :capacity
       FOR UPDATE OF t SKIP LOCKED""")

_TAKE = text("""
    UPDATE agent_tasks t
       SET task_status = 'running', worker_id = x.worker_id, lease_token = gen_random_uuid(),
           started_at = clock_timestamp(), lease_expires_at = clock_timestamp() + :lease,
           last_heartbeat_at = clock_timestamp(), updated_at = clock_timestamp()
      FROM unnest(CAST(:ids AS bigint[]), CAST(:workers AS text[])) AS x(id, worker_id)
     WHERE t.id = x.id
 RETURNING t.id, t.source_id, t.raw_job_id, t.task_type, t.execution_payload, t.retry_count, t.worker_id,
           t.lease_token, t.lease_expires_at""")

_RUNS = text("""
    INSERT INTO runs (task_id, source_id, worker_id, configuration_version, execution_type, started_at)
    SELECT t.id, t.source_id, t.worker_id, s.configuration_version, t.task_type, t.started_at
      FROM agent_tasks t JOIN career_sources s ON s.id = t.source_id
     WHERE t.id = ANY(CAST(:ids AS bigint[]))
 RETURNING id, task_id, configuration_version""")

_REGISTRY_BUSY = text("""
    INSERT INTO agent_workers (worker_id, instance_id, worker_status, current_task_id, last_heartbeat_at)
    SELECT x.worker_id, :instance, 'busy', x.task_id, clock_timestamp()
      FROM unnest(CAST(:workers AS text[]), CAST(:ids AS bigint[])) AS x(worker_id, task_id)
    ON CONFLICT (worker_id) DO UPDATE
       SET worker_status = 'busy', current_task_id = EXCLUDED.current_task_id,
           last_heartbeat_at = EXCLUDED.last_heartbeat_at""")


async def capacity_view(engine: AsyncEngine) -> CapacityView:
    async with engine.connect() as conn:
        limits = (await conn.execute(_LIMITS)).mappings().one()
        counts = (await conn.execute(_RUNNING)).mappings().one()
    return CapacityView(limits["max_agents"], counts["running"], counts["running_browser"],
                        limits["max_browser_workers"], limits["paused"])


async def claim_monitoring_tasks(engine: AsyncEngine, worker_ids: Sequence[str], *, instance_id: str,
                                 supported_types: Sequence[str], browser_capacity: int = 0,
                                 info: dict[str, Any] | None = None) -> list[Claim]:
    """Claim up to ``len(worker_ids)`` tasks; claim ``i`` is assigned to ``worker_ids[i]``.

    ``browser_capacity`` is the number of browser sessions this process can start; the global
    ``max_browser_workers`` limit is applied here as well. ``info`` receives the global capacity left after
    this claim (``free``), which feeds the process's capacity estimate (design.md section 4).
    """
    info = info if info is not None else {}
    if not worker_ids or not supported_types:
        return []
    async with engine.begin() as conn:
        await conn.execute(text("SELECT pg_advisory_xact_lock(hashtext(:k))"), {"k": MONITORING_LOCK})
        limits = (await conn.execute(_LIMITS)).mappings().one()
        info["paused"] = bool(limits["paused"])
        if limits["paused"]:
            info["free"] = None
            return []
        counts = (await conn.execute(_RUNNING)).mappings().one()
        capacity = min(len(worker_ids), limits["max_agents"] - counts["running"])
        info["free"] = max(0, limits["max_agents"] - counts["running"])
        if capacity <= 0:
            return []
        browser_cap = max(0, min(browser_capacity, limits["max_browser_workers"] - counts["running_browser"]))
        rows = list((await conn.execute(_CANDIDATES, {"types": list(supported_types), "browser": False,
                                                      "capacity": capacity})).all())
        if browser_cap > 0:
            rows += (await conn.execute(_CANDIDATES, {"types": list(supported_types), "browser": True,
                                                      "capacity": min(capacity, browser_cap)})).all()
        rows.sort(key=lambda r: (-r.task_priority, r.available_at, r.id))  # one queue order for both kinds
        chosen, browsers = [], 0
        for row in rows:
            if len(chosen) >= capacity:
                break
            if row.requires_browser:
                if browsers >= browser_cap:
                    continue
                browsers += 1
            chosen.append(int(row.id))
        if not chosen:
            return []
        info["free"] = max(0, info["free"] - len(chosen))
        workers = list(worker_ids[: len(chosen)])
        taken = (await conn.execute(_TAKE, {"ids": chosen, "workers": workers,
                                            "lease": limits["lease_duration"]})).mappings().all()
        runs = {r["task_id"]: r for r in (await conn.execute(_RUNS, {"ids": chosen})).mappings()}
        await conn.execute(_REGISTRY_BUSY, {"workers": workers, "ids": chosen, "instance": instance_id})
        await conn.execute(text("UPDATE career_sources SET last_attempt_at = clock_timestamp() "
                                "WHERE id IN (SELECT source_id FROM agent_tasks WHERE id = ANY(CAST(:ids AS bigint[])))"),
                           {"ids": chosen})
        browser_ids = {int(r.id) for r in rows if r.requires_browser}
    by_id = {r["id"]: r for r in taken}
    return [
        Claim(task_id=t, source_id=by_id[t]["source_id"], raw_job_id=by_id[t]["raw_job_id"],
              task_type=by_id[t]["task_type"], execution_payload=by_id[t]["execution_payload"],
              retry_count=by_id[t]["retry_count"], worker_id=by_id[t]["worker_id"],
              lease_token=by_id[t]["lease_token"], lease_expires_at=by_id[t]["lease_expires_at"],
              run_id=runs[t]["id"], requires_browser=t in browser_ids,
              configuration_version=runs[t]["configuration_version"])
        for t in chosen
    ]
