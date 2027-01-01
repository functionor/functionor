"""Worker, capacity, task and run endpoints, and runtime control (Requirements 38.2 to 38.4, 5.6, 6.3).

All limits are enforced in the claim transaction; these endpoints only read state or change
``system_config`` (which every process reloads without a restart).
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from fastapi import APIRouter, Query, Request
from pydantic import BaseModel, ConfigDict
from sqlalchemy import text

from app.api.common import (
    ADMIN,
    EVERYONE,
    OPERATORS,
    Envelope,
    context,
    decode_cursor,
    encode_cursor,
    envelope,
    require,
)
from app.config.system_config import InvalidConfiguration, load_system_config, update_system_config
from app.queue.tasks import upsert_waiting_task
from app.services.sources import Conflict, NotFound, Unprocessable

router = APIRouter(tags=["workers"])

LIVE = ("starting", "available", "busy", "draining")


def _plain(row: dict[str, Any]) -> dict[str, Any]:
    return {k: (v.isoformat() if isinstance(v, datetime) else str(v) if isinstance(v, uuid.UUID) else v)
            for k, v in row.items()}


@router.get("/workers/active", response_model=Envelope[dict[str, Any]], dependencies=[require(*EVERYONE)])
async def active_workers(request: Request) -> Any:
    """Running leases (the authoritative view) and the live worker registry rows."""
    async with context(request).engine.connect() as conn:
        leases = (await conn.execute(text("""
            SELECT t.id AS task_id, t.task_type, t.source_id, t.worker_id, t.started_at, t.lease_expires_at,
                   t.last_heartbeat_at, s.domain, s.requires_browser
              FROM agent_tasks t LEFT JOIN career_sources s ON s.id = t.source_id
             WHERE t.task_status = 'running' ORDER BY t.started_at"""))).mappings().all()
        workers = (await conn.execute(text("""
            SELECT w.* FROM agent_workers w, system_config c
             WHERE c.id = 1 AND w.worker_status = ANY(:live)
               AND w.last_heartbeat_at > clock_timestamp() - 3 * c.heartbeat_interval
             ORDER BY w.instance_id, w.worker_id"""), {"live": list(LIVE)})).mappings().all()
    return envelope({"running_tasks": [_plain(dict(r)) for r in leases], "workers": [_plain(dict(r)) for r in workers]},
                    meta={"running": len(leases), "workers": len(workers)})


@router.get("/workers/capacity", response_model=Envelope[dict[str, Any]], dependencies=[require(*EVERYONE)])
async def capacity(request: Request) -> Any:
    """Existing, available and running counts per server and in total, the configured maximum and the
    capacity left, as separate values (Requirement 5.6)."""
    async with context(request).engine.connect() as conn:
        values = await load_system_config(conn)
        running = (await conn.execute(text("""
            SELECT count(*) FILTER (WHERE t.task_type <> 'llm_enrichment') AS monitoring,
                   count(*) FILTER (WHERE t.task_type <> 'llm_enrichment' AND s.requires_browser) AS browser,
                   count(DISTINCT t.worker_id) FILTER (WHERE t.task_type = 'llm_enrichment') AS enrichment_workers
              FROM agent_tasks t LEFT JOIN career_sources s ON s.id = t.source_id
             WHERE t.task_status = 'running'"""))).mappings().one()
        servers = (await conn.execute(text("""
            SELECT w.instance_id,
                   count(*) AS existing,
                   count(*) FILTER (WHERE w.worker_status = 'available') AS available,
                   count(*) FILTER (WHERE w.worker_status = 'busy') AS busy,
                   count(*) FILTER (WHERE w.worker_status = 'draining') AS draining,
                   max(w.last_heartbeat_at) AS last_heartbeat_at
              FROM agent_workers w, system_config c
             WHERE c.id = 1 AND w.worker_status = ANY(:live)
               AND w.last_heartbeat_at > clock_timestamp() - 3 * c.heartbeat_interval
             GROUP BY w.instance_id ORDER BY w.instance_id"""), {"live": list(LIVE)})).mappings().all()
    servers_out = [_plain(dict(r)) for r in servers]
    totals = {k: sum(int(r[k]) for r in servers) for k in ("existing", "available", "busy", "draining")}
    monitoring = int(running["monitoring"])
    return envelope({
        "monitoring": {"configured_maximum": values.max_agents, "running_tasks": monitoring,
                       "available_capacity": max(0, values.max_agents - monitoring),
                       "allocation_paused": values.runtime_settings.allocation_paused, "min_agents": values.min_agents},
        "browser": {"configured_maximum": values.max_browser_workers, "running_tasks": int(running["browser"]),
                    "available_capacity": max(0, values.max_browser_workers - int(running["browser"]))},
        "enrichment": {"configured_maximum": values.max_enrichment_workers,
                       "busy_workers": int(running["enrichment_workers"])},
        "http": {"max_global_http_requests": values.max_global_http_requests,
                 "max_http_requests_per_worker": values.max_http_requests_per_worker,
                 "live_processes": len(servers_out)},
        "servers": servers_out, "totals": totals})


@router.get("/tasks/{task_id}", response_model=Envelope[dict[str, Any]], dependencies=[require(*EVERYONE)])
async def get_task(task_id: int, request: Request) -> Any:
    async with context(request).engine.connect() as conn:
        task = (await conn.execute(text("SELECT * FROM agent_tasks WHERE id = :t"), {"t": task_id})).mappings().first()
        if task is None:
            raise NotFound("task not found", {"task_id": task_id})
        runs = (await conn.execute(text("SELECT * FROM runs WHERE task_id = :t ORDER BY id"), {"t": task_id})
                ).mappings().all()
    data = _plain(dict(task))
    data.pop("lease_token", None)  # the lease token is a capability of the worker, never exposed
    return envelope({**data, "runs": [_plain(dict(r)) for r in runs]})


@router.get("/runs", response_model=Envelope[list[dict[str, Any]]], dependencies=[require(*EVERYONE)])
async def list_runs(request: Request, source_id: uuid.UUID | None = None, status: str | None = None,
                    execution_type: str | None = None, limit: int = Query(50, ge=1, le=200),
                    cursor: str | None = None) -> Any:
    """Execution history, newest first, with cursor pagination."""
    after = decode_cursor(cursor)
    async with context(request).engine.connect() as conn:
        rows = (await conn.execute(text("""
            SELECT * FROM runs
             WHERE (CAST(:s AS uuid) IS NULL OR source_id = CAST(:s AS uuid))
               AND (CAST(:st AS text) IS NULL OR execution_status = CAST(:st AS text))
               AND (CAST(:et AS text) IS NULL OR execution_type = CAST(:et AS text))
               AND (CAST(:at AS timestamptz) IS NULL
                    OR (started_at, id) < (CAST(:at AS timestamptz), CAST(:aid AS bigint)))
             ORDER BY started_at DESC, id DESC LIMIT :n"""),
            {"s": source_id, "st": status, "et": execution_type, "n": limit + 1,
             "at": datetime.fromisoformat(after[0]) if after else None,
             "aid": int(after[1]) if after else None})).mappings().all()
    page = [_plain(dict(r)) for r in rows[:limit]]
    meta: dict[str, Any] = {"count": len(page)}
    if len(rows) > limit:
        last = rows[limit - 1]
        meta["next_cursor"] = encode_cursor(last["started_at"], last["id"])
    return envelope(page, meta=meta)


@router.get("/system-config", response_model=Envelope[dict[str, Any]], dependencies=[require(*EVERYONE)])
async def get_system_config(request: Request) -> Any:
    async with context(request).engine.connect() as conn:
        return envelope((await load_system_config(conn)).model_dump(mode="json"))


@router.patch("/system-config", response_model=Envelope[dict[str, Any]], dependencies=[require(*ADMIN)])
async def patch_system_config(request: Request, body: dict[str, Any]) -> Any:
    """Change settings, for example ``max_agents``. The merged row is validated before anything is written;
    every process applies the new values on its next claim (Requirements 6.3, 6.5, 7.5, 7.6)."""
    async with context(request).engine.begin() as conn:
        try:
            values = await update_system_config(conn, body)
        except InvalidConfiguration as exc:
            raise Unprocessable("invalid system configuration", {"errors": str(exc)[:2000]}) from exc
    return envelope(values.model_dump(mode="json"))


async def _set_paused(request: Request, paused: bool) -> Any:
    async with context(request).engine.begin() as conn:
        values = await update_system_config(conn, {"runtime_settings": {"allocation_paused": paused}})
    return envelope({"allocation_paused": values.runtime_settings.allocation_paused,
                     "configuration_version": values.configuration_version})


@router.post("/allocation:pause", response_model=Envelope[dict[str, Any]], dependencies=[require(*ADMIN)])
async def pause_allocation(request: Request) -> Any:
    """No new claims anywhere; running tasks finish normally (Requirement 38.4)."""
    return await _set_paused(request, True)


@router.post("/allocation:resume", response_model=Envelope[dict[str, Any]], dependencies=[require(*ADMIN)])
async def resume_allocation(request: Request) -> Any:
    return await _set_paused(request, False)


class RetryIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reason: str | None = None


@router.post("/tasks/{task_id}:retry", status_code=202, response_model=Envelope[dict[str, Any]],
             dependencies=[require(*OPERATORS)])
async def retry_task(task_id: int, request: Request, body: RetryIn | None = None) -> Any:
    """Retry a task that failed permanently. A monitoring task's operations go to the Source's waiting task
    (its Occurrences already have their ``failed`` outcome), and the Source's failure backoff is cleared. An
    enrichment task returns to the queue with a fresh retry count."""
    async with context(request).engine.begin() as conn:
        task = (await conn.execute(text("SELECT * FROM agent_tasks WHERE id = :t FOR UPDATE"), {"t": task_id})
                ).mappings().first()
        if task is None:
            raise NotFound("task not found", {"task_id": task_id})
        if task["task_status"] != "failed_permanent":
            raise Conflict("only a task that failed permanently can be retried", {"task_status": task["task_status"]})
        if task["task_type"] == "llm_enrichment":
            await conn.execute(text("""
                UPDATE agent_tasks SET task_status = 'queued', retry_count = 0, available_at = clock_timestamp(),
                       completed_at = NULL, error_message = NULL,
                       execution_payload = execution_payload || '{"retry_mode": "batch"}'::jsonb,
                       updated_at = clock_timestamp()
                 WHERE id = :t"""), {"t": task_id})
            await conn.execute(text("UPDATE raw_jobs SET processing_status = 'pending' WHERE id = :r "
                                    "AND processing_status = 'unresolved'"), {"r": task["raw_job_id"]})
            await conn.execute(text("SELECT pg_notify('jm_tasks', 'retry')"))
            return envelope({"task_id": task_id, "status": "queued"}, status=202)
        await conn.execute(text("""
            UPDATE career_sources
               SET scan_statistics = coalesce(scan_statistics, '{}'::jsonb) - 'backoff_until_epoch'
                                     || '{"consecutive_failures": 0}'::jsonb,
                   updated_at = clock_timestamp()
             WHERE id = :s"""), {"s": task["source_id"]})
        new_id = await upsert_waiting_task(
            conn, source_id=task["source_id"], operations=list(task["execution_payload"].get("operations", [])),
            origin="manual", priority=int(task["task_priority"]),
            extra={"retry_of": task_id, "reason": (body.reason if body else None)},
            idempotency_key=f"retry:{task_id}:{task['completed_at'].timestamp()}")
    return envelope({"task_id": new_id, "retry_of": task_id, "status": "queued"}, status=202)

