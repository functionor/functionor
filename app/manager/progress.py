"""Manager progress snapshots (design.md, CEO, manager and worker interaction; Requirements 4.8, 1.6, 30.9).

Workers report through the queue: every finished task changes its ``agent_tasks`` and ``runs`` rows. The
leader aggregates those rows into a ``management_reports`` row of type ``manager_progress`` at the
configured interval (``runtime_settings.progress_snapshot_interval_s``, default 60 s), and the same tick
applies the fully processed rule. The tick is deterministic SQL; it never calls an LLM.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from app.enrichment.progress import mark_fully_processed

log = logging.getLogger(__name__)


async def _one(conn: AsyncConnection, sql: str, **params: Any) -> dict[str, Any]:
    return dict((await conn.execute(text(sql), params)).mappings().one())


async def progress_figures(conn: AsyncConnection, start: datetime, end: datetime) -> dict[str, Any]:
    """Queue, run, worker-capacity and enrichment figures: state at ``end`` and activity in [start, end)."""
    window = {"start": start, "end": end}
    queue = await _one(conn, """
        SELECT count(*) FILTER (WHERE task_type <> 'llm_enrichment' AND task_status = 'queued') AS monitoring_queued,
               count(*) FILTER (WHERE task_type <> 'llm_enrichment' AND task_status = 'retry_waiting')
                   AS monitoring_retry_waiting,
               count(*) FILTER (WHERE task_type <> 'llm_enrichment' AND task_status = 'running') AS monitoring_running,
               count(*) FILTER (WHERE task_type = 'llm_enrichment' AND task_status = 'queued') AS enrichment_queued,
               count(*) FILTER (WHERE task_type = 'llm_enrichment' AND task_status = 'retry_waiting')
                   AS enrichment_retry_waiting,
               count(*) FILTER (WHERE task_type = 'llm_enrichment' AND task_status = 'running') AS enrichment_running,
               count(DISTINCT worker_id) FILTER (WHERE task_type = 'llm_enrichment' AND task_status = 'running')
                   AS enrichment_workers_busy,
               count(*) FILTER (WHERE task_status IN ('queued', 'retry_waiting')
                                AND available_at > clock_timestamp()) AS scheduled_later,
               min(created_at) FILTER (WHERE task_type = 'llm_enrichment'
                                       AND task_status IN ('queued', 'retry_waiting')) AS oldest_enrichment
          FROM agent_tasks
         WHERE task_status IN ('queued', 'retry_waiting', 'running')""")
    finished = await _one(conn, """
        SELECT count(*) FILTER (WHERE task_status = 'completed') AS completed,
               count(*) FILTER (WHERE task_status = 'failed_permanent') AS failed,
               count(*) FILTER (WHERE task_status = 'completed' AND task_type = 'llm_enrichment') AS enriched
          FROM agent_tasks
         WHERE task_status IN ('completed', 'failed_permanent') AND completed_at >= :start AND completed_at < :end""",
                           **window)
    runs = {r[0]: int(r[1]) for r in await conn.execute(text(
        "SELECT execution_status, count(*) FROM runs WHERE ended_at >= :start AND ended_at < :end GROUP BY 1"),
        window)}
    pending_runs = await _one(conn, "SELECT count(*) AS n FROM runs WHERE execution_status = "
                                    "'extracted_pending_enrichment'")
    workers = {r[0]: int(r[1]) for r in await conn.execute(text("""
        SELECT w.worker_status, count(*) FROM agent_workers w, system_config s
         WHERE s.id = 1 AND w.last_heartbeat_at > clock_timestamp() - 3 * s.heartbeat_interval
           AND w.worker_status IN ('starting', 'available', 'busy', 'draining')
         GROUP BY 1"""))}
    limits = await _one(conn, "SELECT max_agents, max_enrichment_workers FROM system_config WHERE id = 1")
    events = {r[0]: int(r[1]) for r in await conn.execute(text(
        "SELECT event_type, count(*) FROM job_events WHERE event_timestamp >= :start AND event_timestamp < :end "
        "GROUP BY 1"), window)}
    llm = await _one(conn, """
        SELECT count(*) AS calls, coalesce(sum(input_tokens + output_tokens), 0) AS tokens,
               coalesce(sum(estimated_cost), 0) AS cost
          FROM llm_calls WHERE requested_at >= :start AND requested_at < :end AND request_status <> 'released'""",
                     **window)
    running = int(queue["monitoring_running"])
    return {
        "queue": {k: int(v) for k, v in queue.items() if k not in ("oldest_enrichment",)},
        "finished_tasks": {k: int(v) for k, v in finished.items()},
        "runs_ended": runs,
        "runs_extracted_pending_enrichment": int(pending_runs["n"]),
        "workers": workers,
        "capacity": {"max_agents": int(limits["max_agents"]), "running_monitoring_tasks": running,
                     "free_monitoring_slots": max(0, int(limits["max_agents"]) - running),
                     "max_enrichment_workers": int(limits["max_enrichment_workers"]),
                     "busy_enrichment_workers": int(queue["enrichment_workers_busy"])},
        "enrichment_backlog": {"open": int(queue["enrichment_queued"]) + int(queue["enrichment_retry_waiting"])
                               + int(queue["enrichment_running"]),
                               "oldest_waiting_since": queue["oldest_enrichment"].isoformat()
                               if queue["oldest_enrichment"] else None},
        "events": events,
        "llm": {"calls": int(llm["calls"]), "tokens": int(llm["tokens"]), "cost": str(Decimal(llm["cost"]))},
    }


async def progress_tick(engine: AsyncEngine, *, force: bool = False) -> int | None:
    """Write a progress snapshot when the configured interval has passed. Returns the report id, or None."""
    async with engine.begin() as conn:
        now = (await conn.execute(text("SELECT clock_timestamp()"))).scalar_one()
        interval = float((await conn.execute(text(
            "SELECT coalesce((runtime_settings ->> 'progress_snapshot_interval_s')::float, 60) FROM system_config "
            "WHERE id = 1"))).scalar_one())
        previous = (await conn.execute(text(
            "SELECT max(reporting_period_end) FROM management_reports WHERE report_type = 'manager_progress'")
        )).scalar_one()
        if not force and previous is not None and now - previous < timedelta(seconds=interval):
            return None
        processed = await mark_fully_processed(conn)
        start = previous or now - timedelta(seconds=interval)
        figures = await progress_figures(conn, start, now)
        figures["runs_fully_processed_now"] = processed
        queue, finished, events = figures["queue"], figures["finished_tasks"], figures["events"]
        workers = figures["workers"]
        report_id = (await conn.execute(text("""
            INSERT INTO management_reports (report_type, reporting_period_start, reporting_period_end,
                                            scheduled_tasks, completed_tasks, failed_tasks, pending_tasks,
                                            active_workers, new_jobs, modified_jobs, expired_jobs, reopened_jobs,
                                            llm_calls_count, total_tokens, total_estimated_cost, resource_metrics,
                                            report_summary, generated_at)
            VALUES ('manager_progress', :start, :end, :scheduled, :completed, :failed, :pending, :workers, :new,
                    :modified, :expired, :reopened, :calls, :tokens, :cost, CAST(:metrics AS jsonb), :summary,
                    clock_timestamp())
         RETURNING id"""), {
            "start": start, "end": now, "scheduled": queue["scheduled_later"], "completed": finished["completed"],
            "failed": finished["failed"],
            "pending": queue["monitoring_queued"] + queue["monitoring_retry_waiting"] + queue["enrichment_queued"]
            + queue["enrichment_retry_waiting"],
            "workers": sum(workers.values()), "new": events.get("new", 0), "modified": events.get("modified", 0),
            "expired": events.get("expired", 0), "reopened": events.get("reopened", 0),
            "calls": figures["llm"]["calls"], "tokens": figures["llm"]["tokens"], "cost": figures["llm"]["cost"],
            "metrics": json.dumps(figures, default=str),
            "summary": (f"{queue['monitoring_running']} monitoring tasks running, "
                        f"{figures['enrichment_backlog']['open']} enrichment tasks open, "
                        f"{len(processed)} runs fully processed in this tick")})).scalar_one()
    log.info("manager progress snapshot", extra={"report_id": report_id, "fully_processed": processed})
    return int(report_id)
