"""CEO_Agent current-status report (design.md section 14; Requirements 1.2, 1.6, 2.1, 2.2, 2.5, 2.6, 2.8).

Deterministic aggregation with plain SELECT statements (no row locks, so claims and commits are never
delayed) and one INSERT into ``management_reports``. The transaction runs as the ``jm_reporting``
role, which can read every table but write only ``management_reports``: the CEO cannot create, assign or
cancel tasks. No LLM is called.
"""

from __future__ import annotations

import json
import re
from datetime import datetime, time
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

STATEMENT_TIMEOUT = "60s"
_ROLE = re.compile(r"[a-z_][a-z0-9_]{0,62}")
REPEATED_FAILURES = 3


async def _one(conn: AsyncConnection, sql: str, **params: Any) -> dict[str, Any]:
    return dict((await conn.execute(text(sql), params)).mappings().one())


async def _groups(conn: AsyncConnection, sql: str, **params: Any) -> dict[str, int]:
    return {str(r[0]): int(r[1]) for r in await conn.execute(text(sql), params)}


def day_start(now: datetime, timezone: str) -> datetime:
    zone = ZoneInfo(timezone)
    return datetime.combine(now.astimezone(zone).date(), time(0), tzinfo=zone)


async def build_current_report(conn: AsyncConnection, *, timezone: str = "UTC") -> dict[str, Any]:
    """Current state, plus today's activity (since midnight in ``timezone``)."""
    now = (await conn.execute(text("SELECT clock_timestamp()"))).scalar_one()
    start = day_start(now, timezone)
    window = {"start": start, "end": now}
    companies = await _one(conn, "SELECT count(*) AS total, count(*) FILTER (WHERE is_active) AS active "
                                 "FROM companies")
    threshold = int((await conn.execute(text(
        "SELECT coalesce((runtime_settings ->> 'source_failure_alert_threshold')::int, :d) FROM system_config "
        "WHERE id = 1"), {"d": REPEATED_FAILURES})).scalar_one())
    sources = await _one(conn, """
        SELECT count(*) AS total, count(*) FILTER (WHERE is_active) AS active,
               count(*) FILTER (WHERE configuration_status IN ('failed', 'degraded', 'repairing')) AS needing_attention,
               count(*) FILTER (WHERE coalesce((scan_statistics ->> 'consecutive_failures')::int, 0) >= :n)
                   AS repeatedly_failing
          FROM career_sources""", n=threshold)
    failing = [{"source_id": str(r[0]), "failures": int(r[1])} for r in await conn.execute(text(
        "SELECT id, (scan_statistics ->> 'consecutive_failures')::int FROM career_sources "
        "WHERE coalesce((scan_statistics ->> 'consecutive_failures')::int, 0) >= :n ORDER BY 2 DESC LIMIT 20"),
        {"n": threshold})]
    configuration = await _groups(conn, "SELECT configuration_status, count(*) FROM career_sources GROUP BY 1")
    # Rolling verification that cannot keep up (Requirement 26.6) and reconciliations withheld as suspect (25.6).
    gaps = [{"source_id": str(r[0]), **dict(r[1])} for r in await conn.execute(text(
        "SELECT id, scan_statistics -> 'verification' FROM career_sources WHERE is_active "
        "AND jsonb_typeof(scan_statistics -> 'verification') = 'object' "
        "AND (scan_statistics -> 'verification' ->> 'gap')::boolean ORDER BY id LIMIT 50"))]
    suspects = [{"source_id": str(r[0]), **dict(r[1])} for r in await conn.execute(text(
        "SELECT id, scan_statistics -> 'suspect' FROM career_sources WHERE is_active "
        "AND jsonb_typeof(scan_statistics -> 'suspect') = 'object' ORDER BY id LIMIT 50"))]
    reminders = await _one(conn, "SELECT count(*) FILTER (WHERE is_active AND status <> 'paused') AS scheduled "
                                 "FROM reminders")
    open_tasks = await _one(conn, """
        SELECT count(*) FILTER (WHERE task_type <> 'llm_enrichment' AND task_status IN ('queued', 'retry_waiting'))
                   AS monitoring_pending,
               count(*) FILTER (WHERE task_type <> 'llm_enrichment' AND task_status = 'running') AS monitoring_running,
               count(*) FILTER (WHERE task_type = 'llm_enrichment' AND task_status IN ('queued', 'retry_waiting'))
                   AS enrichment_pending,
               count(*) FILTER (WHERE task_type = 'llm_enrichment' AND task_status = 'running') AS enrichment_running
          FROM agent_tasks WHERE task_status IN ('queued', 'retry_waiting', 'running')""")
    finished = await _one(conn, """
        SELECT count(*) FILTER (WHERE task_status = 'completed') AS completed,
               count(*) FILTER (WHERE task_status = 'failed_permanent') AS failed
          FROM agent_tasks
         WHERE task_status IN ('completed', 'failed_permanent') AND completed_at >= :start AND completed_at < :end""",
                         **window)
    workers = await _one(conn, """
        SELECT count(*) AS active FROM agent_workers w, system_config s
         WHERE s.id = 1 AND w.worker_status IN ('starting', 'available', 'busy', 'draining')
           AND w.last_heartbeat_at > clock_timestamp() - 3 * s.heartbeat_interval""")
    events = await _groups(conn, "SELECT event_type, count(*) FROM job_events WHERE event_timestamp >= :start "
                                 "AND event_timestamp < :end GROUP BY 1", **window)
    jobs = await _groups(conn, "SELECT status, count(*) FROM jobs WHERE merged_into_job_id IS NULL GROUP BY 1")
    runs = await _groups(conn, "SELECT execution_status, count(*) FROM runs WHERE started_at >= :start "
                               "AND started_at < :end GROUP BY 1", **window)
    enrichment = await _one(conn, """
        SELECT count(*) FILTER (WHERE processing_status IN ('pending', 'processing')) AS waiting,
               count(*) FILTER (WHERE processing_status = 'unresolved') AS unresolved
          FROM raw_jobs""")
    limits = await _one(conn, "SELECT daily_llm_request_budget, daily_llm_token_budget, daily_llm_cost_budget, "
                              "max_agents, max_enrichment_workers, llm_settings ->> 'provider' AS provider, "
                              "llm_settings ->> 'model' AS model FROM system_config WHERE id = 1")
    llm = await _one(conn, """
        SELECT count(*) FILTER (WHERE request_status <> 'released') AS calls,
               coalesce(sum(input_tokens) FILTER (WHERE request_status <> 'released'), 0) AS input_tokens,
               coalesce(sum(output_tokens) FILTER (WHERE request_status <> 'released'), 0) AS output_tokens,
               coalesce(sum(estimated_cost) FILTER (WHERE request_status <> 'released'), 0) AS cost,
               count(*) FILTER (WHERE request_status = 'uncertain') AS uncertain
          FROM llm_calls WHERE requested_at >= :start AND requested_at < :end""", **window)
    # Enrichment held back by a budget limit: the reason is the limit named in the task's error (Requirement 32.7).
    held = [{"limit": str(r[0]).split(": ", 1)[-1], "tasks": int(r[1]), "until": r[2]} for r in await conn.execute(text("""
        SELECT error_message, count(*), min(available_at) FROM agent_tasks
         WHERE task_type = 'llm_enrichment' AND task_status = 'queued' AND error_message LIKE 'LLM budget unavailable%'
         GROUP BY 1 ORDER BY 1"""))]
    progress = (await conn.execute(text(
        "SELECT id, generated_at, resource_metrics FROM management_reports WHERE report_type = 'manager_progress' "
        "ORDER BY generated_at DESC, id DESC LIMIT 1"))).mappings().first()
    backlog = int(open_tasks["enrichment_pending"]) + int(open_tasks["enrichment_running"])
    extraction_complete = sum(runs.get(s, 0) for s in ("extracted_pending_enrichment", "fully_processed"))
    issues = critical_issues(llm=llm, limits=limits, backlog=backlog, finished=finished, jobs=jobs, sources=sources,
                             since=start, failing=failing, threshold=threshold, gaps=gaps, suspects=suspects,
                             held=held)
    report = {
        "report_type": "current", "reporting_period_start": start, "reporting_period_end": now,
        "total_companies": int(companies["total"]), "total_sources": int(sources["total"]),
        "scheduled_tasks": int(reminders["scheduled"]), "completed_tasks": int(finished["completed"]),
        "failed_tasks": int(finished["failed"]),
        "pending_tasks": int(open_tasks["monitoring_pending"]) + int(open_tasks["enrichment_pending"]),
        "active_workers": int(workers["active"]), "new_jobs": events.get("new", 0),
        "modified_jobs": events.get("modified", 0), "expired_jobs": events.get("expired", 0),
        "reopened_jobs": events.get("reopened", 0), "llm_calls_count": int(llm["calls"]),
        "total_tokens": int(llm["input_tokens"]) + int(llm["output_tokens"]),
        "total_estimated_cost": Decimal(llm["cost"]),
        "resource_metrics": {
            "companies": {k: int(v) for k, v in companies.items()},
            "sources": {**{k: int(v) for k, v in sources.items()}, "by_configuration_status": configuration},
            "tasks": {k: int(v) for k, v in open_tasks.items()},
            "runs_today": runs,
            "extraction": {"runs_extraction_complete": extraction_complete,
                           "runs_fully_processed": runs.get("fully_processed", 0),
                           "runs_pending_enrichment": runs.get("extracted_pending_enrichment", 0),
                           "runs_partial": runs.get("partial", 0), "runs_failed": runs.get("failed", 0)},
            "enrichment_backlog": {"open_tasks": backlog, "snapshots_waiting": int(enrichment["waiting"]),
                                   "snapshots_unresolved": int(enrichment["unresolved"])},
            "jobs_by_status": jobs, "events_today": events,
            "llm": {"provider": limits["provider"], "model": limits["model"], "calls": int(llm["calls"]),
                    "input_tokens": int(llm["input_tokens"]), "output_tokens": int(llm["output_tokens"]),
                    "estimated_cost": str(Decimal(llm["cost"])), "uncertain_calls": int(llm["uncertain"]),
                    "daily_request_budget": int(limits["daily_llm_request_budget"])},
            "capacity": {"max_agents": int(limits["max_agents"]),
                         "running_monitoring_tasks": int(open_tasks["monitoring_running"]),
                         "max_enrichment_workers": int(limits["max_enrichment_workers"])},
            "latest_manager_progress": {"id": progress["id"], "generated_at": progress["generated_at"].isoformat(),
                                        "capacity": (progress["resource_metrics"] or {}).get("capacity")}
            if progress else None,
        },
        "critical_issues": issues,
    }
    report["report_summary"] = summary(report)
    return report


def critical_issues(*, llm: dict[str, Any], limits: dict[str, Any], backlog: int, finished: dict[str, Any],
                    jobs: dict[str, int], sources: dict[str, Any], since: datetime,
                    failing: list[dict[str, Any]] | None = None, threshold: int = REPEATED_FAILURES,
                    gaps: list[dict[str, Any]] | None = None,
                    suspects: list[dict[str, Any]] | None = None,
                    held: list[dict[str, Any]] | None = None) -> list[dict[str, Any]]:
    issues: list[dict[str, Any]] = []
    for limit in held or []:  # the budget limitation by name, with the waiting backlog (Requirements 2.6, 32.7)
        until = limit["until"].isoformat() if hasattr(limit["until"], "isoformat") else limit["until"]
        issues.append({"code": "llm_budget_exhausted", "severity": "critical", "source_id": None,
                       "limit": limit["limit"], "backlog": backlog,
                       "message": f"LLM budget limit {limit['limit']} reached; {limit['tasks']} enrichment tasks "
                                  f"wait until {until}, {backlog} enrichment tasks open; extraction continues",
                       "since": since.isoformat()})
    if not held and int(llm["calls"]) >= int(limits["daily_llm_request_budget"]) and backlog:
        issues.append({"code": "llm_budget_exhausted", "severity": "critical", "source_id": None,
                       "message": f"daily LLM request budget used up; {backlog} enrichment tasks waiting",
                       "since": since.isoformat()})
    if int(finished["failed"]):
        issues.append({"code": "tasks_failed_permanently", "severity": "warning", "source_id": None,
                       "message": f"{finished['failed']} tasks failed permanently today", "since": since.isoformat()})
    if int(llm["uncertain"]):
        issues.append({"code": "llm_calls_uncertain", "severity": "warning", "source_id": None,
                       "message": f"{llm['uncertain']} LLM calls ended without a response", "since": since.isoformat()})
    if jobs.get("review"):
        issues.append({"code": "review_backlog", "severity": "warning", "source_id": None,
                       "message": f"{jobs['review']} jobs wait for identity review", "since": since.isoformat()})
    if int(sources["needing_attention"]):
        issues.append({"code": "sources_need_attention", "severity": "warning", "source_id": None,
                       "message": f"{sources['needing_attention']} Sources have a failed or degraded configuration",
                       "since": since.isoformat()})
    for source in failing or []:  # one issue per Source that keeps failing (Requirement 36.6)
        issues.append({"code": "repeated_source_failures", "severity": "warning", "source_id": source["source_id"],
                       "message": f"Source failed {source['failures']} times in a row (threshold {threshold})",
                       "since": since.isoformat()})
    for gap in gaps or []:  # Requirement 26.6
        achievable = gap.get("achievable_interval")
        shown = "unbounded (no description verified)" if achievable is None else f"{float(achievable) / 3600:.1f} h"
        issues.append({"code": "verification_gap", "severity": "warning", "source_id": gap["source_id"],
                       "message": f"description verification needs {shown} to cover {gap.get('active')} active jobs; "
                                  f"target {float(gap.get('target_interval') or 0) / 3600:.1f} h",
                       "since": gap.get("at") or since.isoformat(), "backlog": gap.get("backlog")})
    for suspect in suspects or []:  # Requirement 25.6: absences withheld until the drop is verified
        verified = bool(suspect.get("verified"))
        issues.append({"code": "suspect_reconciliation", "severity": "critical" if verified else "warning",
                       "source_id": suspect["source_id"],
                       "message": f"reconciliation observed {suspect.get('observed')} jobs against "
                                  f"{suspect.get('previous')} before; no absence applied"
                                  + ("; the detail-page check did not confirm the drop" if verified
                                     else "; expiration verification queued"),
                       "since": suspect.get("at") or since.isoformat()})
    return issues


def summary(report: dict[str, Any]) -> str:
    metrics = report["resource_metrics"]
    extraction, backlog = metrics["extraction"], metrics["enrichment_backlog"]
    return (f"{report['total_companies']} companies and {report['total_sources']} Sources. Today: "
            f"{report['new_jobs']} new, {report['modified_jobs']} modified, {report['expired_jobs']} expired and "
            f"{report['reopened_jobs']} reopened jobs; {extraction['runs_extraction_complete']} runs finished "
            f"extraction and {extraction['runs_fully_processed']} are fully processed; "
            f"{backlog['open_tasks']} enrichment tasks open. {report['llm_calls_count']} LLM calls, "
            f"{report['total_tokens']} tokens, estimated cost {report['total_estimated_cost']}. "
            f"{len(report['critical_issues'])} issues.")


_COLUMNS = ("report_type", "reporting_period_start", "reporting_period_end", "total_companies", "total_sources",
            "scheduled_tasks", "completed_tasks", "failed_tasks", "pending_tasks", "active_workers", "new_jobs",
            "modified_jobs", "expired_jobs", "reopened_jobs", "llm_calls_count", "total_tokens",
            "total_estimated_cost", "report_summary")


async def store_report(conn: AsyncConnection, report: dict[str, Any]) -> dict[str, Any]:
    row = (await conn.execute(text(f"""
        INSERT INTO management_reports ({", ".join(_COLUMNS)}, resource_metrics, critical_issues, generated_at)
        VALUES ({", ".join(f":{c}" for c in _COLUMNS)}, CAST(:metrics AS jsonb), CAST(:issues AS jsonb),
                clock_timestamp())
     RETURNING id, generated_at"""), {**{c: report[c] for c in _COLUMNS},
                                      "metrics": json.dumps(report["resource_metrics"], default=str),
                                      "issues": json.dumps(report["critical_issues"], default=str)})).mappings().one()
    return {**report, "id": int(row["id"]), "generated_at": row["generated_at"]}


async def generate_current_report(engine: AsyncEngine, *, timezone: str = "UTC",
                                  role: str | None = "jm_reporting") -> dict[str, Any]:
    """Build and store a current-status report in one read-only (except ``management_reports``) transaction."""
    if role and not _ROLE.fullmatch(role):
        raise ValueError(f"invalid reporting role name: {role!r}")
    async with engine.begin() as conn:
        if role:  # the role name is validated above; SET ROLE takes no bind parameters
            await conn.execute(text(f'SET LOCAL ROLE "{role}"'))
        await conn.execute(text(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'"))
        return await store_report(conn, await build_current_report(conn, timezone=timezone))


async def latest_progress(engine: AsyncEngine, limit: int = 1) -> list[dict[str, Any]]:
    async with engine.connect() as conn:
        rows = await conn.execute(text(
            "SELECT * FROM management_reports WHERE report_type = 'manager_progress' "
            "ORDER BY generated_at DESC, id DESC LIMIT :n"), {"n": limit})
        return [dict(r) for r in rows.mappings()]

