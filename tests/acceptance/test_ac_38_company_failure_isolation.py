"""AC-38: Company failure isolation (Requirements 8.5 and 36.6).

Setup: one Source whose site fails every listing request with HTTP 500, and two healthy Sources of other
companies that are scanned again as soon as each scan ends. ``max_agents`` is 3, so every Source can run at
once and any wait of a healthy Source would come from the failing one. Backoff is shortened (base 0.4 s,
maximum 1.6 s) and ``max_retries`` is 3, so the failing Source makes four attempts in a few seconds. One
Worker_Runtime runs the real scan handlers.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any

from sqlalchemy import text

from app.agents.handlers import build_services, handlers_for
from app.agents.runtime import WorkerRuntime
from app.ceo.report import generate_current_report
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.scan_support import create_source, queue_scan, rows, scalar

BASE_S, CAP_S, RETRIES = 0.4, 1.6, 3


async def test_ac_38_company_failure_isolation(db, settings, synthetic_web) -> None:
    async with db.begin() as conn:
        await conn.execute(text(
            "UPDATE system_config SET max_agents = 3, max_retries = :r, runtime_settings = runtime_settings || "
            "jsonb_build_object('backoff_base_s', CAST(:b AS float), 'backoff_max_s', CAST(:c AS float), "
            "'source_failure_alert_threshold', 3), configuration_version = configuration_version + 1"),
            {"r": RETRIES, "b": BASE_S, "c": CAP_S})
    failing = await create_source(db, synthetic_web, Site(make_jobs(8), page_size=5, missing_page=1))
    healthy = [await create_source(db, synthetic_web, Site(make_jobs(6), page_size=5)) for _ in range(2)]
    services = build_services(db, settings)
    services["scan"].fetcher.retries = 0  # each attempt fails at once; the backoff under test is the task's
    runtime = WorkerRuntime(db, settings, handlers_for(["monitoring"]), services=services, poll_interval_s=0.05,
                            sample_resources=False)
    stop = asyncio.Event()
    running = asyncio.create_task(runtime.run(stop, drain_timeout_s=30))

    async def keep_healthy_busy() -> None:  # a new scan for each healthy Source as soon as the last one ends
        while True:
            for source in healthy:
                open_tasks = await scalar(db, "SELECT count(*) FROM agent_tasks WHERE source_id = :s "
                                              "AND task_type <> 'llm_enrichment' AND task_status IN "
                                              "('queued', 'retry_waiting', 'running')", s=source.source_id)
                if not open_tasks:
                    await queue_scan(db, source.source_id, "incremental_discovery")
            await asyncio.sleep(0.05)

    await queue_scan(db, failing.source_id)
    feeder = asyncio.create_task(keep_healthy_busy())
    try:
        async with asyncio.timeout(60):
            while await scalar(db, "SELECT task_status FROM agent_tasks WHERE source_id = :s ORDER BY id LIMIT 1",  # noqa: ASYNC110 - polls database state written by another component
                               s=failing.source_id) != "failed_permanent":
                await asyncio.sleep(0.05)
        failed_at = await scalar(db, "SELECT completed_at FROM agent_tasks WHERE source_id = :s", s=failing.source_id)
        feeder.cancel()
        await asyncio.gather(feeder, return_exceptions=True)
        async with asyncio.timeout(30):  # the healthy scans in flight finish
            while await scalar(db, "SELECT count(*) FROM agent_tasks WHERE task_status IN ('queued', 'running') "  # noqa: ASYNC110 - polls database state written by another component
                                   "AND task_type <> 'llm_enrichment'"):
                await asyncio.sleep(0.05)
    finally:
        feeder.cancel()
        stop.set()
        await running
        await services["scan"].fetcher.aclose()

    attempts = await rows(db, "SELECT started_at, ended_at, execution_status FROM runs WHERE source_id = :s ORDER BY id",
                          s=failing.source_id)
    assert [a[2] for a in attempts] == ["failed"] * (RETRIES + 1)
    # 2. Backoff applies to the failing Source: each attempt waited at least the smallest jittered backoff ...
    for k, (previous, following) in enumerate(zip(attempts, attempts[1:], strict=False)):
        assert following[0] - previous[1] >= timedelta(seconds=0.5 * min(BASE_S * 2 ** k, CAP_S) - 0.01)
    stats = (await rows(db, "SELECT id, coalesce((scan_statistics ->> 'consecutive_failures')::int, 0), "
                            "scan_statistics -> 'backoff_until_epoch' FROM career_sources"))
    by_source = {s: (n, until) for s, n, until in stats}
    assert by_source[failing.source_id][0] == RETRIES + 1 and by_source[failing.source_id][1] is not None
    # ... and only to it: the healthy Sources have no failure count and no backoff.
    for source in healthy:
        assert by_source[source.source_id] == (0, None)
    # 1. The failing Source does not slow the others: they kept being scanned while it failed, each healthy task
    #    was claimed promptly, and all of them succeeded.
    healthy_runs = await rows(db, """
        SELECT r.source_id, r.started_at - t.available_at, r.execution_status FROM runs r
          JOIN agent_tasks t ON t.id = r.task_id
         WHERE r.source_id = ANY(CAST(:s AS uuid[])) AND r.started_at < :f""",
                              s=[str(s.source_id) for s in healthy], f=failed_at)
    for source in healthy:
        assert sum(1 for r in healthy_runs if r[0] == source.source_id) >= 3
    assert all(r[2] in ("extracted_pending_enrichment", "fully_processed") for r in healthy_runs)
    assert max(r[1] for r in healthy_runs) < timedelta(seconds=1)
    # The CEO report names the failing Source (Requirement 36.6), and only that Source.
    report: dict[str, Any] = await generate_current_report(db, timezone=settings.report_timezone)
    flagged = [i["source_id"] for i in report["critical_issues"] if i["code"] == "repeated_source_failures"]
    assert flagged == [str(failing.source_id)]
