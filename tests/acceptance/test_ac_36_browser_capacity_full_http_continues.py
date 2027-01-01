"""AC-36: Browser capacity full, HTTP continues (Requirement 8.2).

Setup: ``max_browser_workers`` 2 and ``max_agents`` 6; six browser Sources at the head of the queue (higher
priority) and thirty HTTP Sources; one Worker_Runtime with two browser slots. A browser task holds its slot for
1.5 s and an HTTP task takes 20 ms. The handler only holds the slot: this scenario is about allocation, and the
Chromium fetcher itself is exercised by AC-28 (task 14).
"""

from __future__ import annotations

import asyncio

from sqlalchemy import text

from app.agents.runtime import TaskContext, WorkerRuntime
from app.queue.lease import complete_task, fenced
from tests import factories as f
from tests.conftest import make_settings, reset_database

BROWSER, HTTP = 6, 30


async def test_ac_36_browser_capacity_full_http_continues(running_log, migrated_url) -> None:
    db = running_log
    await reset_database(db)
    async with db.begin() as conn:
        await conn.execute(text(
            "UPDATE system_config SET max_agents = 6, min_agents = 0, max_browser_workers = 2, cpu_threshold = 100, "
            "memory_threshold = 100, runtime_settings = runtime_settings || '{\"browser_memory_reserve_mb\": 0, "
            "\"scale_up_step\": 10, \"scale_up_cooldown_s\": 0}', configuration_version = configuration_version + 1"))
        company = await f.company(conn)
        for _ in range(BROWSER):
            source = await f.source(conn, company, extraction_type=5, extraction_method="browser",
                                    extraction_parameters={"scan_strategy": 3})
            await f.queued_task(conn, source, priority=200)
        for _ in range(HTTP):
            await f.queued_task(conn, await f.source(conn, company))
        await conn.execute(text("TRUNCATE jm_test_running_log"))

    async def handler(ctx: TaskContext) -> None:
        await asyncio.sleep(1.5 if ctx.claim.requires_browser else 0.02)
        async with fenced(ctx.engine, ctx.lease) as conn:
            await complete_task(conn, ctx.lease)

    runtime = WorkerRuntime(db, make_settings(migrated_url, instance_id="ac36/1"), {"incremental_discovery": handler},
                            poll_interval_s=0.02, idle_check_s=0.5, sample_resources=False, listen=True,
                            browser_slots=2)
    stop = asyncio.Event()
    running = asyncio.create_task(runtime.run(stop, drain_timeout_s=10))
    try:
        async with asyncio.timeout(60):
            while True:
                async with db.connect() as conn:
                    done = (await conn.execute(text(
                        "SELECT count(*) FROM agent_tasks WHERE task_status = 'completed'"))).scalar_one()
                if done == BROWSER + HTTP:
                    break
                await asyncio.sleep(0.05)
    finally:
        stop.set()
        await running
    async with db.connect() as conn:
        peak_browser = (await conn.execute(text("SELECT max(running_browser) FROM jm_test_running_log"))).scalar_one()
        peak = (await conn.execute(text("SELECT max(running) FROM jm_test_running_log"))).scalar_one()
        runs = (await conn.execute(text("""
            SELECT s.requires_browser AS browser, r.started_at, r.ended_at
              FROM runs r JOIN career_sources s ON s.id = r.source_id ORDER BY r.started_at"""))).mappings().all()
    browser_runs = [r for r in runs if r["browser"]]
    http_runs = [r for r in runs if not r["browser"]]
    assert len(browser_runs) == BROWSER and len(http_runs) == HTTP
    # 1. Browser tasks wait while browser slots are full: never more than two browser sessions, and the third
    #    browser task started only after one of the first two ended, although it was at the head of the queue.
    assert peak_browser == 2 and peak <= 6
    first_end = min(r["ended_at"] for r in browser_runs[:2])
    assert all(r["started_at"] >= first_end for r in browser_runs[2:])
    # 2. HTTP tasks are still claimed and run: all thirty finished while both browser slots were taken.
    assert max(r["ended_at"] for r in http_runs) < first_end
