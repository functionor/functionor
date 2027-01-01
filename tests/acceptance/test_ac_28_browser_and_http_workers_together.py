"""AC-28: Browser and HTTP workers together (Requirements 16.4, 8.2 and 8.6).

Setup: three JavaScript-only Sources rendered by Chromium and eight HTTP Sources, ``max_browser_workers`` 1 and
``max_agents`` 6, run by one Worker_Runtime with two browser slots, the real scan handlers and the real
resource sampler (psutil) at the seeded CPU and memory thresholds.
"""

from __future__ import annotations

import asyncio
import time

import pytest
from sqlalchemy import text

from app.agents.handlers import build_services, close_services, handlers_for
from app.agents.runtime import WorkerRuntime
from app.extraction import browser as browser_module
from tests.browser_support import HAS_BROWSER, create_browser_source
from tests.conftest import reset_database
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.scan_support import create_source, queue_scan, rows

pytestmark = pytest.mark.skipif(not HAS_BROWSER, reason="Playwright or Chromium is not available")


async def test_ac_28_browser_and_http_workers_together(running_log, settings, synthetic_web) -> None:
    db = running_log
    await reset_database(db)
    async with db.begin() as conn:
        await conn.execute(text(
            "UPDATE system_config SET max_agents = 6, min_agents = 0, max_browser_workers = 1, "
            "runtime_settings = runtime_settings || '{\"scale_up_cooldown_s\": 0}', "
            "configuration_version = configuration_version + 1"))
    browser_sources = [await create_browser_source(db, synthetic_web, Site(make_jobs(12, prefix=f"B{n}-"),
                                                                           page_size=5), name=f"ac28b{n}")
                       for n in range(3)]
    http_sources = [await create_source(db, synthetic_web, Site(make_jobs(10, prefix=f"H{n}-"), page_size=5,
                                                                delay_s=0.05), name=f"ac28h{n}") for n in range(8)]
    async with db.begin() as conn:
        await conn.execute(text("TRUNCATE jm_test_running_log"))
    for source in browser_sources + http_sources:
        await queue_scan(db, source.source_id)

    services = build_services(db, settings)
    pool = services["scan"].browser
    assert pool is not None
    open_sessions, peak_sessions = 0, 0
    original_open, original_close = browser_module.BrowserSession.open, browser_module.BrowserSession.close

    async def counting_open(self):  # type: ignore[no-untyped-def]
        nonlocal open_sessions, peak_sessions
        await original_open(self)
        open_sessions += 1
        peak_sessions = max(peak_sessions, open_sessions)

    async def counting_close(self):  # type: ignore[no-untyped-def]
        nonlocal open_sessions
        if not self._closed:
            open_sessions -= 1
        await original_close(self)

    runtime = WorkerRuntime(db, settings, handlers_for(["monitoring"]), services=services, poll_interval_s=0.05,
                            sample_resources=True, browser_slots=services["browser_slots"])
    claims: list[tuple[float, bool]] = []  # (time, resource gate open) for every claim that returned work
    claimer = runtime.claimer

    async def recording_claimer(*args, **kwargs):  # type: ignore[no-untyped-def]
        gate_open = runtime.gate.open
        result = await claimer(*args, **kwargs)
        if result:
            claims.append((time.monotonic(), gate_open))
        return result

    runtime.claimer = recording_claimer
    browser_module.BrowserSession.open, browser_module.BrowserSession.close = counting_open, counting_close
    stop = asyncio.Event()
    running = asyncio.create_task(runtime.run(stop, drain_timeout_s=60))
    try:
        async with asyncio.timeout(240):
            while True:
                done = await rows(db, "SELECT count(*) FROM agent_tasks WHERE task_type <> 'llm_enrichment' "
                                      "AND task_status = 'completed'")
                if done[0][0] == len(browser_sources) + len(http_sources):
                    break
                await asyncio.sleep(0.1)
    finally:
        stop.set()
        await running
        browser_module.BrowserSession.open, browser_module.BrowserSession.close = original_open, original_close
        await close_services(services)
    runs = await rows(db, """
        SELECT s.requires_browser, r.started_at, r.ended_at, r.execution_status FROM runs r
          JOIN career_sources s ON s.id = r.source_id""")
    assert all(r[3] == "extracted_pending_enrichment" for r in runs), runs
    # 1. At most max_browser_workers (1) browser sessions run, in one Chromium process.
    async with db.connect() as conn:
        peak_browser = (await conn.execute(text("SELECT max(running_browser) FROM jm_test_running_log"))).scalar_one()
    assert peak_browser == 1 and peak_sessions == 1 and pool.launches == 1
    # 2. HTTP tasks keep running while browser capacity is full: HTTP runs started while a browser run ran.
    browser_runs = [(r[1], r[2]) for r in runs if r[0]]
    overlapping = [r for r in runs if not r[0] and any(start <= r[1] < end for start, end in browser_runs)]
    assert len(overlapping) >= 3
    # 3. CPU and memory stay under their thresholds, or claiming pauses: the sampler ran, and no claim was made
    #    while the resource gate was closed.
    assert runtime.gate.cpu is not None  # psutil samples were taken
    assert claims and all(gate_open for _, gate_open in claims)
    # With no gate transition, every smoothed sample stayed under the thresholds (the gate closes at once when a
    # threshold is reached); with a transition, claims paused while it was closed (checked above).
