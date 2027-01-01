"""Self-checks of the test instrumentation used by Properties 10, 11, 14 and 15: it must detect what it looks for."""

from __future__ import annotations

import asyncio

import pytest
from sqlalchemy import text

from app.extraction.http import AccessContext, HttpFetcher
from app.security.url_guard import UrlGuard
from tests.conftest import make_settings
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.instrumentation import FaultAt, InjectedFault, OverlapRecorder, StatementLog


def _fetcher() -> HttpFetcher:
    return HttpFetcher(UrlGuard(make_settings("postgresql+asyncpg://unused@/x")), live_access_enabled=False,
                       user_agent="JobMonitorBot/test", retries=0, robots=False)


async def test_overlap_recorder_flags_a_connection_held_across_a_request(engine, synthetic_web) -> None:
    host = synthetic_web.add("instr-held", Site(make_jobs(1)))
    url = synthetic_web.base(host) + "/jobs/J00001"
    fetcher = _fetcher()
    recorder = OverlapRecorder(engine, fetcher)
    try:
        with recorder.active():
            async with engine.connect() as conn:  # the bug Property 14 must catch
                await conn.execute(text("SELECT 1"))
                await fetcher.get(url, access=AccessContext(), max_bytes=100_000)
    finally:
        await fetcher.aclose()
    assert len(recorder.violations()) == 1


async def test_overlap_recorder_tells_siblings_from_ancestors(engine, synthetic_web) -> None:
    host = synthetic_web.add("instr-tree", Site(make_jobs(1)))
    url = synthetic_web.base(host) + "/jobs/J00001"
    fetcher = _fetcher()
    recorder = OverlapRecorder(engine, fetcher)

    async def hold() -> None:
        async with engine.connect() as conn:
            await conn.execute(text("SELECT pg_sleep(0.2)"))

    async def fetch() -> None:
        await asyncio.sleep(0.05)
        await fetcher.get(url, access=AccessContext(), max_bytes=100_000)

    try:
        with recorder.active():
            await asyncio.gather(hold(), fetch())  # siblings: not a violation
            siblings = len(recorder.violations())
            async with engine.connect() as conn:  # the parent holds a connection while a child fetches
                await conn.execute(text("SELECT 1"))
                await asyncio.gather(fetch())
    finally:
        await fetcher.aclose()
    assert siblings == 0 and len(recorder.violations()) == 1


async def test_fault_injection_and_statement_log(engine) -> None:
    with StatementLog(engine) as log, FaultAt(engine, 1) as fault:
        fault.arm()
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
            with pytest.raises(InjectedFault):
                await conn.execute(text("UPDATE system_config SET updated_at = updated_at WHERE id = 1"))
    assert fault.fired is not None and fault.fired.startswith("UPDATE")
    assert log.matching("SELECT 1") and len(log.writes()) == 1  # attempted statements are logged, faulted or not
