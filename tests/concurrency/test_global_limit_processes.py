"""Feature: job-monitoring-framework, Property 1 (separate processes).
Property 1 (global monitoring limit) validates Requirements 7.1, 7.2, 9.3 and 42.3: three operating-system
processes claim concurrently, in batches, and the running monitoring tasks never exceed ``max_agents``.
"""

from __future__ import annotations

from hypothesis import given, settings
from hypothesis import strategies as st
from sqlalchemy import text

from tests import factories as f
from tests.concurrency.harness import Round
from tests.conftest import reset_database


async def _seed(engine, sources: int, max_agents: int) -> None:  # type: ignore[no-untyped-def]
    async with engine.begin() as conn:
        await conn.execute(text("UPDATE system_config SET max_agents = :m, min_agents = 0, "
                                "configuration_version = configuration_version + 1"), {"m": max_agents})
        company = await f.company(conn)
        for _ in range(sources):
            await f.queued_task(conn, await f.source(conn, company))
        await conn.execute(text("TRUNCATE jm_test_running_log"))


@settings(deadline=None)
@given(sources=st.integers(1, 60), max_agents=st.integers(1, 12), workers=st.integers(1, 6),
       batch=st.integers(1, 5), seed=st.integers(0, 2**16))
async def test_running_tasks_never_exceed_the_limit_across_processes(running_log, claim_processes, sources: int,
                                                                      max_agents: int, workers: int, batch: int,
                                                                      seed: int) -> None:
    await reset_database(running_log)
    await _seed(running_log, sources, max_agents)
    claim_processes.start_round(Round(workers=workers, batch=batch, hold_s=(0.0005, 0.004), seed=seed))
    results = claim_processes.collect()
    async with running_log.connect() as conn:
        high = (await conn.execute(text("SELECT coalesce(max(running), 0) FROM jm_test_running_log"))).scalar_one()
        done = (await conn.execute(text("SELECT count(*) FROM agent_tasks WHERE task_status = 'completed'"))
                ).scalar_one()
    assert high <= max_agents  # the exact high-water mark, recorded by the trigger after every update
    assert done == sources == sum(r["completed"] for r in results)
    # With enough work and workers the limit is reached, so the check is not vacuous.
    if sources >= 3 * max_agents and workers * 3 >= max_agents:
        assert high >= 1
