"""The shared-limit scenario behind AC-10, AC-18 and AC-19, run once per test session.

Three separate Worker_Runtime processes (tests/concurrency/runtime_harness.py) work through a queue that never
runs dry. ``max_agents`` starts at 50, is raised to 100 and lowered to 50 again through ``PATCH /system-config``
while the processes keep running. A trigger records the exact running count after every update of
``agent_tasks`` (tests/concurrency/harness.py), so the observations are high-water marks, not samples.

The CPU and memory gates are switched off (threshold 100) so that the scenario measures the limits rather than
the load of the development machine; the gates have their own property test (Property 7).
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import text

from tests import factories as f
from tests.concurrency.runtime_harness import RuntimeProcesses, RuntimeSpec
from tests.conftest import auth, reset_database

API = "/api/v1"
SOURCES = 400
PROCESSES = 3
# A claim transaction that read the old limit just before the change committed may still commit after it.
GRACE = timedelta(seconds=1)
PHASE_S = 4  # each limit stays in force this long after it was reached; the scenario runs well over 1,000 tasks

SETUP = """
    UPDATE system_config
       SET max_agents = 50, min_agents = 0, cpu_threshold = 100, memory_threshold = 100,
           worker_idle_timeout = interval '3 seconds',
           runtime_settings = runtime_settings || '{"scale_up_step": 25, "scale_up_cooldown_s": 0.2,
                                                    "scale_down_step": 50, "scale_down_cooldown_s": 0}'::jsonb,
           configuration_version = configuration_version + 1"""


@dataclass(frozen=True)
class Observations:
    first_peak: int  # highest running count before the limit was raised (limit 50)
    raised_peak: int  # highest running count after the raise to 100 and before the decrease
    overall_peak: int
    running_at_decrease: int  # tasks running when the limit went back to 50
    unfinished_after_decrease: int  # of those, runs that did not end normally
    claims_after_decrease: int  # claim statements after the decrease (plus GRACE)
    claim_peak_after_decrease: int  # highest running count right after any of those claims
    runs_per_phase: dict[str, dict[str, int]]  # phase -> process -> runs started in that phase
    concurrent_processes: int  # most processes that had a running task at one instant
    overlapping_source_runs: int  # pairs of runs of one Source that overlap in time
    sources_with_follow_ups: int  # Sources that ran more than once (their next task waited while one ran)
    abnormal_runs: int  # runs that did not end as fully processed
    abnormal_tasks: int  # tasks that failed or wait for a retry
    processes_kept_running: bool  # the same operating-system processes from start to end
    final_configuration_version: int
    total_runs: int
    process_stats: dict[str, dict[str, Any]]
    timeline: list[tuple[int, int, str]]  # (second since start, highest running count in it, limit in force)


_cache: dict[str, Any] = {}


async def observe(db: Any, client: Any, database_url: str) -> Observations:
    """Run the scenario on first use; later callers get the same observations."""
    if "result" not in _cache:
        if "error" in _cache:
            raise AssertionError("the shared-limit scenario failed earlier in this session") from _cache["error"]
        try:
            _cache["result"] = await _run(db, client, database_url)
        except BaseException as exc:
            _cache["error"] = exc
            raise
    return _cache["result"]


async def _now(db: Any) -> datetime:
    async with db.connect() as conn:
        return (await conn.execute(text("SELECT clock_timestamp()"))).scalar_one()


async def _peak(db: Any, after: datetime, before: datetime | None = None, *, claims: bool = False) -> tuple[int, int]:
    """(highest running count, number of statements) in the trigger log between two instants."""
    async with db.connect() as conn:
        row = (await conn.execute(text("""
            SELECT coalesce(max(running), 0), count(*) FROM jm_test_running_log
             WHERE at > :after AND (CAST(:before AS timestamptz) IS NULL OR at < CAST(:before AS timestamptz))
               AND (NOT :claims OR claimed > 0)"""), {"after": after, "before": before, "claims": claims})).one()
    return int(row[0]), int(row[1])


async def _wait(check: Any, what: str, timeout_s: float = 60) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_s
    while not await check():
        if loop.time() > deadline:
            raise AssertionError(f"timed out waiting for {what}")
        await asyncio.sleep(0.1)


async def _set_limit(client: Any, value: int) -> None:
    response = await client.patch(f"{API}/system-config", headers=auth(), json={"max_agents": value})
    assert response.status_code == 200, response.text
    assert response.json()["data"]["max_agents"] == value


async def _run(db: Any, client: Any, database_url: str) -> Observations:
    await reset_database(db)
    async with db.begin() as conn:
        await conn.execute(text(SETUP))
        await f.bulk_sources_with_tasks(conn, SOURCES, prefix="limit-")
        await conn.execute(text("TRUNCATE jm_test_running_log"))
    started = await _now(db)
    processes = RuntimeProcesses(database_url, RuntimeSpec(hold_s=(0.5, 1.0), seed=19), count=PROCESSES, prefix="rt")
    stats: dict[str, dict[str, Any]] = {}
    try:
        await asyncio.to_thread(processes.wait_ready)
        # Phase 1, limit 50: the processes fill the limit together.
        await _wait(lambda: _reached(db, started, 50), "50 running tasks")
        await asyncio.sleep(PHASE_S)
        before_raise = await _now(db)
        await _set_limit(client, 100)  # AC-10: no restart, no code change
        after_raise = await _now(db)
        await _wait(lambda: _reached(db, after_raise, 100), "100 running tasks after the raise")
        await asyncio.sleep(PHASE_S)
        before_decrease = await _now(db)
        await _set_limit(client, 50)  # AC-18
        after_decrease = await _now(db)
        settled = after_decrease + GRACE

        async def claimed_again() -> bool:
            return (await _peak(db, settled, claims=True))[1] >= 5

        await _wait(claimed_again, "new claims after the decrease")
        await asyncio.sleep(PHASE_S)
        kept_running = processes.alive() and [p.pid for p in processes.processes] == processes.pids
    finally:
        stats = await asyncio.to_thread(processes.stop)
    first_peak, _ = await _peak(db, started, before_raise)
    raised_peak, _ = await _peak(db, after_raise, before_decrease)
    overall_peak, _ = await _peak(db, started)
    claim_peak, claims = await _peak(db, settled, claims=True)
    async with db.connect() as conn:
        at_decrease = (await conn.execute(text("""
            SELECT count(*) AS running,
                   count(*) FILTER (WHERE ended_at IS NULL OR execution_status <> 'fully_processed') AS unfinished
              FROM runs WHERE started_at < :t AND (ended_at IS NULL OR ended_at > :t)"""),
            {"t": before_decrease})).mappings().one()
        phases = (await conn.execute(text("""
            SELECT split_part(worker_id, '/', 1) AS process,
                   count(*) FILTER (WHERE started_at < :raise) AS base,
                   count(*) FILTER (WHERE started_at > :raised AND started_at < :decrease) AS raised,
                   count(*) FILTER (WHERE started_at > :settled) AS lowered
              FROM runs GROUP BY 1"""), {"raise": before_raise, "raised": after_raise,
                                         "decrease": before_decrease, "settled": settled})).mappings().all()
        concurrent = (await conn.execute(text("""
            SELECT coalesce(max(n), 0) FROM (
                SELECT a.id, count(DISTINCT split_part(b.worker_id, '/', 1)) AS n
                  FROM runs a JOIN runs b ON b.started_at <= a.started_at
                                         AND coalesce(b.ended_at, 'infinity') > a.started_at
                 WHERE a.id % 10 = 0 GROUP BY a.id) AS x"""))).scalar_one()
        overlapping = (await conn.execute(text("""
            SELECT count(*) FROM runs a JOIN runs b ON a.source_id = b.source_id AND a.id < b.id
             WHERE tstzrange(a.started_at, coalesce(a.ended_at, 'infinity'))
                && tstzrange(b.started_at, coalesce(b.ended_at, 'infinity'))"""))).scalar_one()
        repeated = (await conn.execute(text(
            "SELECT count(*) FROM (SELECT source_id FROM runs GROUP BY 1 HAVING count(*) > 1) AS x"))).scalar_one()
        abnormal_runs = (await conn.execute(text(
            "SELECT count(*) FROM runs WHERE ended_at IS NULL OR execution_status <> 'fully_processed'"))).scalar_one()
        abnormal_tasks = (await conn.execute(text(
            "SELECT count(*) FROM agent_tasks WHERE task_status IN ('retry_waiting', 'failed_permanent', 'running')"))
        ).scalar_one()
        version = (await conn.execute(text("SELECT configuration_version FROM system_config"))).scalar_one()
        total = (await conn.execute(text("SELECT count(*) FROM runs"))).scalar_one()
        timeline = [(int(r[0]), int(r[1]), "50" if r[2] < before_raise else "100" if r[2] < before_decrease else "50")
                    for r in (await conn.execute(text(
                        "SELECT floor(extract(epoch FROM at - :s)), max(running), min(at) FROM jm_test_running_log "
                        "GROUP BY 1 ORDER BY 1"), {"s": started})).all()]
    per_phase = {phase: {r["process"]: int(r[phase]) for r in phases} for phase in ("base", "raised", "lowered")}
    return Observations(first_peak, raised_peak, overall_peak, int(at_decrease["running"]),
                        int(at_decrease["unfinished"]), claims, claim_peak, per_phase, int(concurrent),
                        int(overlapping), int(repeated), int(abnormal_runs), int(abnormal_tasks), kept_running,
                        int(version), int(total), stats, timeline)


async def _reached(db: Any, after: datetime, limit: int) -> bool:
    return (await _peak(db, after))[0] >= limit
