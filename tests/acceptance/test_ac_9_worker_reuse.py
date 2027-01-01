"""AC-9: Worker reuse (Requirements 5.3, 5.7, 7.1, 7.7 and 4.4).

Setup: 1,000 pending Source tasks and ``max_agents`` 50, processed by one Worker_Runtime.
"""

from __future__ import annotations

import asyncio
import random
from typing import Any

from sqlalchemy import text

from app.agents.runtime import TaskContext, WorkerRuntime
from app.queue.lease import complete_task, fenced
from tests import factories as f
from tests.conftest import make_settings, reset_database


async def test_ac_9_worker_reuse(running_log, migrated_url) -> None:
    db = running_log
    await reset_database(db)
    async with db.begin() as conn:
        await conn.execute(text(
            "UPDATE system_config SET max_agents = 50, min_agents = 0, worker_idle_timeout = interval '1 second', "
            "runtime_settings = runtime_settings || '{\"scale_up_step\": 50, \"scale_up_cooldown_s\": 0, "
            "\"scale_down_cooldown_s\": 0, \"scale_down_step\": 50}', configuration_version = configuration_version + 1"))
        await f.bulk_sources_with_tasks(conn, 1000, prefix="ac9-")
        await conn.execute(text("TRUNCATE jm_test_running_log"))
    rng = random.Random(9)

    async def handler(ctx: TaskContext) -> None:  # a short task: the runtime behaviour is under test, not scanning
        # 50 to 150 ms: long enough for claims of the default batch size (10) to fill all 50 slots
        await asyncio.sleep(rng.uniform(0.05, 0.15))
        async with fenced(ctx.engine, ctx.lease) as conn:
            await complete_task(conn, ctx.lease)

    runtime = WorkerRuntime(db, make_settings(migrated_url, instance_id="ac9/1"), {"incremental_discovery": handler},
                            poll_interval_s=0.02, idle_check_s=0.2, sample_resources=False)
    stop = asyncio.Event()
    running = asyncio.create_task(runtime.run(stop, drain_timeout_s=10))
    peak_workers = 0

    async def completed() -> int:
        async with db.connect() as conn:
            return int((await conn.execute(text("SELECT count(*) FROM agent_tasks WHERE task_status = 'completed'"))
                       ).scalar_one())

    try:
        async with asyncio.timeout(120):
            while await completed() < 1000:
                peak_workers = max(peak_workers, len(runtime.workers))
                await asyncio.sleep(0.02)
            # 4. Workers are released after the queue is empty and the idle timeout passes.
            while runtime.workers:  # noqa: ASYNC110 - polls database state written by another component
                await asyncio.sleep(0.1)
    finally:
        stop.set()
        await running
    async with db.connect() as conn:
        high = (await conn.execute(text("SELECT max(running) FROM jm_test_running_log"))).scalar_one()
        per_worker: list[Any] = (await conn.execute(text(
            "SELECT worker_id, count(*) FROM runs GROUP BY 1"))).all()
        per_source = (await conn.execute(text(
            "SELECT max(n) FROM (SELECT count(*) AS n FROM runs GROUP BY source_id) AS x"))).scalar_one()
    # 1. No more than 50 monitoring workers run at once, and the limit is actually reached.
    assert high == 50 and peak_workers <= 50 and len(per_worker) <= 50
    # 2. Workers that finish a task are reused: 50 workers handled 1,000 tasks.
    assert sum(n for _, n in per_worker) == 1000 and min(n for _, n in per_worker) >= 2
    # 3. No Source has two active assignments (each ran exactly once; a unique index forbids two running tasks).
    assert per_source == 1
