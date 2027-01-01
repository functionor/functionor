"""Worker runtime and manager leadership (tasks.md, tasks 6.3, 6.4 and 6.12)."""

from __future__ import annotations

import asyncio

import pytest
from sqlalchemy import text

from app.agents.runtime import TaskContext, WorkerRuntime
from app.manager.service import ManagerService
from app.queue.lease import complete_task, fenced
from tests import factories as f
from tests.conftest import make_settings

pytestmark = pytest.mark.usefixtures("db")


async def test_three_workers_process_ten_tasks_and_are_reused(engine, migrated_url) -> None:
    async with engine.begin() as conn:
        await conn.execute(text("UPDATE system_config SET max_agents = 3"))
        await f.sources_with_tasks(conn, 10)
    concurrent, peak, seen = 0, 0, []

    async def handler(ctx: TaskContext) -> None:
        nonlocal concurrent, peak
        concurrent += 1
        peak = max(peak, concurrent)
        assert ctx.worker.context == {}  # no state from the previous company
        ctx.worker.context["cookies"] = {"session": str(ctx.claim.source_id)}
        seen.append(ctx.worker.worker_id)
        await asyncio.sleep(0.05)
        concurrent -= 1
        async with fenced(ctx.engine, ctx.lease) as conn:
            await complete_task(conn, ctx.lease)

    runtime = WorkerRuntime(engine, make_settings(migrated_url, instance_id="rt-host/1"),
                            {"incremental_discovery": handler}, poll_interval_s=0.05, heartbeat_interval_s=5,
                            idle_check_s=60, sample_resources=False)
    runtime.autoscaler.scale_up_cooldown_s = 0
    stop = asyncio.Event()
    run = asyncio.create_task(runtime.run(stop, drain_timeout_s=5))
    for _ in range(200):
        async with engine.connect() as conn:
            done = (await conn.execute(text("SELECT count(*) FROM agent_tasks WHERE task_status = 'completed'"))
                    ).scalar_one()
        if done == 10:
            break
        await asyncio.sleep(0.05)
    stop.set()
    await run
    assert done == 10 and peak <= 3
    assert len(set(seen)) <= 3 and len(seen) == 10  # the same workers took several companies
    async with engine.connect() as conn:
        registry = (await conn.execute(text("SELECT worker_status, count(*) FROM agent_workers GROUP BY 1"))).all()
        runs = (await conn.execute(text("SELECT execution_status, count(*) FROM runs GROUP BY 1"))).all()
    assert dict(registry) == {"terminated": len(set(seen))}
    assert dict(runs) == {"fully_processed": 10}


async def test_handler_errors_are_retried_with_backoff(engine, migrated_url) -> None:
    async with engine.begin() as conn:
        (_, task), = await f.sources_with_tasks(conn, 1)

    async def broken(ctx: TaskContext) -> None:
        raise RuntimeError("selector .job not found")

    runtime = WorkerRuntime(engine, make_settings(migrated_url, instance_id="rt-host/2"),
                            {"incremental_discovery": broken}, poll_interval_s=0.05, sample_resources=False)
    runtime.autoscaler.scale_up_cooldown_s = 0
    assert await runtime.allocate_once() == 1
    await asyncio.gather(*runtime._tasks.values())
    async with engine.connect() as conn:
        row = (await conn.execute(text("SELECT task_status, retry_count, error_message, available_at > now() "
                                       "FROM agent_tasks WHERE id = :t"), {"t": task})).one()
        run = (await conn.execute(text("SELECT execution_status, error_details FROM runs"))).one()
    assert row[0] == "retry_waiting" and row[1] == 1 and "selector" in row[2] and row[3]
    assert run[0] == "failed" and run[1]["retryable"] is True


async def test_lost_lease_cancels_the_task_and_discards_results(engine, migrated_url) -> None:
    async with engine.begin() as conn:
        (source, task), = await f.sources_with_tasks(conn, 1)
    started = asyncio.Event()

    async def slow(ctx: TaskContext) -> None:
        started.set()
        await asyncio.sleep(30)

    runtime = WorkerRuntime(engine, make_settings(migrated_url, instance_id="rt-host/3"),
                            {"incremental_discovery": slow}, poll_interval_s=0.05, sample_resources=False)
    runtime.autoscaler.scale_up_cooldown_s = 0
    await runtime.allocate_once()
    await started.wait()
    async with engine.begin() as conn:  # another process reclaimed the task meanwhile
        await conn.execute(text("UPDATE agent_tasks SET lease_token = gen_random_uuid() WHERE id = :t"), {"t": task})
    await runtime.heartbeat_once()
    await asyncio.gather(*runtime._tasks.values(), return_exceptions=True)
    worker, = runtime.workers.values()
    assert worker.state == "available" and worker.claim is None


async def test_graceful_drain_releases_work_without_counting_a_retry(engine, migrated_url) -> None:
    async with engine.begin() as conn:
        (_, task), = await f.sources_with_tasks(conn, 1)
    started = asyncio.Event()

    async def slow(ctx: TaskContext) -> None:
        started.set()
        await asyncio.sleep(30)

    runtime = WorkerRuntime(engine, make_settings(migrated_url, instance_id="rt-host/4"),
                            {"incremental_discovery": slow}, poll_interval_s=0.05, sample_resources=False)
    runtime.autoscaler.scale_up_cooldown_s = 0
    await runtime.allocate_once()
    await started.wait()
    await runtime.drain(timeout_s=0.1)
    async with engine.connect() as conn:
        row = (await conn.execute(text("SELECT task_status, retry_count FROM agent_tasks WHERE id = :t"),
                                  {"t": task})).one()
        run = (await conn.execute(text("SELECT execution_status FROM runs"))).scalar_one()
    assert tuple(row) == ("queued", 0) and run == "released"


async def test_only_one_manager_leads_and_a_standby_takes_over(engine, pg_server, migrated_url) -> None:
    calls: list[str] = []

    async def mark_a(_engine) -> None:  # type: ignore[no-untyped-def]
        calls.append("a")

    async def mark_b(_engine) -> None:  # type: ignore[no-untyped-def]
        calls.append("b")

    first = ManagerService(engine, loops={"mark": (0.0, mark_a)})
    second = ManagerService(engine, loops={"mark": (0.0, mark_b)})
    assert await first.step() is True
    assert await second.step() is False
    assert calls == ["a"]
    pid = await first.leadership.backend_pid()
    async with engine.begin() as conn:  # the leader's session dies
        await conn.execute(text("SELECT pg_terminate_backend(:p)"), {"p": pid})
    await asyncio.sleep(0.2)
    assert await first.step() is False  # notices the lost lock and steps down
    assert first.is_leader is False
    assert await second.step() is True
    assert calls[-1] == "b"
    await second.leadership.release()
