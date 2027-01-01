"""Separate Worker_Runtime processes for the scaling and shared-limit scenarios (AC-10, AC-18 and AC-19).

``ClaimProcesses`` (harness.py) calls the claim transaction directly. Each process here runs the real
Worker_Runtime instead: the allocator, the Autoscaler with its steps and cooldowns, the capacity estimate,
LISTEN wake-ups, the resource sampler and the hot reload of ``system_config``. Its one handler holds a task for
a random time, queues the Source's next task halfway through (a waiting follow-up, as a reminder falling due
during a run would create), and completes the task with the normal fenced commit.
"""

from __future__ import annotations

import asyncio
import json
import multiprocessing as mp
import queue
import random
import time
from dataclasses import dataclass
from typing import Any

FOLLOW_UP = """
    INSERT INTO agent_tasks (source_id, task_type, task_priority, execution_payload, pipeline_version)
    VALUES (:s, 'incremental_discovery', 100, CAST(:p AS jsonb), 'pipeline-1')
    ON CONFLICT DO NOTHING"""


@dataclass(frozen=True)
class RuntimeSpec:
    hold_s: tuple[float, float] = (0.5, 1.0)
    rounds: int = 1_000  # tasks per Source, one after the other; a large value keeps the queue from running dry
    seed: int = 0
    poll_interval_s: float = 0.05


async def _serve(database_url: str, instance: str, spec: RuntimeSpec, commands: Any, results: Any) -> None:
    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import create_async_engine

    from app.agents.runtime import TaskContext, WorkerRuntime
    from app.agents.worker import WorkerState
    from app.queue.lease import complete_task, fenced
    from tests.conftest import make_settings

    engine = create_async_engine(database_url, pool_size=10, max_overflow=30)
    rng = random.Random(f"{spec.seed}-{instance}")

    async def handler(ctx: TaskContext) -> None:
        hold = rng.uniform(*spec.hold_s)
        await asyncio.sleep(hold / 2)
        step = int(ctx.claim.execution_payload.get("round", 0)) + 1
        if step < spec.rounds:  # the Source's next task waits while this one is still running
            async with ctx.engine.begin() as conn:
                await conn.execute(text(FOLLOW_UP), {"s": ctx.claim.source_id, "p": json.dumps(
                    {"operations": ["discover"], "occurrences": [], "origin": "test", "round": step})})
                await conn.execute(text("SELECT pg_notify('jm_tasks', 'test')"))
        await asyncio.sleep(hold / 2)
        async with fenced(ctx.engine, ctx.lease) as conn:
            await complete_task(conn, ctx.lease)

    settings = make_settings(database_url, instance_id=instance, worker_processes=3)
    runtime = WorkerRuntime(engine, settings, {"incremental_discovery": handler},
                            poll_interval_s=spec.poll_interval_s, idle_check_s=0.25, sample_resources=True)
    stop = asyncio.Event()
    peak = 0

    async def sample_workers() -> None:
        nonlocal peak
        while not stop.is_set():
            peak = max(peak, sum(1 for w in runtime.workers.values() if w.state != WorkerState.TERMINATED))
            await asyncio.sleep(0.05)

    running = asyncio.create_task(runtime.run(stop, drain_timeout_s=30))
    sampler = asyncio.create_task(sample_workers())
    try:
        results.put({"name": instance, "ready": True})
        await asyncio.get_running_loop().run_in_executor(None, commands.get)
        stop.set()
        await running
        await sampler
        values = await runtime.config.refresh()
        results.put({"name": instance, "claimed": runtime.claimed_total, "peak_workers": peak,
                     "configuration_version": values.configuration_version, "max_agents": values.max_agents})
    except Exception as exc:  # reported to the test instead of hanging it
        results.put({"name": instance, "error": f"{type(exc).__name__}: {exc}"})
    finally:
        await engine.dispose()


def _process_main(database_url: str, instance: str, spec: RuntimeSpec, commands: Any, results: Any) -> None:
    asyncio.run(_serve(database_url, instance, spec, commands, results))


class RuntimeProcesses:
    """``count`` operating-system processes, each running one Worker_Runtime until ``stop``."""

    def __init__(self, database_url: str, spec: RuntimeSpec, count: int = 3, prefix: str = "rt"):
        context = mp.get_context("spawn")
        self.names = [f"{prefix}{n}" for n in range(count)]
        self.commands = [context.Queue() for _ in range(count)]
        self.results = context.Queue()
        self.processes = [context.Process(target=_process_main, args=(database_url, name, spec, q, self.results),
                                          daemon=True) for name, q in zip(self.names, self.commands, strict=True)]
        for process in self.processes:
            process.start()
        self.pids = [p.pid for p in self.processes]

    def _collect(self, timeout_s: float) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        deadline = time.monotonic() + timeout_s
        while len(out) < len(self.processes):
            try:
                out.append(self.results.get(timeout=max(0.1, deadline - time.monotonic())))
            except queue.Empty as exc:
                raise AssertionError(f"Worker_Runtime processes did not answer: {out}") from exc
        errors = [r["error"] for r in out if "error" in r]
        assert not errors, errors
        return out

    def wait_ready(self, timeout_s: float = 60) -> None:
        self._collect(timeout_s)

    def alive(self) -> bool:
        return all(p.is_alive() for p in self.processes)

    def stop(self, timeout_s: float = 90) -> dict[str, dict[str, Any]]:
        for q in self.commands:
            q.put(None)
        try:
            results = self._collect(timeout_s)
        finally:
            for process in self.processes:
                process.join(timeout=15)
                if process.is_alive():
                    process.kill()
        return {r["name"]: r for r in results}
