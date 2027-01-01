"""Multi-process claim harness: separate operating-system processes claim and complete tasks against the
test database, as several Worker_Runtime processes would (design.md, Testing strategy: concurrency tests
use real separate processes, because coroutines in one process cannot prove cross-process limits).

A statement-level trigger on ``agent_tasks`` records the running count after every update, so the test
sees the exact high-water mark instead of sampling it.
"""

from __future__ import annotations

import asyncio
import multiprocessing as mp
import queue
import random
import time
from dataclasses import dataclass
from typing import Any

HIGH_WATER_DDL = [
    # running: monitoring tasks in status running after the statement; running_browser: those of browser
    # Sources; claimed: rows this statement moved into running (a claim; heartbeats renew running rows and
    # therefore count 0).
    """CREATE TABLE IF NOT EXISTS jm_test_running_log (
           id bigserial PRIMARY KEY, at timestamptz NOT NULL DEFAULT clock_timestamp(),
           running int NOT NULL, claimed int NOT NULL, running_browser int NOT NULL DEFAULT 0)""",
    """CREATE OR REPLACE FUNCTION jm_test_log_running() RETURNS trigger LANGUAGE plpgsql AS $$
       BEGIN
         INSERT INTO jm_test_running_log (running, claimed, running_browser)
         SELECT (SELECT count(*) FROM agent_tasks WHERE task_status = 'running' AND task_type <> 'llm_enrichment'),
                (SELECT count(*) FROM new_rows n JOIN old_rows o ON o.id = n.id
                  WHERE n.task_status = 'running' AND o.task_status <> 'running' AND n.task_type <> 'llm_enrichment'),
                (SELECT count(*) FROM agent_tasks t JOIN career_sources s ON s.id = t.source_id
                  WHERE t.task_status = 'running' AND t.task_type <> 'llm_enrichment' AND s.requires_browser);
         RETURN NULL;
       END $$""",
    "DROP TRIGGER IF EXISTS jm_test_running_trigger ON agent_tasks",
    """CREATE TRIGGER jm_test_running_trigger AFTER UPDATE ON agent_tasks
       REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
       FOR EACH STATEMENT EXECUTE FUNCTION jm_test_log_running()""",
    "TRUNCATE jm_test_running_log",
]

DROP_DDL = [
    "DROP TRIGGER IF EXISTS jm_test_running_trigger ON agent_tasks",
    "DROP FUNCTION IF EXISTS jm_test_log_running()",
    "DROP TABLE IF EXISTS jm_test_running_log",
]


@dataclass
class Round:
    """One round of work for every process: ``workers`` coroutines claim batches and hold each task."""

    workers: int = 10
    batch: int = 3
    hold_s: tuple[float, float] = (0.001, 0.01)
    until_empty: bool = True
    seconds: float = 0.0  # run at least this long (for rounds that change limits while running)
    seed: int = 0


async def _round(engine: Any, name: str, spec: Round) -> dict[str, Any]:
    from sqlalchemy import text

    from app.queue.claim import claim_monitoring_tasks
    from app.queue.lease import Lease, complete_task, fenced

    rng = random.Random(f"{spec.seed}-{name}")
    claimed = completed = 0
    started = time.monotonic()

    async def remaining() -> int:
        async with engine.connect() as conn:
            return int((await conn.execute(text(
                "SELECT count(*) FROM agent_tasks WHERE task_type <> 'llm_enrichment' "
                "AND task_status IN ('queued', 'retry_waiting', 'running')"))).scalar_one())

    async def worker(index: int) -> None:
        nonlocal claimed, completed
        while True:
            claims = await claim_monitoring_tasks(
                engine, [f"{name}/{index}/{n}" for n in range(rng.randint(1, spec.batch))], instance_id=name,
                supported_types=["initial_full_extraction", "incremental_discovery", "complete_reconciliation"])
            if not claims:
                if time.monotonic() - started < spec.seconds or (spec.until_empty and await remaining()):
                    await asyncio.sleep(rng.uniform(0.002, 0.02))
                    continue
                return
            claimed += len(claims)
            for claim in claims:
                await asyncio.sleep(rng.uniform(*spec.hold_s))
                lease = Lease(claim.task_id, claim.worker_id, claim.lease_token, claim.run_id)
                async with fenced(engine, lease) as conn:
                    await complete_task(conn, lease)
                completed += 1

    await asyncio.gather(*(worker(i) for i in range(spec.workers)))
    return {"name": name, "claimed": claimed, "completed": completed}


async def _serve(database_url: str, name: str, commands: Any, results: Any) -> None:
    from sqlalchemy.ext.asyncio import create_async_engine

    engine = create_async_engine(database_url, pool_size=10, max_overflow=20)
    loop = asyncio.get_running_loop()
    try:
        while True:
            spec = await loop.run_in_executor(None, commands.get)
            if spec is None:
                return
            try:
                results.put(await _round(engine, name, spec))
            except Exception as exc:  # reported to the test instead of hanging it
                results.put({"name": name, "error": f"{type(exc).__name__}: {exc}"})
    finally:
        await engine.dispose()


def _process_main(database_url: str, name: str, commands: Any, results: Any) -> None:
    asyncio.run(_serve(database_url, name, commands, results))


class ClaimProcesses:
    """``count`` long-lived claimer processes; each ``run`` sends one round to all of them."""

    def __init__(self, database_url: str, count: int = 3):
        context = mp.get_context("spawn")
        self.commands = [context.Queue() for _ in range(count)]
        self.results = context.Queue()
        self.processes = [context.Process(target=_process_main, args=(database_url, f"proc-{n}", q, self.results),
                                          daemon=True) for n, q in enumerate(self.commands)]
        for process in self.processes:
            process.start()

    def start_round(self, spec: Round) -> None:
        for q in self.commands:
            q.put(spec)

    def collect(self, timeout_s: float = 120) -> list[dict[str, Any]]:
        out = []
        deadline = time.monotonic() + timeout_s
        while len(out) < len(self.processes):
            try:
                out.append(self.results.get(timeout=max(0.1, deadline - time.monotonic())))
            except queue.Empty as exc:
                raise AssertionError(f"claimer processes did not finish: {out}") from exc
        errors = [r["error"] for r in out if "error" in r]
        assert not errors, errors
        return out

    def close(self) -> None:
        for q in self.commands:
            q.put(None)
        for process in self.processes:
            process.join(timeout=10)
            if process.is_alive():
                process.kill()
