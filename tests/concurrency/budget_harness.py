"""Multi-process Budget_Guard harness: separate operating-system processes reserve LLM budget concurrently, as
several enrichment Worker_Runtime processes would (Property 57). A statement-level trigger on ``llm_calls`` records
the counted requests, tokens and cost and the calls in flight after every statement, so the test sees the exact
high-water marks instead of sampling them.
"""

from __future__ import annotations

import asyncio
import multiprocessing as mp
import queue
import random
import time
from dataclasses import dataclass
from typing import Any

LOG_DDL = [
    """CREATE TABLE IF NOT EXISTS jm_test_budget_log (
           id bigserial PRIMARY KEY, in_flight int NOT NULL, requests int NOT NULL, tokens bigint NOT NULL,
           cost numeric NOT NULL)""",
    """CREATE OR REPLACE FUNCTION jm_test_log_budget() RETURNS trigger LANGUAGE plpgsql AS $$
       BEGIN
         INSERT INTO jm_test_budget_log (in_flight, requests, tokens, cost)
         SELECT count(*) FILTER (WHERE request_status IN ('reserved', 'sent')),
                count(*) FILTER (WHERE request_status <> 'released'),
                coalesce(sum(input_tokens + output_tokens) FILTER (WHERE request_status <> 'released'), 0),
                coalesce(sum(estimated_cost) FILTER (WHERE request_status <> 'released'), 0)
           FROM llm_calls;
         RETURN NULL;
       END $$""",
    "DROP TRIGGER IF EXISTS jm_test_budget_trigger ON llm_calls",
    """CREATE TRIGGER jm_test_budget_trigger AFTER INSERT OR UPDATE ON llm_calls
       FOR EACH STATEMENT EXECUTE FUNCTION jm_test_log_budget()""",
    "TRUNCATE jm_test_budget_log",
]
DROP_DDL = ["DROP TRIGGER IF EXISTS jm_test_budget_trigger ON llm_calls", "DROP FUNCTION IF EXISTS jm_test_log_budget()",
            "DROP TABLE IF EXISTS jm_test_budget_log"]


@dataclass
class BudgetRound:
    workers: int = 4
    attempts: int = 5  # reservations each worker tries
    tokens: tuple[int, int] = (500, 20_000)
    hold_s: tuple[float, float] = (0.001, 0.01)  # time between sending and the response
    seed: int = 0


async def _round(engine: Any, name: str, spec: BudgetRound) -> dict[str, Any]:
    from sqlalchemy import text

    from app.config.system_config import load_system_config
    from app.enrichment.budget import BudgetExhausted, mark_sent, release_call, reserve_call
    from app.llm.cost import estimate_cost

    rng = random.Random(f"{spec.seed}-{name}")
    async with engine.connect() as conn:
        values = await load_system_config(conn)
    limits = values.llm_settings.limits
    counts = {"name": name, "accepted": 0, "rejected": 0, "sent": 0, "released": 0, "rejected_sent": 0}

    async def worker(index: int) -> None:
        for _ in range(spec.attempts):
            total = rng.randint(*spec.tokens)
            inp, out = total // 2, total - total // 2
            try:
                async with engine.begin() as conn:
                    reservation = await reserve_call(conn, values, provider="mock", schema_version="1.0.0",
                                                     items=[], input_tokens=inp, output_tokens=out, retry_count=0)
            except BudgetExhausted:
                counts["rejected"] += 1  # a rejected reservation sends nothing (there is no call row to send)
                await asyncio.sleep(rng.uniform(0.0005, 0.003))
                continue
            counts["accepted"] += 1
            fate = rng.choice(["succeeded", "failed", "uncertain", "released"])
            if fate == "released":
                async with engine.begin() as conn:
                    await release_call(conn, reservation.call_id, "test")
                counts["released"] += 1
                continue
            if not await mark_sent(engine, reservation.call_id):
                continue
            counts["sent"] += 1
            await asyncio.sleep(rng.uniform(*spec.hold_s))
            used_in, used_out = rng.randint(0, inp), rng.randint(0, out)  # the provider's usage never exceeds it
            async with engine.begin() as conn:
                await conn.execute(text(
                    "UPDATE llm_calls SET request_status = :s, input_tokens = :i, output_tokens = :o, "
                    "estimated_cost = :c, completed_at = clock_timestamp() WHERE id = :id"),
                    {"s": fate, "i": used_in, "o": used_out, "c": estimate_cost(limits, used_in, used_out),
                     "id": reservation.call_id})

    await asyncio.gather(*(worker(i) for i in range(spec.workers)))
    return counts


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


class BudgetProcesses:
    """``count`` long-lived reserving processes; each ``run`` sends one round to all of them."""

    def __init__(self, database_url: str, count: int = 3):
        context = mp.get_context("spawn")
        self.commands = [context.Queue() for _ in range(count)]
        self.results = context.Queue()
        self.processes = [context.Process(target=_process_main, args=(database_url, f"bproc-{n}", q, self.results),
                                          daemon=True) for n, q in enumerate(self.commands)]
        for process in self.processes:
            process.start()

    def run(self, spec: BudgetRound, timeout_s: float = 120) -> list[dict[str, Any]]:
        for q in self.commands:
            q.put(spec)
        out = []
        deadline = time.monotonic() + timeout_s
        while len(out) < len(self.processes):
            try:
                out.append(self.results.get(timeout=max(0.1, deadline - time.monotonic())))
            except queue.Empty as exc:
                raise AssertionError("budget processes did not finish the round") from exc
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
