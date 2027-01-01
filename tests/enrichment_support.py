"""Helpers for enrichment tests: claim and run enrichment batches with a scripted MockProvider."""

from __future__ import annotations

import asyncio
import uuid
from typing import Any

from sqlalchemy import text

from app.agents.handlers import build_services
from app.agents.runtime import TaskContext
from app.agents.worker import WorkerAgent
from app.enrichment.claim import claim_enrichment_batches
from app.enrichment.progress import mark_fully_processed
from app.enrichment.service import run_enrichment
from app.llm.mock import MockProvider, MockScript
from app.queue.claim import Claim
from app.queue.lease import Lease


def enrichment_services(engine: Any, settings: Any, provider: MockProvider | None = None) -> dict[str, Any]:
    return build_services(engine, settings, providers={"mock": provider or MockProvider()})


async def execute_batch(engine: Any, services: dict[str, Any], claim: Claim) -> None:
    worker = WorkerAgent(claim.worker_id)
    worker.ready()
    worker.assign(claim)
    lease = Lease(claim.task_id, claim.worker_id, claim.lease_token, None, batch=claim.batch)
    try:
        await run_enrichment(TaskContext(claim, lease, worker, engine, services))
    finally:
        worker.finish()


async def claim_batches(engine: Any, workers: int = 1, batch_size: int | None = None) -> list[Claim]:
    return await claim_enrichment_batches(engine, [f"test-host/1/e{uuid.uuid4().hex[:6]}" for _ in range(workers)],
                                          instance_id="test-host/1", batch_size=batch_size)


async def make_retries_due(engine: Any) -> None:
    """Skip retry backoff delays, so that a test does not wait for them."""
    async with engine.begin() as conn:
        await conn.execute(text("UPDATE agent_tasks SET available_at = clock_timestamp() "
                                "WHERE task_type = 'llm_enrichment' AND task_status = 'retry_waiting'"))


async def drain(engine: Any, services: dict[str, Any], *, workers: int = 3, rounds: int = 100,
                skip_backoff: bool = True) -> int:
    """Claim and run enrichment batches until none is claimable. Returns the number of batches run."""
    batches = 0
    for _ in range(rounds):
        if skip_backoff:
            await make_retries_due(engine)
        claims = await claim_batches(engine, workers)
        if not claims:
            return batches
        await asyncio.gather(*(execute_batch(engine, services, claim) for claim in claims))
        batches += len(claims)
    raise AssertionError("enrichment did not become idle")


async def fully_processed(engine: Any) -> list[int]:
    async with engine.begin() as conn:
        return await mark_fully_processed(conn)


__all__ = ["MockProvider", "MockScript", "claim_batches", "drain", "enrichment_services", "execute_batch",
           "fully_processed", "make_retries_due"]
