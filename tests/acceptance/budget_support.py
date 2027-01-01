"""Shared setup for the LLM budget scenarios (AC-15, AC-20, AC-27, AC-42, AC-43 and AC-48)."""

from __future__ import annotations

import json
from typing import Any

from sqlalchemy import text

from tests.enrichment_support import claim_batches, execute_batch

PRICES = {"price_input_per_mtok": 2.5, "price_cached_input_per_mtok": 1.25, "price_output_per_mtok": 10}


async def set_budget(engine: Any, prices: dict[str, float] | None = None, **columns: Any) -> None:
    """Set budget columns directly (the API path is exercised by the scenarios that raise a limit)."""
    assignments = "".join(f"{k} = :{k}, " for k in columns)
    price_sql = ("llm_settings = jsonb_set(llm_settings, ARRAY['models', llm_settings ->> 'model'], "
                 "(llm_settings -> 'models' -> (llm_settings ->> 'model')) || CAST(:p AS jsonb)), ") if prices else ""
    async with engine.begin() as conn:
        await conn.execute(text(f"UPDATE system_config SET {assignments}{price_sql}"
                                "configuration_version = configuration_version + 1"),
                           {**columns, "p": json.dumps(prices or {})})


async def run_enrichment_rounds(engine: Any, services: Any, *, rounds: int = 200, skip_waits: bool = False) -> int:
    """Claim and run enrichment batches with one worker until nothing is claimable. ``skip_waits`` also makes
    retry delays due; budget waits are never skipped. Returns the number of batches run."""
    batches = 0
    for _ in range(rounds):
        if skip_waits:
            async with engine.begin() as conn:
                await conn.execute(text("UPDATE agent_tasks SET available_at = clock_timestamp() "
                                        "WHERE task_type = 'llm_enrichment' AND task_status = 'retry_waiting'"))
        claims = await claim_batches(engine, 1)
        if not claims:
            return batches
        await execute_batch(engine, services, claims[0])
        batches += 1
    raise AssertionError("enrichment did not become idle")
