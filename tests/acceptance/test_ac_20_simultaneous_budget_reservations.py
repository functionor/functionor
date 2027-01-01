"""AC-20: Simultaneous budget reservations (Requirements 32.1 to 32.3).

Setup: N concurrent reservations against a remaining budget of K, with K less than N.
1. Exactly K reservations succeed.
2. Request, token and cost limits are each enforced.
3. Reserved plus used amounts never exceed any limit.

The same property across separate operating-system processes is Property 57 (tests/concurrency).
"""

from __future__ import annotations

import asyncio
from decimal import Decimal
from typing import Any

import pytest
from sqlalchemy import text

from app.config.system_config import load_system_config
from app.enrichment.budget import BudgetExhausted, read_usage, reserve_call
from tests.acceptance.budget_support import PRICES, set_budget

N, K = 24, 5
TOKENS = 10_000  # each request: 5,000 input and 5,000 output tokens, cost 0.0625 at the test prices
COST = Decimal("0.0625")


async def _attempt(db: Any, values: Any) -> str:
    try:
        async with db.begin() as conn:
            await reserve_call(conn, values, provider="mock", schema_version="1.0.0", items=[],
                               input_tokens=TOKENS // 2, output_tokens=TOKENS // 2, retry_count=0)
        return "accepted"
    except BudgetExhausted as exc:
        return exc.reason


@pytest.mark.parametrize(("limit", "columns"), [
    ("daily_request_budget", {"daily_llm_request_budget": K + 2}),  # two requests already used
    ("daily_token_budget", {"daily_llm_token_budget": (K + 2) * TOKENS + TOKENS // 2}),
    ("daily_cost_budget", {"daily_llm_cost_budget": COST * (K + 2) + COST / 2}),
])
async def test_ac_20_exactly_the_remaining_reservations_succeed(db, limit: str, columns: dict[str, Any]) -> None:
    await set_budget(db, prices=PRICES, max_enrichment_workers=N + 5, **columns)
    async with db.begin() as conn:
        values = await load_system_config(conn)
        for _ in range(2):  # earlier usage of the same budget day
            await conn.execute(text("INSERT INTO llm_calls (provider, model, purpose, batch_size, schema_version, "
                                    "input_tokens, output_tokens, estimated_cost, request_status) VALUES ('mock', "
                                    "'mock-structured-1', 'job_enrichment', 1, '1.0.0', :i, :o, :c, 'succeeded')"),
                               {"i": TOKENS // 2, "o": TOKENS // 2, "c": COST})
    outcomes = await asyncio.gather(*(_attempt(db, values) for _ in range(N)))
    # 1. exactly K of the N concurrent reservations succeed, and 2. the others name the limit that stopped them
    assert outcomes.count("accepted") == K
    assert set(outcomes) - {"accepted"} == {limit}
    # 3. reserved plus used never exceeds any limit
    async with db.connect() as conn:
        usage = await read_usage(conn, values)
    assert usage.requests == K + 2 <= values.daily_llm_request_budget
    assert usage.tokens == (K + 2) * TOKENS <= values.daily_llm_token_budget
    assert usage.cost == COST * (K + 2) <= values.daily_llm_cost_budget
