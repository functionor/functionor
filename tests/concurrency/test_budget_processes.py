"""Feature: job-monitoring-framework, Property 57: Budget is never exceeded (separate processes).

Property 57 validates Requirements 32.1, 32.2 and 32.3: for any set of concurrent reservations from several
operating-system processes, the accepted reservations plus recorded usage never exceed the daily request, token or
cost limit or the in-flight limit, and a rejected reservation sends no request.
"""

from __future__ import annotations

import json
from decimal import Decimal

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from sqlalchemy import text

from tests.concurrency.budget_harness import DROP_DDL, LOG_DDL, BudgetProcesses, BudgetRound
from tests.conftest import reset_database

PRICES = {"price_input_per_mtok": 2.5, "price_cached_input_per_mtok": 1.25, "price_output_per_mtok": 10}


@pytest.fixture(scope="module")
def budget_processes(migrated_url: str):  # type: ignore[no-untyped-def]
    processes = BudgetProcesses(migrated_url, count=3)
    yield processes
    processes.close()


@pytest.fixture
async def budget_log(engine):  # type: ignore[no-untyped-def]
    async with engine.begin() as conn:
        for statement in LOG_DDL:
            await conn.execute(text(statement))
    yield engine
    async with engine.begin() as conn:
        for statement in DROP_DDL:
            await conn.execute(text(statement))


@settings(deadline=None)
@given(requests=st.integers(1, 40), tokens=st.integers(5_000, 400_000), cost=st.decimals("0.05", "3", places=2),
       monthly=st.decimals("0.05", "3", places=2), in_flight=st.integers(1, 6), workers=st.integers(1, 5),
       attempts=st.integers(1, 8), seed=st.integers(0, 2**16))
async def test_concurrent_reservations_never_exceed_any_limit(budget_log, budget_processes, requests: int, tokens: int,
                                                              cost: Decimal, monthly: Decimal, in_flight: int,
                                                              workers: int, attempts: int, seed: int) -> None:
    db = budget_log
    await reset_database(db)
    async with db.begin() as conn:
        await conn.execute(text("""
            UPDATE system_config
               SET daily_llm_request_budget = :r, daily_llm_token_budget = :t, daily_llm_cost_budget = :c,
                   monthly_llm_cost_budget = :m, max_enrichment_workers = :f,
                   llm_settings = jsonb_set(llm_settings, ARRAY['models', llm_settings ->> 'model'],
                                            (llm_settings -> 'models' -> (llm_settings ->> 'model')) || CAST(:p AS jsonb)),
                   configuration_version = configuration_version + 1"""),
                           {"r": requests, "t": tokens, "c": cost, "m": monthly, "f": in_flight,
                            "p": json.dumps(PRICES)})
        await conn.execute(text("TRUNCATE jm_test_budget_log"))
    results = budget_processes.run(BudgetRound(workers=workers, attempts=attempts, seed=seed))
    async with db.connect() as conn:
        high = (await conn.execute(text(
            "SELECT coalesce(max(in_flight), 0), coalesce(max(requests), 0), coalesce(max(tokens), 0), "
            "coalesce(max(cost), 0) FROM jm_test_budget_log"))).one()
        calls = (await conn.execute(text("SELECT count(*) FROM llm_calls"))).scalar_one()
        never_reserved = (await conn.execute(text(
            "SELECT count(*) FROM llm_calls WHERE request_status = 'sent' AND completed_at IS NULL"))).scalar_one()
    accepted = sum(r["accepted"] for r in results)
    # the exact high-water marks after every statement, from the trigger
    assert high[0] <= in_flight
    assert high[1] <= requests
    assert high[2] <= tokens
    assert Decimal(high[3]) <= min(cost, monthly)
    # a rejected reservation leaves no call row, so nothing can be sent for it
    assert calls == accepted and never_reserved == 0
    assert sum(r["rejected"] for r in results) + accepted == 3 * workers * attempts
