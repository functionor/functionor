"""Feature: job-monitoring-framework, Properties 52 and 58, and the single-process Budget_Guard limits.

Property 52 (batch fits limits) validates Requirement 31.2.
Property 58 (reservation recovery) validates Requirements 32.4 and 32.5.
Property 57 across processes is in tests/concurrency/test_budget_processes.py.
"""

from __future__ import annotations

import json
from datetime import timedelta
from decimal import Decimal
from typing import Any

from hypothesis import given
from hypothesis import strategies as st
from sqlalchemy import text

from app.config.models import ModelLimits
from app.config.system_config import load_system_config
from app.enrichment.budget import BudgetExhausted, budget_month, read_usage, reserve_call, sweep_budget
from app.enrichment.service import LIMIT_SHARE, plan_batch
from app.llm.cost import estimate_cost
from tests import factories
from tests.conftest import reset_database
from tests.scan_support import rows

# --------------------------------------------------------------------------- Property 52

_limits = st.builds(ModelLimits, context_window=st.integers(4_000, 400_000), max_output_tokens=st.integers(500, 64_000),
                    price_input_per_mtok=st.decimals(0, 20, places=3), price_cached_input_per_mtok=st.decimals(0, 5, places=3),
                    price_output_per_mtok=st.decimals(0, 80, places=3),
                    tpm=st.one_of(st.none(), st.integers(5_000, 2_000_000)))


@given(sizes=st.lists(st.integers(1, 80_000), max_size=40), fixed=st.integers(50, 20_000), limits=_limits,
       out=st.integers(20, 6_000), batch_size=st.integers(1, 100),
       remaining_tokens=st.one_of(st.none(), st.integers(0, 3_000_000)),
       remaining_cost=st.one_of(st.none(), st.decimals(0, 5, places=4)))
def test_a_batch_fits_every_limit(sizes: list[int], fixed: int, limits: ModelLimits, out: int, batch_size: int,
                                  remaining_tokens: int | None, remaining_cost: Decimal | None) -> None:
    plan = plan_batch(fixed, sizes, limits, batch_size, out, remaining_tokens=remaining_tokens,
                      remaining_cost=remaining_cost)
    n = len(plan.chosen)
    assert sorted(plan.chosen + plan.later + plan.too_large) == list(range(len(sizes)))  # every job is placed once
    assert plan.chosen == sorted(plan.chosen)  # queue order
    assert n <= batch_size
    request_in = fixed + sum(sizes[i] for i in plan.chosen)
    assert plan.input_tokens == request_in and plan.output_tokens == n * out
    if n:
        assert request_in + n * out <= LIMIT_SHARE * limits.context_window
        assert n * out <= LIMIT_SHARE * limits.max_output_tokens
        assert limits.tpm is None or request_in + n * out <= limits.tpm
        assert remaining_tokens is None or request_in + n * out <= remaining_tokens
        assert remaining_cost is None or estimate_cost(limits, request_in, n * out) <= remaining_cost
    for i in plan.too_large:  # only jobs that cannot fit even alone are unresolved
        alone = fixed + sizes[i] + out
        assert alone > LIMIT_SHARE * limits.context_window or out > LIMIT_SHARE * limits.max_output_tokens or (
            limits.tpm is not None and alone > limits.tpm)
    fitting = [i for i in range(len(sizes)) if i not in plan.too_large]
    if fitting and not n:  # no batch although a job fits alone: only the budget can prevent it
        assert plan.budget_limited


# --------------------------------------------------------------------------- Budget_Guard limits, one process


PRICES = {"price_input_per_mtok": 2.5, "price_cached_input_per_mtok": 1.25, "price_output_per_mtok": 10}


async def _limits(db: Any, **values: Any) -> Any:
    """Set budget columns, and prices for the mock model (it is free by default), so that cost limits apply."""
    assignments = "".join(f"{k} = :{k}, " for k in values)
    async with db.begin() as conn:
        await conn.execute(text(f"""
            UPDATE system_config SET {assignments}
                   llm_settings = jsonb_set(llm_settings, ARRAY['models', llm_settings ->> 'model'],
                                            (llm_settings -> 'models' -> (llm_settings ->> 'model')) || CAST(:p AS jsonb)),
                   configuration_version = configuration_version + 1"""), {**values, "p": json.dumps(PRICES)})
        return await load_system_config(conn)


async def _reserve(db: Any, values: Any, tokens: int) -> str:
    try:
        async with db.begin() as conn:
            await reserve_call(conn, values, provider="mock", schema_version="1.0.0", items=[],
                               input_tokens=tokens // 2, output_tokens=tokens - tokens // 2, retry_count=0)
        return "ok"
    except BudgetExhausted as exc:
        return exc.reason


@given(requests=st.integers(0, 6), tokens=st.integers(1_000, 60_000), cost=st.decimals("0.01", "2", places=2),
       month=st.decimals("0.01", "5", places=2), in_flight=st.integers(1, 6),
       attempts=st.lists(st.integers(100, 30_000), min_size=1, max_size=12))
async def test_each_limit_rejects_the_reservation_that_would_exceed_it(db, requests: int, tokens: int,
                                                                       cost: Decimal, month: Decimal,
                                                                       in_flight: int, attempts: list[int]) -> None:
    await reset_database(db)
    values = await _limits(db, daily_llm_request_budget=requests, daily_llm_token_budget=tokens,
                           daily_llm_cost_budget=cost, monthly_llm_cost_budget=month, max_enrichment_workers=in_flight)
    limits = values.llm_settings.limits
    used = {"requests": 0, "tokens": 0, "cost": Decimal(0)}
    for attempt in attempts:  # reservations stay reserved: they are in flight as well
        c = estimate_cost(limits, attempt // 2, attempt - attempt // 2)
        expected = ("daily_request_budget" if used["requests"] + 1 > requests else
                    "daily_token_budget" if used["tokens"] + attempt > tokens else
                    "daily_cost_budget" if used["cost"] + c > cost else
                    "monthly_cost_budget" if used["cost"] + c > month else
                    "in_flight_limit" if used["requests"] >= in_flight else "ok")
        assert await _reserve(db, values, attempt) == expected
        if expected == "ok":
            used = {"requests": used["requests"] + 1, "tokens": used["tokens"] + attempt, "cost": used["cost"] + c}
    async with db.connect() as conn:
        usage = await read_usage(conn, values)
    assert (usage.requests, usage.tokens, usage.cost) == (used["requests"], used["tokens"], used["cost"])
    assert usage.requests <= requests and usage.tokens <= tokens and usage.cost <= min(cost, month)


async def test_the_monthly_budget_counts_earlier_days_of_the_month(db) -> None:
    values = await _limits(db, monthly_llm_cost_budget=Decimal("1.00"), daily_llm_cost_budget=Decimal("2.00"))
    async with db.begin() as conn:
        now = (await conn.execute(text("SELECT clock_timestamp()"))).scalar_one()
        start, _ = budget_month(now, values.llm_settings.budget_timezone)
        earlier = max(start + timedelta(hours=1), now - timedelta(days=1)) if now - start > timedelta(hours=2) else start
        await conn.execute(text("INSERT INTO llm_calls (provider, model, purpose, batch_size, schema_version, "
                                "estimated_cost, request_status, requested_at) VALUES ('mock', 'mock-structured-1', "
                                "'job_enrichment', 1, '1.0.0', 0.999, 'succeeded', :at)"), {"at": earlier})
    assert await _reserve(db, values, 20_000) == "monthly_cost_budget"  # 0.999 + 0.125 > 1.00, within the day


# --------------------------------------------------------------------------- Property 58

STATUSES = ("reserved", "sent", "succeeded", "failed", "uncertain", "released")


@given(calls=st.lists(st.tuples(st.sampled_from(STATUSES), st.integers(0, 1_500), st.integers(0, 5_000)),
                      max_size=12),
       ttl=st.integers(30, 600), grace=st.integers(30, 600), request_timeout=st.integers(10, 300))
async def test_the_sweeper_releases_abandoned_reservations_and_marks_lost_calls_uncertain(
        db, calls: list[tuple[str, int, int]], ttl: int, grace: int, request_timeout: int) -> None:
    await reset_database(db)
    async with db.begin() as conn:
        await conn.execute(text("UPDATE system_config SET request_timeout = make_interval(secs => :t), "
                                "llm_settings = llm_settings || jsonb_build_object('reservation_ttl_s', CAST(:ttl AS int), "
                                "'uncertain_grace_s', CAST(:g AS int)), configuration_version = configuration_version + 1"),
                           {"t": request_timeout, "ttl": ttl, "g": grace})
        graph = await factories.job_graph(conn)
        ids = []
        for status, age, tokens in calls:
            call = (await conn.execute(text("""
                INSERT INTO llm_calls (provider, model, purpose, batch_size, schema_version, input_tokens, output_tokens,
                                       estimated_cost, request_status, requested_at)
                VALUES ('mock', 'mock-structured-1', 'job_enrichment', 1, '1.0.0', :t, 0, :c, :s,
                        clock_timestamp() - make_interval(secs => :age))
             RETURNING id"""), {"t": tokens, "c": Decimal(tokens) / 1_000_000, "s": status, "age": age})).scalar_one()
            await conn.execute(text("INSERT INTO llm_call_items (llm_call_id, raw_job_id, job_id, correlation_id, "
                                    "batch_position, processing_status) VALUES (:c, :r, :j, :k, 0, :p)"),
                               {"c": call, "k": f"c-{call}", "r": graph["raw_job_id"], "j": graph["job_id"],
                                "p": "pending" if status in ("reserved", "sent") else "succeeded"})
            ids.append(call)
        values = await load_system_config(conn)
        before = await read_usage(conn, values)
    swept = await sweep_budget(db)
    found = dict(await rows(db, "SELECT id, request_status FROM llm_calls"))
    items = dict(await rows(db, "SELECT llm_call_id, processing_status FROM llm_call_items"))
    expected_released = expected_uncertain = 0
    released_tokens = 0
    for call, (status, age, tokens) in zip(ids, calls, strict=True):
        # a second of slack on each side: the sweep runs a moment after the rows were written
        if status == "reserved" and age > ttl + 1:
            assert found[call] == "released" and items[call] == "request_failed"
            expected_released += 1
            released_tokens += tokens
        elif status == "sent" and age > request_timeout + grace + 1:
            assert found[call] == "uncertain" and items[call] == "uncertain"  # still counted
            expected_uncertain += 1
        elif (status == "reserved" and age < ttl - 1) or (status == "sent" and age < request_timeout + grace - 1) or \
                status not in ("reserved", "sent"):
            assert found[call] == status
    assert swept["released"] >= expected_released and swept["uncertain"] >= expected_uncertain
    async with db.connect() as conn:
        after = await read_usage(conn, values)
    # released budget is available again; uncertain calls stay counted
    assert after.requests == before.requests - swept["released"]
    assert after.tokens <= before.tokens - released_tokens
