"""Feature: job-monitoring-framework, Properties 1, 2, 5 and 6.

Property 1 (global monitoring limit) validates Requirements 7.1, 7.2, 9.3 and 42.3.
Property 2 (one active task per Source) validates Requirements 4.4, 9.3 and 28.5.
Property 5 (lowered limit blocks new claims only) validates Requirement 7.6.
Property 6 (capacity arithmetic and worker reuse) validates Requirements 5.6, 5.7 and 7.3.
"""

from __future__ import annotations

import asyncio
import itertools

from hypothesis import given
from hypothesis import strategies as st
from sqlalchemy import text

from app.agents.capacity import Autoscaler, available_capacity
from app.queue.claim import claim_monitoring_tasks
from app.queue.lease import Lease, complete_task, fenced, release_task
from app.queue.recovery import recover_expired_leases
from app.queue.tasks import upsert_waiting_task
from tests import factories as f
from tests.conftest import reset_database

TYPES = ["incremental_discovery", "complete_reconciliation", "initial_full_extraction"]
_ids = itertools.count()


def _workers(n: int) -> list[str]:
    return [f"prop/{next(_ids)}" for _ in range(n)]


async def _counts(engine) -> tuple[int, int, int]:  # type: ignore[no-untyped-def]
    async with engine.connect() as conn:
        row = (await conn.execute(text("""
            SELECT count(*) FILTER (WHERE task_status = 'running'),
                   coalesce(max(r) FILTER (WHERE TRUE), 0), coalesce(max(w), 0)
              FROM agent_tasks,
                   LATERAL (SELECT count(*) AS r FROM agent_tasks x WHERE x.source_id = agent_tasks.source_id
                            AND x.task_status = 'running') rr,
                   LATERAL (SELECT count(*) AS w FROM agent_tasks y WHERE y.source_id = agent_tasks.source_id
                            AND y.task_status IN ('queued', 'retry_waiting')) ww"""))).one()
    return int(row[0]), int(row[1]), int(row[2])


async def _set_max(engine, value: int) -> None:  # type: ignore[no-untyped-def]
    async with engine.begin() as conn:
        await conn.execute(text("UPDATE system_config SET max_agents = :m, min_agents = 0"), {"m": value})


@given(max_agents=st.integers(0, 12), tasks=st.integers(0, 20),
       offers=st.lists(st.integers(1, 8), min_size=1, max_size=5))
async def test_concurrent_claims_never_exceed_the_limit(engine, max_agents: int, tasks: int, offers: list[int]) -> None:
    await reset_database(engine)
    await _set_max(engine, max_agents)
    async with engine.begin() as conn:
        await f.sources_with_tasks(conn, tasks)
    results = await asyncio.gather(*(claim_monitoring_tasks(engine, _workers(n), instance_id="prop",
                                                            supported_types=TYPES) for n in offers))
    claimed = [c for batch in results for c in batch]
    running, per_source_running, _ = await _counts(engine)
    assert running == len(claimed) == min(tasks, max_agents, sum(offers))
    assert per_source_running <= 1
    assert len({c.source_id for c in claimed}) == len(claimed)
    assert len({c.worker_id for c in claimed}) == len(claimed)
    for batch, n in zip(results, offers, strict=True):
        assert len(batch) <= n


_ops = st.lists(st.one_of(
    st.tuples(st.just("claim"), st.integers(1, 6)),
    st.tuples(st.just("complete"), st.integers(0, 50)),
    st.tuples(st.just("release"), st.integers(0, 50)),
    st.tuples(st.just("expire"), st.integers(0, 50)),
    st.tuples(st.just("recover"), st.just(0)),
    st.tuples(st.just("schedule"), st.integers(0, 50)),
), min_size=1, max_size=25)


@given(max_agents=st.integers(1, 6), sources=st.integers(1, 8), ops=_ops)
async def test_limits_and_source_exclusivity_hold_under_any_interleaving(engine, max_agents: int, sources: int,
                                                                         ops) -> None:  # type: ignore[no-untyped-def]
    await reset_database(engine)
    await _set_max(engine, max_agents)
    async with engine.begin() as conn:
        pairs = await f.sources_with_tasks(conn, sources)
    source_ids = [s for s, _ in pairs]
    held: list[Lease] = []
    for op, arg in ops:
        if op == "claim":
            for c in await claim_monitoring_tasks(engine, _workers(arg), instance_id="prop", supported_types=TYPES):
                held.append(Lease(c.task_id, c.worker_id, c.lease_token, c.run_id))
        elif op in ("complete", "release", "expire") and held:
            lease = held.pop(arg % len(held))
            if op == "complete":
                try:
                    async with fenced(engine, lease) as conn:
                        await complete_task(conn, lease)
                except Exception:  # an expired lease may already have been recovered
                    pass
            elif op == "release":
                try:
                    await release_task(engine, lease)
                except Exception:
                    pass
            else:
                async with engine.begin() as conn:
                    await conn.execute(text("UPDATE agent_tasks SET lease_expires_at = clock_timestamp() - "
                                            "interval '1 second' WHERE id = :t AND task_status = 'running'"),
                                       {"t": lease.task_id})
        elif op == "recover":
            await recover_expired_leases(engine)
        elif op == "schedule":
            async with engine.begin() as conn:
                await upsert_waiting_task(conn, source_id=source_ids[arg % len(source_ids)], operations=["discover"],
                                          origin="test")
        running, per_source_running, per_source_waiting = await _counts(engine)
        assert running <= max_agents
        assert per_source_running <= 1 and per_source_waiting <= 1


@given(running=st.integers(2, 8), lower_by=st.integers(1, 7), waiting=st.integers(1, 5))
async def test_lowering_the_limit_blocks_claims_but_keeps_running_tasks(engine, running: int, lower_by: int,
                                                                         waiting: int) -> None:
    await reset_database(engine)
    await _set_max(engine, running)
    async with engine.begin() as conn:
        await f.sources_with_tasks(conn, running + waiting)
    claims = await claim_monitoring_tasks(engine, _workers(running), instance_id="prop", supported_types=TYPES)
    assert len(claims) == running
    new_max = max(0, running - lower_by)
    await _set_max(engine, new_max)
    assert await claim_monitoring_tasks(engine, _workers(5), instance_id="prop", supported_types=TYPES) == []
    assert (await _counts(engine))[0] == running  # nothing running was cancelled
    finished = running - new_max + 1 if new_max < running else 0
    for claim in claims[:finished]:
        lease = Lease(claim.task_id, claim.worker_id, claim.lease_token, claim.run_id)
        async with fenced(engine, lease) as conn:
            await complete_task(conn, lease)
    again = await claim_monitoring_tasks(engine, _workers(5), instance_id="prop", supported_types=TYPES)
    assert len(again) == (1 if new_max > 0 else 0)
    assert (await _counts(engine))[0] <= max(new_max, running - finished)


@given(configured=st.integers(0, 200), running=st.integers(0, 200), local=st.integers(0, 120),
       existing=st.integers(0, 120), available=st.integers(0, 120), gates=st.booleans(),
       browser_slots=st.one_of(st.none(), st.integers(0, 4)), needs_browser=st.booleans())
def test_capacity_is_the_minimum_of_the_limits(configured: int, running: int, local: int, existing: int,
                                               available: int, gates: bool, browser_slots, needs_browser: bool) -> None:  # type: ignore[no-untyped-def]
    available = min(available, existing)
    value = available_capacity(configured_maximum=configured, running_tasks=running, local_limit=local,
                               existing_workers=existing, available_workers=available, gates_open=gates,
                               browser_slots=browser_slots, needs_browser=needs_browser)
    assert 0 <= value <= max(0, configured - running)
    assert value <= max(0, local - existing) + available
    if not gates:
        assert value <= available
    if needs_browser and browser_slots is not None:
        assert value <= browser_slots


@given(existing=st.integers(0, 120), available=st.integers(0, 120), limit=st.integers(0, 120), gates=st.booleans(),
       step=st.integers(1, 20))
def test_idle_workers_are_reused_before_new_ones_are_created(existing: int, available: int, limit: int, gates: bool,
                                                             step: int) -> None:
    scaler = Autoscaler(scale_up_step=step, scale_up_cooldown_s=0)
    allowance = scaler.creation_allowance(existing=existing, available=min(available, existing), limit=limit,
                                          gates_open=gates)
    if min(available, existing) > 0 or not gates:
        assert allowance == 0
    assert existing + allowance <= max(existing, limit)
    assert allowance <= step
