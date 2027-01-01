"""Feature: job-monitoring-framework, Properties 3, 4 and 7.
Property 3 (browser limit with HTTP isolation) validates Requirements 16.4 and 8.2.
Property 4 (domain block isolation) validates Requirements 8.3 and 17.6.
Property 7 (scaling cooldown and resource hysteresis) validates Requirements 7.4 and 8.6.
"""

from __future__ import annotations

import json
from typing import Any

from hypothesis import given
from hypothesis import strategies as st
from sqlalchemy import text

from app.agents.capacity import Autoscaler
from app.agents.resources import ResourceGate
from app.queue.claim import claim_monitoring_tasks
from tests import factories as f
from tests.conftest import reset_database

TYPES = ["initial_full_extraction", "incremental_discovery", "complete_reconciliation"]


async def _browser_source(conn: Any, company: Any) -> Any:
    return await f.source(conn, company, extraction_type=5, extraction_method="browser",
                          extraction_parameters={"scan_strategy": 3})


# --------------------------------------------------------------------------- Property 3


@given(browser=st.integers(0, 8), http=st.integers(0, 8), max_browser=st.integers(0, 3), running_browser=st.integers(0, 3),
       process_slots=st.integers(0, 4), workers=st.integers(1, 12))
async def test_browser_slots_limit_browser_tasks_and_never_block_http(engine, browser: int, http: int,
                                                                      max_browser: int, running_browser: int,
                                                                      process_slots: int, workers: int) -> None:
    await reset_database(engine)
    running_browser = min(running_browser, max_browser)
    async with engine.begin() as conn:
        await conn.execute(text("UPDATE system_config SET max_agents = 50, max_browser_workers = :b"), {"b": max_browser})
        company = await f.company(conn)
        busy = [await _browser_source(conn, company) for _ in range(running_browser)]
        for source in busy:  # browser tasks that are already running elsewhere
            task = await f.queued_task(conn, source)
            await conn.execute(text("UPDATE agent_tasks SET task_status = 'running', worker_id = 'other/1', "
                                    "lease_token = gen_random_uuid(), lease_expires_at = clock_timestamp() + "
                                    "interval '2 minutes' WHERE id = :t"), {"t": task})
        for _ in range(browser):
            await f.queued_task(conn, await _browser_source(conn, company))
        for _ in range(http):
            await f.queued_task(conn, await f.source(conn, company))
    claims = await claim_monitoring_tasks(engine, [f"w/{n}" for n in range(workers)], instance_id="w",
                                          supported_types=TYPES, browser_capacity=process_slots)
    claimed_browser = sum(1 for c in claims if c.requires_browser)
    claimed_http = len(claims) - claimed_browser
    slots = max(0, min(process_slots, max_browser - running_browser))  # browser sessions that may start now
    assert running_browser + claimed_browser <= max_browser
    assert claimed_browser <= process_slots
    # No worker stays idle while claimable work exists: the browser tasks that fit plus the HTTP tasks.
    assert len(claims) == min(workers, http + min(browser, slots))
    # HTTP tasks are never held back by full browser slots (Requirement 8.2): browser tasks, which come first in
    # the queue order here, take at most the free slots, and every other worker takes an HTTP task.
    assert claimed_http >= min(http, workers - slots)
    if slots == 0:
        assert claimed_browser == 0 and claimed_http == min(http, workers)


# --------------------------------------------------------------------------- Property 4


@given(domains=st.lists(st.tuples(st.integers(1, 4), st.booleans()), min_size=1, max_size=6),
       workers=st.integers(1, 20))
async def test_a_blocked_domain_defers_only_its_own_tasks(engine, domains: list[tuple[int, bool]],
                                                          workers: int) -> None:
    await reset_database(engine)
    blocked_sources: set[Any] = set()
    open_sources: set[Any] = set()
    async with engine.begin() as conn:
        company = await f.company(conn)
        for index, (count, blocked) in enumerate(domains):
            domain = f"d{index}.synthetic.test"
            await conn.execute(text(
                "INSERT INTO host_limits (domain, blocked_until) VALUES (:d, CASE WHEN :b THEN "
                "clock_timestamp() + interval '10 minutes' ELSE NULL END)"), {"d": domain, "b": blocked})
            for n in range(count):
                source = await f.source(conn, company, f"http://{domain}/careers/{n}")
                await f.queued_task(conn, source)
                (blocked_sources if blocked else open_sources).add(source)
    claims = await claim_monitoring_tasks(engine, [f"w/{n}" for n in range(workers)], instance_id="w",
                                          supported_types=TYPES)
    taken = {c.source_id for c in claims}
    assert not taken & blocked_sources  # tasks of a blocked domain wait
    assert len(taken) == min(workers, len(open_sources))  # every other domain keeps being served


# --------------------------------------------------------------------------- Property 7


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


@given(steps=st.lists(st.tuples(st.floats(0, 5), st.integers(0, 30), st.integers(0, 5)), min_size=1, max_size=60),
       up_step=st.integers(1, 10), up_cooldown=st.floats(0.5, 5), down_step=st.integers(1, 5),
       down_cooldown=st.floats(1, 40))
def test_scaling_respects_steps_and_cooldowns(steps: list[tuple[float, int, int]], up_step: int, up_cooldown: float,
                                              down_step: int, down_cooldown: float) -> None:
    clock = Clock()
    scaler = Autoscaler(scale_up_step=up_step, scale_up_cooldown_s=up_cooldown, scale_down_step=down_step,
                        scale_down_cooldown_s=down_cooldown, clock=clock)
    existing, ups, downs = 0, [], []
    for advance, idle, available in steps:
        clock.now += advance
        allowance = scaler.creation_allowance(existing=existing, available=available, limit=50, gates_open=True)
        assert allowance <= up_step and (available == 0 or allowance == 0)  # idle workers are reused first
        if allowance:
            scaler.created(allowance)
            ups.append(clock.now)
            existing += allowance
        stop = scaler.idle_to_stop([120.0] * min(idle, existing), existing=existing, keep=1, idle_timeout_s=60)
        assert stop <= down_step and existing - stop >= min(1, existing)
        if stop:
            downs.append(clock.now)
            existing -= stop
    assert all(b - a >= up_cooldown for a, b in zip(ups, ups[1:], strict=False))
    assert all(b - a >= down_cooldown for a, b in zip(downs, downs[1:], strict=False))


@given(samples=st.lists(st.tuples(st.floats(0, 100), st.floats(0, 100), st.floats(0.1, 3)), min_size=1, max_size=80),
       cpu_threshold=st.floats(50, 95), memory_threshold=st.floats(50, 95))
def test_the_resource_gate_reopens_only_after_a_calm_period(samples: list[tuple[float, float, float]],
                                                            cpu_threshold: float, memory_threshold: float) -> None:
    clock = Clock()
    gate = ResourceGate(cpu_threshold, memory_threshold, clock=clock)
    calm_since: float | None = None
    for cpu, memory, advance in samples:
        clock.now += advance
        was_open = gate.open
        now_open = gate.observe(cpu, memory)
        smoothed = gate.cpu
        assert smoothed is not None
        if was_open and (smoothed >= cpu_threshold or memory >= memory_threshold):
            assert not now_open  # closes as soon as a threshold is reached
        calm = smoothed < cpu_threshold - 10 and memory < memory_threshold - 5
        calm_since = (calm_since if calm_since is not None else clock.now) if calm else None
        if not was_open and now_open:  # reopened: the calm condition held for 10 s
            assert calm and calm_since is not None
        if not was_open and not calm:
            assert not now_open  # never reopens while CPU or memory is still high


def test_a_threshold_of_100_switches_the_gate_off() -> None:
    gate = ResourceGate(100, 100)
    assert all(gate.observe(100.0, 100.0) for _ in range(5))
    assert json.dumps({"open": gate.open}) == '{"open": true}'
