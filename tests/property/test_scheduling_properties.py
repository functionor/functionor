"""Feature: job-monitoring-framework, Properties 16, 17 and 19.

Property 16 (grid-based schedule calculation) validates Requirements 27.4, 28.7 and 4.7.
Property 17 (one task per Occurrence) validates Requirements 27.6, 4.2 and 28.1.
Property 19 (only active data schedules work) validates Requirement 4.1.
"""

from __future__ import annotations

import asyncio
from collections import Counter
from datetime import UTC, datetime, time, timedelta
from zoneinfo import ZoneInfo

from hypothesis import given
from hypothesis import strategies as st
from sqlalchemy import text

from app.manager.scheduler import scheduler_tick
from app.scheduling.grid import fixed_slots_between, next_fixed_slot, next_interval_slot
from tests import factories as f
from tests.conftest import reset_database

_instants = st.datetimes(min_value=datetime(2024, 1, 1), max_value=datetime(2030, 12, 31), timezones=st.just(UTC))
_zones = st.sampled_from(["UTC", "America/New_York", "Europe/Berlin", "Asia/Kolkata", "Australia/Lord_Howe",
                          "America/Santiago", "Pacific/Chatham"])
_times = st.times()


@given(anchor=_instants, interval_s=st.integers(60, 7 * 86400), elapsed_s=st.integers(-86400, 60 * 86400),
       micros=st.integers(0, 999_999))
def test_interval_slots_stay_on_the_grid(anchor: datetime, interval_s: int, elapsed_s: int, micros: int) -> None:
    now = anchor + timedelta(seconds=elapsed_s, microseconds=micros)
    following, missed = next_interval_slot(anchor, interval_s, now)
    step = timedelta(seconds=interval_s)
    if anchor > now:
        assert (following, missed) == (anchor, 0)
        return
    assert (following - anchor) % step == timedelta(0)
    assert following > now >= following - step
    assert missed == (now - anchor) // step  # grid slots in (anchor, now]


@given(local_time=_times, tz=_zones, after=_instants)
def test_fixed_slots_follow_local_wall_time(local_time: time, tz: str, after: datetime) -> None:
    following = next_fixed_slot(local_time, tz, after)
    zone = ZoneInfo(tz)
    assert following > after
    assert following - after <= timedelta(hours=26)
    assert next_fixed_slot(local_time, tz, following - timedelta(microseconds=1)) == following
    wall = following.astimezone(zone).replace(tzinfo=None)
    expected = datetime.combine(wall.date(), local_time)
    if wall != expected:  # only inside a daylight saving gap
        assert wall > expected
        assert (following - timedelta(seconds=1)).astimezone(zone).replace(tzinfo=None) < expected
    later = next_fixed_slot(local_time, tz, following)
    assert timedelta(hours=21) <= later - following <= timedelta(hours=27)


@given(local_time=_times, tz=_zones, start=_instants, days=st.integers(0, 20))
def test_missed_fixed_slots_are_counted(local_time: time, tz: str, start: datetime, days: int) -> None:
    occurrence = next_fixed_slot(local_time, tz, start)
    end = occurrence + timedelta(days=days, hours=1)
    assert fixed_slots_between(local_time, tz, occurrence, end) in (days, days + 1)
    assert fixed_slots_between(local_time, tz, occurrence, occurrence) == 0


async def _due_reminder(conn, source_id, reminder_type: str, interval: int, past_s: int):  # type: ignore[no-untyped-def]
    return (await conn.execute(text(
        "INSERT INTO reminders (source_id, reminder_type, schedule_type, interval_seconds, next_execution_at) "
        "VALUES (:s, :t, 'interval', :i, clock_timestamp() - make_interval(secs => :p)) RETURNING id"),
        {"s": source_id, "t": reminder_type, "i": interval, "p": past_s})).scalar_one()


_reminder_plan = st.lists(  # per Source: list of (reminder type, interval, seconds overdue)
    st.lists(st.tuples(st.sampled_from(["incremental_discovery", "complete_reconciliation",
                                        "description_verification"]),
                       st.sampled_from([60, 900, 3600, 86400]), st.integers(0, 86400 * 3)),
             min_size=1, max_size=3, unique_by=lambda r: (r[0], r[1])),
    min_size=1, max_size=6)


@given(plan=_reminder_plan, ticks=st.integers(1, 4))
async def test_each_occurrence_lands_in_exactly_one_task(engine, plan, ticks: int) -> None:  # type: ignore[no-untyped-def]
    await reset_database(engine)
    expected: dict[str, set[str]] = {}
    async with engine.begin() as conn:
        company = await f.company(conn)
        for reminders in plan:
            source = await f.source(conn, company)
            expected[str(source)] = {str(await _due_reminder(conn, source, *r)) for r in reminders}
    counts = await asyncio.gather(*(scheduler_tick(engine) for _ in range(ticks)))
    assert sum(counts) == sum(len(v) for v in expected.values())
    async with engine.connect() as conn:
        tasks = (await conn.execute(text(
            "SELECT source_id, execution_payload FROM agent_tasks WHERE task_status = 'queued'"))).all()
        reminders = (await conn.execute(text("SELECT status, next_execution_at > clock_timestamp() FROM reminders"))
                     ).all()
    keys = Counter(o["key"] for _, payload in tasks for o in payload["occurrences"])
    assert all(n == 1 for n in keys.values())
    assert Counter(str(s) for s, _ in tasks) == Counter({s: 1 for s in expected})
    for source, payload in tasks:
        assert {o["reminder_id"] for o in payload["occurrences"]} == expected[str(source)]
    assert all(status == "dispatched" and in_future for status, in_future in reminders)
    assert await scheduler_tick(engine) == 0  # nothing is dispatched twice


@given(flags=st.lists(st.tuples(st.booleans(), st.booleans(), st.booleans(), st.sampled_from(["active", "learning"])),
                      min_size=1, max_size=6))
async def test_only_active_reminders_of_active_sources_are_scheduled(engine, flags) -> None:  # type: ignore[no-untyped-def]
    await reset_database(engine)
    eligible = set()
    async with engine.begin() as conn:
        for company_active, source_active, reminder_active, status in flags:
            company = await f.company(conn)
            source = await f.source(conn, company, configuration_status=status)
            reminder = await _due_reminder(conn, source, "incremental_discovery", 3600, 10)
            await conn.execute(text("UPDATE companies SET is_active = :a WHERE id = :c"), {"a": company_active, "c": company})
            await conn.execute(text("UPDATE career_sources SET is_active = :a WHERE id = :s"), {"a": source_active, "s": source})
            await conn.execute(text("UPDATE reminders SET is_active = :a WHERE id = :r"), {"a": reminder_active, "r": reminder})
            if company_active and source_active and reminder_active and status == "active":
                eligible.add(str(source))
    await scheduler_tick(engine)
    async with engine.connect() as conn:
        scheduled = {str(s) for s in (await conn.execute(text("SELECT source_id FROM agent_tasks"))).scalars()}
    assert scheduled == eligible
