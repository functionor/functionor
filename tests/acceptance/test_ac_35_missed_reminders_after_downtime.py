"""AC-35: Missed reminders after downtime (Requirements 28.7, 27.4 and 27.5)."""

from __future__ import annotations

from datetime import UTC, datetime, time, timedelta
from zoneinfo import ZoneInfo

from sqlalchemy import text

from app.manager.scheduler import scheduler_tick
from app.scheduling.grid import fixed_slots_between, next_fixed_slot
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.occurrence_support import due_reminder
from tests.scan_support import create_source, rows


async def test_ac_35_an_hourly_reminder_runs_once_after_ten_hours_of_downtime(db, synthetic_web) -> None:
    source = await create_source(db, synthetic_web, Site(make_jobs(3)))
    reminder = await due_reminder(db, source.source_id, "complete_reconciliation", seconds_ago=10 * 3600 + 120)
    (slot,) = (await rows(db, "SELECT next_execution_at FROM reminders"))[0]
    # 1. After 10 hours of downtime, the hourly reminder runs once, as a catch-up.
    assert await scheduler_tick(db) == 1
    assert await scheduler_tick(db) == 0
    (payload,), = await rows(db, "SELECT execution_payload FROM agent_tasks")
    occurrence, = payload["occurrences"]
    assert occurrence["reminder_id"] == reminder
    # 2. The missed count is recorded: the 10 slots after the one that fired.
    assert occurrence["missed_count"] == 10
    # 3. The next Occurrence is on the original grid, the first slot after now.
    (next_at, last_at), = await rows(db, "SELECT next_execution_at, last_execution_at FROM reminders")
    assert last_at == slot and next_at - slot == timedelta(hours=11)
    async with db.connect() as conn:
        now = (await conn.execute(text("SELECT clock_timestamp()"))).scalar_one()
    assert now < next_at <= now + timedelta(hours=1)


async def test_ac_35_fixed_local_times_are_caught_up_across_daylight_saving_changes(db, synthetic_web) -> None:
    source = await create_source(db, synthetic_web, Site(make_jobs(3)))
    async with db.begin() as conn:  # daily at 02:30 New York time, last due three days ago
        start = (await conn.execute(text("SELECT clock_timestamp() - interval '3 days'"))).scalar_one()
        slot = next_fixed_slot(time(2, 30), "America/New_York", start)
        await conn.execute(text(
            "INSERT INTO reminders (source_id, reminder_type, schedule_type, scheduled_local_time, timezone, "
            "next_execution_at) VALUES (:s, 'incremental_discovery', 'fixed_time', '02:30', 'America/New_York', :n)"),
            {"s": source.source_id, "n": slot})
    assert await scheduler_tick(db) == 1
    (payload,), = await rows(db, "SELECT execution_payload FROM agent_tasks")
    (next_at,), = await rows(db, "SELECT next_execution_at FROM reminders")
    async with db.connect() as conn:
        now = (await conn.execute(text("SELECT clock_timestamp()"))).scalar_one()
    assert payload["occurrences"][0]["missed_count"] == fixed_slots_between(time(2, 30), "America/New_York", slot, now)
    assert next_at == next_fixed_slot(time(2, 30), "America/New_York", now)
    # 4. Across daylight saving changes the grid keeps the local wall time: 02:30 does not exist on
    # 8 March 2026 in New York (it maps to the end of the gap) and occurs twice on 1 November (the first one).
    zone = ZoneInfo("America/New_York")
    spring = next_fixed_slot(time(2, 30), "America/New_York", datetime(2026, 3, 7, 12, tzinfo=UTC))
    assert spring.astimezone(zone).replace(tzinfo=None) == datetime(2026, 3, 8, 3, 0)
    autumn = next_fixed_slot(time(1, 30), "America/New_York", datetime(2026, 10, 31, 12, tzinfo=UTC))
    assert autumn == datetime(2026, 11, 1, 5, 30, tzinfo=UTC)  # 01:30 EDT, the first of the two
    missed = fixed_slots_between(time(2, 30), "America/New_York", datetime(2026, 3, 6, 7, 30, tzinfo=UTC),
                                 datetime(2026, 3, 10, 12, tzinfo=UTC))
    assert missed == 4  # 7, 8 (end of the gap), 9 and 10 March
