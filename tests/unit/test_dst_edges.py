"""Daylight saving edge cases for fixed local-time schedules (Requirement 27.5, task 5.7)."""

from __future__ import annotations

from datetime import UTC, datetime, time

import pytest

from app.scheduling.grid import InvalidTimezone, next_fixed_slot, zone


def utc(*args: int) -> datetime:
    return datetime(*args, tzinfo=UTC)


@pytest.mark.parametrize(
    ("tz", "local_time", "after", "expected"),
    [
        # New York spring forward 2026-03-08: 02:30 does not exist; the gap ends at 03:00 EDT (07:00Z).
        ("America/New_York", time(2, 30), utc(2026, 3, 8, 5, 0), utc(2026, 3, 8, 7, 0)),
        # The next day is normal again: 02:30 EDT = 06:30Z.
        ("America/New_York", time(2, 30), utc(2026, 3, 8, 7, 0), utc(2026, 3, 9, 6, 30)),
        # New York fall back 2026-11-01: 01:30 happens twice; the first one is 01:30 EDT (05:30Z).
        ("America/New_York", time(1, 30), utc(2026, 11, 1, 4, 0), utc(2026, 11, 1, 5, 30)),
        # After the first 01:30, the next slot is the following day, not the repeated hour.
        ("America/New_York", time(1, 30), utc(2026, 11, 1, 5, 30), utc(2026, 11, 2, 6, 30)),
        # Berlin spring forward 2026-03-29: 02:30 is in the gap; it ends at 03:00 CEST (01:00Z).
        ("Europe/Berlin", time(2, 30), utc(2026, 3, 28, 23, 0), utc(2026, 3, 29, 1, 0)),
        # Berlin fall back 2026-10-25: 02:30 CEST (00:30Z) is the first occurrence.
        ("Europe/Berlin", time(2, 30), utc(2026, 10, 24, 22, 0), utc(2026, 10, 25, 0, 30)),
        # Zones without daylight saving.
        ("Asia/Kolkata", time(9, 0), utc(2026, 6, 1, 3, 29), utc(2026, 6, 1, 3, 30)),
        ("UTC", time(0, 0), utc(2026, 12, 31, 23, 59, 59), utc(2027, 1, 1, 0, 0)),
    ],
)
def test_fixed_time_slots_around_transitions(tz: str, local_time: time, after: datetime, expected: datetime) -> None:
    assert next_fixed_slot(local_time, tz, after) == expected


def test_unknown_time_zone_is_rejected() -> None:
    with pytest.raises(InvalidTimezone):
        zone("Mars/Olympus_Mons")
