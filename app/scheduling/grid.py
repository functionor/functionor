"""Schedule grid arithmetic (Requirements 27.4, 27.5 and 28.7, Property 16).

Next executions are always computed from the grid (the anchored interval or the local
wall-clock time), never from the time the reminder happened to be processed, so no drift
accumulates.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

_US = timedelta(microseconds=1)


class InvalidTimezone(ValueError):
    pass


def zone(name: str) -> ZoneInfo:
    try:
        return ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError) as exc:
        raise InvalidTimezone(f"unknown time zone {name!r}") from exc


def next_interval_slot(anchor: datetime, interval_s: int, now: datetime) -> tuple[datetime, int]:
    """First slot ``anchor + k * interval`` strictly after ``now``, and the number of slots skipped.

    ``anchor`` is the Occurrence being dispatched; slots after it that are not later than ``now``
    were missed and collapse into this one catch-up Occurrence.
    """
    if interval_s <= 0:
        raise ValueError("interval must be positive")
    if anchor > now:
        return anchor, 0
    step = interval_s * 1_000_000
    k = ((now - anchor) // _US) // step + 1
    return anchor + timedelta(microseconds=k * step), int(k - 1)


def local_instant(day: date, local_time: time, tz: ZoneInfo) -> datetime:
    """The first valid instant at or after ``day local_time`` in ``tz``.

    Repeated local times (daylight saving fall-back) map to their first occurrence. Local times
    inside a gap (spring-forward) map to the end of the gap.
    """
    naive = datetime.combine(day, local_time)
    first = naive.replace(tzinfo=tz, fold=0)
    if first.astimezone(UTC).astimezone(tz).replace(tzinfo=None) == naive:
        return first.astimezone(UTC)
    # Inside a gap: search the UTC window for the first instant whose wall time is >= naive.
    lo = naive.replace(tzinfo=tz, fold=1).astimezone(UTC)
    hi = first.astimezone(UTC)
    if lo > hi:
        lo, hi = hi, lo
    while hi - lo > timedelta(seconds=1):
        mid = lo + (hi - lo) / 2
        if mid.astimezone(tz).replace(tzinfo=None) >= naive:
            hi = mid
        else:
            lo = mid
    return hi.replace(microsecond=0) if hi.microsecond else hi


def next_fixed_slot(local_time: time, tz_name: str, after: datetime) -> datetime:
    """First occurrence of ``local_time`` in ``tz_name`` strictly after ``after``."""
    tz = zone(tz_name)
    day = after.astimezone(tz).date() - timedelta(days=1)
    for offset in range(4):
        candidate = local_instant(day + timedelta(days=offset), local_time, tz)
        if candidate > after:
            return candidate
    raise AssertionError("no fixed slot within four days")  # pragma: no cover


def fixed_slots_between(local_time: time, tz_name: str, start: datetime, end: datetime) -> int:
    """Number of fixed slots in the half-open range (start, end]."""
    count, cursor = 0, start
    while True:
        cursor = next_fixed_slot(local_time, tz_name, cursor)
        if cursor > end:
            return count
        count += 1


def next_after_dispatch(schedule_type: str, occurrence_at: datetime, now: datetime, *, interval_s: int | None,
                        local_time: time | None, tz_name: str) -> tuple[datetime, int]:
    """Next execution and missed count when the Occurrence at ``occurrence_at`` is dispatched at ``now``."""
    if schedule_type == "interval":
        assert interval_s is not None
        return next_interval_slot(occurrence_at, interval_s, now)
    assert local_time is not None
    return next_fixed_slot(local_time, tz_name, now), fixed_slots_between(local_time, tz_name, occurrence_at, now)


def first_execution(schedule_type: str, now: datetime, *, interval_s: int | None, local_time: time | None,
                    tz_name: str, start_at: datetime | None = None) -> datetime:
    if schedule_type == "interval":
        return start_at or now
    assert local_time is not None
    return next_fixed_slot(local_time, tz_name, (start_at or now) - _US)


def next_on_resume(schedule_type: str, anchor: datetime, now: datetime, *, interval_s: int | None,
                   local_time: time | None, tz_name: str) -> datetime:
    """First grid slot strictly after ``now``; slots inside the paused period are skipped."""
    if schedule_type == "interval":
        assert interval_s is not None
        return next_interval_slot(anchor, interval_s, now)[0]
    assert local_time is not None
    return next_fixed_slot(local_time, tz_name, now)
