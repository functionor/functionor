"""Reminder management (Requirements 27 and 38.1)."""

from __future__ import annotations

import uuid
from datetime import datetime, time
from typing import Any

from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncConnection

from app.scheduling.grid import InvalidTimezone, first_execution, next_fixed_slot, next_on_resume, zone
from app.services.sources import Conflict, NotFound, ServiceError, get_source


async def create_reminders(conn: AsyncConnection, source_id: uuid.UUID, *, reminder_type: str, schedule_type: str,
                           interval_seconds: int | None, local_times: list[time], timezone: str, priority: int,
                           start_at: datetime | None) -> list[dict[str, Any]]:
    """Create one interval reminder, or one reminder per fixed local time."""
    await get_source(conn, source_id)
    try:
        zone(timezone)
    except InvalidTimezone as exc:
        raise ServiceError(str(exc)) from exc
    now = (await conn.execute(text("SELECT clock_timestamp()"))).scalar_one()
    shapes: list[tuple[int | None, time | None]]
    if schedule_type == "interval":
        if not interval_seconds or interval_seconds < 60:
            raise ServiceError("interval_seconds must be at least 60")
        shapes = [(interval_seconds, None)]
    else:
        if not local_times:
            raise ServiceError("fixed_time schedules need at least one local time")
        shapes = [(None, t) for t in sorted(set(local_times))]
    created = []
    try:
        async with conn.begin_nested():
            for interval, local_time in shapes:
                next_at = first_execution(schedule_type, now, interval_s=interval, local_time=local_time,
                                          tz_name=timezone, start_at=start_at)
                row = (await conn.execute(
                    text("INSERT INTO reminders (source_id, reminder_type, schedule_type, interval_seconds, "
                         "scheduled_local_time, timezone, next_execution_at, priority) "
                         "VALUES (:s, :rt, :st, :i, :lt, :tz, :n, :p) RETURNING *"),
                    {"s": source_id, "rt": reminder_type, "st": schedule_type, "i": interval, "lt": local_time,
                     "tz": timezone, "n": next_at, "p": priority})).mappings().one()
                created.append(dict(row))
    except IntegrityError as exc:
        raise Conflict("an identical schedule already exists for this source") from exc
    return created


async def upcoming(conn: AsyncConnection, *, source_id: uuid.UUID | None, limit: int) -> list[dict[str, Any]]:
    rows = await conn.execute(
        text("SELECT * FROM reminders WHERE is_active AND status <> 'paused' "
             "AND (CAST(:s AS uuid) IS NULL OR source_id = CAST(:s AS uuid)) "
             "ORDER BY next_execution_at, id LIMIT :l"), {"s": source_id, "l": limit})
    return [dict(r) for r in rows.mappings()]


async def get_reminder(conn: AsyncConnection, reminder_id: uuid.UUID, *, lock: bool = False) -> dict[str, Any]:
    row = (await conn.execute(text("SELECT * FROM reminders WHERE id = :i" + (" FOR UPDATE" if lock else "")),
                              {"i": reminder_id})).mappings().first()
    if row is None:
        raise NotFound("reminder not found", {"reminder_id": str(reminder_id)})
    return dict(row)


async def _held_by_open_task(conn: AsyncConnection, reminder: dict[str, Any]) -> bool:
    """True when an open task still holds one of the reminder's Occurrences."""
    return bool((await conn.execute(text("""
        SELECT 1 FROM agent_tasks
         WHERE source_id = :s AND task_status IN ('queued', 'running', 'retry_waiting')
           AND task_type <> 'llm_enrichment'
           AND execution_payload -> 'occurrences' @> jsonb_build_array(jsonb_build_object('reminder_id', CAST(:r AS text)))
         LIMIT 1"""), {"s": reminder["source_id"], "r": str(reminder["id"])})).first())


async def update_reminder(conn: AsyncConnection, reminder_id: uuid.UUID, changes: dict[str, Any]) -> dict[str, Any]:
    """Change priority, activity or the schedule. A changed schedule gets its next slot from the new grid."""
    reminder = await get_reminder(conn, reminder_id, lock=True)
    updated = {**reminder, **{k: v for k, v in changes.items() if v is not None}}
    if "timezone" in changes and changes["timezone"] is not None:
        try:
            zone(changes["timezone"])
        except InvalidTimezone as exc:
            raise ServiceError(str(exc)) from exc
    if updated["schedule_type"] == "interval" and "scheduled_local_time" in changes and changes["scheduled_local_time"]:
        raise ServiceError("an interval schedule has no scheduled_local_time")
    if updated["schedule_type"] == "fixed_time" and changes.get("interval_seconds") is not None:
        raise ServiceError("a fixed_time schedule has no interval_seconds")
    schedule_changed = any(changes.get(k) is not None and changes[k] != reminder[k]
                           for k in ("interval_seconds", "scheduled_local_time", "timezone"))
    next_at = reminder["next_execution_at"]
    if schedule_changed:
        now = (await conn.execute(text("SELECT clock_timestamp()"))).scalar_one()
        if updated["schedule_type"] == "interval":  # the pending slot anchors the new interval grid
            next_at = next_on_resume("interval", reminder["next_execution_at"], now,
                                     interval_s=updated["interval_seconds"], local_time=None, tz_name=updated["timezone"])
        else:
            next_at = next_fixed_slot(updated["scheduled_local_time"], updated["timezone"], now)
    try:
        async with conn.begin_nested():
            row = (await conn.execute(text("""
                UPDATE reminders SET interval_seconds = :i, scheduled_local_time = :lt, timezone = :tz, priority = :p,
                       is_active = :a, next_execution_at = :n, updated_at = now()
                 WHERE id = :id RETURNING *"""), {"i": updated["interval_seconds"], "lt": updated["scheduled_local_time"],
                                                 "tz": updated["timezone"], "p": updated["priority"],
                                                 "a": updated["is_active"], "n": next_at, "id": reminder_id})
                   ).mappings().one()
    except IntegrityError as exc:
        raise Conflict("an identical schedule already exists for this source") from exc
    return dict(row)


async def pause_reminder(conn: AsyncConnection, reminder_id: uuid.UUID) -> dict[str, Any]:
    """A paused reminder is never dispatched. An Occurrence already attached to a task still runs and gets its
    outcome, but the reminder stays paused afterwards (Requirement 27.7)."""
    await get_reminder(conn, reminder_id, lock=True)
    row = (await conn.execute(text("UPDATE reminders SET status = 'paused', updated_at = now() WHERE id = :id "
                                   "RETURNING *"), {"id": reminder_id})).mappings().one()
    return dict(row)


async def resume_reminder(conn: AsyncConnection, reminder_id: uuid.UUID) -> dict[str, Any]:
    """The next execution is the first grid slot strictly after now, so the paused period creates no catch-up
    (Requirement 27.8). The reminder is ``dispatched`` again if an open task still holds one of its Occurrences."""
    reminder = await get_reminder(conn, reminder_id, lock=True)
    if reminder["status"] != "paused":
        raise Conflict("only a paused reminder can be resumed", {"status": reminder["status"]})
    now = (await conn.execute(text("SELECT clock_timestamp()"))).scalar_one()
    next_at = next_on_resume(reminder["schedule_type"], reminder["next_execution_at"], now,
                             interval_s=reminder["interval_seconds"], local_time=reminder["scheduled_local_time"],
                             tz_name=reminder["timezone"])
    status = "dispatched" if await _held_by_open_task(conn, reminder) else "scheduled"
    row = (await conn.execute(text("UPDATE reminders SET status = :st, next_execution_at = :n, updated_at = now() "
                                   "WHERE id = :id RETURNING *"), {"st": status, "n": next_at, "id": reminder_id})
           ).mappings().one()
    return dict(row)


async def list_reminders(conn: AsyncConnection, source_id: uuid.UUID) -> list[dict[str, Any]]:
    await get_source(conn, source_id)
    rows = await conn.execute(text("SELECT * FROM reminders WHERE source_id = :s ORDER BY next_execution_at, id"),
                              {"s": source_id})
    return [dict(r) for r in rows.mappings()]
