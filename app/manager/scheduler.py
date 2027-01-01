"""Scheduler tick: due reminders become Occurrences on one waiting task per Source.

Design.md section 3. Each Occurrence belongs to exactly one task (Requirement 27.6): the
reminder row is locked with SKIP LOCKED, its status moves from ``scheduled`` to ``dispatched``
in the same transaction, Occurrence keys are de-duplicated when payloads merge, and the
first key of a new task is its unique idempotency key.
"""

from __future__ import annotations

import logging
from collections import defaultdict
from datetime import datetime
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from app.database.catalogue import REMINDER_OPERATION
from app.queue.tasks import upsert_waiting_task
from app.scheduling.grid import next_after_dispatch

log = logging.getLogger(__name__)

_DUE = text("""
    SELECT r.id, r.source_id, r.reminder_type, r.schedule_type, r.interval_seconds, r.scheduled_local_time,
           r.timezone, r.next_execution_at, r.priority, s.priority AS source_priority
      FROM reminders r
      JOIN career_sources s ON s.id = r.source_id
      JOIN companies c ON c.id = s.company_id
     WHERE r.is_active AND r.status = 'scheduled' AND r.next_execution_at <= :now
       AND s.is_active AND c.is_active AND s.configuration_status = 'active'
     ORDER BY r.next_execution_at, r.id
     LIMIT :limit
       FOR UPDATE OF r SKIP LOCKED""")


def occurrence_key(reminder_id: Any, occurrence_at: datetime) -> str:
    return f"occ:{reminder_id}:{int(occurrence_at.timestamp() * 1_000_000)}"


async def scheduler_tick(engine: AsyncEngine, *, limit: int = 500) -> int:
    """Dispatch due reminders. Returns the number of Occurrences dispatched."""
    async with engine.begin() as conn:
        now: datetime = (await conn.execute(text("SELECT clock_timestamp()"))).scalar_one()
        due = (await conn.execute(_DUE, {"now": now, "limit": limit})).mappings().all()
        if not due:
            return 0
        by_source: dict[Any, list[tuple[dict[str, Any], dict[str, Any], datetime]]] = defaultdict(list)
        for row in due:
            occurrence_at = row["next_execution_at"]
            following, missed = next_after_dispatch(
                row["schedule_type"], occurrence_at, now, interval_s=row["interval_seconds"],
                local_time=row["scheduled_local_time"], tz_name=row["timezone"])
            occurrence = {"key": occurrence_key(row["id"], occurrence_at), "reminder_id": str(row["id"]),
                          "operation": REMINDER_OPERATION[row["reminder_type"]],
                          "occurrence_at": occurrence_at.isoformat(), "missed_count": missed}
            by_source[row["source_id"]].append((dict(row), occurrence, following))
        for source_id in sorted(by_source, key=str):
            entries = by_source[source_id]
            occurrences = [o for _, o, _ in entries]
            await upsert_waiting_task(
                conn, source_id=source_id, operations=sorted({o["operation"] for o in occurrences}),
                occurrences=occurrences, origin="reminder",
                priority=max(max(r["priority"], r["source_priority"]) for r, _, _ in entries),
                reminder_id=entries[0][0]["id"], idempotency_key=occurrences[0]["key"],
                scheduled_at=min(r["next_execution_at"] for r, _, _ in entries))
            for row, _, following in entries:
                await conn.execute(
                    text("UPDATE reminders SET status = 'dispatched', last_execution_at = :occ, "
                         "next_execution_at = :next, updated_at = now() WHERE id = :id AND status = 'scheduled'"),
                    {"occ": row["next_execution_at"], "next": following, "id": row["id"]})
        await conn.execute(text("SELECT pg_notify('jm_tasks', 'scheduled')"))
    log.info("reminders dispatched", extra={"occurrences": len(due), "sources": len(by_source)})
    return len(due)
