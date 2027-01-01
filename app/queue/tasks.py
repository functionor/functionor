"""Source-level task creation and consolidation (design.md sections 2 and 3).

A Source has at most one waiting source-level task. New work merges into it: operations and
Occurrences are combined as sets, so no Occurrence is ever lost or duplicated.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from app.database.catalogue import OPERATION_ORDER, OPERATION_TASK_TYPE
from app.version import PIPELINE_VERSION


def ordered_operations(operations: Any) -> list[str]:
    present = set(operations)
    unknown = present - set(OPERATION_ORDER)
    if unknown:
        raise ValueError(f"unknown operations: {sorted(unknown)}")
    return [op for op in OPERATION_ORDER if op in present]


def task_type_for(operations: list[str]) -> str:
    """The task type is the strongest operation in the payload."""
    return OPERATION_TASK_TYPE[ordered_operations(operations)[0]]


def merge_payload(old: dict[str, Any], new: dict[str, Any]) -> dict[str, Any]:
    merged = dict(old)
    merged["operations"] = ordered_operations([*old.get("operations", []), *new.get("operations", [])])
    by_key: dict[str, dict[str, Any]] = {}
    for occurrence in [*old.get("occurrences", []), *new.get("occurrences", [])]:
        by_key.setdefault(occurrence["key"], occurrence)
    merged["occurrences"] = sorted(by_key.values(), key=lambda o: (o.get("occurrence_at") or "", o["key"]))
    merged["merged_from"] = sorted({*old.get("merged_from", []), *new.get("merged_from", [])})
    for key in ("manual_request_ids",):
        merged[key] = sorted({*old.get(key, []), *new.get(key, [])})
    return merged


_SELECT_WAITING = text(
    "SELECT id, execution_payload, task_priority, scheduled_at FROM agent_tasks "
    "WHERE source_id = :s AND task_status IN ('queued', 'retry_waiting') AND task_type <> 'llm_enrichment' "
    "FOR UPDATE")


async def upsert_waiting_task(
    conn: AsyncConnection,
    *,
    source_id: uuid.UUID,
    operations: list[str],
    occurrences: list[dict[str, Any]] | None = None,
    origin: str,
    priority: int = 100,
    reminder_id: uuid.UUID | None = None,
    idempotency_key: str | None = None,
    scheduled_at: datetime | None = None,
    extra: dict[str, Any] | None = None,
) -> int | None:
    """Merge work into the Source's waiting task, or create it. Runs in the caller's transaction.

    Returns the task id, or None when ``idempotency_key`` belongs to a task that is no longer waiting
    (the work was already created once and must not be created again).
    """
    new = {"operations": ordered_operations(operations), "occurrences": list(occurrences or []),
           "origin": origin, **(extra or {})}
    for _ in range(8):
        row = (await conn.execute(_SELECT_WAITING, {"s": source_id})).mappings().first()
        if row is not None:
            payload = merge_payload(row["execution_payload"], new)
            await conn.execute(
                text("UPDATE agent_tasks SET execution_payload = CAST(:p AS jsonb), task_type = :t, "
                     "task_priority = GREATEST(task_priority, :pr), "
                     "scheduled_at = LEAST(scheduled_at, coalesce(CAST(:sa AS timestamptz), scheduled_at)), "
                     "updated_at = now() WHERE id = :id"),
                {"p": json.dumps(payload), "t": task_type_for(payload["operations"]), "pr": priority,
                 "sa": scheduled_at, "id": row["id"]})
            await conn.execute(text("SELECT pg_notify('jm_tasks', 'merged')"))
            return int(row["id"])
        task_id = (await conn.execute(
            text("INSERT INTO agent_tasks (source_id, reminder_id, task_type, task_priority, execution_payload, "
                 "scheduled_at, available_at, pipeline_version, idempotency_key) "
                 "VALUES (:s, :r, :t, :pr, CAST(:p AS jsonb), coalesce(CAST(:sa AS timestamptz), now()), now(), "
                 ":pv, :k) ON CONFLICT DO NOTHING RETURNING id"),
            {"s": source_id, "r": reminder_id, "t": task_type_for(new["operations"]), "pr": priority,
             "p": json.dumps(new), "sa": scheduled_at, "pv": PIPELINE_VERSION, "k": idempotency_key},
        )).scalar_one_or_none()
        if task_id is not None:
            await conn.execute(text("SELECT pg_notify('jm_tasks', 'created')"))
            return int(task_id)
        if idempotency_key is not None:
            existing = (await conn.execute(text("SELECT id FROM agent_tasks WHERE idempotency_key = :k"),
                                           {"k": idempotency_key})).scalar_one_or_none()
            if existing is not None:
                return None
    raise RuntimeError(f"could not create or merge the waiting task for Source {source_id}")


async def cancel_open_tasks(conn: AsyncConnection, source_id: uuid.UUID, *, task_types: tuple[str, ...] | None = None,
                            reason: str) -> list[int]:
    """Cancel waiting source-level tasks of a Source and return their ids."""
    type_filter = "AND task_type = ANY(:types)" if task_types else "AND task_type <> 'llm_enrichment'"
    rows = await conn.execute(
        text(f"UPDATE agent_tasks SET task_status = 'cancelled', error_message = :reason, completed_at = now(), "
             f"updated_at = now() WHERE source_id = :s AND task_status IN ('queued', 'retry_waiting') {type_filter} "
             f"RETURNING id, execution_payload"),
        {"s": source_id, "reason": reason, "types": list(task_types or ())})
    cancelled = rows.mappings().all()
    reminder_ids = {o["reminder_id"] for r in cancelled for o in r["execution_payload"].get("occurrences", [])
                    if o.get("reminder_id")}
    if reminder_ids:  # back on the schedule; a paused reminder stays paused (design.md section 3)
        await conn.execute(
            text("UPDATE reminders SET status = 'scheduled', updated_at = now() "
                 "WHERE id = ANY(CAST(:ids AS uuid[])) AND status = 'dispatched'"),
            {"ids": sorted(reminder_ids)})
    from app.queue.occurrences import record_outcomes

    for row in cancelled:
        await record_outcomes(conn, int(row["id"]), {o["key"]: "cancelled"
                                                     for o in row["execution_payload"].get("occurrences", [])})
    return [int(r["id"]) for r in cancelled]
