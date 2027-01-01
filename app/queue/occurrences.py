"""Occurrence outcomes at task completion (design.md section 3, Requirements 28.2 to 28.4, 28.8).

An Occurrence is satisfied only when its operation was actually performed and validated. A
complete listing scan never satisfies description verification unless descriptions were checked.
Unsatisfied Occurrences move to the Source's waiting task in the same transaction.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from app.queue.tasks import ordered_operations, upsert_waiting_task

# Operations satisfied by each performed operation (the compatibility table).
SATISFIES: dict[str, frozenset[str]] = {
    "initial_full": frozenset({"initial_full", "reconcile", "discover", "verify_descriptions", "verify_expiration"}),
    "reconcile": frozenset({"reconcile", "discover"}),
    "discover": frozenset({"discover"}),
    "verify_expiration": frozenset({"verify_expiration"}),
    "verify_descriptions": frozenset({"verify_descriptions"}),
    "learn": frozenset({"learn"}),
    "repair": frozenset({"repair"}),
}


EXCLUSIVE = ("learn", "repair")  # run alone; everything else in the task carries over
SCAN_OPERATIONS = ("initial_full", "reconcile", "discover")
VERIFICATION_OPERATIONS = ("verify_expiration", "verify_descriptions")  # only while time is left


def plan_operations(operations: list[str]) -> tuple[list[str], list[str]]:
    """Split a task's operations into those this run executes, in compatibility order, and those it leaves
    for a follow-up task (design.md section 3, Operation compatibility)."""
    ordered = ordered_operations(operations)
    exclusive = [op for op in ordered if op in EXCLUSIVE]
    if exclusive:
        return exclusive[:1], [op for op in ordered if op != exclusive[0]]
    return ordered, []


def satisfied_operations(performed: set[str]) -> set[str]:
    covered: set[str] = set()
    for operation in performed:
        covered |= SATISFIES.get(operation, frozenset({operation}))
    return covered


async def resolve_occurrences(conn: AsyncConnection, *, task_id: int, source_id: uuid.UUID,
                              payload: dict[str, Any], performed: set[str], priority: int) -> dict[str, Any]:
    """Apply satisfied and carried-over outcomes. Returns a summary for the run metrics."""
    covered = satisfied_operations(performed)
    occurrences = payload.get("occurrences", [])
    satisfied = [o for o in occurrences if o["operation"] in covered]
    carried = [o for o in occurrences if o["operation"] not in covered]
    for occurrence in satisfied:
        if occurrence.get("reminder_id"):
            await conn.execute(text("""
                UPDATE reminders SET last_success_at = :at,
                       status = CASE WHEN status = 'dispatched' THEN 'scheduled' ELSE status END, updated_at = now()
                 WHERE id = CAST(:r AS uuid)"""), {"at": datetime.fromisoformat(occurrence["occurrence_at"]),
                                                 "r": occurrence["reminder_id"]})
    leftover_ops = [op for op in payload.get("operations", []) if op not in covered]
    follow_up = None
    if carried or leftover_ops:
        follow_up = await upsert_waiting_task(
            conn, source_id=source_id, operations=sorted({*leftover_ops, *(o["operation"] for o in carried)}),
            occurrences=carried, origin="carry_over", priority=priority, idempotency_key=f"carry:{task_id}",
            extra={"carry_over_from": task_id})
    await record_outcomes(conn, task_id, {**{o["key"]: "satisfied" for o in satisfied},
                                          **{o["key"]: "carried_over" for o in carried}}, carried_to=follow_up)
    return {"satisfied": [o["key"] for o in satisfied], "carried_over": [o["key"] for o in carried],
            "carried_operations": leftover_ops, "follow_up_task_id": follow_up}


async def record_outcomes(conn: AsyncConnection, task_id: int, outcomes: dict[str, str], *,
                          carried_to: int | None = None) -> None:
    """Keep every Occurrence traceable to its task and outcome (Requirement 28.8).

    The final outcomes are ``satisfied``, ``failed`` and ``cancelled``. ``carried_over`` means the
    Occurrence moved to the task named in ``carried_to``, where it gets its own outcome.
    """
    if not outcomes:
        return
    patch: dict[str, Any] = {"occurrence_outcomes": outcomes}
    if carried_to is not None and any(v == "carried_over" for v in outcomes.values()):
        patch["carried_to"] = carried_to
    await conn.execute(text("""
        UPDATE agent_tasks
           SET execution_payload = execution_payload || jsonb_build_object(
                   'occurrence_outcomes',
                   coalesce(execution_payload -> 'occurrence_outcomes', '{}'::jsonb) || CAST(:o AS jsonb))
                   || CAST(:rest AS jsonb)
         WHERE id = :t"""), {"t": task_id, "o": json.dumps(outcomes),
                              "rest": json.dumps({k: v for k, v in patch.items() if k != "occurrence_outcomes"})})
