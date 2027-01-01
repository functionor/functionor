"""Helpers for Occurrence tests: due reminders and the Occurrence ledger across all tasks."""

from __future__ import annotations

import uuid
from collections import Counter
from typing import Any

from sqlalchemy import text

OPERATION_OF = {"incremental_discovery": "discover", "complete_reconciliation": "reconcile",
                "description_verification": "verify_descriptions", "expiration_verification": "verify_expiration"}
FINAL = ("satisfied", "failed", "cancelled")


async def due_reminder(engine: Any, source_id: uuid.UUID, reminder_type: str, *, seconds_ago: float = 1.0,
                       interval_s: int = 3600) -> str:
    async with engine.begin() as conn:
        return str((await conn.execute(text(
            "INSERT INTO reminders (source_id, reminder_type, schedule_type, interval_seconds, timezone, "
            "next_execution_at, priority) VALUES (:s, :t, 'interval', :i, 'UTC', "
            "clock_timestamp() - make_interval(secs => CAST(:ago AS float)), 100) RETURNING id"),
            {"s": source_id, "t": reminder_type, "i": interval_s, "ago": seconds_ago})).scalar_one())


async def make_due(engine: Any, reminder_id: str) -> bool:
    """Move a scheduled reminder's next slot into the past, as if time had passed."""
    async with engine.begin() as conn:
        row = (await conn.execute(text(
            "UPDATE reminders SET next_execution_at = clock_timestamp() - interval '1 second' "
            "WHERE id = CAST(:r AS uuid) AND status = 'scheduled' RETURNING id"), {"r": reminder_id})).first()
    return row is not None


async def ledger(engine: Any) -> dict[str, Any]:
    """Where every Occurrence ever dispatched is now: held by open tasks, and its recorded outcomes."""
    async with engine.connect() as conn:
        tasks = (await conn.execute(text(
            "SELECT id, task_status, execution_payload FROM agent_tasks WHERE task_type <> 'llm_enrichment'"))).all()
    seen: set[str] = set()
    held: Counter[str] = Counter()
    final: Counter[str] = Counter()
    outcomes: dict[str, list[tuple[int, str]]] = {}
    reminder_of: dict[str, str] = {}
    for task_id, status, payload in tasks:
        for occurrence in payload.get("occurrences", []):
            seen.add(occurrence["key"])
            reminder_of[occurrence["key"]] = occurrence.get("reminder_id")
            if status in ("queued", "running", "retry_waiting"):
                held[occurrence["key"]] += 1
        for key, outcome in (payload.get("occurrence_outcomes") or {}).items():
            outcomes.setdefault(key, []).append((int(task_id), outcome))
            if outcome in FINAL:
                final[key] += 1
    return {"seen": seen, "held": held, "final": final, "outcomes": outcomes, "reminder_of": reminder_of}


def assert_no_loss_or_duplicate(book: dict[str, Any]) -> None:
    """Each Occurrence is either held by exactly one open task or has exactly one final outcome."""
    for key in book["seen"]:
        assert book["held"][key] + book["final"][key] == 1, (key, book["held"][key], book["final"][key],
                                                             book["outcomes"].get(key))
