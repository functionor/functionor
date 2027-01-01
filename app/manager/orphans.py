"""Orphan sweep for reminders (design.md section 3; Requirement 28.8).

A ``dispatched`` reminder must have one of its Occurrences in an open task. A reminder that no open
task references (which only a bug or a manual database change can cause) would never run again, so
the leader returns it to ``scheduled`` every 5 minutes and logs a warning. The next scheduler tick
then fires one catch-up Occurrence for it.
"""

from __future__ import annotations

import logging

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

log = logging.getLogger(__name__)


async def sweep_orphan_reminders(engine: AsyncEngine) -> list[str]:
    async with engine.begin() as conn:
        rows = await conn.execute(text("""
            UPDATE reminders r SET status = 'scheduled', updated_at = clock_timestamp()
             WHERE r.status = 'dispatched'
               AND NOT EXISTS (
                   SELECT 1 FROM agent_tasks t
                    WHERE t.source_id = r.source_id
                      AND t.task_status IN ('queued', 'running', 'retry_waiting')
                      AND t.task_type <> 'llm_enrichment'
                      AND t.execution_payload -> 'occurrences' @> jsonb_build_array(
                              jsonb_build_object('reminder_id', r.id::text)))
         RETURNING r.id"""))
        orphans = sorted(str(r[0]) for r in rows)
    if orphans:
        log.warning("orphaned dispatched reminders returned to their schedule", extra={"reminders": orphans})
    return orphans
