"""The fully processed rule (design.md section 10, Fully processed; Requirement 30.9, Property 51).

A run in ``extracted_pending_enrichment`` becomes ``fully_processed`` once no open enrichment task
carries its ``origin_run_id``: every task completed, failed permanently (unresolved) or was cancelled
because a newer snapshot superseded it. Only the manager's progress tick calls this, so two enrichment
transactions that finish a run's last tasks at the same moment cannot race.
"""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection


async def mark_fully_processed(conn: AsyncConnection) -> list[int]:
    rows = await conn.execute(text("""
        UPDATE runs r SET execution_status = 'fully_processed'
         WHERE r.execution_status = 'extracted_pending_enrichment'
           AND NOT EXISTS (SELECT 1 FROM agent_tasks t
                            WHERE t.task_type = 'llm_enrichment'
                              AND t.task_status IN ('queued', 'running', 'retry_waiting')
                              AND t.execution_payload ->> 'origin_run_id' = r.id::text)
     RETURNING r.id"""))
    return sorted(int(r[0]) for r in rows)
