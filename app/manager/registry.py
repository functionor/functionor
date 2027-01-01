"""Worker registry upkeep by the leader (design.md, Table 19; Requirements 33.7 and 5.6).

The registry is informational: leases alone decide task ownership. The leader marks workers whose
heartbeat stopped (three missed intervals) as ``failed``, so the API's worker counts and the
per-process HTTP and domain shares only count live workers, and deletes finished rows after 7 days.
"""

from __future__ import annotations

import logging

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

log = logging.getLogger(__name__)
RETENTION_DAYS = 7


async def sweep_worker_registry(engine: AsyncEngine) -> dict[str, int]:
    async with engine.begin() as conn:
        dead = (await conn.execute(text("""
            UPDATE agent_workers w SET worker_status = 'failed', current_task_id = NULL
              FROM system_config s
             WHERE s.id = 1 AND w.worker_status IN ('starting', 'available', 'busy', 'draining')
               AND w.last_heartbeat_at < clock_timestamp() - 3 * s.heartbeat_interval
         RETURNING w.worker_id"""))).all()
        purged = (await conn.execute(text(
            "DELETE FROM agent_workers WHERE worker_status IN ('terminated', 'failed') "
            "AND last_heartbeat_at < clock_timestamp() - make_interval(days => :d) RETURNING worker_id"),
            {"d": RETENTION_DAYS})).all()
    if dead:
        log.warning("workers without a heartbeat marked failed", extra={"workers": [r[0] for r in dead][:50]})
    return {"dead": len(dead), "purged": len(purged)}
