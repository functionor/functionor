"""Manager_Agent: leader election and the leader loops (design.md section 1, Requirements 3 and 4).

Leadership is a session-level advisory lock on a dedicated connection. A standby retries the lock;
when the leader's session ends PostgreSQL releases the lock and a standby takes over. Every
leader write is idempotent, so a brief overlap of two leaders cannot duplicate work.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import Awaitable, Callable

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from app.enrichment.budget import sweep_budget
from app.manager.orphans import sweep_orphan_reminders
from app.manager.progress import progress_tick
from app.manager.registry import sweep_worker_registry
from app.manager.scheduler import scheduler_tick
from app.queue.recovery import recover_expired_leases

log = logging.getLogger(__name__)

LEADER_LOCK = "jm:manager_leader"


class Leadership:
    def __init__(self, engine: AsyncEngine):
        self.engine = engine
        self._conn: AsyncConnection | None = None

    @property
    def held(self) -> bool:
        return self._conn is not None

    async def try_acquire(self) -> bool:
        if self._conn is not None:
            return True
        conn = await self.engine.connect()
        try:
            got = (await conn.execute(text("SELECT pg_try_advisory_lock(hashtext(:k))"), {"k": LEADER_LOCK})
                   ).scalar_one()
            await conn.commit()
        except Exception:
            await conn.close()
            raise
        if got:
            self._conn = conn
            return True
        await conn.close()
        return False

    async def alive(self) -> bool:
        """Check the lock connection; on failure leadership is given up (Requirement 3.5)."""
        if self._conn is None:
            return False
        try:
            await self._conn.execute(text("SELECT 1"))
            await self._conn.commit()
            return True
        except Exception:
            log.warning("leadership connection lost; stepping down")
            await self._discard()
            return False

    async def backend_pid(self) -> int | None:
        if self._conn is None:
            return None
        pid = (await self._conn.execute(text("SELECT pg_backend_pid()"))).scalar_one()
        await self._conn.commit()
        return int(pid)

    async def release(self) -> None:
        if self._conn is None:
            return
        with contextlib.suppress(Exception):
            await self._conn.execute(text("SELECT pg_advisory_unlock(hashtext(:k))"), {"k": LEADER_LOCK})
            await self._conn.commit()
        await self._discard()

    async def _discard(self) -> None:
        conn, self._conn = self._conn, None
        if conn is not None:
            with contextlib.suppress(Exception):
                await conn.invalidate()
            with contextlib.suppress(Exception):
                await conn.close()


Loop = Callable[[AsyncEngine], Awaitable[object]]


class ManagerService:
    def __init__(self, engine: AsyncEngine, *, retry_interval_s: float = 5.0, tick_s: float = 1.0,
                 loops: dict[str, tuple[float, Loop]] | None = None):
        self.engine = engine
        self.leadership = Leadership(engine)
        self.retry_interval_s = retry_interval_s
        self.tick_s = tick_s
        self.loops: dict[str, tuple[float, Loop]] = loops or {
            "scheduler": (5.0, scheduler_tick),
            "recovery": (15.0, recover_expired_leases),
            # checks every 5 s; writes a snapshot when runtime_settings.progress_snapshot_interval_s has passed
            "progress": (5.0, progress_tick),
            "orphans": (300.0, sweep_orphan_reminders),
            "registry": (30.0, sweep_worker_registry),
            # releases reservations never sent and marks calls sent without a response as uncertain (32.4, 32.5)
            "budget": (15.0, sweep_budget),
        }
        self._last: dict[str, float] = {}
        self.ticks = 0

    @property
    def is_leader(self) -> bool:
        return self.leadership.held

    async def step(self) -> bool:
        """One manager iteration. Returns True if this process acted as leader."""
        if not self.leadership.held:
            if not await self.leadership.try_acquire():
                return False
            log.info("manager leadership acquired")
            self._last.clear()
        if not await self.leadership.alive():
            return False
        now = time.monotonic()
        for name, (interval, loop) in self.loops.items():
            if now - self._last.get(name, -1e18) >= interval:
                self._last[name] = now
                try:
                    await loop(self.engine)
                except Exception:
                    log.exception("manager loop failed", extra={"loop": name})
        self.ticks += 1
        return True

    async def run(self, stop: asyncio.Event) -> None:
        try:
            while not stop.is_set():
                try:
                    leader = await self.step()
                except Exception:
                    log.exception("manager step failed")
                    leader = False
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(stop.wait(), timeout=self.tick_s if leader else self.retry_interval_s)
        finally:
            await self.leadership.release()
