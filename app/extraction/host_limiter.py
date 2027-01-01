"""Per-domain request pacing shared by all workers and processes (design.md section 8, Property 33).

Each process reserves a block of request slots for a domain with one UPDATE on
``host_limits.next_allowed_request_at`` and then paces locally. Parallel requests per domain are
capped per process with a semaphore of ``ceil(max_parallel_requests / processes)``. HTTP 429 and 503
set ``blocked_until``; the claim query skips tasks of blocked domains (Requirement 8.3).

Registering a Source always creates its domain's ``host_limits`` row. A domain without a row is
paced by each process alone with the default limits, without a database round trip per request.
"""

from __future__ import annotations

import asyncio
import math
import time
from collections import deque
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from app.extraction.http import FetchError


class DomainBlocked(FetchError):
    def __init__(self, domain: str, until: datetime | None):
        super().__init__("domain_blocked", f"{domain} is blocked until {until}")
        self.until = until


@dataclass
class _DomainState:
    interval_s: float
    semaphore: asyncio.Semaphore
    slots: deque[float] = field(default_factory=deque)  # wall-clock epoch seconds
    loaded_at: float = 0.0
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    shared: bool = True  # False: the domain has no host_limits row and is paced by this process alone
    local_next: float = 0.0


class HostLimiter:
    def __init__(self, engine: AsyncEngine, *, processes: int = 1, block_size: int = 5, refresh_s: float = 30.0):
        self.engine = engine
        self.processes = max(1, processes)
        self.block_size = block_size
        self.refresh_s = refresh_s
        self._domains: dict[str, _DomainState] = {}
        self._load_lock = asyncio.Lock()

    async def _state(self, domain: str) -> _DomainState:
        state = self._domains.get(domain)
        if state is not None and time.monotonic() - state.loaded_at < self.refresh_s:
            return state
        async with self._load_lock:
            state = self._domains.get(domain)
            if state is not None and time.monotonic() - state.loaded_at < self.refresh_s:
                return state
            async with self.engine.connect() as conn:
                row = (await conn.execute(text(
                    "SELECT max_parallel_requests, minimum_request_interval_ms, requests_per_minute "
                    "FROM host_limits WHERE domain = :d"), {"d": domain})).first()
            parallel, min_ms, rpm = row if row is not None else (2, 1000, 30)
            interval = max(min_ms / 1000.0, 60.0 / rpm)
            share = max(1, math.ceil(parallel / self.processes))
            if state is None:
                state = _DomainState(interval, asyncio.Semaphore(share))
                self._domains[domain] = state
            else:
                state.interval_s = interval
            state.shared = row is not None
            state.loaded_at = time.monotonic()
            return state

    def _local_slots(self, state: _DomainState) -> None:
        """Pace a domain without a host_limits row with the default limits, in this process only."""
        first = max(time.time(), state.local_next)
        state.slots.extend(first + i * state.interval_s for i in range(self.block_size))
        state.local_next = first + self.block_size * state.interval_s

    async def _reserve(self, domain: str, state: _DomainState) -> None:
        async with self.engine.begin() as conn:
            row = (await conn.execute(text("""
                UPDATE host_limits
                   SET next_allowed_request_at = GREATEST(coalesce(next_allowed_request_at, clock_timestamp()),
                                                          clock_timestamp()) + make_interval(secs => :span),
                       updated_at = clock_timestamp()
                 WHERE domain = :d AND (blocked_until IS NULL OR blocked_until <= clock_timestamp())
             RETURNING extract(epoch FROM next_allowed_request_at) - :span AS first_slot,
                       extract(epoch FROM clock_timestamp()) AS db_now"""),
                {"d": domain, "span": self.block_size * state.interval_s})).first()
            if row is None:
                until = (await conn.execute(text("SELECT blocked_until FROM host_limits WHERE domain = :d"),
                                            {"d": domain})).scalar_one_or_none()
                if until is not None:
                    raise DomainBlocked(domain, until)
                state.shared = False  # the row is gone: pace locally until the next refresh
                self._local_slots(state)
                return
        # Convert database time to this process's clock so that clock skew cannot shorten the spacing.
        first = float(row[0]) - (float(row[1]) - time.time())
        state.slots.extend(first + i * state.interval_s for i in range(self.block_size))

    @asynccontextmanager
    async def request(self, domain: str) -> AsyncIterator[None]:
        state = await self._state(domain)
        async with state.semaphore:
            if state.interval_s > 0.001:
                async with state.lock:
                    now = time.time()
                    while state.slots and state.slots[0] < now:
                        state.slots.popleft()  # a slot whose time has passed is given up, never used late
                    if not state.slots:
                        if state.shared:
                            await self._reserve(domain, state)
                        else:
                            self._local_slots(state)
                    slot = state.slots.popleft() if state.slots else now
                    delay = slot - time.time()
                    if delay > 0:
                        await asyncio.sleep(delay)
            yield

    async def block(self, domain: str, status: int | None, retry_after_s: float | None) -> None:
        """Block a domain after 429 or 503, using Retry-After or exponential backoff (Requirement 17.6).

        A domain without a ``host_limits`` row gets one with the default limits, so that the block is always
        recorded: the claim query then defers every task of the domain until ``blocked_until``, and the
        throttled task itself is requeued without a further delay of its own."""
        async with self.engine.begin() as conn:
            await conn.execute(text("""
                INSERT INTO host_limits AS h (domain, consecutive_failures, last_response_status, blocked_until)
                VALUES (:d, 1, :st, clock_timestamp() + make_interval(secs => coalesce(CAST(:ra AS float), 30)))
                ON CONFLICT (domain) DO UPDATE
                   SET consecutive_failures = h.consecutive_failures + 1, last_response_status = EXCLUDED.last_response_status,
                       blocked_until = clock_timestamp() + make_interval(secs => coalesce(CAST(:ra AS float),
                                       LEAST(30 * power(2, h.consecutive_failures), 3600))),
                       updated_at = clock_timestamp()"""), {"d": domain, "st": status, "ra": retry_after_s})

    async def succeeded(self, domain: str) -> None:
        async with self.engine.begin() as conn:
            await conn.execute(text("UPDATE host_limits SET consecutive_failures = 0, last_response_status = 200, "
                                    "updated_at = clock_timestamp() WHERE domain = :d AND consecutive_failures > 0"),
                               {"d": domain})
