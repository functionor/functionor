"""Resource sampler and admission gates of a Worker_Runtime (design.md section 5; Requirements 7.3, 7.4, 8.6).

Two kinds of gate:
* the **resource gate** (smoothed CPU and memory, with hysteresis): while it is closed, the process stops
  claiming new tasks; busy workers continue;
* the **growth gates** (database pool saturation and HTTP permit waits): while one is closed, the process
  creates no new workers, but Available workers still take work. They never cap the worker count directly.

The gate logic is pure and takes an injectable clock, so it can be property-tested (Property 7).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

log = logging.getLogger(__name__)


class ResourceGate:
    """CPU and memory gate. It closes at the thresholds and reopens only after CPU stayed below
    ``cpu_threshold - cpu_margin`` and memory below ``memory_threshold - memory_margin`` for ``reopen_after_s``.
    A threshold of 100 percent switches that part of the gate off."""

    def __init__(self, cpu_threshold: float, memory_threshold: float, *, cpu_margin: float = 10.0,
                 memory_margin: float = 5.0, reopen_after_s: float = 10.0, smoothing: float = 0.3,
                 clock: Callable[[], float] = time.monotonic):
        self.cpu_threshold, self.memory_threshold = float(cpu_threshold), float(memory_threshold)
        self.cpu_margin, self.memory_margin = cpu_margin, memory_margin
        self.reopen_after_s, self.smoothing, self.clock = reopen_after_s, smoothing, clock
        self.cpu: float | None = None  # exponentially smoothed CPU percent
        self.memory: float = 0.0
        self.open = True
        self._calm_since: float | None = None
        self.transitions = 0

    def configure(self, cpu_threshold: float, memory_threshold: float) -> None:
        self.cpu_threshold, self.memory_threshold = float(cpu_threshold), float(memory_threshold)

    def observe(self, cpu_percent: float, memory_percent: float) -> bool:
        self.cpu = cpu_percent if self.cpu is None else self.smoothing * cpu_percent + (1 - self.smoothing) * self.cpu
        self.memory = memory_percent
        now = self.clock()
        cpu_limited, memory_limited = self.cpu_threshold < 100, self.memory_threshold < 100  # 100 disables a gate
        if self.open:
            if (cpu_limited and self.cpu >= self.cpu_threshold) or (memory_limited and self.memory >= self.memory_threshold):
                self.open, self._calm_since = False, None
                self.transitions += 1
        elif ((not cpu_limited or self.cpu < self.cpu_threshold - self.cpu_margin)
              and (not memory_limited or self.memory < self.memory_threshold - self.memory_margin)):
            if self._calm_since is None:
                self._calm_since = now
            elif now - self._calm_since >= self.reopen_after_s:
                self.open, self._calm_since = True, None
                self.transitions += 1
        else:
            self._calm_since = None
        return self.open


@dataclass
class WaitStats:
    """A rolling window of wait times (seconds) with a 95th percentile."""

    size: int = 200
    values: deque[float] = field(default_factory=deque)

    def add(self, value: float) -> None:
        self.values.append(value)
        while len(self.values) > self.size:
            self.values.popleft()

    def p95(self) -> float:
        if not self.values:
            return 0.0
        ordered = sorted(self.values)
        return ordered[min(len(ordered) - 1, math.ceil(0.95 * len(ordered)) - 1)]


@dataclass
class GrowthGates:
    """Database pool and HTTP permit gates: they stop creating workers, never claims by Available workers."""

    pool_wait_limit_s: float = 0.05
    permit_wait_limit_s: float = 1.0
    pool_saturation: WaitStats = field(default_factory=lambda: WaitStats(size=60))  # 1.0 when saturated
    http_waits: WaitStats | None = None

    def pool_sample(self, saturated: bool) -> None:
        self.pool_saturation.add(1.0 if saturated else 0.0)

    def pool_ok(self) -> bool:
        # A saturated pool makes new checkouts wait; more than 5 percent of saturated samples means the
        # 95th-percentile wait is no longer near zero, which is above the 50 ms limit.
        return self.pool_saturation.p95() < 1.0

    def http_ok(self) -> bool:
        return self.http_waits is None or self.http_waits.p95() < self.permit_wait_limit_s

    def open(self) -> bool:
        return self.pool_ok() and self.http_ok()


def pool_saturated(engine: Any) -> bool:
    """True when the engine's pool has no idle connection and no overflow left, so a checkout would wait."""
    pool = engine.sync_engine.pool
    try:
        idle = pool.checkedin()
        overflow = pool.overflow()
        max_overflow = getattr(pool, "_max_overflow", 0)
    except AttributeError:  # a pool without these statistics (NullPool, StaticPool) never queues
        return False
    return idle == 0 and (max_overflow < 0 or overflow >= max_overflow)


def available_memory_mb() -> float:
    import psutil

    return psutil.virtual_memory().available / 1_048_576


class ResourceSampler:
    """Samples CPU, memory and the database pool once per ``interval_s`` and feeds the gates."""

    def __init__(self, gate: ResourceGate, growth: GrowthGates, engine: Any, *, interval_s: float = 1.0):
        self.gate, self.growth, self.engine, self.interval_s = gate, growth, engine, interval_s
        self.samples = 0

    def sample_once(self) -> None:
        import psutil

        self.gate.observe(psutil.cpu_percent(interval=None), psutil.virtual_memory().percent)
        self.growth.pool_sample(pool_saturated(self.engine))
        self.samples += 1

    async def run(self, stop: asyncio.Event) -> None:
        import psutil

        psutil.cpu_percent(interval=None)  # the first call only starts the measurement
        while not stop.is_set():
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=self.interval_s)
            try:
                self.sample_once()
            except Exception:  # sampling must never stop the runtime
                log.exception("resource sampling failed")
