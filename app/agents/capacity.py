"""Capacity arithmetic and the basic Autoscaler (design.md section 5, Requirements 5.6, 5.7, 7.3, 7.7).

Pure functions so that they can be property-tested (Property 6). The claim transaction alone
decides how many tasks run; this module only decides how many workers a process keeps.
"""

from __future__ import annotations

import math
import time
from dataclasses import dataclass


@dataclass(frozen=True)
class CapacityReport:
    """The separate values that Requirement 5.6 asks for."""

    existing_workers: int
    available_workers: int
    running_tasks: int
    configured_maximum: int
    available_capacity: int


def available_capacity(*, configured_maximum: int, running_tasks: int, local_limit: int, existing_workers: int,
                       available_workers: int, gates_open: bool, browser_slots: int | None = None,
                       needs_browser: bool = False) -> int:
    """Work this process could start now: the minimum over every applicable limit."""
    global_free = max(0, configured_maximum - running_tasks)
    local_free = max(0, local_limit - existing_workers) + available_workers
    limits = [global_free, local_free]
    if not gates_open:
        limits.append(available_workers)  # a closed gate stops growth, idle workers may still take work
    if needs_browser and browser_slots is not None:
        limits.append(max(0, browser_slots))
    return max(0, min(limits))


def local_limit(max_agents: int, worker_max_local: int | None) -> int:
    return max(0, min(max_agents, worker_max_local if worker_max_local is not None else max_agents))


def min_workers_share(min_agents: int, processes: int) -> int:
    return math.ceil(min_agents / max(1, processes))


class Autoscaler:
    """Decides how many new workers may be created and which idle workers may stop."""

    def __init__(self, *, scale_up_step: int = 10, scale_up_cooldown_s: float = 2.0, scale_down_step: int = 5,
                 scale_down_cooldown_s: float = 30.0, clock=time.monotonic):  # type: ignore[no-untyped-def]
        self.scale_up_step = scale_up_step
        self.scale_up_cooldown_s = scale_up_cooldown_s
        self.scale_down_step = scale_down_step
        self.scale_down_cooldown_s = scale_down_cooldown_s
        self.clock = clock
        self._last_up = -math.inf
        self._last_down = -math.inf

    def configure(self, *, scale_up_step: int, scale_up_cooldown_s: float, scale_down_step: int,
                  scale_down_cooldown_s: float) -> None:
        """Apply the runtime settings of ``system_config`` (hot reload)."""
        self.scale_up_step, self.scale_up_cooldown_s = scale_up_step, scale_up_cooldown_s
        self.scale_down_step, self.scale_down_cooldown_s = scale_down_step, scale_down_cooldown_s

    def creation_allowance(self, *, existing: int, available: int, limit: int, gates_open: bool) -> int:
        """New workers this tick. Idle workers are always reused first (Requirement 5.7)."""
        if available > 0 or not gates_open:
            return 0
        if self.clock() - self._last_up < self.scale_up_cooldown_s:
            return 0
        return max(0, min(self.scale_up_step, limit - existing))

    def created(self, count: int) -> None:
        if count > 0:
            self._last_up = self.clock()

    def idle_to_stop(self, idle_seconds: list[float], *, existing: int, keep: int, idle_timeout_s: float) -> int:
        """How many of the longest-idle workers to terminate now."""
        if self.clock() - self._last_down < self.scale_down_cooldown_s:
            return 0
        expired = sum(1 for s in idle_seconds if s >= idle_timeout_s)
        count = max(0, min(expired, self.scale_down_step, existing - keep))
        if count:
            self._last_down = self.clock()
        return count
