"""The single reusable worker template and its state machine (Requirements 5.1 to 5.4, Property 8)."""

from __future__ import annotations

import time
from enum import StrEnum
from typing import Any

from app.queue.claim import Claim


class WorkerState(StrEnum):
    STARTING = "starting"
    AVAILABLE = "available"
    BUSY = "busy"
    DRAINING = "draining"
    FAILED = "failed"
    TERMINATED = "terminated"


ALLOWED_TRANSITIONS: dict[WorkerState, frozenset[WorkerState]] = {
    WorkerState.STARTING: frozenset({WorkerState.AVAILABLE, WorkerState.FAILED}),
    WorkerState.AVAILABLE: frozenset({WorkerState.BUSY, WorkerState.TERMINATED}),
    WorkerState.BUSY: frozenset({WorkerState.AVAILABLE, WorkerState.DRAINING, WorkerState.FAILED}),
    WorkerState.DRAINING: frozenset({WorkerState.TERMINATED}),
    WorkerState.FAILED: frozenset({WorkerState.TERMINATED}),
    WorkerState.TERMINATED: frozenset(),
}


class InvalidTransition(RuntimeError):
    pass


class WorkerAgent:
    """One asyncio execution unit. It runs at most one task at a time and is reused across Sources.

    ``context`` holds company-specific temporary state (cookies, session headers, browser contexts,
    extraction context). It is cleared after every assignment (Requirement 5.2).
    """

    def __init__(self, worker_id: str):
        self.worker_id = worker_id
        self.state = WorkerState.STARTING
        self.claim: Claim | None = None
        self.context: dict[str, Any] = {}
        self.idle_since = time.monotonic()
        self.assignments = 0
        self.committing = False

    def transition(self, new: WorkerState) -> None:
        if new not in ALLOWED_TRANSITIONS[self.state]:
            raise InvalidTransition(f"{self.worker_id}: {self.state} -> {new} is not allowed")
        if new in (WorkerState.AVAILABLE, WorkerState.TERMINATED) and self.claim is not None:
            raise InvalidTransition(f"{self.worker_id} still holds task {self.claim.task_id}")
        self.state = new

    def ready(self) -> None:
        """Starting -> Available, once the worker's resources are ready."""
        if self.state != WorkerState.STARTING:
            raise InvalidTransition(f"{self.worker_id}: ready() is only valid while starting")
        self.transition(WorkerState.AVAILABLE)
        self.idle_since = time.monotonic()

    def assign(self, claim: Claim) -> None:
        if self.claim is not None:
            raise InvalidTransition(f"{self.worker_id} already holds task {self.claim.task_id}")
        if self.context:
            raise InvalidTransition(f"{self.worker_id} still holds state from a previous assignment")
        self.transition(WorkerState.BUSY)
        self.claim = claim
        self.assignments += 1

    def finish(self) -> None:
        """Release the assignment and reset company-specific state."""
        self.claim = None
        self.committing = False
        self.reset()
        if self.state == WorkerState.FAILED:
            return
        if self.state == WorkerState.DRAINING:
            self.transition(WorkerState.TERMINATED)
        elif self.state == WorkerState.BUSY:
            self.transition(WorkerState.AVAILABLE)
            self.idle_since = time.monotonic()

    def reset(self) -> None:
        for value in list(self.context.values()):
            close = getattr(value, "close_sync", None)
            if callable(close):
                close()
        self.context.clear()

    def fail(self) -> None:
        self.claim = None
        self.reset()
        self.transition(WorkerState.FAILED)
