"""Test instrumentation: SQL statement logs, fault injection and network/connection overlap recording."""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import Iterator
from dataclasses import dataclass, field
from typing import Any

from sqlalchemy import event


class InjectedFault(RuntimeError):
    """Raised by ``FaultAt`` in place of a SQL statement."""


@dataclass
class StatementLog:
    """Every SQL statement sent through ``engine`` while active, with an optional phase label."""

    engine: Any
    statements: list[tuple[str, str]] = field(default_factory=list)
    phase: str = ""

    def _before(self, conn: Any, cursor: Any, statement: str, parameters: Any, context: Any,
                executemany: bool) -> None:
        self.statements.append((self.phase, " ".join(statement.split())))

    def __enter__(self) -> StatementLog:
        event.listen(self.engine.sync_engine, "before_cursor_execute", self._before)
        return self

    def __exit__(self, *exc: object) -> None:
        event.remove(self.engine.sync_engine, "before_cursor_execute", self._before)

    def matching(self, *needles: str, phase: str | None = None) -> list[str]:
        return [s for p, s in self.statements if (phase is None or p == phase) and any(n in s for n in needles)]

    def writes(self, phase: str | None = None, *, exclude: tuple[str, ...] = ("host_limits",)) -> list[str]:
        found = []
        for p, s in self.statements:
            head = s.lstrip("( ").split(" ", 1)[0].upper()
            if (phase is None or p == phase) and head in ("INSERT", "UPDATE", "DELETE", "WITH") \
                    and not any(x in s for x in exclude):
                if head == "WITH" and not any(k in s for k in (" UPDATE ", " INSERT ", " DELETE ")):
                    continue
                found.append(s)
        return found


@dataclass
class FaultAt:
    """Fails the ``index``-th statement (counted from 0) issued after ``arm()``."""

    engine: Any
    index: int
    armed: bool = False
    seen: int = 0
    fired: str | None = None

    def arm(self) -> None:
        self.armed = True

    def _before(self, conn: Any, cursor: Any, statement: str, parameters: Any, context: Any,
                executemany: bool) -> None:
        if not self.armed or self.fired is not None:
            return
        if self.seen == self.index:
            self.fired = " ".join(statement.split())[:200]
            raise InjectedFault(f"injected fault at statement {self.index}: {self.fired}")
        self.seen += 1

    def __enter__(self) -> FaultAt:
        event.listen(self.engine.sync_engine, "before_cursor_execute", self._before)
        return self

    def __exit__(self, *exc: object) -> None:
        event.remove(self.engine.sync_engine, "before_cursor_execute", self._before)


@dataclass
class OverlapRecorder:
    """Records when database connections are held and when HTTP exchanges run, per asyncio task.

    A connection held by a task, or by an ancestor of a task, while that task's HTTP exchange runs is a
    transaction (or at least a connection) kept open across a network call (Property 14). Ancestry is
    tracked with a task factory, so siblings created by ``asyncio.gather`` are told apart.
    """

    engine: Any
    fetcher: Any = None
    provider: Any = None  # an LLM provider whose calls count as network calls too
    held: list[tuple[float, float, Any]] = field(default_factory=list)
    requests: list[tuple[float, float, Any]] = field(default_factory=list)
    parents: dict[Any, Any] = field(default_factory=dict)
    _open: dict[int, tuple[float, Any]] = field(default_factory=dict)

    def _checkout(self, dbapi_connection: Any, record: Any, proxy: Any) -> None:
        self._open[id(record)] = (time.monotonic(), asyncio.current_task())

    def _checkin(self, dbapi_connection: Any, record: Any) -> None:
        start = self._open.pop(id(record), None)
        if start is not None:
            self.held.append((start[0], time.monotonic(), start[1]))

    def _factory(self, loop: Any, coro: Any, **kwargs: Any) -> Any:
        task = asyncio.Task(coro, loop=loop, **kwargs)
        self.parents[task] = asyncio.current_task(loop)
        return task

    def chain(self, task: Any) -> list[Any]:
        found = []
        while task is not None and task not in found:
            found.append(task)
            task = self.parents.get(task)
        return found

    @contextlib.contextmanager
    def active(self) -> Iterator[OverlapRecorder]:
        loop = asyncio.get_running_loop()
        previous_factory = loop.get_task_factory()
        client = self.fetcher.client if self.fetcher is not None else None
        original_stream = client.stream if client is not None else None
        provider = self.provider
        original_call = provider.complete_structured if provider is not None else None
        recorder = self

        async def call(request: Any) -> Any:
            started, task = time.monotonic(), asyncio.current_task()
            try:
                return await original_call(request)  # type: ignore[misc]
            finally:
                recorder.requests.append((started, time.monotonic(), task))

        @contextlib.asynccontextmanager
        async def stream(*args: Any, **kwargs: Any) -> Any:
            started, task = time.monotonic(), asyncio.current_task()
            try:
                async with original_stream(*args, **kwargs) as response:
                    yield response
            finally:
                recorder.requests.append((started, time.monotonic(), task))

        loop.set_task_factory(self._factory)
        if client is not None:
            client.stream = stream
        if provider is not None:
            provider.complete_structured = call
        event.listen(self.engine.sync_engine, "checkout", self._checkout)
        event.listen(self.engine.sync_engine, "checkin", self._checkin)
        try:
            yield self
        finally:
            event.remove(self.engine.sync_engine, "checkout", self._checkout)
            event.remove(self.engine.sync_engine, "checkin", self._checkin)
            if client is not None:
                del client.stream  # back to the class method
            if provider is not None:
                del provider.complete_structured
            loop.set_task_factory(previous_factory)

    def violations(self) -> list[tuple[tuple[float, float], tuple[float, float]]]:
        found = []
        for r_start, r_end, r_task in self.requests:
            lineage = self.chain(r_task)
            for c_start, c_end, c_task in self.held:
                if c_task in lineage and c_start < r_end and r_start < c_end:
                    found.append(((c_start, c_end), (r_start, r_end)))
        return found
