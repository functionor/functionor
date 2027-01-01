"""Worker_Runtime: hosts a pool of reusable workers in one process (design.md sections 4 to 6).

The runtime offers its Available workers, plus any new workers the Autoscaler allows, to the
claim transaction. Claims go to Available workers first. Each claimed task runs in its own
asyncio task. A process-level heartbeat renews all held leases in one statement; a task whose
lease is lost is cancelled and its unsaved results are discarded.
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from app.agents.capacity import Autoscaler, CapacityReport, local_limit, min_workers_share
from app.agents.resources import GrowthGates, ResourceGate, ResourceSampler, available_memory_mb
from app.agents.worker import WorkerAgent, WorkerState
from app.config.system_config import SystemConfigCache
from app.core.settings import Settings
from app.enrichment.claim import claim_enrichment_batches
from app.extraction.http import CURRENT_WORKER
from app.queue.claim import Claim, claim_monitoring_tasks
from app.queue.lease import Lease, StaleLease, fail_task, release_task, renew_leases

log = logging.getLogger(__name__)


@dataclass
class TaskContext:
    """Everything a task handler gets. Handlers do network work first and then one fenced commit."""

    claim: Claim
    lease: Lease
    worker: WorkerAgent
    engine: AsyncEngine
    services: dict[str, Any] = field(default_factory=dict)


Handler = Callable[[TaskContext], Awaitable[None]]


class WorkerRuntime:
    def __init__(self, engine: AsyncEngine, settings: Settings, handlers: dict[str, Handler], *,
                 services: dict[str, Any] | None = None, poll_interval_s: float = 2.0,
                 heartbeat_interval_s: float | None = None, idle_check_s: float = 5.0,
                 autoscaler: Autoscaler | None = None, claimer: Callable[..., Awaitable[list[Claim]]] | None = None,
                 enrichment_claimer: Callable[..., Awaitable[list[Claim]]] | None = None,
                 resource_gate: ResourceGate | None = None, growth_gates: GrowthGates | None = None,
                 sample_resources: bool = True, listen: bool = True, browser_slots: int = 0):
        self.engine = engine
        self.settings = settings
        self.handlers = handlers
        self.services = services or {}
        self.instance_id = settings.resolved_instance_id()
        self.poll_interval_s = poll_interval_s
        self.heartbeat_interval_s = heartbeat_interval_s
        self.idle_check_s = idle_check_s
        self.autoscaler = autoscaler or Autoscaler()
        self.claimer = claimer or claim_monitoring_tasks
        self.enrichment_claimer = enrichment_claimer or claim_enrichment_batches
        self.config = SystemConfigCache(engine, reload_interval_s=5.0)
        self.workers: dict[str, WorkerAgent] = {}
        self._tasks: dict[str, asyncio.Task[None]] = {}
        self._lost: set[int] = set()
        self._ids = itertools.count()
        self._wake = asyncio.Event()
        self._stopping = asyncio.Event()
        self._draining = False
        self.claimed_total = 0
        # Admission gates (design.md section 5): CPU and memory stop claims; pool and permit waits stop growth.
        self.gate = resource_gate or ResourceGate(80, 85)
        self.growth = growth_gates or GrowthGates()
        self.sample_resources = sample_resources
        self.listen = listen
        self.browser_slots = browser_slots  # browser sessions this process can run (Type 5)
        scan = self.services.get("scan")
        self.fetcher = getattr(scan, "fetcher", None)
        self.limiter = getattr(scan, "limiter", None)
        if self.fetcher is not None and self.growth.http_waits is None:
            self.growth.http_waits = self.fetcher.permit_waits
        self.live_processes = max(1, settings.worker_processes)
        self._free_estimate: int | None = None  # global monitoring capacity left; None means unknown
        self._config_dirty = False
        # Held while a claim is in flight, so that drain() waits for the claimed tasks to be handed over
        # before it collects the tasks it lets finish.
        self._allocation_lock = asyncio.Lock()

    # ------------------------------------------------------------------ public

    def report(self, running_tasks: int, configured_maximum: int) -> CapacityReport:
        available = sum(1 for w in self.workers.values() if w.state == WorkerState.AVAILABLE)
        existing = sum(1 for w in self.workers.values() if w.state != WorkerState.TERMINATED)
        return CapacityReport(existing, available, running_tasks, configured_maximum,
                              max(0, configured_maximum - running_tasks))

    def wake(self) -> None:
        self._wake.set()

    async def run(self, stop: asyncio.Event, *, drain_timeout_s: float = 600.0) -> None:
        await self._apply_config(await self.config.get())
        loops = [asyncio.create_task(self._allocator_loop(), name="allocator"),
                 asyncio.create_task(self._heartbeat_loop(), name="heartbeat"),
                 asyncio.create_task(self._idle_loop(), name="idle")]
        if self.sample_resources:
            sampler = ResourceSampler(self.gate, self.growth, self.engine)
            loops.append(asyncio.create_task(sampler.run(self._stopping), name="resources"))
        if self.listen:
            loops.append(asyncio.create_task(self._listen_loop(), name="listen"))
        try:
            await stop.wait()
        finally:
            await self.drain(drain_timeout_s)
            for loop in loops:
                loop.cancel()
            for loop in loops:
                with contextlib.suppress(asyncio.CancelledError):
                    await loop

    async def drain(self, timeout_s: float) -> None:
        """Stop claiming; let busy workers finish, then release what is left (Requirement 5.8)."""
        self._draining = True
        self._stopping.set()
        async with self._allocation_lock:  # a claim in flight hands its tasks over first; no claim follows it
            pass
        for worker in self.workers.values():
            if worker.state == WorkerState.BUSY:
                worker.transition(WorkerState.DRAINING)
        pending = [t for t in self._tasks.values() if not t.done()]
        if pending:
            done, still = await asyncio.wait(pending, timeout=timeout_s)
            for task in still:
                task.cancel()
            for task in still:
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
        idle = [w for w in self.workers.values() if w.state == WorkerState.AVAILABLE]
        for worker in idle:
            worker.transition(WorkerState.TERMINATED)
        await self._registry_status([w.worker_id for w in self.workers.values()], "terminated")

    def _browser_capacity(self, reserve_mb: int) -> int:
        """Browser sessions this process may start now: its slots minus running browser tasks, and none while
        free memory is below the browser reserve (design.md section 5, Backpressure)."""
        if self.browser_slots <= 0:
            return 0
        busy = sum(1 for w in self.workers.values() if w.claim is not None and w.claim.requires_browser)
        if available_memory_mb() < reserve_mb:
            return 0
        return max(0, self.browser_slots - busy)

    async def allocate_once(self) -> int:
        """Claim work for Available workers and allowed new workers. Returns the number of claims."""
        async with self._allocation_lock:
            if self._draining:
                return 0
            return await self._allocate()

    async def _allocate(self) -> int:
        if self._config_dirty:
            self._config_dirty = False
            await self.config.refresh()
        values = await self.config.get()
        await self._apply_config(values)
        if not self.gate.open:  # CPU or memory above its threshold: this server claims nothing (Requirement 8.6)
            return 0
        available = [w for w in self.workers.values() if w.state == WorkerState.AVAILABLE]
        existing = sum(1 for w in self.workers.values() if w.state not in (WorkerState.TERMINATED,))
        limit = local_limit(values.max_agents, self.settings.worker_max_local)
        allowance = self.autoscaler.creation_allowance(existing=existing, available=len(available), limit=limit,
                                                       gates_open=self.growth.open())
        # One claim transaction takes at most claim_batch_size tasks; the allocator loop claims again at once
        # after a successful claim, so more work follows without waiting for the poll timer.
        batch = values.runtime_settings.claim_batch_size
        offered = [w.worker_id for w in available][:batch]
        offered += [f"{self.instance_id}/{next(self._ids)}" for _ in range(min(allowance, batch - len(offered)))]
        if not offered:
            return 0
        supported = [t for t in self.handlers if t != "llm_enrichment"]
        claims: list[Claim] = []
        if supported and (self._free_estimate is None or self._free_estimate > 0):  # claim i goes to offered[i]
            info: dict[str, Any] = {}
            claims = await self.claimer(self.engine, offered, instance_id=self.instance_id, supported_types=supported,
                                        browser_capacity=self._browser_capacity(
                                            values.runtime_settings.browser_memory_reserve_mb), info=info)
            self._free_estimate = info.get("free")
        if "llm_enrichment" in self.handlers and len(claims) < len(offered):
            claims += await self.enrichment_claimer(self.engine, offered[len(claims):], instance_id=self.instance_id)
        created = 0
        by_id = {w.worker_id: w for w in available}
        for claim in claims:
            worker = by_id.get(claim.worker_id)
            if worker is None:
                worker = WorkerAgent(claim.worker_id)
                worker.ready()
                self.workers[worker.worker_id] = worker
                created += 1
            worker.assign(claim)
            self._tasks[worker.worker_id] = asyncio.create_task(self._execute(worker, claim),
                                                                name=f"task-{claim.task_id}")
        self.autoscaler.created(created)
        self.claimed_total += len(claims)
        return len(claims)

    # ------------------------------------------------------------------ loops

    async def _allocator_loop(self) -> None:
        idle_wait = self.poll_interval_s
        while not self._stopping.is_set():
            try:
                claimed = await self.allocate_once()
            except Exception:  # database outage: back off and retry
                log.exception("claim failed")
                claimed = 0
            if claimed:
                idle_wait = self.poll_interval_s
                continue
            self._wake.clear()
            try:
                await asyncio.wait_for(self._wake.wait(), timeout=idle_wait)
            except TimeoutError:  # the poll timer revalidates the capacity estimate
                self._free_estimate = None
            idle_wait = min(idle_wait * 1.5, max(self.poll_interval_s, 10.0))

    async def _apply_config(self, values: Any) -> None:
        """Hot reload: thresholds, scaling steps and the per-process HTTP share follow ``system_config``."""
        rs = values.runtime_settings
        self.gate.configure(float(values.cpu_threshold), float(values.memory_threshold))
        self.autoscaler.configure(scale_up_step=rs.scale_up_step, scale_up_cooldown_s=rs.scale_up_cooldown_s,
                                  scale_down_step=rs.scale_down_step, scale_down_cooldown_s=rs.scale_down_cooldown_s)
        if self.fetcher is not None:
            self.fetcher.configure_permits(max(1, values.max_global_http_requests // self.live_processes),
                                           values.max_http_requests_per_worker)
        if self.limiter is not None:
            self.limiter.processes = self.live_processes

    async def _listen_loop(self) -> None:
        """Wake the allocator on NOTIFY: new tasks, freed capacity, changed configuration."""
        def on_notify(_connection: Any, _pid: int, channel: str, _payload: str) -> None:
            if channel in ("jm_capacity", "jm_config"):
                self._free_estimate = None
            if channel == "jm_config":
                self._config_dirty = True
            self._wake.set()

        channels = ("jm_tasks", "jm_capacity", "jm_config")
        while not self._stopping.is_set():
            try:
                async with self.engine.connect() as conn:
                    driver = (await conn.get_raw_connection()).driver_connection
                    for channel in channels:
                        await driver.add_listener(channel, on_notify)
                    try:
                        await self._stopping.wait()
                    finally:
                        for channel in channels:
                            with contextlib.suppress(Exception):
                                await driver.remove_listener(channel, on_notify)
            except Exception:  # a lost connection: polling continues, listen again later
                log.exception("LISTEN failed")
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._stopping.wait(), timeout=5.0)

    async def refresh_live_processes(self) -> int:
        """The number of worker processes with a live heartbeat, this one included (design.md section 8)."""
        try:
            async with self.engine.connect() as conn:
                others = (await conn.execute(text("""
                    SELECT count(DISTINCT w.instance_id) FROM agent_workers w, system_config s
                     WHERE s.id = 1 AND w.instance_id <> :me
                       AND w.worker_status IN ('starting', 'available', 'busy', 'draining')
                       AND w.last_heartbeat_at > clock_timestamp() - 3 * s.heartbeat_interval"""),
                    {"me": self.instance_id})).scalar_one()
            self.live_processes = int(others) + 1
        except Exception:  # the registry cannot be read: fall back to the WORKER_PROCESSES setting
            self.live_processes = max(1, self.settings.worker_processes)
        return self.live_processes

    async def _heartbeat_loop(self) -> None:
        while not self._stopping.is_set():
            values = await self.config.get()
            interval = self.heartbeat_interval_s or values.heartbeat_interval.total_seconds()
            await asyncio.sleep(interval)
            await self.heartbeat_once()

    async def heartbeat_once(self) -> None:
        busy = [w for w in self.workers.values()
                if w.claim is not None and w.state in (WorkerState.BUSY, WorkerState.DRAINING) and not w.committing]
        leases = [Lease(task_id, w.worker_id, w.claim.lease_token, w.claim.run_id)  # type: ignore[union-attr]
                  for w in busy for task_id in w.claim.task_ids]  # type: ignore[union-attr]
        try:
            held = await renew_leases(self.engine, leases)
        except Exception:
            log.exception("heartbeat failed")
            return
        for worker in busy:
            claim = worker.claim
            if claim is not None and not set(claim.task_ids) <= held and not worker.committing:
                self._lost.add(claim.task_id)
                task = self._tasks.get(worker.worker_id)
                if task is not None and not task.done():
                    log.warning("lease lost; cancelling task", extra={"task_id": claim.task_id,
                                                                       "worker_id": worker.worker_id})
                    task.cancel()
        await self._registry_heartbeat()
        await self.refresh_live_processes()

    async def _idle_loop(self) -> None:
        while not self._stopping.is_set():
            await asyncio.sleep(self.idle_check_s)
            values = await self.config.get()
            idle = sorted((w for w in self.workers.values() if w.state == WorkerState.AVAILABLE),
                          key=lambda w: w.idle_since)
            existing = sum(1 for w in self.workers.values() if w.state != WorkerState.TERMINATED)
            now = time.monotonic()
            stop = self.autoscaler.idle_to_stop(
                [now - w.idle_since for w in idle], existing=existing,
                keep=min_workers_share(values.min_agents, self.settings.worker_processes),
                idle_timeout_s=values.worker_idle_timeout.total_seconds())
            stopped = idle[:stop]
            for worker in stopped:
                worker.transition(WorkerState.TERMINATED)
                self.workers.pop(worker.worker_id, None)
                if self.fetcher is not None:
                    self.fetcher.forget_worker(worker.worker_id)
            if stopped:
                await self._registry_status([w.worker_id for w in stopped], "terminated")

    # ------------------------------------------------------------------ execution

    async def _execute(self, worker: WorkerAgent, claim: Claim) -> None:
        lease = Lease(claim.task_id, claim.worker_id, claim.lease_token, claim.run_id, batch=claim.batch)
        handler = self.handlers[claim.task_type]
        CURRENT_WORKER.set(worker.worker_id)  # requests of this task use the worker's HTTP permits
        try:
            await handler(TaskContext(claim, lease, worker, self.engine, self.services))
        except asyncio.CancelledError:
            if claim.task_id in self._lost:
                log.warning("task cancelled after its lease was lost", extra={"task_id": claim.task_id})
            else:
                with contextlib.suppress(StaleLease):
                    await asyncio.shield(release_task(self.engine, lease, "shutdown"))
        except StaleLease:
            log.warning("stale lease: results discarded", extra={"task_id": claim.task_id})
        except Exception as exc:
            log.exception("task failed", extra={"task_id": claim.task_id, "task_type": claim.task_type})
            with contextlib.suppress(StaleLease):
                await fail_task(self.engine, lease, f"{type(exc).__name__}: {exc}")
        finally:
            self._lost.discard(claim.task_id)
            self._tasks.pop(worker.worker_id, None)
            worker.finish()
            if claim.task_type != "llm_enrichment" and self._free_estimate is not None:
                self._free_estimate += 1  # this process freed one monitoring slot
            self._wake.set()

    # ------------------------------------------------------------------ registry (agent_workers)

    async def _registry_status(self, worker_ids: list[str], status: str) -> None:
        if not worker_ids:
            return
        try:
            async with self.engine.begin() as conn:
                await conn.execute(text(
                    "UPDATE agent_workers SET worker_status = :s, current_task_id = NULL, "
                    "last_heartbeat_at = clock_timestamp() WHERE worker_id = ANY(CAST(:ids AS text[]))"),
                    {"s": status, "ids": worker_ids})
        except Exception:
            log.exception("registry update failed")

    async def _registry_heartbeat(self) -> None:
        live = [w for w in self.workers.values() if w.state != WorkerState.TERMINATED]
        if not live:
            return
        try:
            async with self.engine.begin() as conn:
                await conn.execute(text("""
                    INSERT INTO agent_workers (worker_id, instance_id, worker_status, current_task_id, last_heartbeat_at)
                    SELECT x.w, :inst, x.s, x.t, clock_timestamp()
                      FROM unnest(CAST(:ws AS text[]), CAST(:ss AS text[]), CAST(:ts AS bigint[])) AS x(w, s, t)
                    ON CONFLICT (worker_id) DO UPDATE
                       SET worker_status = EXCLUDED.worker_status, current_task_id = EXCLUDED.current_task_id,
                           last_heartbeat_at = EXCLUDED.last_heartbeat_at"""),
                    {"inst": self.instance_id, "ws": [w.worker_id for w in live], "ss": [w.state.value for w in live],
                     "ts": [w.claim.task_id if w.claim else None for w in live]})
        except Exception:
            log.exception("registry heartbeat failed")
