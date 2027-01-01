"""Enrichment_Service core: one claimed batch of enrichment tasks through the LLM provider
(design.md section 10; Requirements 30 and 31).

Order of work for one claim, so that no transaction is open during the provider call (Requirement 34.4):
1. read the snapshots and look for versions that can be reused (no call, no budget);
2. fit the batch to the model limits, then reserve the request and record its items in one fenced
   transaction under the budget lock (Requirement 31.4);
3. compare-and-set the call to ``sent`` and call the provider;
4. map records by correlation ID only, validate each one, and apply everything in one fenced
   transaction: versions for the latest snapshots, superseded stale results, individual retries for
   invalid and missing records, and the call's reported usage (Requirements 31.3 to 31.12).
"""

from __future__ import annotations

import asyncio
import logging
import math
import time
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any
from urllib.parse import urlsplit

from sqlalchemy import text

from app.agents.runtime import TaskContext
from app.config.models import LlmOutputConfig, ModelLimits
from app.config.shared import SharedConfigStore
from app.config.system_config import SystemConfigCache
from app.enrichment.budget import (
    RECHECK_AFTER,
    BudgetExhausted,
    PlannedItem,
    mark_sent,
    read_usage,
    reserve_call,
)
from app.enrichment.commit import BatchResult, CallOutcome, ItemOutcome, commit_batch, record_call
from app.enrichment.versions import Snapshot, existing_versions
from app.extraction.host_limiter import HostLimiter
from app.llm.cost import estimate_cost
from app.llm.provider import LLMProvider, ProviderResult
from app.llm.request import ItemInput, build_request, fixed_tokens, item_tokens, source_fields
from app.llm.schema import validate_record
from app.queue.lease import fenced
from app.version import PIPELINE_VERSION

log = logging.getLogger(__name__)

OUTPUT_TOKENS_PER_JOB = 1500  # expected output per job until output statistics exist (task 18.2)
LIMIT_SHARE = 0.85  # share of the context window and of the output limit a batch may use
WHOLE_REQUEST_FAILURES = ("error", "rate_limited")
OVERSIZED = ("truncated", "context_limit")


@dataclass
class EnrichmentServices:
    providers: dict[str, LLMProvider]
    shared: SharedConfigStore
    config: SystemConfigCache

    def provider_for(self, settings: Any) -> LLMProvider | None:
        """The configured provider, or None when it is unavailable or a paid provider is not enabled."""
        provider = self.providers.get(settings.provider)
        if provider is None or (provider.name != "mock" and not settings.enabled):
            return None
        return provider


async def _db_now(ctx: TaskContext) -> datetime:
    async with ctx.engine.connect() as conn:
        return (await conn.execute(text("SELECT clock_timestamp()"))).scalar_one()


def now_plus(now: datetime, delta: timedelta) -> datetime:
    return now + delta


async def load_snapshots(ctx: TaskContext) -> list[Snapshot]:
    async with ctx.engine.connect() as conn:
        rows = await conn.execute(text("""
            SELECT t.id, t.raw_job_id, t.retry_count, t.execution_payload, r.job_id, r.source_job_id, r.run_id,
                   coalesce(r.raw_description, '') AS description, r.source_metadata
              FROM agent_tasks t JOIN raw_jobs r ON r.id = t.raw_job_id
             WHERE t.id = ANY(CAST(:ids AS bigint[]))
             ORDER BY t.id"""), {"ids": list(ctx.lease.task_ids)})
        return [Snapshot(int(r.id), int(r.raw_job_id), r.job_id, r.source_job_id, r.run_id, int(r.retry_count),
                         dict(r.execution_payload or {}), r.description, dict(r.source_metadata or {}))
                for r in rows]


def backend_values(snapshot: Snapshot) -> dict[str, Any]:
    """Values the backend controls, from the listing the Source supplied (Requirement 30.7)."""
    listing = snapshot.metadata.get("listing") or {}
    return {"external_job_id": listing.get("external_job_id"), "job_url": listing.get("url"),
            "application_url": listing.get("apply_url")}


def input_text(snapshot: Snapshot) -> str:
    """Everything the model was given about the job: the description and the listing's source fields."""
    listing = snapshot.metadata.get("listing") or {}
    return "\n".join([snapshot.description, *(str(v) for v in source_fields(listing).values())])


@dataclass
class BatchPlan:
    """The jobs of one request and the estimate it is reserved with (design.md section 10, Batch sizing)."""

    chosen: list[int]
    later: list[int]  # fit alone, but not into this request; released to the queue without a retry
    too_large: list[int]  # cannot fit even alone: unresolved with input_too_large
    input_tokens: int
    output_tokens: int
    budget_limited: bool = False  # a job was left out only because of the remaining token or cost budget


def plan_batch(fixed: int, sizes: list[int], limits: ModelLimits, batch_size: int, out_per_job: int, *,
               remaining_tokens: int | None = None, remaining_cost: Decimal | None = None) -> BatchPlan:
    """Pack jobs in queue order into one request (Requirement 31.2, Property 52): the estimated input (``fixed`` plus
    each job's tokens) plus ``n`` times the expected output per job fits within 85 percent of the context window,
    ``n`` times the output fits within 85 percent of the output limit, the request fits the model's tokens per
    minute, and its tokens and cost fit the remaining budget; ``n`` never exceeds ``batch_size``."""
    context_cap = LIMIT_SHARE * limits.context_window
    output_cap = LIMIT_SHARE * limits.max_output_tokens
    chosen: list[int] = []
    later: list[int] = []
    too_large: list[int] = []
    total = fixed
    budget_limited = False
    for index, tokens in enumerate(sizes):
        if fixed + tokens + out_per_job > context_cap or out_per_job > output_cap or (
                limits.tpm is not None and fixed + tokens + out_per_job > limits.tpm):
            too_large.append(index)
            continue
        n = len(chosen) + 1
        request = total + tokens + n * out_per_job
        if (n > batch_size or request > context_cap or n * out_per_job > output_cap
                or (limits.tpm is not None and request > limits.tpm)):
            later.append(index)
            continue
        if (remaining_tokens is not None and request > remaining_tokens) or (
                remaining_cost is not None and estimate_cost(limits, total + tokens, n * out_per_job) > remaining_cost):
            later.append(index)
            budget_limited = True
            continue
        chosen.append(index)
        total += tokens
    return BatchPlan(chosen, later, too_large, total, len(chosen) * out_per_job, budget_limited)


def fit_batch(provider: LLMProvider, output: LlmOutputConfig, model: str, limits: ModelLimits,
              inputs: list[ItemInput], batch_size: int, *, out_per_job: int = OUTPUT_TOKENS_PER_JOB,
              remaining_tokens: int | None = None, remaining_cost: Decimal | None = None) -> BatchPlan:
    """``plan_batch`` with the provider's token estimates for the instructions, the schema and each job."""
    fixed = fixed_tokens(provider, output, model)
    sizes = [item_tokens(provider, item, model) for item in inputs]
    return plan_batch(fixed, sizes, limits, batch_size, out_per_job, remaining_tokens=remaining_tokens,
                      remaining_cost=remaining_cost)


async def output_tokens_per_job(conn: Any, *, window: int = 200) -> int:
    """The 90th percentile of output tokens per job over the last ``window`` enriched jobs, from the reported usage
    of succeeded calls; ``OUTPUT_TOKENS_PER_JOB`` until such calls exist (design.md section 10)."""
    rows = await conn.execute(text("""
        SELECT output_tokens, batch_size FROM llm_calls
         WHERE purpose = 'job_enrichment' AND request_status = 'succeeded' AND output_tokens > 0 AND batch_size > 0
         ORDER BY id DESC LIMIT :n"""), {"n": window})
    per_job: list[int] = []
    for row in rows:
        per_job.extend([math.ceil(int(row.output_tokens) / int(row.batch_size))] * int(row.batch_size))
        if len(per_job) >= window:
            break
    if not per_job:
        return OUTPUT_TOKENS_PER_JOB
    ordered = sorted(per_job[:window])
    return max(1, ordered[math.ceil(0.9 * len(ordered)) - 1])


def provider_host(settings: Any) -> str:
    """The ``host_limits`` domain of the configured provider: its endpoint's host, or ``<provider>.llm``."""
    if settings.endpoint:
        host = urlsplit(settings.endpoint).hostname
        if host:
            return host.lower()
    return f"{settings.provider}.llm"


async def provider_blocked_until(engine: Any, host: str) -> datetime | None:
    async with engine.connect() as conn:
        return (await conn.execute(text(
            "SELECT blocked_until FROM host_limits WHERE domain = :d AND blocked_until > clock_timestamp()"),
            {"d": host})).scalar_one_or_none()


def map_records(output_json: Any, expected: set[str]) -> tuple[dict[str, list[dict[str, Any]]], list[Any]]:
    """Records grouped by correlation ID, and the correlation IDs that were not expected. Array positions
    are never used (Requirement 31.3)."""
    records = output_json.get("records") if isinstance(output_json, dict) else None
    grouped: dict[str, list[dict[str, Any]]] = {}
    unknown: list[Any] = []
    for record in records if isinstance(records, list) else []:
        correlation = record.get("correlation_id") if isinstance(record, dict) else None
        if isinstance(correlation, str) and correlation in expected:
            grouped.setdefault(correlation, []).append(record)
        else:
            unknown.append(correlation if isinstance(correlation, (str, int)) else repr(correlation)[:80])
    return grouped, unknown


def classify_items(result: ProviderResult, reservation_items: list[Any], snapshots: dict[int, Snapshot],
                   output: LlmOutputConfig, now: datetime, batch: BatchResult) -> dict[str, Any]:
    """Per-item outcomes and task decisions for one provider result. Returns error details for the call."""
    if result.status in WHOLE_REQUEST_FAILURES or result.status == "uncertain" or (
            result.status == "ok" and not isinstance((result.output_json or {}).get("records"), list)):
        status = "uncertain" if result.status == "uncertain" else "request_failed"
        for item in reservation_items:
            snapshot = snapshots[item.task_id]
            batch.items.append(ItemOutcome(item.item_id, snapshot, status, [result.error or result.status]))
            batch.decide(snapshot, "retry", backoff=True, error=f"llm request {result.status}")
        return {"failure": result.status if result.status != "ok" else "invalid_output", "error": result.error}
    if result.status in OVERSIZED:
        for item in reservation_items:
            batch.items.append(ItemOutcome(item.item_id, snapshots[item.task_id], result.status, [result.status]))
        if len(reservation_items) > 1:  # the caller sends the halves as new requests (Requirement 31.7)
            return {"failure": result.status, "split": True}
        snapshot = snapshots[reservation_items[0].task_id]
        if snapshot.payload.get("reduced_output"):  # already retried alone with reduced output
            reason = "output_too_large" if result.status == "truncated" else "input_too_large"
            batch.decide(snapshot, "unresolved", error=f"{reason}: {result.status} with reduced output")
        else:
            batch.decide(snapshot, "retry", single=True, patch={"reduced_output": True},
                         error=f"llm output {result.status}; retried alone with reduced output")
        return {"failure": result.status}
    grouped, unknown = map_records(result.output_json, {i.correlation_id for i in reservation_items})
    for item in reservation_items:
        snapshot = snapshots[item.task_id]
        copies = grouped.get(item.correlation_id, [])
        if not copies:
            batch.items.append(ItemOutcome(item.item_id, snapshot, "missing", ["no record returned"]))
            batch.decide(snapshot, "retry", single=True, error="record missing from the response")
            continue
        if any(copy != copies[0] for copy in copies[1:]):
            batch.items.append(ItemOutcome(item.item_id, snapshot, "duplicate_conflict",
                                           [f"{len(copies)} different records share the correlation ID"]))
            batch.decide(snapshot, "retry", single=True, error="conflicting duplicate records")
            continue
        check = validate_record(output, copies[0], backend=backend_values(snapshot), now=now,
                                input_text=input_text(snapshot))
        if not check.valid:
            batch.items.append(ItemOutcome(item.item_id, snapshot, "invalid", check.errors))
            batch.decide(snapshot, "retry", single=True, error="; ".join(check.errors)[:500])
            continue
        batch.items.append(ItemOutcome(item.item_id, snapshot, "valid", record=check.job, warnings=check.warnings))
        batch.decide(snapshot, "complete")
    duplicates = sorted(c for c, copies in grouped.items() if len(copies) > 1)
    details: dict[str, Any] = {}
    if unknown:
        details["unknown_correlation_ids"] = unknown[:50]
    if duplicates:
        details["duplicate_correlation_ids"] = duplicates[:50]
    return details


async def run_enrichment(ctx: TaskContext) -> None:
    """Handler of the ``enrichment`` pool for one claimed batch (see the module docstring)."""
    services: EnrichmentServices = ctx.services["enrichment"]
    values = await services.config.get()
    output = services.shared.current.llm_output
    settings = values.llm_settings
    limits = settings.limits
    batch = BatchResult()

    async def commit() -> None:
        ctx.worker.committing = True
        try:
            await commit_batch(ctx.engine, ctx.lease, batch, schema_version=output.schema_version,
                               pipeline_version=PIPELINE_VERSION, model_name=settings.model)
        finally:
            ctx.worker.committing = False

    snapshots = await load_snapshots(ctx)
    by_task = {s.task_id: s for s in snapshots}
    async with ctx.engine.connect() as conn:  # reuse before calling (D-11, Requirement 30.12)
        reusable = await existing_versions(conn, [s.raw_job_id for s in snapshots], output.schema_version,
                                           PIPELINE_VERSION)
    pending: list[Snapshot] = []
    for snapshot in snapshots:
        if snapshot.raw_job_id in reusable:
            batch.reused[snapshot.task_id] = reusable[snapshot.raw_job_id]
            batch.decide(snapshot, "complete")
        else:
            pending.append(snapshot)
    provider = services.provider_for(settings)
    if provider is None and pending:  # no usable provider: wait without spending a retry
        log.error("llm provider unavailable or disabled", extra={"provider": settings.provider})
        retry_at = now_plus(await _db_now(ctx), RECHECK_AFTER)
        for snapshot in pending:
            batch.decide(snapshot, "release", at=retry_at, error=f"llm provider {settings.provider} unavailable")
        pending = []
    if not pending or provider is None:
        await commit()
        return
    host = provider_host(settings)
    blocked = await provider_blocked_until(ctx.engine, host)
    if blocked is not None:  # the provider answered 429: wait for its block to end, without a retry
        for snapshot in pending:
            batch.decide(snapshot, "release", at=blocked, error=f"llm provider {host} rate limited")
        await commit()
        return
    async with ctx.engine.connect() as conn:
        out_per_job = await output_tokens_per_job(conn)
        usage = await read_usage(conn, values)
    remaining = usage.remaining(values)
    inputs = [ItemInput("c-0", source_fields(s.metadata.get("listing") or {}), s.description) for s in pending]
    plan = fit_batch(provider, output, settings.model, limits, inputs, values.llm_batch_size, out_per_job=out_per_job,
                     remaining_tokens=remaining["tokens"], remaining_cost=remaining["cost"])
    for index in plan.too_large:
        batch.decide(pending[index], "unresolved", error="input_too_large")
    if not plan.chosen and plan.budget_limited:  # n_budget is 0: no batch is formed (design.md section 10)
        exhausted = BudgetExhausted("remaining_budget", min(usage.day_end, usage.now + RECHECK_AFTER))
        for index in plan.later:
            batch.decide(pending[index], "release", at=exhausted.retry_at, error=str(exhausted))
        await commit()
        return
    for index in plan.later:
        batch.decide(pending[index], "release", error="did not fit this request")
    parts = [[pending[index] for index in plan.chosen]] if plan.chosen else []
    while parts:  # a truncated or too long response splits its part in halves, down to single jobs
        part = parts.pop(0)
        status = await _call(ctx, services, values, output, provider, part, by_task, batch, out_per_job, host)
        if status == "split":
            half = math.ceil(len(part) / 2)
            parts[:0] = [part[:half], part[half:]]
        elif status == "stop":  # no budget or no reservation: the rest waits in the queue
            for rest in parts:
                for snapshot in rest:
                    batch.decide(snapshot, "release", at=batch.release_at, error=batch.release_reason)
            parts = []
    await commit()


async def _call(ctx: TaskContext, services: EnrichmentServices, values: Any, output: LlmOutputConfig,
                provider: LLMProvider, part: list[Snapshot], by_task: dict[int, Snapshot], batch: BatchResult,
                out_per_job: int, host: str) -> str:
    """Reserve, send and classify one request for ``part``. Returns ``done``, ``split`` (send the halves) or
    ``stop`` (the budget or the reservation is gone; the part was released)."""
    settings = values.llm_settings
    limits = settings.limits
    inputs = [ItemInput("c-0", source_fields(s.metadata.get("listing") or {}), s.description) for s in part]
    fixed = fixed_tokens(provider, output, settings.model)
    input_tokens = fixed + sum(item_tokens(provider, item, settings.model) for item in inputs)
    planned = [PlannedItem(s.task_id, s.raw_job_id, s.job_id, n) for n, s in enumerate(part)]
    try:
        ctx.worker.committing = True
        async with fenced(ctx.engine, ctx.lease) as conn:
            reservation = await reserve_call(conn, values, provider=provider.name,
                                             schema_version=output.schema_version, items=planned,
                                             input_tokens=input_tokens, output_tokens=len(part) * out_per_job,
                                             retry_count=max(s.retry_count for s in part))
            await conn.execute(text("UPDATE raw_jobs SET processing_status = 'processing' "
                                    "WHERE id = ANY(CAST(:ids AS bigint[])) AND processing_status = 'pending'"),
                               {"ids": [s.raw_job_id for s in part]})
    except BudgetExhausted as exc:
        log.info("enrichment waits for budget", extra={"reason": exc.reason, "retry_at": exc.retry_at.isoformat()})
        batch.release_at, batch.release_reason = exc.retry_at, str(exc)
        for snapshot in part:
            batch.decide(snapshot, "release", at=exc.retry_at, error=str(exc))
        return "stop"
    finally:
        ctx.worker.committing = False
    reduced = len(part) == 1 and bool(part[0].payload.get("reduced_output"))
    request = build_request(output, model=settings.model, max_output_tokens=limits.max_output_tokens,
                            timeout_s=values.request_timeout.total_seconds(), reduced_output=reduced,
                            items=[ItemInput(item.correlation_id,
                                             source_fields(by_task[item.task_id].metadata.get("listing") or {}),
                                             by_task[item.task_id].description) for item in reservation.items])
    request.endpoint = settings.endpoint
    if not await mark_sent(ctx.engine, reservation.call_id):  # released by the sweeper: reserve again later
        batch.release_at, batch.release_reason = None, "reservation released before sending"
        for snapshot in part:
            batch.decide(snapshot, "release", error="reservation released before sending")
        return "stop"
    started = time.monotonic()
    try:
        async with asyncio.timeout(request.timeout_s):
            result = await provider.complete_structured(request)
    except TimeoutError:
        result = ProviderResult("uncertain", None, None, error="timeout after send")
    except Exception as exc:  # connection lost after send: the request may have been processed
        log.warning("llm request failed after send", extra={"error": f"{type(exc).__name__}: {exc}"[:300]})
        result = ProviderResult("uncertain", None, None, error=f"{type(exc).__name__}")
    duration_ms = int((time.monotonic() - started) * 1000)
    if result.status == "rate_limited":  # 429: the provider's host_limits row holds the block (Requirement 31.2)
        await HostLimiter(ctx.engine).block(host, 429, result.retry_after_s)
    now = await _db_now(ctx)
    details = classify_items(result, reservation.items, by_task, output, now, batch)
    call_status = {"ok": "succeeded", "uncertain": "uncertain"}.get(result.status, "failed")
    if result.status == "ok" and details.get("failure") == "invalid_output":
        call_status = "failed"
    usage = result.usage
    cost = (estimate_cost(limits, usage.input_tokens, usage.output_tokens, usage.cached_input_tokens)
            if usage is not None else None)
    outcome = CallOutcome(reservation.call_id, call_status, usage, result.provider_request_id, duration_ms,
                          {**details, "provider_status": result.status} if details or result.status != "ok" else None,
                          cost)
    batch.calls.append(outcome)
    async with ctx.engine.begin() as conn:  # the call leaves the in-flight count now (Budget_Guard)
        await record_call(conn, outcome)
    return "split" if details.get("split") else "done"
