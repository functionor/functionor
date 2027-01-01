"""Budget_Guard (design.md section 10, Budget reservation and Call life cycle; Requirements 31.4 and 32).

One transaction under ``pg_advisory_xact_lock(hashtext('jm:llm_budget'))`` reads the budget day's requests,
tokens and estimated cost, the calendar month's estimated cost and the calls in flight from ``llm_calls``, and
inserts the ``reserved`` call row and its item rows together. A reservation is accepted only if every daily limit
(requests, tokens, cost), the monthly cost limit and the in-flight limit still hold with it, so concurrent
workers in any number of processes can never exceed a limit (Property 57). No counter row exists, so nothing is
contended except the short lock.

Call statuses: ``reserved`` -> ``sent`` (compare-and-set immediately before sending) -> ``succeeded``,
``failed`` or ``uncertain``; a reservation that is never sent becomes ``released`` (by the caller, or by the
manager's sweeper after ``reservation_ttl_s``). While a call is ``reserved`` or ``sent`` its token and cost
columns hold the reserved estimate; the provider's reported usage replaces them afterwards. The sweeper also
marks ``sent`` calls older than ``request_timeout + uncertain_grace_s`` as ``uncertain``: they stay counted.

The budget day and month are calendar periods in ``llm_settings.budget_timezone``.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, time, timedelta
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from app.config.models import SystemConfigValues
from app.llm.cost import estimate_cost

BUDGET_LOCK = "jm:llm_budget"
RECHECK_AFTER = timedelta(minutes=5)  # a rejected reservation is checked again after this, or at the period end
IN_FLIGHT_RECHECK = timedelta(seconds=5)
COUNTED = ("reserved", "sent", "succeeded", "failed", "uncertain")  # every status except released


class BudgetExhausted(Exception):
    def __init__(self, reason: str, retry_at: datetime):
        super().__init__(f"LLM budget unavailable: {reason}")
        self.reason, self.retry_at = reason, retry_at


@dataclass(frozen=True)
class PlannedItem:
    task_id: int
    raw_job_id: int
    job_id: Any
    position: int


@dataclass(frozen=True)
class ReservedItem:
    item_id: int
    correlation_id: str
    task_id: int
    raw_job_id: int
    job_id: Any
    position: int


@dataclass(frozen=True)
class Reservation:
    call_id: int
    items: list[ReservedItem]


@dataclass(frozen=True)
class BudgetUsage:
    """Counted usage of the budget day and month, and the calls in flight."""

    now: datetime
    day_start: datetime
    day_end: datetime
    month_end: datetime
    requests: int
    tokens: int
    cost: Decimal
    month_cost: Decimal
    in_flight: int

    def remaining(self, values: SystemConfigValues) -> dict[str, Any]:
        """What a new request may still use: requests, tokens and cost (the smaller of the daily and monthly
        cost left), and free in-flight slots. Used to size the batch (design.md section 10, n_budget)."""
        return {"requests": values.daily_llm_request_budget - self.requests,
                "tokens": values.daily_llm_token_budget - self.tokens,
                "cost": min(values.daily_llm_cost_budget - self.cost, values.monthly_llm_cost_budget - self.month_cost),
                "in_flight": max(1, values.max_enrichment_workers) - self.in_flight}


def budget_day(now: datetime, timezone: str) -> tuple[datetime, datetime]:
    """Start and end of the calendar day containing ``now`` in ``timezone``."""
    zone = ZoneInfo(timezone)
    day = now.astimezone(zone).date()
    return datetime.combine(day, time(0), tzinfo=zone), datetime.combine(day + timedelta(days=1), time(0), tzinfo=zone)


def budget_month(now: datetime, timezone: str) -> tuple[datetime, datetime]:
    """Start and end of the calendar month containing ``now`` in ``timezone``."""
    zone = ZoneInfo(timezone)
    day = now.astimezone(zone).date().replace(day=1)
    following = (day.replace(year=day.year + 1, month=1) if day.month == 12 else day.replace(month=day.month + 1))
    return datetime.combine(day, time(0), tzinfo=zone), datetime.combine(following, time(0), tzinfo=zone)


async def read_usage(conn: AsyncConnection, values: SystemConfigValues) -> BudgetUsage:
    """The counted usage, read with plain SELECT statements (index on ``requested_at``)."""
    now = (await conn.execute(text("SELECT clock_timestamp()"))).scalar_one()
    zone = values.llm_settings.budget_timezone
    start, end = budget_day(now, zone)
    month_start, month_end = budget_month(now, zone)
    day = (await conn.execute(text("""
        SELECT count(*) FILTER (WHERE request_status = ANY(CAST(:counted AS text[]))) AS requests,
               coalesce(sum(coalesce(input_tokens, 0) + coalesce(output_tokens, 0))
                        FILTER (WHERE request_status <> 'released'), 0) AS tokens,
               coalesce(sum(estimated_cost) FILTER (WHERE request_status <> 'released'), 0) AS cost
          FROM llm_calls
         WHERE requested_at >= :start AND requested_at < :end"""),
        {"start": start, "end": end, "counted": list(COUNTED)})).mappings().one()
    month_cost = (await conn.execute(text(
        "SELECT coalesce(sum(estimated_cost), 0) FROM llm_calls WHERE request_status <> 'released' "
        "AND requested_at >= :start AND requested_at < :end"), {"start": month_start, "end": month_end})).scalar_one()
    in_flight = (await conn.execute(text(
        "SELECT count(*) FROM llm_calls WHERE request_status IN ('reserved', 'sent')"))).scalar_one()
    return BudgetUsage(now, start, end, month_end, int(day["requests"]), int(day["tokens"]), Decimal(day["cost"]),
                 Decimal(month_cost), int(in_flight))


def check_limits(usage: BudgetUsage, values: SystemConfigValues, *, tokens: int, cost: Decimal) -> None:
    """Raise ``BudgetExhausted`` if one more request with ``tokens`` and ``cost`` would break any limit. A
    rejected reservation is checked again after ``RECHECK_AFTER`` (a raised limit applies then) or when the
    period ends, whichever comes first."""
    soon = usage.now + RECHECK_AFTER
    if usage.requests + 1 > values.daily_llm_request_budget:
        raise BudgetExhausted("daily_request_budget", min(usage.day_end, soon))
    if usage.tokens + tokens > values.daily_llm_token_budget:
        raise BudgetExhausted("daily_token_budget", min(usage.day_end, soon))
    if usage.cost + cost > values.daily_llm_cost_budget:
        raise BudgetExhausted("daily_cost_budget", min(usage.day_end, soon))
    if usage.month_cost + cost > values.monthly_llm_cost_budget:
        raise BudgetExhausted("monthly_cost_budget", min(usage.month_end, soon))
    if usage.in_flight >= max(1, values.max_enrichment_workers):
        raise BudgetExhausted("in_flight_limit", usage.now + IN_FLIGHT_RECHECK)


async def reserve_call(conn: AsyncConnection, values: SystemConfigValues, *, provider: str, schema_version: str,
                       items: list[PlannedItem], input_tokens: int, output_tokens: int,
                       retry_count: int, purpose: str = "job_enrichment") -> Reservation:
    """Reserve one request with its estimated tokens and cost and record its items, or raise ``BudgetExhausted``.
    Runs in the caller's (fenced) transaction. ``purpose`` is ``job_enrichment``, or ``website_learning`` and
    ``report_summary`` for calls without job items; every purpose counts against the same budget."""
    await conn.execute(text("SELECT pg_advisory_xact_lock(hashtext(:k))"), {"k": BUDGET_LOCK})
    settings = values.llm_settings
    usage = await read_usage(conn, values)
    cost = estimate_cost(settings.limits, input_tokens, output_tokens)
    check_limits(usage, values, tokens=input_tokens + output_tokens, cost=cost)
    call_id = (await conn.execute(text("""
        INSERT INTO llm_calls (provider, model, purpose, batch_size, schema_version, input_tokens, output_tokens,
                               estimated_cost, currency, request_status, requested_at, retry_count)
        VALUES (:p, :m, :purpose, :n, :sv, :i, :o, :c, :cur, 'reserved', clock_timestamp(), :rc)
     RETURNING id"""), {"p": provider, "m": settings.model, "n": max(1, len(items)), "sv": schema_version,
                        "i": input_tokens, "o": output_tokens, "c": cost, "cur": settings.currency, "rc": retry_count,
                        "purpose": purpose})).scalar_one()
    if not items:
        return Reservation(int(call_id), [])
    # The correlation ID is the item's own id: draw the ids first, then insert with them.
    rows = await conn.execute(text("""
        WITH planned AS (
            SELECT nextval(pg_get_serial_sequence('llm_call_items', 'id')) AS id, x.*
              FROM jsonb_to_recordset(CAST(:rows AS jsonb)) AS x(task bigint, raw bigint, job uuid, pos int))
        INSERT INTO llm_call_items (id, llm_call_id, raw_job_id, job_id, enrichment_task_id, correlation_id,
                                    batch_position, processing_status)
        OVERRIDING SYSTEM VALUE
        SELECT id, :call, raw, job, task, 'c-' || id, pos, 'pending' FROM planned
     RETURNING id, correlation_id, enrichment_task_id, raw_job_id, job_id, batch_position"""),
        {"call": call_id, "rows": json.dumps([{"task": i.task_id, "raw": i.raw_job_id, "job": str(i.job_id),
                                               "pos": i.position} for i in items])})
    reserved = sorted((ReservedItem(int(r.id), r.correlation_id, int(r.enrichment_task_id), int(r.raw_job_id),
                                    r.job_id, int(r.batch_position)) for r in rows), key=lambda i: i.position)
    return Reservation(int(call_id), reserved)


async def mark_sent(engine: AsyncEngine, call_id: int) -> bool:
    """Compare-and-set immediately before sending. False means the reservation was released meanwhile."""
    async with engine.begin() as conn:
        row = (await conn.execute(text("UPDATE llm_calls SET request_status = 'sent' "
                                       "WHERE id = :id AND request_status = 'reserved' RETURNING id"),
                                  {"id": call_id})).first()
    return row is not None


_RELEASE_ITEMS = text("""
    UPDATE llm_call_items SET processing_status = 'request_failed', completed_at = clock_timestamp(),
           validation_errors = CAST(:errors AS jsonb)
     WHERE llm_call_id = ANY(CAST(:ids AS bigint[])) AND processing_status = 'pending'""")


async def release_call(conn: AsyncConnection, call_id: int, reason: str) -> bool:
    """The caller gives a reservation back before sending (``reserved`` -> ``released``)."""
    row = (await conn.execute(text("""
        UPDATE llm_calls SET request_status = 'released', completed_at = clock_timestamp(),
               error_details = coalesce(error_details, '{}'::jsonb) || jsonb_build_object('released', CAST(:r AS text))
         WHERE id = :id AND request_status = 'reserved' RETURNING id"""), {"id": call_id, "r": reason})).first()
    if row is not None:
        await conn.execute(_RELEASE_ITEMS, {"ids": [call_id], "errors": json.dumps([reason])})
    return row is not None


async def sweep_budget(engine: AsyncEngine) -> dict[str, int]:
    """The manager's budget sweeper (Requirements 32.4 and 32.5, Property 58).

    * ``reserved`` calls older than ``reservation_ttl_s`` were never sent: they become ``released`` and their
      budget is available again (their items become ``request_failed``; the tasks return through the worker or
      through lease recovery).
    * ``sent`` calls older than ``request_timeout + uncertain_grace_s`` have no reliable response: they become
      ``uncertain`` and stay counted; their items become ``uncertain``.
    """
    async with engine.begin() as conn:
        limits = (await conn.execute(text("""
            SELECT coalesce((llm_settings ->> 'reservation_ttl_s')::int, 120) AS ttl,
                   coalesce((llm_settings ->> 'uncertain_grace_s')::int, 300) AS grace, request_timeout
              FROM system_config WHERE id = 1"""))).mappings().one()
        released = [int(r[0]) for r in await conn.execute(text("""
            UPDATE llm_calls SET request_status = 'released', completed_at = clock_timestamp(),
                   error_details = coalesce(error_details, '{}'::jsonb) || '{"released": "reservation_ttl"}'::jsonb
             WHERE request_status = 'reserved' AND requested_at < clock_timestamp() - make_interval(secs => :ttl)
         RETURNING id"""), {"ttl": limits["ttl"]})]
        if released:
            await conn.execute(_RELEASE_ITEMS, {"ids": released,
                                                "errors": json.dumps(["reservation released before sending"])})
        uncertain = [int(r[0]) for r in await conn.execute(text("""
            UPDATE llm_calls SET request_status = 'uncertain', completed_at = clock_timestamp(),
                   error_details = coalesce(error_details, '{}'::jsonb) || '{"uncertain": "no response"}'::jsonb
             WHERE request_status = 'sent'
               AND requested_at < clock_timestamp() - CAST(:timeout AS interval) - make_interval(secs => :grace)
         RETURNING id"""), {"timeout": limits["request_timeout"], "grace": limits["grace"]})]
        if uncertain:
            await conn.execute(text("""
                UPDATE llm_call_items SET processing_status = 'uncertain', completed_at = clock_timestamp(),
                       validation_errors = '["no response after sending"]'::jsonb
                 WHERE llm_call_id = ANY(CAST(:ids AS bigint[])) AND processing_status = 'pending'"""),
                               {"ids": uncertain})
    return {"released": len(released), "uncertain": len(uncertain)}
