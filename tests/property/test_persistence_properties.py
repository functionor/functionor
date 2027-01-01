"""Feature: job-monitoring-framework, Properties 10, 11, 14, 15, 49 and 69.
Property 10 (atomic persistence) validates Requirements 35.5, 24.4 and 15.2.
Property 11 (at-least-once idempotency) validates Requirements 35.7, 3.4, 31.12 and 34.6.
Property 14 (no transaction during network calls, HTTP and LLM) validates Requirements 34.4 and 9.1.
Property 15 (bulk database access) validates Requirements 34.2, 34.3 and 14.2.
Property 49 (raw data first, for enrichment tasks and LLM call items) validates Requirement 30.4.
Property 69 (no LLM calls during extraction) validates Requirement 11.7.
"""

from __future__ import annotations

import ast
import asyncio
import itertools
import math
import pathlib
import random
from typing import Any

from hypothesis import given
from hypothesis import strategies as st

from app.llm.mock import MockProvider, MockScript
from app.llm.request import CLOSE, OPEN, defuse
from app.manager.scheduler import scheduler_tick
from app.queue.recovery import recover_expired_leases
from tests.conftest import ROOT, reset_database
from tests.enrichment_support import drain, enrichment_services
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.instrumentation import FaultAt, InjectedFault, OverlapRecorder, StatementLog
from tests.scan_support import (
    business_state,
    chunk_rows,
    claim_one,
    create_source,
    execute,
    json_parameters,
    on_persist,
    queue_scan,
    rows,
    run_row,
    scalar,
    scan,
)

_names = (f"persist{n}" for n in itertools.count())


def _site(count: int, *, page_size: int = 5, pagination: str = "page_number") -> Site:
    jobs = make_jobs(count)
    for job in jobs:
        job.updated_at = job.posted_at
    return Site(jobs, page_size=page_size, pagination=pagination)


def _mutate(site: Site, seed: int, *, modify: int = 3, add: int = 3) -> None:
    rng = random.Random(seed)
    for job in rng.sample(site.jobs, min(modify, len(site.jobs))):
        job.modify(f"<p>Changed requirements for {job.id}: 6+ years of Rust.</p>")
    for job in make_jobs(add, prefix="N"):
        site.jobs.insert(rng.randint(0, len(site.jobs)), job)


async def _source_row(db: Any, source_id: Any) -> tuple[Any, ...]:
    return (await rows(db, "SELECT last_success_at, last_full_scan_at, previous_checkpoint, scan_statistics "
                           "FROM career_sources WHERE id = :s", s=source_id))[0]


async def _members(db: Any, sql: str, **params: Any) -> set[Any]:
    return {r[0] for r in await rows(db, sql, **params)}


# --------------------------------------------------------------------------- Property 10


@given(count=st.integers(0, 14), per_chunk=st.sampled_from([2, 3, 5, 1000]), fault=st.integers(0, 50),
       rescan=st.booleans(), seed=st.integers(0, 2**16))
async def test_a_fault_at_any_statement_commits_whole_chunks_or_nothing(db, scan_services, synthetic_web, count: int,
                                                                        per_chunk: int, fault: int, rescan: bool,
                                                                        seed: int) -> None:
    await reset_database(db)
    site = _site(count)
    source = await create_source(db, synthetic_web, site)
    if rescan:
        await scan(db, scan_services, source)
        _mutate(site, seed)
    before = await _source_row(db, source.source_id)
    cached = await scalar(db, "SELECT count(*) FROM page_cache WHERE source_id = :s", s=source.source_id)
    await queue_scan(db, source.source_id, "complete_reconciliation")
    claim = await claim_one(db)
    with chunk_rows(scan_services, per_chunk), FaultAt(db, fault) as injector, on_persist(injector.arm):
        try:
            await execute(db, scan_services, claim)
        except InjectedFault:
            pass
    run = await run_row(db, claim.run_id)
    task_status = await scalar(db, "SELECT task_status FROM agent_tasks WHERE id = :t", t=claim.task_id)
    captured = await _members(db, "SELECT source_job_id FROM raw_jobs WHERE run_id = :r", r=claim.run_id)
    events = await _members(db, "SELECT source_job_id FROM job_events WHERE run_id = :r", r=claim.run_id)
    enrichment = await _members(db, "SELECT r.source_job_id FROM agent_tasks t JOIN raw_jobs r ON r.id = t.raw_job_id "
                                    "WHERE t.execution_payload ->> 'origin_run_id' = :r", r=str(claim.run_id))
    items = await scalar(db, "SELECT count(*) FROM scan_items WHERE run_id = :r", r=claim.run_id)
    listings = len(site.jobs)
    assert captured == events == enrichment  # each listing's rows are written together or not at all
    if injector.fired is None:
        assert task_status == "completed" and run["execution_status"] in ("extracted_pending_enrichment",
                                                                          "fully_processed")
        assert items == listings and (await _source_row(db, source.source_id))[0] is not None
        return
    # The final chunk, its checkpoint and the task completion are all missing; earlier chunks are whole.
    assert task_status == "running" and run["execution_status"] == "running", injector.fired
    assert await _source_row(db, source.source_id) == before
    assert await scalar(db, "SELECT count(*) FROM page_cache WHERE source_id = :s", s=source.source_id) == cached
    assert items % per_chunk == 0 and (items < listings or listings == 0), (items, listings, per_chunk)
    assert len(captured) <= items


# --------------------------------------------------------------------------- Property 11


async def _due_reminder(db: Any, source_id: Any, leaders: int) -> None:
    """A reconciliation reminder that is due now, dispatched by ``leaders`` concurrent scheduler ticks."""
    async with db.begin() as conn:
        from sqlalchemy import text

        await conn.execute(text(
            "INSERT INTO reminders (source_id, reminder_type, schedule_type, interval_seconds, timezone, "
            "next_execution_at, priority) VALUES (:s, 'complete_reconciliation', 'interval', 3600, 'UTC', "
            "clock_timestamp() - interval '1 second', 100)"), {"s": source_id})
    await asyncio.gather(*(scheduler_tick(db) for _ in range(leaders)))
    assert await scalar(db, "SELECT count(*) FROM agent_tasks WHERE source_id = :s AND task_status = 'queued' "
                            "AND task_type <> 'llm_enrichment'", s=source_id) == 1


async def _crash_and_recover(db: Any, task_id: int) -> None:
    from sqlalchemy import text

    async with db.begin() as conn:  # the worker died: its lease runs out and the leader reclaims the task
        await conn.execute(text("UPDATE agent_tasks SET lease_expires_at = clock_timestamp() - interval '1 second' "
                                "WHERE id = :t"), {"t": task_id})
    assert await recover_expired_leases(db) == 1
    async with db.begin() as conn:  # skip the backoff delay
        await conn.execute(text("UPDATE agent_tasks SET available_at = clock_timestamp() WHERE id = :t"),
                           {"t": task_id})


_failures = st.lists(st.tuples(st.sampled_from(["crash", "duplicate"]), st.integers(0, 40)), max_size=2)


@given(count=st.integers(0, 12), per_chunk=st.sampled_from([2, 4, 1000]), failures=_failures,
       leaders=st.sampled_from([1, 2]), rescan=st.booleans(), seed=st.integers(0, 2**16))
async def test_repeated_execution_equals_one_execution(db, scan_services, synthetic_web, count: int, per_chunk: int,
                                                       failures: list[tuple[str, int]], leaders: int, rescan: bool,
                                                       seed: int) -> None:
    name = next(_names)

    async def world(attempts: list[tuple[str, int]], schedulers: int) -> dict[str, Any]:
        await reset_database(db)
        site = _site(count)
        source = await create_source(db, synthetic_web, site, name=name)
        if rescan:
            await scan(db, scan_services, source)
            _mutate(site, seed)
        await _due_reminder(db, source.source_id, schedulers)
        with chunk_rows(scan_services, per_chunk):
            for mode, index in attempts:
                waiting = await scalar(db, "SELECT count(*) FROM agent_tasks WHERE source_id = :s AND task_status "
                                           "IN ('queued', 'retry_waiting') AND task_type <> 'llm_enrichment'",
                                       s=source.source_id)
                if not waiting:  # the work already completed once: deliver it again
                    await queue_scan(db, source.source_id, "complete_reconciliation")
                claim = await claim_one(db)
                if mode == "duplicate":
                    await execute(db, scan_services, claim)
                    continue
                with FaultAt(db, index) as injector, on_persist(injector.arm):
                    try:
                        await execute(db, scan_services, claim)
                    except InjectedFault:
                        pass
                if injector.fired is not None:
                    await _crash_and_recover(db, claim.task_id)
            if await scalar(db, "SELECT count(*) FROM agent_tasks WHERE source_id = :s AND task_status "
                                "IN ('queued', 'retry_waiting') AND task_type <> 'llm_enrichment'",
                            s=source.source_id):
                await execute(db, scan_services, await claim_one(db))
        assert await scalar(db, "SELECT count(*) FROM agent_tasks WHERE source_id = :s AND task_status <> "
                                "'completed' AND task_type <> 'llm_enrichment'", s=source.source_id) == 0
        return await business_state(db, source)

    reference = await world([], 1)
    assert await world(failures, leaders) == reference


# --------------------------------------------------------------------------- Property 14


@given(count=st.integers(1, 30), page_size=st.sampled_from([3, 5, 10]),
       pagination=st.sampled_from(["page_number", "offset_limit", "cursor", "next_link"]),
       concurrency=st.integers(1, 5), seed=st.integers(0, 2**16))
async def test_no_connection_is_held_across_a_network_call(db, scan_services, synthetic_web, count: int,
                                                           page_size: int, pagination: str, concurrency: int,
                                                           seed: int) -> None:
    await reset_database(db)
    site = _site(count, page_size=page_size, pagination=pagination)
    parameters = json_parameters(page_size, pagination=pagination)
    parameters["pagination"]["concurrency"] = concurrency
    source = await create_source(db, synthetic_web, site, parameters=parameters)
    defaults = scan_services["scan"].shared.current.website.runtime_defaults
    previous, defaults.description_concurrency = defaults.description_concurrency, concurrency
    recorder = OverlapRecorder(db, scan_services["scan"].fetcher)
    try:
        with recorder.active():
            await scan(db, scan_services, source)
            _mutate(site, seed)
            await scan(db, scan_services, source, "complete_reconciliation")
    finally:
        defaults.description_concurrency = previous
    assert recorder.requests and recorder.held  # the check is not vacuous
    assert recorder.violations() == []


@given(count=st.integers(1, 25), workers=st.integers(1, 4), batch_size=st.integers(1, 10),
       failures=st.lists(st.sampled_from(["ok", "error", "missing", "invalid"]), max_size=3))  # below max_retries
async def test_no_connection_is_held_during_an_llm_call(db, scan_services, settings, synthetic_web, count: int,
                                                        workers: int, batch_size: int, failures: list[str]) -> None:
    await reset_database(db)
    async with db.begin() as conn:
        from sqlalchemy import text

        await conn.execute(text("UPDATE system_config SET llm_batch_size = :b"), {"b": batch_size})
    source = await create_source(db, synthetic_web, _site(count))
    await scan(db, scan_services, source)
    jobs = {f"J{n:05d}": [outcome] for n, outcome in enumerate(failures, start=1) if outcome != "ok"}
    calls = [outcome for outcome in failures if outcome == "error"]
    provider = MockProvider(MockScript(calls=calls, jobs=jobs))
    recorder = OverlapRecorder(db, provider=provider)
    with recorder.active():
        await drain(db, enrichment_services(db, settings, provider), workers=workers)
    assert recorder.requests and recorder.held
    assert recorder.violations() == []
    assert await scalar(db, "SELECT count(*) FROM job_versions") == count


# --------------------------------------------------------------------------- Property 15

IDENTITY_READS = ("FROM source_jobs m JOIN jobs j", "FROM job_keys k")
PER_CHUNK_STATEMENTS = 20  # lease and attempt checks, row locks, one statement per table, the enrichment NOTIFY
FIXED_STATEMENTS = 12  # final chunk: Source, page cache, Occurrence outcomes, completion, run, worker


@given(count=st.integers(0, 60), per_chunk=st.sampled_from([7, 20, 2000]), seed=st.integers(0, 2**16))
async def test_statement_counts_grow_with_chunks_not_listings(db, scan_services, synthetic_web, count: int,
                                                              per_chunk: int, seed: int) -> None:
    await reset_database(db)
    site = _site(count, page_size=10)
    source = await create_source(db, synthetic_web, site, parameters=json_parameters(10))
    for round_ in range(2):
        log = StatementLog(db)
        with chunk_rows(scan_services, per_chunk), log, on_persist(lambda log=log: setattr(log, "phase", "persist")):
            await scan(db, scan_services, source, "initial_full_extraction" if round_ == 0 else
                       "complete_reconciliation")
        listings = len(site.jobs)
        assert len(log.matching(*IDENTITY_READS)) == (2 if listings else 1)
        assert not log.matching("WHERE m.source_id = :s AND", "external_job_id = $")  # no per-listing lookups
        chunks = max(1, math.ceil(listings / per_chunk))
        persisted = [s for p, s in log.statements if p == "persist"]
        assert len(persisted) <= FIXED_STATEMENTS + PER_CHUNK_STATEMENTS * chunks, (len(persisted), chunks)
        assert len(log.writes("persist")) >= chunks
        _mutate(site, seed, modify=5, add=5)


# --------------------------------------------------------------------------- Property 49


@given(count=st.integers(1, 20), rounds=st.integers(1, 3), seed=st.integers(0, 2**16))
async def test_raw_snapshots_are_committed_no_later_than_their_enrichment_tasks(db, scan_services, settings,
                                                                               synthetic_web, count: int,
                                                                               rounds: int, seed: int) -> None:
    await reset_database(db)
    site = _site(count)
    source = await create_source(db, synthetic_web, site)
    for round_ in range(rounds):
        await scan(db, scan_services, source, "initial_full_extraction" if round_ == 0 else "complete_reconciliation")
        _mutate(site, seed + round_)
    # Each task's snapshot row was written in the same transaction as the task or before it.
    later = await scalar(db, """
        SELECT count(*) FROM agent_tasks t JOIN raw_jobs r ON r.id = t.raw_job_id
         WHERE t.task_type = 'llm_enrichment' AND t.task_status <> 'cancelled'
           AND age(r.xmin) < age(t.xmin)""")
    assert later == 0
    assert await scalar(db, "SELECT count(*) FROM agent_tasks WHERE task_type = 'llm_enrichment'") >= count
    # Enrichment: every item's snapshot was stored before the item existed, and the request carried exactly
    # the stored snapshot text.
    provider = MockProvider()
    await drain(db, enrichment_services(db, settings, provider))
    sent = {job["correlation_id"]: job["description_text"] for request in provider.requests for job in request.jobs}
    items = await rows(db, "SELECT i.correlation_id, r.raw_description, r.created_at <= i.created_at "
                           "FROM llm_call_items i JOIN raw_jobs r ON r.id = i.raw_job_id")
    assert items and len(items) == len(sent)
    for correlation, stored, stored_first in items:
        assert stored_first
        assert sent[correlation] == f"{OPEN}\n{defuse(stored)}\n{CLOSE}"


# --------------------------------------------------------------------------- Property 69

SCAN_PACKAGES = ("app/scans", "app/extraction", "app/intelligence", "app/persistence")


def test_scan_modules_do_not_import_the_llm_layer() -> None:
    offenders = []
    for package in SCAN_PACKAGES:
        for path in pathlib.Path(ROOT, package).rglob("*.py"):
            tree = ast.parse(path.read_text(), filename=str(path))
            for node in ast.walk(tree):
                names = ([alias.name for alias in node.names] if isinstance(node, ast.Import)
                         else [node.module or ""] if isinstance(node, ast.ImportFrom) else [])
                offenders += [f"{path.name}: {n}" for n in names
                              if n.startswith(("app.llm", "app.enrichment", "openai"))]
    assert offenders == []


class _Tripwire:
    """Stands in for the LLM provider; any use during a monitoring task fails the test."""

    calls: list[str]

    def __init__(self) -> None:
        self.calls = []

    def __getattr__(self, name: str) -> Any:
        self.calls.append(name)
        raise AssertionError(f"LLM provider used during extraction: {name}")


@given(count=st.integers(0, 25), task_type=st.sampled_from(["initial_full_extraction", "incremental_discovery",
                                                            "complete_reconciliation"]),
       pagination=st.sampled_from(["page_number", "offset_limit", "cursor", "next_link"]),
       with_ids=st.booleans(), seed=st.integers(0, 2**16))
async def test_monitoring_tasks_make_no_llm_calls(db, scan_services, synthetic_web, count: int, task_type: str,
                                                  pagination: str, with_ids: bool, seed: int) -> None:
    await reset_database(db)
    site = _site(count, pagination=pagination)
    site.include_ids = with_ids
    source = await create_source(db, synthetic_web, site, parameters=json_parameters(5, pagination=pagination))
    tripwire = _Tripwire()
    services = {**scan_services, "llm": tripwire, "provider": tripwire}
    first = await scan(db, services, source, task_type)
    _mutate(site, seed)
    second = await scan(db, services, source, "complete_reconciliation")
    assert first["validated_complete"] and second["validated_complete"]
    assert tripwire.calls == []
    assert await scalar(db, "SELECT count(*) FROM llm_calls") == 0
    assert await scalar(db, "SELECT count(*) FROM llm_call_items") == 0
