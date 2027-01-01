"""Feature: job-monitoring-framework, Property 43 and Property 69 (Types 1, 2 and 4).
Property 43 (run outcome and checkpoint rules) validates Requirements 24.1, 24.3 and 24.5.
Property 69 (no LLM calls during extraction) validates Requirement 11.7.

Each example registers a Type 1, 2 or 4 Source on the synthetic site, takes an initial complete scan and then
runs a random sequence of outcomes: a complete reconciliation, a validated incremental scan, a partial scan, a
failed scan, a lost lease, a graceful release and a run that reaches ``max_task_duration``.
"""

from __future__ import annotations

import itertools
from datetime import UTC, datetime, timedelta
from typing import Any

from hypothesis import given
from hypothesis import strategies as st
from sqlalchemy import text

from app.queue.lease import Lease, StaleLease, release_task
from app.queue.recovery import recover_expired_leases
from tests import factories as f
from tests.conftest import reset_database
from tests.fixtures.synthetic_site import Site, SyntheticJob
from tests.scan_support import claim_one, execute, json_parameters, queue_scan, run_row, scalar

_names = (f"cp{n}" for n in itertools.count())
_serial = itertools.count()
OUTCOMES = ["complete", "incremental", "partial", "failed", "lost", "released", "time_budget"]


def _parameters(strategy: int) -> dict[str, Any]:
    parameters = json_parameters(5)
    if strategy == 2:
        for name in ("posted_at", "updated_at"):
            parameters["listing"]["fields"].pop(name)
    if strategy == 4:
        parameters["sync"] = {"kind": "updated_since", "param": "updated_since", "deleted_path": "deleted",
                              "overlap_s": 0}
    return parameters


def _new_jobs(count: int, start: datetime) -> list[SyntheticJob]:
    serial = next(_serial)
    return [SyntheticJob(id=f"X{serial}-{n}", title=f"New role {serial}-{n}", posted_at=start + timedelta(seconds=n))
            for n in range(count)]


async def _source(db: Any, web: Any, strategy: int, site: Site) -> tuple[Any, str]:
    host = web.add(next(_names), site)
    async with db.begin() as conn:
        company = await f.company(conn)
        source_id = await f.source(conn, company, web.base(host) + "/careers", extraction_type=strategy,
                                   extraction_method="http_json", extraction_parameters=_parameters(strategy))
        await conn.execute(text("UPDATE career_sources SET sorting_verified = true, pagination_type = 'page_number' "
                                "WHERE id = :s"), {"s": source_id})
        await conn.execute(text("INSERT INTO host_limits (domain, max_parallel_requests, minimum_request_interval_ms, "
                                "requests_per_minute) VALUES (:d, 8, 0, 1000000)"), {"d": host})
    return source_id, host


async def _state(db: Any, source_id: Any) -> dict[str, Any]:
    async with db.connect() as conn:
        row = (await conn.execute(text("SELECT previous_checkpoint, last_full_scan_at, xmin::text AS xmin "
                                       "FROM career_sources WHERE id = :s"), {"s": source_id})).mappings().one()
    return dict(row)


async def _set_budget(db: Any, services: dict[str, Any], seconds: float) -> None:
    async with db.begin() as conn:
        await conn.execute(text("UPDATE system_config SET runtime_settings = runtime_settings || "
                                "jsonb_build_object('max_task_duration_s', CAST(:b AS float)), "
                                "configuration_version = configuration_version + 1"), {"b": seconds})
    await services["config"].refresh()


async def _attempt(db: Any, services: dict[str, Any], site: Site, source_id: Any, outcome: str) -> int | None:
    """Arrange and run one attempt; returns its run id."""
    # A partial run is a complete read whose second page fails, so it needs every page.
    task_type = "complete_reconciliation" if outcome in ("complete", "partial") else "incremental_discovery"
    await queue_scan(db, source_id, task_type)
    async with db.begin() as conn:  # earlier failures must not hold the Source back
        await conn.execute(text("UPDATE agent_tasks SET available_at = clock_timestamp() "
                                "WHERE task_status = 'retry_waiting'"))
        await conn.execute(text("UPDATE career_sources SET scan_statistics = scan_statistics - 'backoff_until_epoch'"))
    claim = await claim_one(db)
    lease = Lease(claim.task_id, claim.worker_id, claim.lease_token, claim.run_id)
    if outcome == "released":
        await release_task(db, lease, "shutdown")
        return claim.run_id
    if outcome == "lost":  # the lease expires before the fenced commit
        async with db.begin() as conn:
            await conn.execute(text("UPDATE agent_tasks SET lease_expires_at = clock_timestamp() - interval '1 second' "
                                    "WHERE id = :t"), {"t": claim.task_id})
        try:
            await execute(db, services, claim)
        except StaleLease:
            pass
        await recover_expired_leases(db)
        return claim.run_id
    site.missing_page = 2 if outcome == "partial" else None
    site.errors = {"/api/jobs": [500]} if outcome == "failed" else {}
    await _set_budget(db, services, 0.000001 if outcome == "time_budget" else 600)
    try:
        await execute(db, services, claim)
    finally:
        site.missing_page, site.errors = None, {}
        await _set_budget(db, services, 600)
    return claim.run_id


@given(strategy=st.sampled_from([1, 2, 4]), outcomes=st.lists(st.sampled_from(OUTCOMES), min_size=1, max_size=4),
       new=st.integers(0, 7), existing=st.integers(6, 14))
async def test_checkpoints_advance_only_with_validated_results(db, scan_services, synthetic_web, strategy: int,
                                                               outcomes: list[str], new: int, existing: int) -> None:
    await reset_database(db)
    start = datetime.now(UTC) - timedelta(days=1)
    site = Site(list(reversed(_new_jobs(existing, start))), page_size=5, max_page_size=5, sync=strategy == 4)
    source_id, _ = await _source(db, synthetic_web, strategy, site)
    scan_services["scan"].fetcher.retries = 0
    await queue_scan(db, source_id, "initial_full_extraction")
    claim = await claim_one(db)
    await execute(db, scan_services, claim)
    assert (await run_row(db, claim.run_id))["validated_complete"]
    for step, outcome in enumerate(outcomes):
        site.jobs[:0] = reversed(_new_jobs(new, datetime.now(UTC) + timedelta(minutes=step)))
        before = await _state(db, source_id)
        run_id = await _attempt(db, scan_services, site, source_id, outcome)
        after = await _state(db, source_id)
        run = await run_row(db, run_id)
        validated = run["validation_status"] == "valid" and run["execution_status"] in (
            "extracted_pending_enrichment", "fully_processed")
        if not validated:
            # Partial, failed, lost, released and out-of-time runs advance no checkpoint (Requirement 24.5).
            assert after["previous_checkpoint"] == before["previous_checkpoint"], (outcome, run["execution_status"])
            assert after["last_full_scan_at"] == before["last_full_scan_at"]
            continue
        checkpoint = after["previous_checkpoint"]
        if run["scan_coverage"] == "complete":  # the reconciliation timestamp moves with complete runs only (24.3)
            assert checkpoint["reconciliation"]["run_id"] == run_id
        else:
            assert run["scan_coverage"] == "incremental"
            assert checkpoint["reconciliation"] == before["previous_checkpoint"]["reconciliation"]
            assert after["last_full_scan_at"] == before["last_full_scan_at"]
        assert checkpoint["incremental"]["run_id"] == run_id  # a validated run advances its checkpoint (24.2)
        # The checkpoint is written in the transaction that stores the run's enrichment tasks (Requirement 24.4).
        task_xmins = await scalar(db, "SELECT coalesce(array_agg(DISTINCT xmin::text), '{}') FROM agent_tasks "
                                      "WHERE task_type = 'llm_enrichment' "
                                      "AND (execution_payload ->> 'origin_run_id')::bigint = :r", r=run_id)
        assert set(task_xmins) <= {after["xmin"]}
        assert bool(task_xmins) == (run["new_jobs_count"] + run["modified_jobs_count"] > 0)


class _Tripwire:
    def __init__(self) -> None:
        self.calls: list[str] = []

    def __getattr__(self, name: str) -> Any:
        self.calls.append(name)
        raise AssertionError(f"LLM provider used during extraction: {name}")


@given(strategy=st.sampled_from([1, 2, 4]), existing=st.integers(0, 14), new=st.integers(0, 8))
async def test_incremental_scans_make_no_llm_calls(db, scan_services, synthetic_web, strategy: int, existing: int,
                                                   new: int) -> None:
    await reset_database(db)
    start = datetime.now(UTC) - timedelta(days=1)
    site = Site(list(reversed(_new_jobs(existing, start))), page_size=5, max_page_size=5, sync=strategy == 4)
    source_id, _ = await _source(db, synthetic_web, strategy, site)
    tripwire = _Tripwire()
    services = {**scan_services, "llm": tripwire, "provider": tripwire}
    for task_type in ("initial_full_extraction", "incremental_discovery"):
        await queue_scan(db, source_id, task_type)
        claim = await claim_one(db)
        await execute(db, services, claim)
        assert (await run_row(db, claim.run_id))["validation_status"] == "valid"
        site.jobs[:0] = reversed(_new_jobs(new, datetime.now(UTC)))
    assert tripwire.calls == []
    assert await scalar(db, "SELECT count(*) FROM llm_calls") == 0
    assert await scalar(db, "SELECT count(*) FROM llm_call_items") == 0
