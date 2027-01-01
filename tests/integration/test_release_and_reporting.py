"""Task 10 example tests: worker reuse with clean state, crash recovery, the time budget, progress
snapshots and the CEO's read-only current-status report (Requirements 5.2, 5.3, 35.4, 1.2, 1.5, 1.6, 2.5, 4.8)."""

from __future__ import annotations

import asyncio
from typing import Any
from unittest import mock

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

import app.scans.full_set as full_set
from app.agents.handlers import build_services, handlers_for
from app.agents.runtime import WorkerRuntime
from app.ceo.report import generate_current_report
from app.manager.progress import progress_tick
from app.manager.scheduler import scheduler_tick
from app.queue.lease import StaleLease
from app.queue.recovery import recover_expired_leases
from tests.conftest import API_KEYS, auth, make_settings
from tests.enrichment_support import drain, enrichment_services
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.scan_support import (
    business_state,
    claim_one,
    context,
    create_source,
    queue_scan,
    rows,
    scalar,
    scan,
)

API = "/api/v1"


async def _sql(db: Any, sql: str, **params: Any) -> None:
    async with db.begin() as conn:
        await conn.execute(text(sql), params)


async def test_one_worker_serves_two_companies_in_turn_with_clean_state(db, migrated_url, synthetic_web) -> None:
    settings = make_settings(migrated_url, worker_max_local=1)
    first = await create_source(db, synthetic_web, Site(make_jobs(12), set_cookie=True))
    second = await create_source(db, synthetic_web, Site(make_jobs(8), set_cookie=True))
    await queue_scan(db, first.source_id)
    await queue_scan(db, second.source_id)
    services = build_services(db, settings)
    runtime = WorkerRuntime(db, settings, handlers_for(["monitoring"]), services=services, poll_interval_s=0.05, sample_resources=False)
    stop = asyncio.Event()
    running = asyncio.create_task(runtime.run(stop, drain_timeout_s=10))
    try:
        async with asyncio.timeout(60):
            while await scalar(db, "SELECT count(*) FROM agent_tasks WHERE task_type <> 'llm_enrichment' "  # noqa: ASYNC110
                                   "AND task_status <> 'completed'"):
                await asyncio.sleep(0.05)
    finally:
        stop.set()
        await running
        await services["scan"].fetcher.aclose()
    runs = await rows(db, "SELECT source_id, worker_id FROM runs ORDER BY id")
    assert [r[0] for r in runs] == [first.source_id, second.source_id]
    assert len({r[1] for r in runs}) == 1  # the same worker handled company A and then company B
    worker = next(iter(runtime.workers.values()))
    assert worker.assignments == 2 and worker.context == {} and worker.claim is None
    # Session cookies set by either site were never stored, so no request carried one.
    assert synthetic_web.cookies[first.host] == [] and synthetic_web.cookies[second.host] == []


async def test_a_crashed_workers_task_is_reclaimed_and_its_late_commit_is_rejected(db, scan_services,
                                                                                  synthetic_web) -> None:
    source = await create_source(db, synthetic_web, Site(make_jobs(15)))
    await queue_scan(db, source.source_id)
    stalled = await claim_one(db, "host-a/1/0")
    gate, reached = asyncio.Event(), asyncio.Event()
    original = full_set.persist_scan
    calls = 0

    async def paused(*args: Any, **kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        if calls == 1:  # the first worker stops responding just before its commit
            reached.set()
            await gate.wait()
        return await original(*args, **kwargs)

    with mock.patch.object(full_set, "persist_scan", paused):
        late = asyncio.create_task(full_set.run_full_set_scan(context(db, scan_services, stalled)))
        await reached.wait()
        # 1. The expired lease is detected and 2. the task is reclaimed.
        await _sql(db, "UPDATE agent_tasks SET lease_expires_at = clock_timestamp() - interval '1 second' "
                       "WHERE id = :t", t=stalled.task_id)
        assert await recover_expired_leases(db) == 1
        await _sql(db, "UPDATE agent_tasks SET available_at = clock_timestamp() WHERE id = :t", t=stalled.task_id)
        # 3. Another worker receives it and completes it.
        rescuer = await claim_one(db, "host-b/1/0")
        assert rescuer.task_id == stalled.task_id and rescuer.worker_id != stalled.worker_id
        await full_set.run_full_set_scan(context(db, scan_services, rescuer))
        # 4. The crashed worker cannot commit stale results.
        gate.set()
        with pytest.raises(StaleLease):
            await late
    statuses = await rows(db, "SELECT id, execution_status FROM runs ORDER BY id")
    assert [s for _, s in statuses] == ["lost", "extracted_pending_enrichment"]
    # 5. No duplicate business records are created.
    state = await business_state(db, source)
    assert len(state["jobs"]) == 15 and len(state["raw"]) == 15 and len(state["events"]) == 15
    assert len(state["enrichment"]) == 15


async def test_the_time_budget_commits_finished_work_and_carries_occurrences_over(db, scan_services, settings,
                                                                                  synthetic_web) -> None:
    site = Site(make_jobs(40), delay_s=0.05)
    source = await create_source(db, synthetic_web, site)
    await _sql(db, "INSERT INTO reminders (source_id, reminder_type, schedule_type, interval_seconds, timezone, "
                   "next_execution_at, priority) VALUES (:s, 'complete_reconciliation', 'interval', 3600, 'UTC', "
                   "clock_timestamp() - interval '1 second', 100)", s=source.source_id)
    assert await scheduler_tick(db) == 1
    await _sql(db, "UPDATE system_config SET runtime_settings = runtime_settings || '{\"max_task_duration_s\": 0.6}', "
                   "configuration_version = configuration_version + 1")
    services = build_services(db, settings)
    try:
        claim = await claim_one(db)
        await full_set.run_full_set_scan(context(db, services, claim))
    finally:
        await services["scan"].fetcher.aclose()
    run = (await rows(db, "SELECT execution_status, scan_coverage, error_details, performance_metrics "
                          "FROM runs WHERE id = :r", r=claim.run_id))[0]
    assert run[0] == "partial" and run[1] == "partial" and run[3]["time_budget_reached"]
    assert await scalar(db, "SELECT task_status FROM agent_tasks WHERE id = :t", t=claim.task_id) == "completed"
    stored = await scalar(db, "SELECT count(*) FROM raw_jobs WHERE source_id = :s", s=source.source_id)
    assert 0 < stored < 40  # the finished work is committed
    follow_up = (await rows(db, "SELECT idempotency_key, execution_payload, task_status FROM agent_tasks "
                                "WHERE id = :t", t=run[2]["follow_up_task_id"]))[0]
    assert follow_up[0] == f"carry:{claim.task_id}" and follow_up[2] == "queued"
    assert [o["operation"] for o in follow_up[1]["occurrences"]] == ["reconcile"]
    assert await scalar(db, "SELECT status FROM reminders") == "dispatched"  # not satisfied yet
    assert await scalar(db, "SELECT last_success_at FROM career_sources WHERE id = :s", s=source.source_id) is None
    # The follow-up task finishes the work and satisfies the Occurrence.
    await _sql(db, "UPDATE system_config SET runtime_settings = runtime_settings || '{\"max_task_duration_s\": 600}', "
                   "configuration_version = configuration_version + 1")
    services = build_services(db, settings)
    try:
        follow = await claim_one(db)
        await full_set.run_full_set_scan(context(db, services, follow))
    finally:
        await services["scan"].fetcher.aclose()
    assert await scalar(db, "SELECT count(*) FROM raw_jobs WHERE source_id = :s", s=source.source_id) == 40
    assert await scalar(db, "SELECT status FROM reminders") == "scheduled"
    assert await scalar(db, "SELECT count(*) FROM jobs") == 40


async def test_progress_snapshots_follow_the_configured_interval(db, scan_services, settings, synthetic_web) -> None:
    source = await create_source(db, synthetic_web, Site(make_jobs(6)))
    run = await scan(db, scan_services, source)
    first = await progress_tick(db)
    assert first is not None and await progress_tick(db) is None  # the 60 s interval has not passed
    await drain(db, enrichment_services(db, settings))
    second = await progress_tick(db, force=True)
    snapshot = (await rows(db, "SELECT resource_metrics, pending_tasks, completed_tasks FROM management_reports "
                               "WHERE id = :i", i=second))[0]
    metrics = snapshot[0]
    assert metrics["runs_fully_processed_now"] == [run["id"]]
    assert metrics["enrichment_backlog"]["open"] == 0 and snapshot[1] == 0 and snapshot[2] >= 6
    assert metrics["capacity"]["max_agents"] == 50


async def test_the_ceo_reports_extraction_and_processing_separately(db, api_client, scan_services, settings,
                                                                    synthetic_web) -> None:
    source = await create_source(db, synthetic_web, Site(make_jobs(9)))
    await scan(db, scan_services, source)
    response = await api_client.get(f"{API}/reports/ceo", params={"type": "current"}, headers=auth("read_only"))
    assert response.status_code == 200, response.text
    report = response.json()["data"]
    extraction = report["resource_metrics"]["extraction"]
    assert (extraction["runs_extraction_complete"], extraction["runs_fully_processed"]) == (1, 0)
    assert report["resource_metrics"]["enrichment_backlog"]["open_tasks"] == 9 and report["new_jobs"] == 9
    await drain(db, enrichment_services(db, settings))
    await progress_tick(db, force=True)
    report = (await api_client.get(f"{API}/reports/ceo", headers=auth())).json()["data"]
    extraction = report["resource_metrics"]["extraction"]
    assert (extraction["runs_extraction_complete"], extraction["runs_fully_processed"]) == (1, 1)
    assert report["resource_metrics"]["enrichment_backlog"]["open_tasks"] == 0 and report["llm_calls_count"] == 1
    progress = (await api_client.get(f"{API}/reports/manager-progress", headers=auth("operator"))).json()
    assert progress["data"][0]["report_type"] == "manager_progress"
    assert progress["data"][0]["resource_metrics"]["runs_fully_processed_now"]
    unsupported = await api_client.get(f"{API}/reports/ceo", params={"type": "daily"}, headers=auth())
    assert unsupported.status_code == 422
    assert (await api_client.get(f"{API}/reports/ceo")).status_code == 401
    assert API_KEYS  # the fixture keys are used above


async def test_reporting_reads_only_and_makes_no_llm_calls(db, scan_services, settings, synthetic_web) -> None:
    source = await create_source(db, synthetic_web, Site(make_jobs(5)))
    await scan(db, scan_services, source)
    tasks_before = await rows(db, "SELECT row_to_json(t)::text FROM agent_tasks t ORDER BY id")
    for _ in range(2):
        await generate_current_report(db, timezone=settings.report_timezone)
    assert await rows(db, "SELECT row_to_json(t)::text FROM agent_tasks t ORDER BY id") == tasks_before
    assert await scalar(db, "SELECT count(*) FROM llm_calls") == 0
    assert await scalar(db, "SELECT count(*) FROM management_reports WHERE report_type = 'current'") == 2
    # The reporting role cannot change tasks at all.
    with pytest.raises(DBAPIError, match="permission denied"):
        async with db.begin() as conn:
            await conn.execute(text("SET LOCAL ROLE jm_reporting"))
            await conn.execute(text("UPDATE agent_tasks SET task_priority = 1"))
