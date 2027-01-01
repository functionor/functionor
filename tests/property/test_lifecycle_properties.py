"""Feature: job-monitoring-framework, Properties 44, 45, 46 and 47.

Property 44 (expiration safety) validates Requirements 25.2, 25.5 and 25.6.
Property 45 (two-absence lifecycle) validates Requirements 25.3, 25.4, 25.8, 25.9 and 25.10.
Property 46 (global status derivation) validates Requirement 25.7.
Property 47 (rolling verification scheduling) validates Requirements 26.1, 26.4, 26.5 and 26.6.
"""

from __future__ import annotations

import math
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from hypothesis import given
from hypothesis import strategies as st
from sqlalchemy import text

from app.intelligence.identity import Membership, Observation, load_memberships
from app.intelligence.lifecycle import ReconcilePlan, derive_job_status, reconcile
from app.queue.tasks import upsert_waiting_task
from app.scans.full_set import WEEK_S, achievable_interval_s, oldest_first, verification_batch
from tests import factories
from tests.conftest import reset_database
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.scan_support import claim_one, create_source, execute, json_parameters, rows, run_row, scalar, scan

# --------------------------------------------------------------------------- Property 44

FAILURES = ("missing_page", "duplicate_page", "duplicate_results", "broken_selectors", "empty_response",
            "invalid_api_response", "rate_limited", "server_errors", "time_budget", "robots", "mass_drop",
            "description_unreadable")


async def _states(db: Any, source_id: Any) -> dict[str, tuple[Any, ...]]:
    found = await rows(db, "SELECT m.external_job_id, m.status, m.consecutive_missing_count, m.last_absence_run_id, "
                           "j.status FROM source_jobs m JOIN jobs j ON j.id = m.job_id WHERE m.source_id = :s",
                       s=source_id)
    return {r[0]: r[1:] for r in found}


async def _set_budget(db: Any, services: Any, seconds: float) -> None:
    async with db.begin() as conn:
        await conn.execute(text("UPDATE system_config SET runtime_settings = runtime_settings || "
                                "jsonb_build_object('max_task_duration_s', CAST(:b AS float)), "
                                "configuration_version = configuration_version + 1"), {"b": seconds})
    await services["config"].refresh()


def _inject(site: Site, failure: str) -> None:
    if failure == "missing_page":
        site.missing_page = 2
    elif failure == "duplicate_page":
        site.duplicate_page = 2
    elif failure == "duplicate_results":
        site.shift_after_page = 1  # a job is inserted at the top while the scan runs: page 2 repeats a listing
    elif failure == "broken_selectors":
        site.rename = {"title": "name", "url": "link"}
    elif failure == "empty_response":
        site.jobs.clear()
    elif failure == "invalid_api_response":
        site.rename = {"jobs": "results"}
    elif failure == "rate_limited":
        site.errors = {"/api/jobs": [429]}
        site.retry_after = 1
    elif failure == "server_errors":
        site.errors = {"/api/jobs": [500, 500, 500, 500]}
    elif failure == "robots":
        site.robots_disallow = ["/api/jobs"]
    elif failure == "mass_drop":
        del site.jobs[:5]
    elif failure == "description_unreadable":
        site.jobs.extend(make_jobs(2, prefix="N"))  # new jobs need their description, which cannot be read
        site.robots_disallow = ["/jobs/"]


@given(failure=st.sampled_from(FAILURES), removed=st.sets(st.integers(1, 8), max_size=2))
async def test_no_membership_changes_without_a_validated_complete_run(db, scan_services, synthetic_web,
                                                                       failure: str, removed: set[int]) -> None:
    await reset_database(db)
    site = Site(make_jobs(10), page_size=5)
    source = await create_source(db, synthetic_web, site, parameters=json_parameters(5))
    await scan(db, scan_services, source)
    site.jobs.pop(0)  # J00001 is missing after one validated absence; the others are active
    await scan(db, scan_services, source, "complete_reconciliation")
    before = await _states(db, source.source_id)
    assert before["J00001"][:2] == ("missing", 1)
    for index in sorted(removed, reverse=True):  # absences a valid run would count
        del site.jobs[index]
    _inject(site, failure)
    fetcher = scan_services["scan"].fetcher
    fetcher.retries = 0
    fetcher._robots.clear()
    if failure == "time_budget":
        await _set_budget(db, scan_services, 0.001)
    try:
        run = await scan(db, scan_services, source, "complete_reconciliation")
    finally:
        fetcher.retries = 2
        if failure == "time_budget":
            await _set_budget(db, scan_services, 600)
    assert not run["validated_complete"], (failure, run["validation_status"], run["error_details"])
    after = await _states(db, source.source_id)
    assert {k: v for k, v in after.items() if k in before} == before, failure
    assert await scalar(db, "SELECT count(*) FROM job_events WHERE run_id = :r AND event_type IN "
                            "('missing', 'expired', 'restored', 'reopened')", r=run["id"]) == 0


@given(silently_removed=st.sets(st.integers(1, 7), min_size=1, max_size=3), relist_missing=st.booleans())
async def test_an_incremental_synchronization_changes_no_absence_state(db, scan_services, synthetic_web,
                                                                       silently_removed: set[int],
                                                                       relist_missing: bool) -> None:
    """Type 4: an incremental run lists only what changed, so it proves no absence, and it does not restore a
    missing job either (only a validated complete run changes absence state)."""
    await reset_database(db)
    site = Site(make_jobs(9), pagination="cursor", sync=True)
    parameters = json_parameters(10, pagination="cursor")
    parameters["sync"] = {"kind": "updated_since", "param": "updated_since", "deleted_path": "deleted"}
    host = synthetic_web.add(f"p44sync{uuid.uuid4().hex[:6]}", site)
    async with db.begin() as conn:
        company = await factories.company(conn)
        source_id = await factories.source(conn, company, synthetic_web.base(host) + "/careers", extraction_type=4,
                                           extraction_method="public_api", extraction_parameters=parameters)
        await conn.execute(text("INSERT INTO host_limits (domain, max_parallel_requests, minimum_request_interval_ms, "
                                "requests_per_minute) VALUES (:d, 8, 0, 1000000) ON CONFLICT DO NOTHING"), {"d": host})

    async def run(operation: str) -> dict[str, Any]:
        async with db.begin() as conn:
            await upsert_waiting_task(conn, source_id=source_id, operations=[operation], origin="manual")
        claim = await claim_one(db)
        await execute(db, scan_services, claim)
        return await run_row(db, claim.run_id)

    first = await run("initial_full")
    assert first["scan_coverage"] == "complete"
    gone = site.jobs.pop(0)  # removed without a deletion record: only a complete reconciliation notices
    assert (await run("reconcile"))["validated_complete"]
    before = await _states(db, source_id)
    assert before[gone.id][:2] == ("missing", 1)
    for index in sorted(silently_removed, reverse=True):
        if index < len(site.jobs):
            del site.jobs[index]
    if relist_missing:  # the missing job comes back with a newer modification time, so the delta lists it
        gone.modify("<p>Back again.</p>", at=datetime.now(UTC) + timedelta(seconds=1))
        site.jobs.append(gone)
    incremental = await run("discover")
    assert incremental["scan_coverage"] == "incremental" and not incremental["validated_complete"]
    after = await _states(db, source_id)
    assert {k: v for k, v in after.items() if k in before} == before


# --------------------------------------------------------------------------- Property 45


def _model_step(state: dict[int, list[Any]], listed: frozenset[int], threshold: int) -> list[str]:
    """The expected transitions of one validated complete run: (status, absences) per variable job."""
    events = []
    for job, (status, count) in sorted(state.items()):
        if job in listed:
            if status in ("missing", "expired"):
                events.append("restored" if status == "missing" else "reopened")
                state[job] = ["active", 0]
        elif status in ("active", "missing"):
            count += 1
            new = "expired" if count >= threshold else "missing"
            if new == "expired":
                events.append("expired")
            elif status != "missing":
                events.append("missing")
            state[job] = [new, count]
    return sorted(events)


@given(plan=st.lists(st.frozensets(st.integers(0, 2)), min_size=1, max_size=5), threshold=st.integers(1, 3),
       repeat=st.booleans())
async def test_absences_follow_the_two_absence_lifecycle(db, scan_services, synthetic_web,
                                                         plan: list[frozenset[int]], threshold: int,
                                                         repeat: bool) -> None:
    await reset_database(db)
    variable = make_jobs(3, prefix="V")
    stable = make_jobs(10)  # always listed: no step drops more than 3 of 13 jobs, below the mass-drop threshold
    site = Site(variable + stable, page_size=5)
    source = await create_source(db, synthetic_web, site, parameters=json_parameters(5))
    async with db.begin() as conn:
        await conn.execute(text("UPDATE career_sources SET missing_threshold = :t WHERE id = :s"),
                           {"t": threshold, "s": source.source_id})
    await scan(db, scan_services, source)
    model: dict[int, list[Any]] = {n: ["active", 0] for n in range(3)}
    for listed in plan:
        site.jobs[:] = [job for n, job in enumerate(variable) if n in listed] + stable
        run = await scan(db, scan_services, source, "complete_reconciliation")
        assert run["validated_complete"], run["error_details"]
        expected_events = _model_step(model, listed, threshold)
        events = sorted(t for (t,) in await rows(db, "SELECT event_type FROM job_events WHERE run_id = :r", r=run["id"]))
        assert events == expected_events
        states = await _states(db, source.source_id)
        assert {n: [states[job.id][0], states[job.id][1]] for n, job in enumerate(variable)} == model
        if repeat:  # the same run processed again counts no absence twice (Requirement 25.4)
            async with db.begin() as conn:
                memberships = await load_memberships(conn, source.source_id)
                absent = [m for m in memberships if m.external_job_id in {j.id for n, j in enumerate(variable)
                                                                           if n not in listed}]
                now = (await conn.execute(text("SELECT clock_timestamp()"))).scalar_one()
                again = await reconcile(conn, ReconcilePlan(absent=absent, missing_threshold=threshold,
                                                            apply_absence=True),
                                        source_id=source.source_id, run_id=run["id"], now=now)
            assert again["missing"] == again["expired"] == 0
            assert await _states(db, source.source_id) == states


# --------------------------------------------------------------------------- Property 46

_membership_statuses = st.lists(st.sampled_from(["active", "missing", "expired", "review"]), min_size=1, max_size=4)


@given(statuses=_membership_statuses, job_status=st.sampled_from(["active", "missing", "expired", "review"]))
async def test_global_status_is_derived_from_all_memberships(db, statuses: list[str], job_status: str) -> None:
    await reset_database(db)
    async with db.begin() as conn:
        company = await factories.company(conn)
        job = await factories.job(conn, company, status=job_status)
        for status in statuses:
            source = await factories.source(conn, company)
            member = await factories.membership(conn, source, company, job)
            await conn.execute(text("UPDATE source_jobs SET status = :st WHERE id = :m"), {"st": status, "m": member})
        now = (await conn.execute(text("SELECT clock_timestamp()"))).scalar_one()
        await derive_job_status(conn, [str(job)], now)
    counted = [s for s in statuses if s != "review"]
    if job_status == "review" or not counted:  # a job in review is resolved only by an administrator
        expected = job_status
    elif "active" in counted:
        expected = "active"
    elif "missing" in counted:
        expected = "missing"
    else:
        expected = "expired"
    status, closed = (await rows(db, "SELECT status, closed_at IS NOT NULL FROM jobs WHERE id = :j", j=job))[0]
    assert status == expected
    if expected != job_status:
        assert closed is (expected == "expired")


# --------------------------------------------------------------------------- Property 47

NOW = datetime(2027, 1, 1, tzinfo=UTC)


@given(active=st.integers(0, 300), other=st.integers(0, 20), runs=st.integers(0, 80), days=st.integers(1, 60))
def test_batch_size_and_achievable_interval_follow_the_executed_run_formula(active: int, other: int, runs: int,
                                                                           days: int) -> None:
    memberships = [Membership(uuid.uuid4(), uuid.uuid4(), None, None, None, None, None, None,
                              "active" if n < active else "missing", None, "active", None, None)
                   for n in range(active + other)]
    interval = days * 86400
    plan = verification_batch(memberships, runs, interval)
    runs_7d = runs + 1  # the verification runs of the last 7 days, and this one
    per_interval = max(1, math.floor(runs_7d * interval / WEEK_S))
    assert plan == {"active": active, "runs_7d": runs_7d, "runs_per_interval": per_interval,
                    "batch": math.ceil(active / per_interval) if active else 0}
    achievable = achievable_interval_s(active, plan["batch"], runs_7d)
    if active == 0:
        assert achievable == 0.0
    else:
        assert achievable == active / (plan["batch"] * runs_7d / 7) * 86400
        if runs_7d * interval >= WEEK_S:  # enough executed runs: a full batch covers every job within the target
            assert achievable <= interval * (1 + 1e-9)
        else:  # too few executed runs: the gap is reported
            assert achievable > interval
    assert achievable_interval_s(active, 0, runs_7d) == (0.0 if active == 0 else None)


@given(offsets=st.lists(st.one_of(st.none(), st.integers(-500, 500)), max_size=30),
       statuses=st.data(), batch=st.integers(0, 35))
def test_each_batch_takes_the_oldest_verification_times_first(offsets: list[int | None], statuses: Any,
                                                              batch: int) -> None:
    observations = []
    for n, offset in enumerate(offsets):
        status = statuses.draw(st.sampled_from(["active", "active", "missing", "expired"]), label=f"status {n}")
        due = None if offset is None else NOW + timedelta(hours=offset)
        member = Membership(uuid.UUID(int=n + 1), uuid.uuid4(), None, None, None, None, None, None, status, None,
                            status, None, None, next_verification_at=due)
        observations.append(Observation({}, 1, {}, "fp", "lh", f"k{n}", "req_id", member, status="matched"))
    chosen = oldest_first(observations, batch, NOW)
    active = [o for o in observations if o.membership.status == "active"]  # type: ignore[union-attr]
    assert len(chosen) == min(batch, len(active))
    assert all(o.membership.status == "active" for o in chosen)  # type: ignore[union-attr]

    def age(o: Observation) -> tuple[bool, datetime]:
        due = o.membership.next_verification_at  # type: ignore[union-attr]
        return due is not None, due or NOW

    rest = [o for o in active if o not in chosen]
    if chosen and rest:  # never a later due time while an earlier one waits
        assert max(age(o) for o in chosen) <= min(age(o) for o in rest)


@given(jobs=st.integers(1, 12), days=st.sampled_from([7, 14, 30]), runs=st.integers(2, 4))
async def test_verification_runs_cover_all_jobs_oldest_first_without_enrichment(db, scan_services, synthetic_web,
                                                                                jobs: int, days: int,
                                                                                runs: int) -> None:
    await reset_database(db)
    site = Site(make_jobs(jobs), page_size=5)
    source = await create_source(db, synthetic_web, site, parameters=json_parameters(5))
    async with db.begin() as conn:
        await conn.execute(text("UPDATE career_sources SET verification_interval = make_interval(days => :d) "
                                "WHERE id = :s"), {"d": days, "s": source.source_id})
    await scan(db, scan_services, source)
    created = await scalar(db, "SELECT count(*) FROM agent_tasks WHERE task_type = 'llm_enrichment'")
    verified_once: set[str] = set()
    for k in range(1, runs + 1):
        before = dict(await rows(db, "SELECT external_job_id, last_verified_at FROM source_jobs WHERE source_id = :s",
                                 s=source.source_id))
        async with db.begin() as conn:
            await upsert_waiting_task(conn, source_id=source.source_id, operations=["verify_descriptions"],
                                      origin="reminder")
        claim = await claim_one(db)
        await execute(db, scan_services, claim)
        run = await run_row(db, claim.run_id)
        stats = run["performance_metrics"]["verification"]
        per_interval = max(1, math.floor(k * days * 86400 / WEEK_S))
        assert stats["runs_7d"] == k and stats["batch"] == math.ceil(jobs / per_interval)
        assert stats["verified"] == stats["batch"] and stats["errors"] == []
        after = dict(await rows(db, "SELECT external_job_id, last_verified_at FROM source_jobs WHERE source_id = :s",
                                s=source.source_id))
        now_verified = {j for j in after if after[j] != before[j]}
        assert len(now_verified) == stats["batch"]
        fresh = set(after) - verified_once
        if fresh:  # round robin: a job is verified again only after every job was verified once
            assert now_verified <= fresh or fresh <= now_verified
        verified_once |= now_verified
        if len(verified_once) == jobs:
            verified_once = set()
        source_stats = await scalar(db, "SELECT scan_statistics -> 'verification' FROM career_sources WHERE id = :s",
                                    s=source.source_id)
        assert source_stats["achievable_interval"] == jobs / (stats["batch"] * k / 7) * 86400
        assert source_stats["target_interval"] == days * 86400
        assert source_stats["gap"] is (source_stats["achievable_interval"] > days * 86400)
        assert run["modified_jobs_count"] == 0
    # an unchanged verified description is never sent to the LLM (Requirement 26.4)
    assert await scalar(db, "SELECT count(*) FROM agent_tasks WHERE task_type = 'llm_enrichment'") == created
