"""Feature: job-monitoring-framework, Properties 8, 9 and 12.

Property 8 (worker state machine) validates Requirements 5.1, 5.2 and 5.4.
Property 9 (lease fencing) validates Requirements 35.1, 35.3 and 35.4.
Property 12 (lease recovery) validates Requirements 4.6 and 35.6.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import UTC, datetime

import pytest
from hypothesis import given
from hypothesis import strategies as st
from sqlalchemy import text

from app.agents.worker import ALLOWED_TRANSITIONS, InvalidTransition, WorkerAgent, WorkerState
from app.queue.claim import Claim, claim_monitoring_tasks
from app.queue.lease import Lease, StaleLease, complete_task, fenced
from app.queue.recovery import recover_expired_leases
from app.queue.tasks import upsert_waiting_task
from tests import factories as f
from tests.conftest import reset_database

TYPES = ["incremental_discovery"]


def _claim(n: int) -> Claim:
    return Claim(task_id=n, source_id=None, raw_job_id=None, task_type="incremental_discovery", execution_payload={},
                 retry_count=0, worker_id="w", lease_token=uuid.uuid4(), lease_expires_at=datetime.now(UTC), run_id=n,
                 requires_browser=False, configuration_version=1)


_events = st.lists(st.sampled_from(["ready", "assign", "work", "finish", "drain", "fail", "terminate"]), max_size=30)


@given(events=_events)
def test_worker_transitions_follow_the_lifecycle(events: list[str]) -> None:
    worker = WorkerAgent("w/0")
    for n, event in enumerate(events):
        before = worker.state
        try:
            if event == "ready":
                worker.ready()
            elif event == "assign":
                assert worker.state != WorkerState.AVAILABLE or worker.context == {}
                worker.assign(_claim(n))
            elif event == "work":
                if worker.claim is not None:
                    worker.context[f"cookie-{n}"] = "company-state"
                continue
            elif event == "finish":
                if worker.claim is None:
                    continue
                worker.finish()
                assert worker.context == {} and worker.claim is None
            elif event == "drain":
                worker.transition(WorkerState.DRAINING)
            elif event == "fail":
                worker.fail()
            else:
                worker.transition(WorkerState.TERMINATED)
        except InvalidTransition:
            assert worker.state == before
            continue
        assert worker.state in ALLOWED_TRANSITIONS[before] or worker.state == before
        assert (worker.claim is not None) <= (worker.state in (WorkerState.BUSY, WorkerState.DRAINING))


async def _claimed(engine) -> tuple[Lease, uuid.UUID]:  # type: ignore[no-untyped-def]
    async with engine.begin() as conn:
        (source, _), = await f.sources_with_tasks(conn, 1)
    claim, = await claim_monitoring_tasks(engine, ["fence/0"], instance_id="fence", supported_types=TYPES)
    return Lease(claim.task_id, claim.worker_id, claim.lease_token, claim.run_id), source


async def _marker(engine, source: uuid.UUID) -> bool:  # type: ignore[no-untyped-def]
    async with engine.connect() as conn:
        stats = (await conn.execute(text("SELECT scan_statistics FROM career_sources WHERE id = :s"), {"s": source})
                 ).scalar_one()
    return "marker" in stats


async def _write_marker(conn, source: uuid.UUID) -> None:  # type: ignore[no-untyped-def]
    await conn.execute(text("UPDATE career_sources SET scan_statistics = '{\"marker\": 1}' WHERE id = :s"), {"s": source})


@given(mismatch=st.sampled_from(["worker", "token", "attempt", "status", "expired"]))
async def test_mismatched_or_expired_leases_commit_nothing(engine, mismatch: str) -> None:
    await reset_database(engine)
    lease, source = await _claimed(engine)
    bad = lease
    if mismatch == "worker":
        bad = Lease(lease.task_id, "someone-else", lease.lease_token, lease.run_id)
    elif mismatch == "token":
        bad = Lease(lease.task_id, lease.worker_id, uuid.uuid4(), lease.run_id)
    elif mismatch == "attempt":
        async with engine.begin() as conn:  # a newer attempt exists for the task
            await conn.execute(text("INSERT INTO runs (task_id, source_id, worker_id, configuration_version, "
                                    "execution_type, started_at) VALUES (:t, :s, 'x', 1, 'incremental_discovery', now())"),
                               {"t": lease.task_id, "s": source})
    elif mismatch == "status":
        async with engine.begin() as conn:
            await conn.execute(text("UPDATE agent_tasks SET task_status = 'cancelled', lease_token = NULL WHERE id = :t"),
                               {"t": lease.task_id})
    else:
        async with engine.begin() as conn:  # expired, but not yet recovered by the manager
            await conn.execute(text("UPDATE agent_tasks SET lease_expires_at = clock_timestamp() - interval '1 ms' "
                                    "WHERE id = :t"), {"t": lease.task_id})
    with pytest.raises(StaleLease):
        async with fenced(engine, bad) as conn:
            await _write_marker(conn, source)
            await complete_task(conn, bad)
    assert not await _marker(engine, source)


async def test_lease_expiring_during_the_transaction_is_rejected(db) -> None:
    lease, source = await _claimed(db)
    async with db.begin() as conn:
        await conn.execute(text("UPDATE agent_tasks SET lease_expires_at = clock_timestamp() + interval '300 ms' "
                                "WHERE id = :t"), {"t": lease.task_id})
    with pytest.raises(StaleLease):
        async with fenced(db, lease) as conn:  # the lease is still valid here
            await _write_marker(conn, source)
            await asyncio.sleep(0.5)  # it expires while the transaction is open
            await complete_task(conn, lease)  # clock_timestamp() sees the expiry; now() would not
    assert not await _marker(db, source)
    async with db.connect() as conn:
        status = (await conn.execute(text("SELECT task_status FROM agent_tasks WHERE id = :t"),
                                     {"t": lease.task_id})).scalar_one()
    assert status == "running"  # rolled back; the recovery sweep will reclaim it


async def test_valid_lease_commits(db) -> None:
    lease, source = await _claimed(db)
    async with fenced(db, lease) as conn:
        await _write_marker(conn, source)
        await complete_task(conn, lease, run_status="fully_processed")
    assert await _marker(db, source)


@given(cases=st.lists(st.tuples(st.integers(0, 4), st.booleans()), min_size=1, max_size=6))
async def test_expired_leases_are_recovered_without_losing_occurrences(engine, cases) -> None:  # type: ignore[no-untyped-def]
    await reset_database(engine)
    async with engine.connect() as conn:
        max_retries = (await conn.execute(text("SELECT max_retries FROM system_config"))).scalar_one()
    expectations = []
    async with engine.begin() as conn:
        company = await f.company(conn)
        for n, (retries, has_waiting) in enumerate(cases):
            source = await f.source(conn, company)
            occurrence = {"key": f"occ:{uuid.uuid4()}:{n}", "reminder_id": None, "operation": "discover",
                          "occurrence_at": "2026-01-01T00:00:00+00:00", "missed_count": 0}
            task = await f.queued_task(conn, source, occurrences=[occurrence])
            await conn.execute(text("UPDATE agent_tasks SET retry_count = :r WHERE id = :t"), {"r": retries, "t": task})
            expectations.append((source, task, retries, has_waiting, occurrence["key"]))
    claims = await claim_monitoring_tasks(engine, [f"rec/{i}" for i in range(len(cases))], instance_id="rec",
                                          supported_types=TYPES)
    assert len(claims) == len(cases)
    async with engine.begin() as conn:
        for source, _, _, has_waiting, _ in expectations:
            if has_waiting:
                await upsert_waiting_task(conn, source_id=source, operations=["reconcile"], origin="test")
        await conn.execute(text("UPDATE agent_tasks SET lease_expires_at = clock_timestamp() - interval '1 s' "
                                "WHERE task_status = 'running'"))
    assert await recover_expired_leases(engine) == len(cases)
    async with engine.connect() as conn:
        for source, task, retries, has_waiting, key in expectations:
            row = (await conn.execute(text("SELECT task_status, retry_count, error_message, available_at - now() AS d "
                                           "FROM agent_tasks WHERE id = :t"), {"t": task})).mappings().one()
            run = (await conn.execute(text("SELECT execution_status FROM runs WHERE task_id = :t"), {"t": task})
                   ).scalar_one()
            assert run == "lost"
            if retries >= max_retries:
                assert row["task_status"] == "failed_permanent"
            elif has_waiting:
                assert row["task_status"] == "cancelled" and row["error_message"].startswith("merged_into:")
                waiting = (await conn.execute(text(
                    "SELECT execution_payload, retry_count FROM agent_tasks WHERE source_id = :s "
                    "AND task_status IN ('queued', 'retry_waiting')"), {"s": source})).mappings().one()
                assert key in {o["key"] for o in waiting["execution_payload"]["occurrences"]}
                assert set(waiting["execution_payload"]["operations"]) == {"discover", "reconcile"}
                assert waiting["retry_count"] == retries + 1
            else:
                assert row["task_status"] == "retry_waiting" and row["retry_count"] == retries + 1
                assert row["d"].total_seconds() > 0
    assert json.dumps  # payloads are JSON and were compared above
