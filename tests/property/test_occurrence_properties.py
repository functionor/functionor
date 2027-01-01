"""Feature: job-monitoring-framework, Property 18 (core cases: satisfied and carried over).
Property 18 (Occurrence outcomes) validates Requirements 28.2, 28.3, 28.4 and 28.8. The full property,
with permanent failure, cancellation and the orphan sweep, follows in task 12.4.
"""

from __future__ import annotations

import uuid
from typing import Any

from hypothesis import event, given
from hypothesis import strategies as st
from sqlalchemy import text

from app.agents.handlers import build_services
from app.manager.scheduler import scheduler_tick
from app.queue.occurrences import satisfied_operations
from app.scans.full_set import run_full_set_scan
from tests.conftest import reset_database
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.scan_support import claim_one, context, create_source, rows, scalar

REMINDER_TYPES = {"discover": "incremental_discovery", "reconcile": "complete_reconciliation",
                  "verify_descriptions": "description_verification", "verify_expiration": "expiration_verification"}


@given(operations=st.lists(st.sampled_from(sorted(REMINDER_TYPES)), min_size=1, max_size=4, unique=True).filter(
           lambda ops: {"discover", "reconcile"} & set(ops)),
       outcome=st.sampled_from(["complete", "partial", "time_budget"]), jobs=st.integers(6, 20))
async def test_every_occurrence_is_satisfied_or_carried_over_exactly_once(db, settings, synthetic_web,
                                                                          operations: list[str], outcome: str,
                                                                          jobs: int) -> None:
    await reset_database(db)
    site = Site(make_jobs(jobs), page_size=5)
    if outcome == "partial":
        site.missing_page = 2  # pagination ends with a gap: the scan is partial and is retried
    source = await create_source(db, synthetic_web, site)
    async with db.begin() as conn:
        for operation in operations:
            await conn.execute(text(
                "INSERT INTO reminders (source_id, reminder_type, schedule_type, interval_seconds, timezone, "
                "next_execution_at, priority) VALUES (:s, :t, 'interval', 3600, 'UTC', "
                "clock_timestamp() - interval '1 second', 100)"), {"s": source.source_id, "t": REMINDER_TYPES[operation]})
        budget = 0.001 if outcome == "time_budget" else 600
        await conn.execute(text("UPDATE system_config SET runtime_settings = runtime_settings || "
                                "jsonb_build_object('max_task_duration_s', CAST(:b AS float)), "
                                "configuration_version = configuration_version + 1"), {"b": budget})
    assert await scheduler_tick(db) == len(operations)
    services = build_services(db, settings)
    services["scan"].fetcher.retries = 0  # the injected gap needs no retry delays
    try:
        claim = await claim_one(db)
        occurrences = claim.execution_payload["occurrences"]
        await run_full_set_scan(context(db, services, claim))
    finally:
        await services["scan"].fetcher.aclose()
    keys = {o["key"]: o for o in occurrences}
    assert len(keys) == len(operations)
    # A complete validated first scan re-reads the whole listing (expiration verification) and reads every
    # description, because every job is new (the rolling verification batch of a Source without jobs is empty).
    performed = {"discover", "reconcile", *({"verify_expiration", "verify_descriptions"} & set(operations))} \
        if outcome == "complete" else set()
    expected_satisfied = {k for k, o in keys.items() if o["operation"] in satisfied_operations(performed)}
    reminders = {str(r[0]): (r[1], r[2]) for r in await rows(db, "SELECT id, status, last_success_at FROM reminders")}
    satisfied = {k for k, o in keys.items() if reminders[o["reminder_id"]][0] == "scheduled"}
    assert satisfied == expected_satisfied
    for key in satisfied:  # satisfied: back on the schedule with its success time
        assert reminders[keys[key]["reminder_id"]][1] is not None
    waiting = await rows(db, "SELECT id, execution_payload, idempotency_key, retry_count FROM agent_tasks "
                             "WHERE source_id = :s AND task_type <> 'llm_enrichment' "
                             "AND task_status IN ('queued', 'retry_waiting')", s=source.source_id)
    carried = [o["key"] for _, payload, _, _ in waiting for o in payload.get("occurrences", [])]
    assert len(carried) == len(set(carried))  # never duplicated
    assert set(carried) == set(keys) - satisfied  # never lost: each unsatisfied Occurrence is in a waiting task
    for key in set(keys) - satisfied:
        assert reminders[keys[key]["reminder_id"]] == ("dispatched", None)
    if outcome == "partial":  # the same task is retried with its Occurrences intact
        assert [(w[0], w[3]) for w in waiting] == [(claim.task_id, 1)]
    elif set(keys) - satisfied:  # carried over into a follow-up task in the same transaction
        assert [w[2] for w in waiting] == [f"carry:{claim.task_id}"]
        assert await scalar(db, "SELECT task_status FROM agent_tasks WHERE id = :t", t=claim.task_id) == "completed"
    else:
        assert waiting == []
    run_status = await scalar(db, "SELECT execution_status FROM runs WHERE id = :r", r=claim.run_id)
    assert run_status == {"complete": "extracted_pending_enrichment", "partial": "partial",
                          "time_budget": "partial"}[outcome]



# --------------------------------------------------------------------------- full Property 18 (task 12.4)

_steps = st.lists(st.one_of(
    st.tuples(st.just("due"), st.integers(0, 3)), st.tuples(st.just("tick"), st.just(0)),
    st.tuples(st.just("run"), st.sampled_from(["complete", "partial", "time_budget", "fail"])),
    st.tuples(st.just("run"), st.just("complete")),
    st.tuples(st.just("crash"), st.just(0)), st.tuples(st.just("cancel"), st.just(0)),
    st.tuples(st.just("pause"), st.integers(0, 3)), st.tuples(st.just("resume"), st.integers(0, 3)),
    st.tuples(st.just("sweep"), st.just(0))), min_size=1, max_size=16)


@given(kinds=st.lists(st.sampled_from(sorted(REMINDER_TYPES.values())), min_size=4, max_size=4), steps=_steps)
async def test_every_occurrence_has_exactly_one_outcome_or_one_open_task(db, settings, synthetic_web,
                                                                         kinds: list[str],
                                                                         steps: list[tuple[str, Any]]) -> None:
    """Satisfied, carried over, failed (permanent failure), cancelled (Source disabled), merged by recovery,
    pauses and orphan sweeps, in any order: no Occurrence is lost or duplicated, and reminder states agree."""
    from app.manager.orphans import sweep_orphan_reminders
    from app.queue.claim import claim_monitoring_tasks
    from app.queue.recovery import recover_expired_leases
    from app.scans.full_set import SCAN_TASK_TYPES
    from app.services import reminders as reminder_service
    from app.services.sources import Conflict, set_source_active
    from tests.occurrence_support import assert_no_loss_or_duplicate, due_reminder, ledger, make_due

    await reset_database(db)
    site = Site(make_jobs(6), page_size=5)
    source = await create_source(db, synthetic_web, site)
    reminders = [await due_reminder(db, source.source_id, kind, interval_s=3600 + 60 * n)  # distinct schedules
                 for n, kind in enumerate(kinds)]
    services = build_services(db, settings)
    services["scan"].fetcher.retries = 0

    async def set_budget(seconds: float) -> None:
        async with db.begin() as conn:
            await conn.execute(text("UPDATE system_config SET runtime_settings = runtime_settings || "
                                    "jsonb_build_object('max_task_duration_s', CAST(:b AS float)), "
                                    "configuration_version = configuration_version + 1"), {"b": seconds})
        await services["config"].refresh()

    async def claim() -> Any:
        async with db.begin() as conn:
            await conn.execute(text("UPDATE agent_tasks SET available_at = clock_timestamp() "
                                    "WHERE task_status = 'retry_waiting'"))
            # Source failure backoff (task 13.3) would otherwise hold the Source after a failed or partial run
            await conn.execute(text("UPDATE career_sources SET scan_statistics = "
                                    "scan_statistics - 'backoff_until_epoch'"))
        claims = await claim_monitoring_tasks(db, ["host/1/0"], instance_id="host/1",
                                              supported_types=list(SCAN_TASK_TYPES))
        return claims[0] if claims else None

    try:
        for op, arg in steps:
            if op == "due":
                await make_due(db, reminders[arg])
            elif op == "tick":
                await scheduler_tick(db)
            elif op in ("run", "crash"):
                await scheduler_tick(db)  # the leader keeps dispatching due reminders while workers run
                task = await claim()
                if task is None:
                    continue
                if op == "crash":  # the worker dies; the leader reclaims the task (it may merge into a waiting task)
                    async with db.begin() as conn:
                        await conn.execute(text("UPDATE agent_tasks SET lease_expires_at = clock_timestamp() - "
                                                "interval '1 second' WHERE id = :t"), {"t": task.task_id})
                    await recover_expired_leases(db)
                    continue
                site.missing_page = 2 if arg == "partial" else None
                site.robots_disallow = ["/api/jobs"] if arg == "fail" else []
                services["scan"].fetcher._robots.clear()
                await set_budget(0.001 if arg == "time_budget" else 600)
                await run_full_set_scan(context(db, services, task))
            elif op == "cancel":  # the Source is disabled and enabled again
                async with db.begin() as conn:
                    await set_source_active(conn, source.source_id, False)
                async with db.begin() as conn:
                    await set_source_active(conn, source.source_id, True)
            elif op == "pause":
                async with db.begin() as conn:
                    await reminder_service.pause_reminder(conn, uuid.UUID(reminders[arg]))
            elif op == "resume":
                try:
                    async with db.begin() as conn:
                        await reminder_service.resume_reminder(conn, uuid.UUID(reminders[arg]))
                except Conflict:
                    pass
            else:
                await sweep_orphan_reminders(db)
            book = await ledger(db)
            assert_no_loss_or_duplicate(book)
            held_by = {book["reminder_of"][k] for k, n in book["held"].items() if n}
            for reminder_id, status in await rows(db, "SELECT id::text, status FROM reminders"):
                if status == "dispatched":
                    assert reminder_id in held_by, (op, reminder_id)
                elif status == "scheduled":
                    assert reminder_id not in held_by, (op, reminder_id)
        for outcome in sorted({o for entries in (await ledger(db))["outcomes"].values() for _, o in entries}):
            event(f"outcome recorded: {outcome}")
    finally:
        await services["scan"].fetcher.aclose()
