"""AC-34: Reconciliation does not satisfy description verification (Requirements 28.2 to 28.4)."""

from __future__ import annotations

from app.manager.scheduler import scheduler_tick
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.occurrence_support import assert_no_loss_or_duplicate, due_reminder, ledger
from tests.scan_support import claim_one, create_source, execute, rows, scan


async def test_ac_34_reconciliation_does_not_satisfy_description_verification(db, scan_services,
                                                                             synthetic_web) -> None:
    source = await create_source(db, synthetic_web, Site(make_jobs(12), page_size=5))
    await scan(db, scan_services, source)  # jobs and descriptions exist already
    discovery = await due_reminder(db, source.source_id, "incremental_discovery")
    reconciliation = await due_reminder(db, source.source_id, "complete_reconciliation")
    verification = await due_reminder(db, source.source_id, "description_verification")
    assert await scheduler_tick(db) == 3
    # The description pages cannot be read in this run (robots.txt now disallows them), so the verification step
    # checks no description; the complete listing scan itself is unaffected.
    source.site.robots_disallow = ["/jobs/"]
    scan_services["scan"].fetcher._robots.clear()
    synthetic_web.reset_counters(source.host)
    claim = await claim_one(db)
    await execute(db, scan_services, claim)
    assert not [p for p in synthetic_web.paths[source.host] if p.startswith("/jobs/")]  # no description checked
    statuses = dict(await rows(db, "SELECT id::text, status FROM reminders"))
    # 1. A complete listing scan satisfies the discovery and reconciliation Occurrences.
    assert statuses[discovery] == statuses[reconciliation] == "scheduled"
    # 2. The description verification Occurrence stays unsatisfied ...
    assert statuses[verification] == "dispatched"
    outcomes = (await rows(db, "SELECT execution_payload -> 'occurrence_outcomes' FROM agent_tasks WHERE id = :t",
                           t=claim.task_id))[0][0]
    assert sorted(outcomes.values()) == ["carried_over", "satisfied", "satisfied"]
    # 3. ... and is carried to a follow-up task.
    follow_up, = await rows(db, "SELECT task_type, idempotency_key, execution_payload FROM agent_tasks "
                                "WHERE task_status = 'queued' AND task_type <> 'llm_enrichment'")
    assert follow_up[0] == "description_verification" and follow_up[1] == f"carry:{claim.task_id}"
    assert [o["reminder_id"] for o in follow_up[2]["occurrences"]] == [verification]
    assert_no_loss_or_duplicate(await ledger(db))
