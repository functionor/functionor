"""AC-33: Consolidation without silent loss (Requirements 28.1 and 28.8).

Many reminders of several Sources fall due at different times while two manager leaders tick
concurrently; the resulting tasks are executed. Every due Occurrence is attached to exactly one task and
ends in a recorded outcome.
"""

from __future__ import annotations

import asyncio
import random

from app.agents.handlers import build_services
from app.manager.scheduler import scheduler_tick
from app.scans.full_set import SCAN_TASK_TYPES, run_full_set_scan
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.occurrence_support import assert_no_loss_or_duplicate, due_reminder, ledger, make_due
from tests.scan_support import context, create_source, rows, scalar


async def test_ac_33_consolidation_without_silent_loss(db, settings, synthetic_web) -> None:
    rng = random.Random(33)
    sources = [await create_source(db, synthetic_web, Site(make_jobs(6), page_size=5)) for _ in range(3)]
    reminders = [await due_reminder(db, s.source_id, kind, seconds_ago=rng.uniform(1, 30))
                 for s in sources for kind in ("incremental_discovery", "complete_reconciliation")]
    services = build_services(db, settings)
    from app.queue.claim import claim_monitoring_tasks

    try:
        for _ in range(6):
            for reminder in rng.sample(reminders, 3):
                await make_due(db, reminder)
            await asyncio.gather(scheduler_tick(db), scheduler_tick(db))  # two leaders during an overlap
            claims = await claim_monitoring_tasks(db, [f"host/1/{n}" for n in range(3)], instance_id="host/1",
                                                  supported_types=list(SCAN_TASK_TYPES))
            await asyncio.gather(*(run_full_set_scan(context(db, services, c)) for c in claims))
        while claims := await claim_monitoring_tasks(db, ["host/1/9"], instance_id="host/1",
                                                     supported_types=list(SCAN_TASK_TYPES)):
            await run_full_set_scan(context(db, services, claims[0]))
    finally:
        await services["scan"].fetcher.aclose()
    book = await ledger(db)
    dispatched = await scalar(db, "SELECT count(*) FROM reminders WHERE last_execution_at IS NOT NULL")
    assert dispatched == len(reminders) and len(book["seen"]) >= len(reminders)
    # 1. Every due Occurrence is attached to exactly one task (at a time) ...
    assert_no_loss_or_duplicate(book)
    # 2. ... and ends in a recorded outcome: every task has finished, so every Occurrence is satisfied.
    assert sum(book["held"].values()) == 0
    assert all(book["final"][key] == 1 for key in book["seen"])
    assert {o for entries in book["outcomes"].values() for _, o in entries} <= {"satisfied", "carried_over"}
    assert await rows(db, "SELECT DISTINCT status FROM reminders") == [("scheduled",)]
