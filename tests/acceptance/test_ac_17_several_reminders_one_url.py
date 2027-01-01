"""AC-17: Several reminders due for one URL (Requirements 28.1, 28.4, 28.5 and 27.6).

Discovery, reconciliation and description-verification reminders fall due together; an
expiration-verification reminder falls due while the resulting task runs.
"""

from __future__ import annotations

import asyncio
from typing import Any
from unittest import mock

import app.scans.full_set as full_set
from app.manager.scheduler import scheduler_tick
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.occurrence_support import assert_no_loss_or_duplicate, due_reminder, ledger
from tests.scan_support import claim_one, context, create_source, rows


async def test_ac_17_several_reminders_due_for_one_url(db, scan_services, synthetic_web) -> None:
    site = Site(make_jobs(20), page_size=5)
    source = await create_source(db, synthetic_web, site)
    together = [await due_reminder(db, source.source_id, kind) for kind in
                ("incremental_discovery", "complete_reconciliation", "description_verification")]
    assert await scheduler_tick(db) == 3
    # 1. Compatible reminders become one task listing every Occurrence.
    (task_type, payload), = await rows(db, "SELECT task_type, execution_payload FROM agent_tasks")
    assert task_type == "complete_reconciliation"
    assert payload["operations"] == ["reconcile", "discover", "verify_descriptions"]
    assert sorted(o["reminder_id"] for o in payload["occurrences"]) == sorted(together)
    claim = await claim_one(db)
    gate, reached = asyncio.Event(), asyncio.Event()
    original = full_set.persist_scan

    async def slow_commit(*args: Any, **kwargs: Any) -> Any:
        reached.set()
        await gate.wait()
        return await original(*args, **kwargs)

    with mock.patch.object(full_set, "persist_scan", slow_commit):
        running = asyncio.create_task(full_set.run_full_set_scan(context(db, scan_services, claim)))
        await reached.wait()
        # 3. A reminder that falls due while the task runs gets a follow-up task.
        late = await due_reminder(db, source.source_id, "expiration_verification")
        assert await scheduler_tick(db) == 1
        waiting = await rows(db, "SELECT id, task_status FROM agent_tasks WHERE id <> :t", t=claim.task_id)
        assert [w[1] for w in waiting] == ["queued"]
        gate.set()
        await running
    follow_up, = await rows(db, "SELECT id, task_type, execution_payload FROM agent_tasks WHERE task_status = 'queued' "
                                "AND task_type <> 'llm_enrichment'")
    assert follow_up[0] == waiting[0][0]  # the late reminder's task is still waiting, and holds only its Occurrence
    assert [o["operation"] for o in follow_up[2]["occurrences"]] == ["verify_expiration"]
    reminders = dict(await rows(db, "SELECT id::text, status FROM reminders"))
    # The first scan read every description (all jobs are new), so the description verification is satisfied too.
    assert [reminders[r] for r in together] == ["scheduled", "scheduled", "scheduled"]
    assert reminders[late] == "dispatched"
    # 2. No Occurrence is lost.
    book = await ledger(db)
    assert len(book["seen"]) == 4
    assert_no_loss_or_duplicate(book)
    # 4. No work is executed twice: one scan requested every page and description once.
    paths = synthetic_web.paths[source.host]
    listing = [p for p in paths if p.startswith("/api/jobs")]
    assert len(listing) == len(set(listing)) == 4
    assert len([p for p in paths if p.startswith("/jobs/")]) == 20
    assert len(await rows(db, "SELECT id FROM runs")) == 1
