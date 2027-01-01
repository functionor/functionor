"""AC-49: No double-counted absence (Requirement 25.4).

1. Processing the same validated reconciliation run twice leaves ``consecutive_missing_count`` unchanged after
   the first time.

The run is processed twice in two ways: the Reconciler is applied again with the run's own plan, and the run's
final chunk is committed again (a retried commit of the same run with the same lease), which must write nothing.
"""

from __future__ import annotations

from typing import Any
from unittest import mock

import pytest
from sqlalchemy import text

import app.scans.full_set as full_set
from app.intelligence.identity import load_memberships
from app.intelligence.lifecycle import ReconcilePlan, reconcile
from app.persistence.scan_commit import _finish, _write_chunk, chunks_of
from app.queue.lease import StaleLease, fenced
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.scan_support import create_source, json_parameters, rows, scan


async def _counts(db: Any, source_id: Any) -> list[tuple[Any, ...]]:
    return await rows(db, "SELECT external_job_id, status, consecutive_missing_count, last_absence_run_id "
                          "FROM source_jobs WHERE source_id = :s ORDER BY 1", s=source_id)


async def test_ac_49_the_same_run_counts_an_absence_once(db, scan_services, synthetic_web) -> None:
    site = Site(make_jobs(10), page_size=5)
    source = await create_source(db, synthetic_web, site, parameters=json_parameters(5))
    async with db.begin() as conn:
        await conn.execute(text("UPDATE career_sources SET missing_threshold = 3 WHERE id = :s"),
                           {"s": source.source_id})
    await scan(db, scan_services, source)
    gone = {site.jobs.pop(0).id, site.jobs.pop(0).id}
    captured: dict[str, Any] = {}
    original = full_set.persist_scan

    async def keep(engine: Any, lease: Any, plan: Any, **kwargs: Any) -> Any:
        captured.update(lease=lease, plan=plan, payload=kwargs["payload"])
        return await original(engine, lease, plan, **kwargs)

    with mock.patch.object(full_set, "persist_scan", keep):
        run = await scan(db, scan_services, source, "complete_reconciliation")
    after_first = await _counts(db, source.source_id)
    absent = {r[0]: r[2:] for r in after_first if r[0] in gone}
    assert absent == {job: (1, run["id"]) for job in gone}
    # Again 1: the Reconciler applied a second time with the same run id.
    async with db.begin() as conn:
        memberships = [m for m in await load_memberships(conn, source.source_id) if m.external_job_id in gone]
        now = (await conn.execute(text("SELECT clock_timestamp()"))).scalar_one()
        again = await reconcile(conn, ReconcilePlan(absent=memberships, missing_threshold=3, apply_absence=True),
                                source_id=source.source_id, run_id=run["id"], now=now)
    assert again["missing"] == again["expired"] == 0
    assert await _counts(db, source.source_id) == after_first
    # Again 2: the run's final chunk is written once more. The task is already completed, so the fenced write is
    # refused and nothing changes.
    plan, lease = captured["plan"], captured["lease"]
    with pytest.raises(StaleLease):
        async with fenced(db, lease) as conn:
            for chunk in chunks_of(plan):
                await _write_chunk(conn, plan, chunk, final=True)
            await _finish(conn, lease, plan, captured["payload"], 0, None)
    assert await _counts(db, source.source_id) == after_first
    events = await rows(db, "SELECT count(*) FROM job_events WHERE event_type = 'missing'")
    assert events == [(2,)]
    # The next validated run counts the next absence, exactly once.
    second = await scan(db, scan_services, source, "complete_reconciliation")
    counts = {r[0]: r[2:] for r in await _counts(db, source.source_id) if r[0] in gone}
    assert counts == {job: (2, second["id"]) for job in gone}
