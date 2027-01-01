"""AC-40: Duplicate retries are harmless (Requirements 35.7 and 34.6).

Running a completed task's persistence step again creates no duplicate jobs, raw snapshots, versions or
events, whether the replay bypasses the lease (a delayed duplicate delivery) or uses the old lease.
"""

from __future__ import annotations

from typing import Any
from unittest import mock

import pytest

import app.scans.full_set as full_set
from app.persistence.scan_commit import _write_chunk, chunks_of
from app.queue.lease import StaleLease
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.scan_support import business_state, chunk_rows, create_source, rows, scan


async def test_ac_40_replaying_persistence_creates_no_duplicates(db, scan_services, synthetic_web) -> None:
    site = Site(make_jobs(30), page_size=10)
    for job in site.jobs:
        job.updated_at = job.posted_at
    source = await create_source(db, synthetic_web, site)
    await scan(db, scan_services, source)
    site.jobs[2].modify("<p>New requirements: 4+ years of SQL.</p>")
    site.jobs.extend(make_jobs(4, prefix="N"))
    recorded: list[tuple[Any, ...]] = []
    original = full_set.persist_scan

    async def record(engine: Any, lease: Any, plan: Any, **kwargs: Any) -> Any:
        recorded.append((lease, plan, kwargs))
        return await original(engine, lease, plan, **kwargs)

    with chunk_rows(scan_services, 7), mock.patch.object(full_set, "persist_scan", record):
        run = await scan(db, scan_services, source, "complete_reconciliation")
    assert run["execution_status"] == "extracted_pending_enrichment"
    (lease, plan, kwargs), = recorded
    assert len(chunks_of(plan)) == 5
    before = await business_state(db, source)
    items = await rows(db, "SELECT occurrence_key, matching_status FROM scan_items WHERE run_id = :r "
                           "ORDER BY 1", r=run["id"])
    # A delayed duplicate delivery replays every chunk outside the fence.
    chunks = chunks_of(plan)
    for index, chunk in enumerate(chunks):
        async with db.begin() as conn:
            await _write_chunk(conn, plan, chunk, final=index == len(chunks) - 1)
    # The original worker retries its whole commit with its old lease: the fence rejects it.
    with pytest.raises(StaleLease):
        await original(db, lease, plan, **kwargs)
    assert await business_state(db, source) == before
    assert await rows(db, "SELECT occurrence_key, matching_status FROM scan_items WHERE run_id = :r ORDER BY 1",
                      r=run["id"]) == items
    assert before["events"].count(("modified", "J00003", "active", '["description"]')) == 1
    assert len([e for e in before["events"] if e[0] == "new"]) == 34
