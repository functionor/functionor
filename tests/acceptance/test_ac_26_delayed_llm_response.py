"""AC-26: Delayed LLM response after a newer version (Requirement 31.11).

1. The late response for the older snapshot does not change ``current_version_id``.
2. The late item is marked superseded.
3. The job's current version still reflects the newest snapshot.

This is also the task 19 demo: a job is modified twice, and the response for the first change arrives only after
the second change was enriched.
"""

from __future__ import annotations

import asyncio

from app.llm.mock import MockProvider, MockScript
from tests.enrichment_support import claim_batches, drain, enrichment_services, execute_batch
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.scan_support import create_source, rows, scalar, scan

FIRST = "<p>Salary: INR 2,000,000 per year. 4+ years of experience with Python.</p>"
SECOND = "<p>Salary: INR 2,600,000 per year. 6+ years of experience with Python.</p>"


async def test_ac_26_a_late_result_for_an_older_snapshot_is_superseded(db, scan_services, settings,
                                                                        synthetic_web) -> None:
    jobs = make_jobs(3)
    for job in jobs:
        job.updated_at = job.posted_at
    site = Site(jobs, page_size=5)
    source = await create_source(db, synthetic_web, site)
    await scan(db, scan_services, source)
    fast = enrichment_services(db, settings, MockProvider())
    slow = enrichment_services(db, settings, MockProvider(MockScript(delay_s=1.0)))  # the delayed response
    try:
        await drain(db, fast, workers=1)
        job_id = await scalar(db, "SELECT job_id::text FROM source_jobs WHERE external_job_id = :e", e=jobs[0].id)
        original = await scalar(db, "SELECT current_version_id::text FROM jobs WHERE id = :j", j=job_id)
        # First change: its enrichment is claimed and sent, and the response takes a second.
        jobs[0].modify(FIRST)
        await scan(db, scan_services, source, "complete_reconciliation")
        (first_claim,) = await claim_batches(db, 1)
        first_raw = first_claim.raw_job_ids[0]
        late = asyncio.create_task(execute_batch(db, slow, first_claim))
        await asyncio.sleep(0.3)  # the first request is in flight
        # Second change, enriched at once.
        jobs[0].modify(SECOND)
        await scan(db, scan_services, source, "complete_reconciliation")
        await drain(db, fast, workers=1)
        newest = await scalar(db, "SELECT current_version_id::text FROM jobs WHERE id = :j", j=job_id)
        assert newest not in (None, original)
        await late  # the late response arrives now
    finally:
        await fast["scan"].fetcher.aclose()
        await slow["scan"].fetcher.aclose()
    # 1. current_version_id is unchanged by the late response
    assert await scalar(db, "SELECT current_version_id::text FROM jobs WHERE id = :j", j=job_id) == newest
    # 2. the late item and its snapshot are superseded; no version was stored for it
    assert await rows(db, "SELECT processing_status FROM llm_call_items WHERE raw_job_id = :r", r=first_raw) == \
        [("superseded",)]
    assert await scalar(db, "SELECT processing_status FROM raw_jobs WHERE id = :r", r=first_raw) == "superseded"
    assert await scalar(db, "SELECT count(*) FROM job_versions WHERE raw_job_id = :r", r=first_raw) == 0
    # 3. the current version reflects the newest snapshot, and the history runs 1, 2 without gaps
    versions = await rows(db, "SELECT version_number, salary_min, experience_min_years, id::text FROM job_versions "
                              "WHERE job_id = :j ORDER BY version_number", j=job_id)
    assert [(v[0], float(v[1]), v[2]) for v in versions] == [(1, 1_200_000.0, 3), (2, 2_600_000.0, 6)]
    assert versions[-1][3] == newest
    # the second MODIFIED event shows the old and the new version with the structured differences
    (previous, new, changed), = await rows(db, """
        SELECT previous_version_id::text, new_version_id::text, changed_fields FROM job_events
         WHERE job_id = :j AND event_type = 'modified' AND new_version_id IS NOT NULL""", j=job_id)
    assert (previous, new) == (original, newest)
    structured = next(e["structured"] for e in changed if isinstance(e, dict))
    assert {"salary_min", "salary_max", "experience_min_years"} <= set(structured)
