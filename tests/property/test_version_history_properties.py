"""Feature: job-monitoring-framework, Property 68: Append-only version history.

Property 68 validates Requirement 33.9: for any sequence of enrichment results, retries, reopenings and stale
responses for a job, every stored job version keeps its original content, no version is deleted, and the job's
version numbers run from 1 upward without gaps.
"""

from __future__ import annotations

import asyncio
from typing import Any

from hypothesis import given, settings
from hypothesis import strategies as st

from app.llm.mock import MockProvider, MockScript
from tests.conftest import reset_database
from tests.enrichment_support import claim_batches, drain, enrichment_services, execute_batch
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.scan_support import create_source, rows, scalar, scan

CONTENTS = ["<p>Salary: INR 1,500,000 per year. 2+ years of experience with SQL.</p>",
            "<p>Salary: INR 2,100,000 per year. 4+ years of experience with Python.</p>",
            "<p>Salary: INR 2,900,000 per year. 7+ years of experience with Scala.</p>"]
_steps = st.lists(st.one_of(st.tuples(st.just("change"), st.integers(0, 2)), st.tuples(st.just("enrich"), st.just(0)),
                            st.tuples(st.just("late"), st.integers(0, 2)), st.tuples(st.just("invalid"), st.just(0)),
                            st.tuples(st.just("reopen"), st.just(0))), min_size=1, max_size=7)


async def _versions(db: Any, job_id: str) -> dict[str, tuple[Any, ...]]:
    found = await rows(db, "SELECT id::text, version_number, raw_job_id, to_jsonb(v) - 'id' FROM job_versions v "
                           "WHERE job_id = :j", j=job_id)
    return {r[0]: (r[1], r[2], r[3]) for r in found}


@settings(deadline=None)
@given(steps=_steps)
async def test_versions_are_append_only_and_numbered_without_gaps(db, scan_services, settings, synthetic_web,
                                                                  steps: list[tuple[str, int]]) -> None:
    await reset_database(db)
    jobs = make_jobs(4)
    for job in jobs:
        job.updated_at = job.posted_at
    target = jobs[0]
    site = Site(jobs, page_size=5)
    source = await create_source(db, synthetic_web, site)
    await scan(db, scan_services, source)
    script = MockScript()
    services = enrichment_services(db, settings, MockProvider(script))
    late_services = enrichment_services(db, settings, MockProvider(MockScript(delay_s=0.3)))
    seen: dict[str, tuple[Any, ...]] = {}
    try:
        await drain(db, services, workers=1)
        job_id = await scalar(db, "SELECT job_id::text FROM source_jobs WHERE external_job_id = :e", e=target.id)
        for op, arg in steps:
            if op == "change":
                target.modify(CONTENTS[arg])
                await scan(db, scan_services, source, "complete_reconciliation")
            elif op == "enrich":
                await drain(db, services, workers=1)
            elif op == "late":  # a result that arrives after a newer snapshot of the same job
                await drain(db, services, workers=1)
                target.modify(CONTENTS[arg])
                await scan(db, scan_services, source, "complete_reconciliation")
                claims = await claim_batches(db, 1)
                running = [asyncio.create_task(execute_batch(db, late_services, c)) for c in claims]
                await asyncio.sleep(0.1)
                target.modify(CONTENTS[(arg + 1) % 3])
                await scan(db, scan_services, source, "complete_reconciliation")
                await asyncio.gather(*running)
                await drain(db, services, workers=1)
            elif op == "invalid":  # the next record for the job is invalid once: an individual retry follows
                script.jobs[target.id] = ["invalid"]
                target.modify(CONTENTS[(len(seen) + 1) % 3] + f"<p>Revision {len(seen)}.</p>")
                await scan(db, scan_services, source, "complete_reconciliation")
                await drain(db, services, workers=1)
            else:  # closed, expired after two validated absences, then listed again
                site.jobs.remove(target)
                for _ in range(2):
                    await scan(db, scan_services, source, "complete_reconciliation")
                site.jobs.append(target)
                await scan(db, scan_services, source, "complete_reconciliation")
                await drain(db, services, workers=1)
            versions = await _versions(db, job_id)
            for version_id, stored in seen.items():  # never changed, never deleted
                assert versions.get(version_id) == stored, (op, version_id)
            numbers = sorted(v[0] for v in versions.values())
            assert numbers == list(range(1, len(numbers) + 1))  # 1 upward without gaps
            assert len({v[1] for v in versions.values()}) == len(versions)  # at most one version per snapshot
            seen = versions
        await drain(db, services, workers=1)
        # the current version belongs to the latest snapshot once everything was processed
        latest = await scalar(db, "SELECT id FROM raw_jobs WHERE job_id = :j ORDER BY captured_at DESC, id DESC "
                                  "LIMIT 1", j=job_id)
        current = await scalar(db, "SELECT v.raw_job_id FROM jobs j JOIN job_versions v ON v.id = j.current_version_id "
                                   "WHERE j.id = :j", j=job_id)
        assert current == latest
    finally:
        await services["scan"].fetcher.aclose()
        await late_services["scan"].fetcher.aclose()
