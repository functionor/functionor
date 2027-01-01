"""AC-8: Reopened job (Requirements 23.6 and 25.10).

1. The previous identity is recognized.
2. The job returns to active status.
3. A reopened event is recorded.
4. An unchanged description reuses the existing structured version without an LLM call.
"""

from __future__ import annotations

from tests.acceptance.scenarios import run_enrichment_until_idle
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.scan_support import create_source, json_parameters, rows, scalar, scan


async def test_ac_8_reopened_job(db, scan_services, settings, synthetic_web) -> None:
    site = Site(make_jobs(9), page_size=5)
    source = await create_source(db, synthetic_web, site, parameters=json_parameters(5))
    await scan(db, scan_services, source)
    await run_enrichment_until_idle(db, settings)
    closed = site.jobs.pop(3)
    job_id = await scalar(db, "SELECT job_id::text FROM source_jobs WHERE external_job_id = :e", e=closed.id)
    version = await scalar(db, "SELECT current_version_id::text FROM jobs WHERE id = :j", j=job_id)
    for _ in range(2):
        await scan(db, scan_services, source, "complete_reconciliation")
    assert await scalar(db, "SELECT status FROM jobs WHERE id = :j", j=job_id) == "expired"
    calls = await scalar(db, "SELECT count(*) FROM llm_calls")
    snapshots = await scalar(db, "SELECT count(*) FROM raw_jobs WHERE job_id = :j", j=job_id)
    synthetic_web.reset_counters(source.host)
    site.jobs.insert(0, closed)  # listed again, with the same description
    run = await scan(db, scan_services, source, "complete_reconciliation")
    # 1. the same identity, no new job
    assert run["new_jobs_count"] == 0 and await scalar(db, "SELECT count(*) FROM jobs") == 9
    assert await scalar(db, "SELECT job_id::text FROM source_jobs WHERE external_job_id = :e", e=closed.id) == job_id
    # 2. active again, with the reopening time; the closing time is cleared
    status, reopened, closed_at = (await rows(db, "SELECT status, reopened_at IS NOT NULL, closed_at FROM jobs "
                                                  "WHERE id = :j", j=job_id))[0]
    assert (status, reopened, closed_at) == ("active", True, None)
    # 3. the REOPENED event
    events = await rows(db, "SELECT event_type, previous_status, new_status FROM job_events WHERE run_id = :r",
                        r=run["id"])
    assert events == [("reopened", "expired", "active")]
    # 4. the description was checked once with a conditional request (304): no snapshot, no task, no LLM call
    assert [p for p in synthetic_web.paths[source.host] if p.startswith("/jobs/")] == [f"/jobs/{closed.id}"]
    assert run["performance_metrics"]["network"]["not_modified"] == 1
    assert await scalar(db, "SELECT count(*) FROM raw_jobs WHERE job_id = :j", j=job_id) == snapshots
    assert run["performance_metrics"]["enrichment_tasks_created"] == 0
    await run_enrichment_until_idle(db, settings)
    assert await scalar(db, "SELECT count(*) FROM llm_calls") == calls
    assert await scalar(db, "SELECT current_version_id::text FROM jobs WHERE id = :j", j=job_id) == version
