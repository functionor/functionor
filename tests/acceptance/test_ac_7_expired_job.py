"""AC-7: Expired job (Requirements 25.2, 25.3, 25.5, 25.7 and 25.9).

1. The first validated absence marks the job missing.
2. The second consecutive validated absence marks it expired.
3. An incomplete scan never expires a job.
4. A job still listed by another active Source stays globally active.
"""

from __future__ import annotations

from sqlalchemy import text

from tests.fixtures.synthetic_site import Site, SyntheticJob, make_jobs
from tests.scan_support import create_source, json_parameters, rows, run_next, scalar, scan


async def _status(db, external_id: str) -> tuple[str, str, int]:  # type: ignore[no-untyped-def]
    found = await rows(db, "SELECT j.status, m.status, m.consecutive_missing_count FROM source_jobs m "
                           "JOIN jobs j ON j.id = m.job_id WHERE m.external_job_id = :e ORDER BY m.created_at", e=external_id)
    return found[0]


async def test_ac_7_expired_job(db, scan_services, synthetic_web) -> None:
    site = Site(make_jobs(12), page_size=5)
    source = await create_source(db, synthetic_web, site, parameters=json_parameters(5))
    await scan(db, scan_services, source)
    gone = site.jobs.pop(4)
    # 1. first validated absence: missing
    first = await scan(db, scan_services, source, "complete_reconciliation")
    assert first["validated_complete"] and first["missing_jobs_count"] == 1
    assert await _status(db, gone.id) == ("missing", "missing", 1)
    # 3. an incomplete scan in between changes nothing: a page fails, so the run is partial and retried
    site.missing_page = 2
    scan_services["scan"].fetcher.retries = 0
    partial = await scan(db, scan_services, source, "complete_reconciliation")
    assert partial["scan_coverage"] == "partial" and not partial["validated_complete"]
    assert await _status(db, gone.id) == ("missing", "missing", 1)
    site.missing_page = None
    async with db.begin() as conn:  # the retried attempt may run now (no retry delay in this test)
        await conn.execute(text("UPDATE agent_tasks SET available_at = clock_timestamp() "
                                "WHERE task_status = 'retry_waiting'"))
        await conn.execute(text("UPDATE career_sources SET scan_statistics = scan_statistics - 'backoff_until_epoch'"))
    retried = await run_next(db, scan_services)
    # 2. the next validated absence (the retried reconciliation): expired, with the closing time
    assert retried["id"] != partial["id"] and retried["validated_complete"]
    assert await _status(db, gone.id) == ("expired", "expired", 2)
    assert await scalar(db, "SELECT closed_at IS NOT NULL FROM jobs j JOIN source_jobs m ON m.job_id = j.id "
                            "WHERE m.external_job_id = :e", e=gone.id)
    events = await rows(db, "SELECT e.event_type, e.previous_status, e.event_evidence ->> 'absences' FROM job_events e "
                            "JOIN source_jobs m ON m.id = e.source_job_id WHERE m.external_job_id = :e ORDER BY e.id",
                        e=gone.id)
    assert events == [("new", None, None), ("missing", "active", "1"), ("expired", "missing", "2")]


async def test_ac_7_4_a_job_listed_by_another_source_stays_active(db, scan_services, synthetic_web) -> None:
    main = Site(make_jobs(8), page_size=5)
    first = await create_source(db, synthetic_web, main, parameters=json_parameters(5))
    shared = main.jobs[0]
    other = Site([SyntheticJob(id=shared.id, title=shared.title, location=shared.location,
                               department=shared.department, posted_at=shared.posted_at)] + make_jobs(3, prefix="B"),
                 page_size=5)
    second = await create_source(db, synthetic_web, other, parameters=json_parameters(5), company_id=first.company_id)
    await scan(db, scan_services, first)
    await scan(db, scan_services, second)
    main.jobs.pop(0)
    for _ in range(3):
        await scan(db, scan_services, first, "complete_reconciliation")
    memberships = await rows(db, "SELECT m.status FROM source_jobs m WHERE m.external_job_id = :e "
                                 "ORDER BY m.created_at", e=shared.id)
    assert [s for (s,) in memberships] == ["expired", "active"]
    assert await scalar(db, "SELECT j.status FROM jobs j JOIN source_jobs m ON m.job_id = j.id "
                            "WHERE m.external_job_id = :e LIMIT 1", e=shared.id) == "active"
