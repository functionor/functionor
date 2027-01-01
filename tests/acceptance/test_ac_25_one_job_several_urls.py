"""AC-25: One job on several company URLs (Requirements 22.7 and 25.7).

1. One canonical job links to two Sources.
2. A linked event is recorded.
3. When one Source stops listing the job, it stays globally active.
4. When both stop, the normal expiration rule applies.
"""

from __future__ import annotations

from tests.fixtures.synthetic_site import Site, SyntheticJob, make_jobs
from tests.scan_support import create_source, json_parameters, rows, scalar, scan


async def test_ac_25_one_job_on_two_sources(db, scan_services, synthetic_web) -> None:
    main = Site(make_jobs(10), page_size=5)
    campus = Site([SyntheticJob(id=j.id, title=j.title, location=j.location, department=j.department,
                                posted_at=j.posted_at, description=j.body()) for j in main.jobs[:2]]
                  + make_jobs(4, prefix="C"), page_size=5)
    first = await create_source(db, synthetic_web, main, parameters=json_parameters(5))
    second = await create_source(db, synthetic_web, campus, parameters=json_parameters(5),
                                 company_id=first.company_id)
    await scan(db, scan_services, first)
    linked_run = await scan(db, scan_services, second)
    shared = "J00001"
    job = await scalar(db, "SELECT job_id::text FROM source_jobs WHERE source_id = :s AND external_job_id = :e",
                       s=first.source_id, e=shared)
    # 1. one canonical job, two Source memberships
    members = await rows(db, "SELECT source_id::text, status FROM source_jobs WHERE job_id = :j ORDER BY 1", j=job)
    assert sorted(s for s, _ in members) == sorted([str(first.source_id), str(second.source_id)])
    assert await scalar(db, "SELECT count(*) FROM jobs") == 10 + 4  # the two shared jobs exist once
    # 2. the LINKED event
    events = await rows(db, "SELECT event_type, job_id::text FROM job_events WHERE run_id = :r "
                            "AND event_type = 'linked' ORDER BY 2", r=linked_run["id"])
    assert len(events) == 2 and job in {j for _, j in events}
    assert linked_run["new_jobs_count"] == 4

    async def state() -> tuple[str, list[str]]:
        status = await scalar(db, "SELECT status FROM jobs WHERE id = :j", j=job)
        memberships = await rows(db, "SELECT m.status FROM source_jobs m JOIN career_sources s ON s.id = m.source_id "
                                     "WHERE m.job_id = :j ORDER BY s.created_at, s.id", j=job)
        return status, [m for (m,) in memberships]

    # 3. the main site stops listing it: that membership goes missing, then expired; the job stays active
    main.jobs = [j for j in main.jobs if j.id != shared]
    await scan(db, scan_services, first, "complete_reconciliation")
    assert await state() == ("active", ["missing", "active"])
    await scan(db, scan_services, first, "complete_reconciliation")
    assert await state() == ("active", ["expired", "active"])
    # 4. the campus site stops too: the normal two-absence rule applies to the job as a whole
    campus.jobs = [j for j in campus.jobs if j.id != shared]
    await scan(db, scan_services, second, "complete_reconciliation")
    assert await state() == ("missing", ["expired", "missing"])
    await scan(db, scan_services, second, "complete_reconciliation")
    assert await state() == ("expired", ["expired", "expired"])
    closed = await rows(db, "SELECT closed_at IS NOT NULL FROM jobs WHERE id = :j", j=job)
    assert closed == [(True,)]
    kinds = await rows(db, "SELECT event_type FROM job_events WHERE job_id = :j ORDER BY id", j=job)
    assert [k for (k,) in kinds] == ["new", "linked", "missing", "expired", "missing", "expired"]
