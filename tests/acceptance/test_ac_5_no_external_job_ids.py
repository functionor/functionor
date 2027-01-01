"""AC-5: No external job IDs (Requirements 22.2, 22.3, 22.5 and 22.6).

1. Stable URL matching works.
2. Composite fingerprint fallback works.
3. Ambiguous records are kept in review status with evidence.
4. Separate openings that look identical are not merged.
"""

from __future__ import annotations

import random

from tests.fixtures.synthetic_site import Site, SyntheticJob, make_jobs
from tests.scan_support import create_source, json_parameters, keyless_parameters, rows, scalar, scan


async def _jobs_by_url(db, source) -> dict[str, str]:  # type: ignore[no-untyped-def]
    found = await rows(db, "SELECT canonical_job_url, job_id::text FROM source_jobs WHERE source_id = :s",
                       s=source.source_id)
    return {url.rsplit("/", 1)[1]: job for url, job in found}


async def test_ac_5_1_stable_urls_identify_jobs_without_ids(db, scan_services, synthetic_web) -> None:
    site = Site(make_jobs(12), page_size=5, include_ids=False)
    source = await create_source(db, synthetic_web, site, parameters=json_parameters(5))
    first = await scan(db, scan_services, source)
    before = await _jobs_by_url(db, source)
    assert first["new_jobs_count"] == 12 and len(set(before.values())) == 12
    methods = await rows(db, "SELECT DISTINCT matching_method FROM source_jobs WHERE source_id = :s",
                         s=source.source_id)
    assert methods == [("canonical_url",)]
    random.Random(5).shuffle(site.jobs)  # another order, and one job changes its title and its description
    site.jobs[0].title += " (Senior)"
    site.jobs[0].modify("<p>Now a senior role: 8+ years of experience.</p>")
    second = await scan(db, scan_services, source, "complete_reconciliation")
    assert await _jobs_by_url(db, source) == before  # every job kept its UUID
    assert second["new_jobs_count"] == 0 and second["modified_jobs_count"] == 1
    changed = await rows(db, "SELECT e.event_type, m.canonical_job_url FROM job_events e "
                             "JOIN source_jobs m ON m.id = e.source_job_id WHERE e.run_id = :r", r=second["id"])
    assert [(kind, url.rsplit("/", 1)[1]) for kind, url in changed] == [("modified", site.jobs[0].id)]


async def test_ac_5_2_fingerprint_fallback_matches_a_feed_without_ids_or_urls(db, scan_services,
                                                                              synthetic_web) -> None:
    site = Site(make_jobs(10), page_size=5, include_ids=False, listing_descriptions=True)
    source = await create_source(db, synthetic_web, site, parameters=keyless_parameters(5))
    first = await scan(db, scan_services, source)
    assert first["validated_complete"] and first["new_jobs_count"] == 10
    assert await rows(db, "SELECT DISTINCT matching_method FROM source_jobs") == [("fingerprint",)]
    stored = dict(await rows(db, "SELECT identity_fingerprint, job_id::text FROM source_jobs"))
    site.jobs.reverse()
    site.jobs[3].modify("<p>Salary: INR 2,000,000 per year. Hybrid work.</p>")
    second = await scan(db, scan_services, source, "complete_reconciliation")
    assert dict(await rows(db, "SELECT identity_fingerprint, job_id::text FROM source_jobs")) == stored
    assert second["new_jobs_count"] == 0 and second["modified_jobs_count"] == 1
    assert second["unchanged_jobs_count"] == 9


async def test_ac_5_3_ambiguous_records_wait_in_review_with_evidence(db, scan_services, synthetic_web) -> None:
    site = Site(make_jobs(8), page_size=5, include_ids=False)
    source = await create_source(db, synthetic_web, site, parameters=json_parameters(5))
    await scan(db, scan_services, source)
    gone = site.jobs.pop(2)  # removed, then listed again under a new URL: only similarity links the two
    await scan(db, scan_services, source, "complete_reconciliation")
    site.jobs.append(SyntheticJob(id="MOVED-1", title=gone.title, location=gone.location, department=gone.department,
                                  posted_at=gone.posted_at))
    run = await scan(db, scan_services, source, "complete_reconciliation")
    assert run["new_jobs_count"] == 0 and run["performance_metrics"]["review"] == 1
    (job_status, member_status, evidence), = await rows(db, """
        SELECT j.status, m.status, e.event_evidence FROM job_events e JOIN jobs j ON j.id = e.job_id
          JOIN source_jobs m ON m.id = e.source_job_id WHERE e.event_type = 'review'""")
    old_job = await scalar(db, "SELECT job_id::text FROM source_jobs WHERE canonical_job_url LIKE :u",
                           u=f"%/jobs/{gone.id}")
    assert (job_status, member_status) == ("review", "review")
    assert evidence["reason"] == "similar_to_recent_job" and evidence["similar_jobs"][0]["job_id"] == old_job
    assert evidence["similar_jobs"][0]["score"] >= 92
    assert await scalar(db, "SELECT count(*) FROM jobs WHERE merged_into_job_id IS NOT NULL") == 0
    again = await scan(db, scan_services, source, "complete_reconciliation")  # seen again: still one record
    assert again["performance_metrics"]["review"] == 1
    assert await scalar(db, "SELECT count(*) FROM jobs WHERE status = 'review'") == 1
    assert await scalar(db, "SELECT count(*) FROM job_events WHERE event_type = 'review'") == 1


async def test_ac_5_4_identical_openings_are_separate_jobs_and_a_shrinking_group_goes_to_review(
        db, scan_services, synthetic_web) -> None:
    twins = [SyntheticJob(id=f"T{n}", title="Delivery Partner", location="Pune, Maharashtra, IN",
                          department="Operations", description=f"<p>Route {n}: central Pune.</p>") for n in range(3)]
    site = Site(twins + make_jobs(9), page_size=5, include_ids=False, listing_descriptions=True)
    source = await create_source(db, synthetic_web, site, parameters=keyless_parameters(5))
    await scan(db, scan_services, source)
    group = await rows(db, "SELECT job_id::text, description_hash FROM source_jobs WHERE identity_fingerprint = "
                           "(SELECT identity_fingerprint FROM source_jobs GROUP BY 1 HAVING count(*) = 3)")
    assert len({job for job, _ in group}) == 3  # three openings, three jobs
    site.jobs[:3] = [site.jobs[2], site.jobs[0], site.jobs[1]]  # another order: each opening keeps its own job
    same = await scan(db, scan_services, source, "complete_reconciliation")
    assert same["new_jobs_count"] == same["modified_jobs_count"] == 0
    site.jobs.pop(0)  # one of the three closes; which one cannot be known from the listing alone
    shrunk = await scan(db, scan_services, source, "complete_reconciliation")
    assert shrunk["validated_complete"] and shrunk["missing_jobs_count"] == 0
    reviewed = await rows(db, "SELECT e.event_evidence ->> 'reason', (e.event_evidence ->> 'stored')::int, "
                              "(e.event_evidence ->> 'observed')::int FROM job_events e WHERE e.run_id = :r",
                          r=shrunk["id"])
    assert reviewed == [("fingerprint_group_decreased", 3, 2)] * 3
    statuses = await rows(db, "SELECT j.status, m.status FROM jobs j JOIN source_jobs m ON m.job_id = j.id "
                              "WHERE j.id = ANY(CAST(:ids AS uuid[]))", ids=[job for job, _ in group])
    assert statuses == [("review", "review")] * 3
    later = await scan(db, scan_services, source, "complete_reconciliation")  # still matched, still no duplicate
    assert later["new_jobs_count"] == 0 and await scalar(db, "SELECT count(*) FROM jobs") == 12
