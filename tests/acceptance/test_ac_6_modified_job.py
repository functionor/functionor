"""AC-6: Modified job (Requirements 23.2 to 23.4, 30.1 and 31.11).

Setup: qualifications, salary or experience change while the external ID stays the same.
1. The canonical identity is preserved.
2. A new raw snapshot is stored.
3. The updated content is submitted to the LLM.
4. A new structured version is created.
5. A modified event is recorded.
"""

from __future__ import annotations

from tests.acceptance.scenarios import run_enrichment_until_idle
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.scan_support import create_source, json_parameters, rows, scalar, scan

CHANGED = ("<h2>Senior Data Analyst</h2><p>Qualifications: Master's degree in Statistics.</p>"
           "<ul><li>6+ years of experience with SQL</li></ul><p>Salary: INR 2,800,000 per year.</p>")


async def test_ac_6_modified_job(db, scan_services, settings, synthetic_web) -> None:
    jobs = make_jobs(6)
    for job in jobs:  # the Source lists a reliable modification time
        job.updated_at = job.posted_at
    site = Site(jobs, page_size=5)
    source = await create_source(db, synthetic_web, site, parameters=json_parameters(5))
    await scan(db, scan_services, source)
    assert await run_enrichment_until_idle(db, settings) >= 1
    target = site.jobs[1]
    job_id = await scalar(db, "SELECT job_id::text FROM source_jobs WHERE external_job_id = :e", e=target.id)
    first_version = await scalar(db, "SELECT current_version_id::text FROM jobs WHERE id = :j", j=job_id)
    calls_before = await scalar(db, "SELECT count(*) FROM llm_calls")
    target.modify(CHANGED)  # the same requisition, new qualifications, experience and salary
    run = await scan(db, scan_services, source, "complete_reconciliation")
    # 1. identity preserved
    assert await scalar(db, "SELECT job_id::text FROM source_jobs WHERE external_job_id = :e", e=target.id) == job_id
    assert await scalar(db, "SELECT count(*) FROM jobs") == 6
    # 2. a new raw snapshot, now the latest
    snapshots = await rows(db, "SELECT id, raw_description FROM raw_jobs WHERE job_id = :j "
                               "ORDER BY captured_at, id", j=job_id)
    assert len(snapshots) == 2 and "2,800,000" in snapshots[-1][1]
    # 5. the MODIFIED event, with the signal that detected the change
    (kind, changed, evidence), = await rows(db, "SELECT event_type, changed_fields, event_evidence FROM job_events "
                                                "WHERE run_id = :r", r=run["id"])
    assert kind == "modified" and "description" in changed and evidence["signal"] == "source_updated_at"
    # 3. the updated content goes to the LLM: one call for the one modified job
    await run_enrichment_until_idle(db, settings)
    assert await scalar(db, "SELECT count(*) FROM llm_calls") == calls_before + 1
    items = await rows(db, "SELECT i.raw_job_id FROM llm_call_items i JOIN llm_calls c ON c.id = i.llm_call_id "
                           "ORDER BY c.id DESC, i.id LIMIT 1")
    assert items == [(snapshots[-1][0],)]
    # 4. a new structured version is current; the first one is kept
    versions = await rows(db, "SELECT id::text, version_number, raw_job_id, salary_min FROM job_versions "
                              "WHERE job_id = :j ORDER BY version_number", j=job_id)
    assert [v[1] for v in versions] == [1, 2] and versions[0][0] == first_version
    assert versions[1][2] == snapshots[-1][0] and float(versions[1][3]) == 2_800_000
    assert await scalar(db, "SELECT current_version_id::text FROM jobs WHERE id = :j", j=job_id) == versions[1][0]
    (new_version, previous, structured), = await rows(db, "SELECT new_version_id::text, previous_version_id::text, "
                                                          "changed_fields FROM job_events WHERE run_id = :r",
                                                      r=run["id"])
    assert (new_version, previous) == (versions[1][0], first_version)
    assert any(isinstance(entry, dict) and "salary_min" in entry.get("structured", []) for entry in structured)
