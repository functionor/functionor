"""Example tests for the Type 3 FullSetScan: first scan, unchanged rescan and modifications (tasks.md, task 8)."""

from __future__ import annotations

from tests.fixtures.synthetic_site import Site, make_jobs
from tests.scan_support import business_state, create_source, rows, scalar, scan


async def test_first_scan_stores_every_job_once(db, scan_services, synthetic_web) -> None:
    source = await create_source(db, synthetic_web, Site(make_jobs(25)))
    run = await scan(db, scan_services, source)
    assert run["execution_status"] == "extracted_pending_enrichment", run["error_details"]
    assert (run["new_jobs_count"], run["modified_jobs_count"], run["unchanged_jobs_count"]) == (25, 0, 0)
    assert run["scan_coverage"] == "complete" and run["validated_complete"]
    state = await business_state(db, source)
    assert len(state["jobs"]) == 25 and not state["orphan_jobs"]
    assert len({m[0] for m in state["memberships"]}) == 25
    assert len(state["raw"]) == 25 and {r[3] for r in state["raw"]} == {"pending"}
    assert [e[0] for e in state["events"]] == ["new"] * 25
    assert len(state["enrichment"]) == 25
    assert await scalar(db, "SELECT count(*) FROM scan_items WHERE run_id = :r", r=run["id"]) == 25
    checkpoint = await rows(db, "SELECT previous_checkpoint, last_full_scan_at FROM career_sources WHERE id = :s",
                            s=source.source_id)
    assert checkpoint[0][0]["reconciliation"]["observed_count"] == 25 and checkpoint[0][1] is not None
    assert await scalar(db, "SELECT task_status FROM agent_tasks WHERE id = (SELECT task_id FROM runs WHERE id = :r)",
                        r=run["id"]) == "completed"


async def test_unchanged_rescan_writes_no_events_and_fetches_no_descriptions(db, scan_services,
                                                                             synthetic_web) -> None:
    source = await create_source(db, synthetic_web, Site(make_jobs(25)))
    await scan(db, scan_services, source)
    before = await business_state(db, source)
    synthetic_web.reset_counters(source.host)
    run = await scan(db, scan_services, source, "complete_reconciliation")
    assert run["execution_status"] == "fully_processed", run["error_details"]
    assert (run["new_jobs_count"], run["modified_jobs_count"], run["unchanged_jobs_count"]) == (0, 0, 25)
    assert not [p for p in synthetic_web.paths[source.host] if p.startswith("/jobs/")]
    assert await business_state(db, source) == before


async def test_modified_job_gets_a_new_snapshot_event_and_enrichment_task(db, scan_services, synthetic_web) -> None:
    site = Site(make_jobs(25))
    for job in site.jobs:
        job.updated_at = job.posted_at
    site.jobs[7].description = "<p>A description that does not repeat the listing fields.</p>"
    source = await create_source(db, synthetic_web, site)
    await scan(db, scan_services, source)
    site.jobs[3].modify("<p>Salary: INR 2,000,000 per year.</p><p>5+ years of Go.</p>")
    site.jobs[7].location = "Chennai, Tamil Nadu, IN"
    site.jobs[11].updated_at = site.jobs[11].posted_at.replace(year=2026, month=2)  # timestamp only
    synthetic_web.reset_counters(source.host)
    run = await scan(db, scan_services, source, "complete_reconciliation")
    assert (run["new_jobs_count"], run["modified_jobs_count"], run["unchanged_jobs_count"]) == (0, 2, 23)
    details = sorted(p for p in synthetic_web.paths[source.host] if p.startswith("/jobs/"))
    assert details == ["/jobs/J00004", "/jobs/J00008", "/jobs/J00012"]
    events = await rows(db, "SELECT e.event_type, m.external_job_id, e.changed_fields FROM job_events e "
                            "JOIN source_jobs m ON m.id = e.source_job_id WHERE e.run_id = :r ORDER BY 2", r=run["id"])
    assert events == [("modified", "J00004", ["description"]), ("modified", "J00008", ["listing"])]
    snapshots = await rows(db, "SELECT m.external_job_id, count(*) FROM raw_jobs r JOIN source_jobs m "
                               "ON m.id = r.source_job_id WHERE r.source_id = :s GROUP BY 1 HAVING count(*) > 1 "
                               "ORDER BY 1", s=source.source_id)
    assert snapshots == [("J00004", 2), ("J00008", 2)]
    superseded = await rows(db, "SELECT m.external_job_id, t.task_status FROM agent_tasks t JOIN raw_jobs r "
                                "ON r.id = t.raw_job_id JOIN source_jobs m ON m.id = r.source_job_id "
                                "WHERE t.task_status = 'cancelled' ORDER BY 1")
    assert superseded == [("J00004", "cancelled"), ("J00008", "cancelled")]
    open_tasks = await scalar(db, "SELECT count(*) FROM agent_tasks WHERE task_type = 'llm_enrichment' "
                                  "AND task_status = 'queued' AND execution_payload ->> 'origin_run_id' = :r",
                              r=str(run["id"]))
    assert open_tasks == 2
    refreshed = await rows(db, "SELECT source_updated_at FROM source_jobs WHERE external_job_id = 'J00012' "
                               "AND source_id = :s", s=source.source_id)
    assert refreshed[0][0] is not None


async def test_rescans_keep_one_uuid_per_job_while_descriptions_change(db, scan_services, synthetic_web) -> None:
    site = Site(make_jobs(5))
    for job in site.jobs:
        job.updated_at = job.posted_at
    source = await create_source(db, synthetic_web, site)
    await scan(db, scan_services, source)
    sql = "SELECT external_job_id, job_id FROM source_jobs WHERE source_id = :s ORDER BY 1"
    first = await rows(db, sql, s=source.source_id)
    for round_ in range(3):
        site.jobs[0].modify(f"<p>Round {round_}: new responsibilities.</p>")
        run = await scan(db, scan_services, source, "complete_reconciliation")
        assert (run["modified_jobs_count"], run["unchanged_jobs_count"]) == (1, 4)
    assert await rows(db, sql, s=source.source_id) == first
    assert await scalar(db, "SELECT count(*) FROM raw_jobs r JOIN source_jobs m ON m.id = r.source_job_id "
                            "WHERE m.external_job_id = 'J00001' AND r.source_id = :s", s=source.source_id) == 4
    assert await scalar(db, "SELECT count(*) FROM jobs WHERE company_id = :c", c=source.company_id) == 5
