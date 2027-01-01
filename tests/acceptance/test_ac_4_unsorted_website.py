"""AC-4: Unsorted website (Requirements 14.1 to 14.3).

Setup: 1,203 unsorted jobs over 121 pages are scanned once. Then 15 new jobs are inserted at random
positions, 8 jobs change their description (and show a newer modification time) and 15 jobs are
removed, and a complete rescan is requested through the API.
"""

from __future__ import annotations

from sqlalchemy import text

from tests.acceptance.scenarios import (
    PAGES,
    register_type3_source,
    request_complete_scan,
    rescan_changes,
    run_worker_until_idle,
    unsorted_site,
)


async def test_ac_4_unsorted_website(db, api_client, settings, synthetic_web) -> None:
    site = unsorted_site()
    source = await register_type3_source(api_client, db, synthetic_web, site, name="ac4")
    await run_worker_until_idle(db, settings, source["source_id"])
    changes = rescan_changes(site)
    synthetic_web.reset_counters(source["host"])
    await request_complete_scan(api_client, source["source_id"])
    run = await run_worker_until_idle(db, settings, source["source_id"])
    paths = synthetic_web.paths[source["host"]]
    # 1. All listing pages are processed, each once.
    listing = [p for p in paths if p.startswith("/api/jobs")]
    assert len(listing) == len(set(listing)) == PAGES == run["pages_processed"]
    assert run["validated_complete"] and run["execution_type"] == "complete_reconciliation"
    # 2. All new jobs are identified.
    new_ids = {job.id for job in changes["new"]}
    async with db.connect() as conn:
        found = {r[0] for r in await conn.execute(text(
            "SELECT m.external_job_id FROM job_events e JOIN source_jobs m ON m.id = e.source_job_id "
            "WHERE e.run_id = :r AND e.event_type = 'new'"), {"r": run["id"]})}
        modified_events = {r[0] for r in await conn.execute(text(
            "SELECT m.external_job_id FROM job_events e JOIN source_jobs m ON m.id = e.source_job_id "
            "WHERE e.run_id = :r AND e.event_type = 'modified'"), {"r": run["id"]})}
        processed = {r[0] for r in await conn.execute(text(
            "SELECT m.external_job_id FROM agent_tasks t JOIN raw_jobs r ON r.id = t.raw_job_id "
            "JOIN source_jobs m ON m.id = r.source_job_id WHERE t.task_type = 'llm_enrichment' "
            "AND t.execution_payload ->> 'origin_run_id' = :r"), {"r": str(run["id"])})}
        snapshots = dict((r[0], r[1]) for r in await conn.execute(text(
            "SELECT m.external_job_id, count(*) FROM raw_jobs r JOIN source_jobs m ON m.id = r.source_job_id "
            "WHERE r.source_id = :s GROUP BY 1 HAVING count(*) > 1"), {"s": source["source_id"]}))
    assert found == new_ids and run["new_jobs_count"] == 15
    # 3. No description request is sent for unchanged jobs.
    modified_ids = {job.id for job in changes["modified"]}
    descriptions = sorted(p.removeprefix("/jobs/") for p in paths if p.startswith("/jobs/"))
    assert descriptions == sorted(new_ids | modified_ids)
    # 4. Detectably modified jobs have their descriptions fetched and processed.
    assert modified_events == modified_ids and run["modified_jobs_count"] == 8
    assert snapshots == {job_id: 2 for job_id in modified_ids}
    assert processed == new_ids | modified_ids
