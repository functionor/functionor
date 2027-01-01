"""AC-1: Initial full extraction (Requirements 14.1, 20.7, 22.1, 30.1, 30.4, 11.7).

Setup: a synthetic company with 1,203 jobs over 121 pages of 10, registered through the API, scanned by
a real Worker_Runtime with the monitoring pool and then enriched by a Worker_Runtime with the enrichment
pool and the MockProvider.
"""

from __future__ import annotations

from sqlalchemy import text

from tests.acceptance.scenarios import (
    JOBS,
    PAGES,
    register_type3_source,
    run_enrichment_until_idle,
    run_worker_until_idle,
    unsorted_site,
)


async def test_ac_1_initial_full_extraction(db, api_client, settings, synthetic_web) -> None:
    site = unsorted_site()
    source = await register_type3_source(api_client, db, synthetic_web, site, name="ac1")
    run = await run_worker_until_idle(db, settings, source["source_id"])
    paths = synthetic_web.paths[source["host"]]
    async with db.connect() as conn:
        def one(sql: str) -> object:
            return conn.execute(text(sql), {"s": source["source_id"], "c": source["company_id"], "r": run["id"],
                                            "rs": str(run["id"])})

        jobs = (await one("SELECT count(*) FROM jobs WHERE company_id = :c")).scalar_one()
        members = (await one("SELECT count(*), count(DISTINCT external_job_id), count(DISTINCT job_id) "
                             "FROM source_jobs WHERE source_id = :s")).one()
        raw = (await one("SELECT count(*), count(*) FILTER (WHERE raw_description <> '' AND raw_content <> ''), "
                         "count(DISTINCT job_id) FROM raw_jobs WHERE source_id = :s")).one()
        enrichment = (await one("SELECT count(*), count(DISTINCT raw_job_id) FROM agent_tasks WHERE source_id = :s "
                                "AND task_type = 'llm_enrichment' AND task_status = 'queued' "
                                "AND execution_payload ->> 'origin_run_id' = :rs")).one()
        events = (await one("SELECT event_type, count(*) FROM job_events WHERE run_id = :r GROUP BY 1")).all()
        llm_calls = (await one("SELECT count(*) FROM llm_calls")).scalar_one()
        task = (await one("SELECT task_type, task_status FROM agent_tasks WHERE id = "
                          "(SELECT task_id FROM runs WHERE id = :r)")).one()
    # 1. All 1,203 jobs are discovered, over 121 listing pages requested once each.
    assert task == ("initial_full_extraction", "completed")
    assert run["observed_job_count"] == run["expected_job_count"] == JOBS and run["new_jobs_count"] == JOBS
    assert run["pages_processed"] == PAGES and run["validated_complete"] and run["scan_coverage"] == "complete"
    listing_requests = [p for p in paths if p.startswith("/api/jobs")]
    assert len(listing_requests) == len(set(listing_requests)) == PAGES
    # 2. All required descriptions are extracted (one request per new job).
    descriptions = [p for p in paths if p.startswith("/jobs/")]
    assert len(descriptions) == len(set(descriptions)) == JOBS
    # 3. All raw records are stored, with normalized text and original markup.
    assert raw == (JOBS, JOBS, JOBS)
    # 4. All jobs are submitted for LLM processing: one enrichment task per snapshot.
    assert enrichment == (JOBS, JOBS) and run["execution_status"] == "extracted_pending_enrichment"
    # 5. No duplicate canonical jobs.
    assert jobs == JOBS and members == (JOBS, JOBS, JOBS) and events == [("new", JOBS)]
    # 7. The extraction run makes no LLM calls.
    assert llm_calls == 0
    assert run["http_requests"] == len(paths) and run["bytes_downloaded"] > 0

    # 6. All valid structured records are stored (task 9): enrichment workers process every snapshot.
    calls = await run_enrichment_until_idle(db, settings)
    async with db.connect() as conn:
        structured = (await conn.execute(text(
            "SELECT count(*), count(*) FILTER (WHERE cities IS NOT NULL AND salary_min IS NOT NULL) FROM current_jobs "
            "WHERE company_id = :c AND version_id IS NOT NULL"), {"c": source["company_id"]})).one()
        run_status = (await conn.execute(text("SELECT execution_status FROM runs WHERE id = :r"),
                                         {"r": run["id"]})).scalar_one()
    assert structured == (JOBS, JOBS)
    assert calls == -(-JOBS // 10)  # batches of 10
    assert run_status == "fully_processed"
