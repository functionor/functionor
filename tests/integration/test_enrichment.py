"""Example tests for the Enrichment_Service core with the MockProvider (tasks.md, task 9)."""

from __future__ import annotations

import asyncio

from app.agents.handlers import handlers_for
from app.agents.runtime import WorkerRuntime
from tests.enrichment_support import MockProvider, drain, enrichment_services, fully_processed
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.scan_support import create_source, rows, scalar, scan


async def test_scanned_jobs_are_enriched_in_batches_of_ten(db, scan_services, settings, synthetic_web) -> None:
    source = await create_source(db, synthetic_web, Site(make_jobs(25)))
    run = await scan(db, scan_services, source)
    provider = MockProvider()
    services = enrichment_services(db, settings, provider)
    await drain(db, services, workers=3)
    assert sorted(len(r.jobs) for r in provider.requests) == [5, 10, 10]
    assert await scalar(db, "SELECT count(*) FROM llm_calls WHERE request_status = 'succeeded'") == 3
    assert await scalar(db, "SELECT count(*) FROM llm_call_items WHERE processing_status = 'succeeded'") == 25
    assert await scalar(db, "SELECT count(*) FROM job_versions") == 25
    assert await scalar(db, "SELECT count(*) FROM raw_jobs WHERE processing_status = 'processed'") == 25
    current = await rows(db, "SELECT c.job_title, c.cities, c.salary_min, c.salary_currency, c.job_url, "
                             "m.canonical_job_url FROM current_jobs c JOIN source_jobs m ON m.job_id = c.job_id "
                             "WHERE c.version_id IS NOT NULL ORDER BY c.job_title")
    assert len(current) == 25 and all(r[1] and r[2] == 1200000 and r[3] == "INR" for r in current)
    assert all(r[4] == r[5] for r in current)  # job_url is backend-controlled: the listing's URL
    filled = await scalar(db, "SELECT count(*) FROM job_events WHERE event_type = 'new' AND new_version_id IS NOT NULL")
    assert filled == 25
    assert await fully_processed(db) == [run["id"]]
    assert (await rows(db, "SELECT execution_status FROM runs WHERE id = :r", r=run["id"]))[0][0] == "fully_processed"


async def test_a_modified_job_gets_version_two_with_structured_differences(db, scan_services, settings,
                                                                          synthetic_web) -> None:
    site = Site(make_jobs(3))
    for job in site.jobs:
        job.updated_at = job.posted_at
    source = await create_source(db, synthetic_web, site)
    await scan(db, scan_services, source)
    services = enrichment_services(db, settings)
    await drain(db, services)
    site.jobs[0].modify("<p>Salary: INR 2,500,000 to 3,000,000 per year.</p><p>4+ years of experience with Go.</p>")
    run = await scan(db, scan_services, source, "complete_reconciliation")
    await drain(db, services)
    versions = await rows(db, "SELECT v.version_number, v.salary_min, v.required_skills FROM job_versions v "
                              "JOIN jobs j ON j.current_version_id = v.id WHERE v.salary_min = 2500000")
    assert versions == [(2, 2500000, ["Go"])]
    event = await rows(db, "SELECT changed_fields, previous_version_id IS NOT NULL, new_version_id IS NOT NULL "
                           "FROM job_events WHERE run_id = :r AND event_type = 'modified'", r=run["id"])
    changed, has_previous, has_new = event[0]
    assert has_previous and has_new and changed[0] == "description"
    assert {"salary_min", "salary_max", "required_skills"} <= set(changed[1]["structured"])


async def test_worker_runtime_runs_the_enrichment_pool(db, scan_services, settings, synthetic_web) -> None:
    source = await create_source(db, synthetic_web, Site(make_jobs(12)))
    await scan(db, scan_services, source)
    services = enrichment_services(db, settings)
    runtime = WorkerRuntime(db, settings, handlers_for(["enrichment"]), services=services, poll_interval_s=0.05, sample_resources=False)
    stop = asyncio.Event()
    running = asyncio.create_task(runtime.run(stop, drain_timeout_s=10))
    try:
        async with asyncio.timeout(30):
            while await scalar(db, "SELECT count(*) FROM agent_tasks WHERE task_type = 'llm_enrichment' "  # noqa: ASYNC110
                                   "AND task_status <> 'completed'"):
                await asyncio.sleep(0.05)
    finally:
        stop.set()
        await running
    assert await scalar(db, "SELECT count(*) FROM job_versions") == 12
    assert await scalar(db, "SELECT count(*) FROM llm_calls") == 2


async def _set(db, sql: str, **params) -> None:  # type: ignore[no-untyped-def]
    from sqlalchemy import text

    async with db.begin() as conn:
        await conn.execute(text(sql), params)


async def test_a_timeout_after_send_is_uncertain_and_stays_counted(db, scan_services, settings, synthetic_web) -> None:
    await _set(db, "UPDATE system_config SET request_timeout = interval '1 second'")
    source = await create_source(db, synthetic_web, Site(make_jobs(3)))
    await scan(db, scan_services, source)
    from tests.enrichment_support import MockScript, claim_batches, execute_batch

    claim, = await claim_batches(db)
    await execute_batch(db, enrichment_services(db, settings, MockProvider(MockScript(calls=["timeout"]))), claim)
    assert await rows(db, "SELECT request_status, batch_size FROM llm_calls") == [("uncertain", 3)]
    assert await rows(db, "SELECT DISTINCT processing_status FROM llm_call_items") == [("uncertain",)]
    tasks = await rows(db, "SELECT task_status, retry_count, available_at > clock_timestamp() FROM agent_tasks "
                           "WHERE task_type = 'llm_enrichment'")
    assert tasks == [("retry_waiting", 1, True)] * 3  # retried later, with backoff
    assert await scalar(db, "SELECT count(*) FROM job_versions") == 0


async def test_an_exhausted_request_budget_defers_enrichment_without_a_call(db, scan_services, settings,
                                                                           synthetic_web) -> None:
    await _set(db, "UPDATE system_config SET daily_llm_request_budget = 1, llm_batch_size = 2")
    source = await create_source(db, synthetic_web, Site(make_jobs(4)))
    await scan(db, scan_services, source)
    provider = MockProvider()
    await drain(db, enrichment_services(db, settings, provider), workers=2)
    assert len(provider.requests) == 1 and await scalar(db, "SELECT count(*) FROM llm_calls") == 1
    waiting = await rows(db, "SELECT task_status, retry_count, available_at > clock_timestamp(), "
                             "available_at <= least(clock_timestamp() + interval '5 minutes', "
                             "date_trunc('day', clock_timestamp() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC' "
                             "+ interval '1 day'), error_message FROM agent_tasks "
                             "WHERE task_type = 'llm_enrichment' AND task_status <> 'completed'")
    # released without a retry until the next check (5 minutes, so a raised limit applies) or the next budget day
    assert waiting == [("queued", 0, True, True, "LLM budget unavailable: daily_request_budget")] * 2
    assert await scalar(db, "SELECT count(*) FROM job_versions") == 2


async def test_truncated_output_splits_the_batch_in_halves(db, scan_services, settings, synthetic_web) -> None:
    source = await create_source(db, synthetic_web, Site(make_jobs(4)))
    await scan(db, scan_services, source)
    from tests.enrichment_support import MockScript

    provider = MockProvider(MockScript(calls=["truncated"]))
    await drain(db, enrichment_services(db, settings, provider))
    assert [len(r.jobs) for r in provider.requests] == [4, 2, 2]  # one request per half, in the same claim
    assert await rows(db, "SELECT request_status, count(*) FROM llm_calls GROUP BY 1 ORDER BY 1") == \
        [("failed", 1), ("succeeded", 2)]
    assert await scalar(db, "SELECT count(*) FROM job_versions") == 4
