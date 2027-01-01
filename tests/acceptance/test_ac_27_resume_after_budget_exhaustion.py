"""AC-27: Resuming enrichment after budget exhaustion (Requirements 32.8 and 31.12).

1. Queued tasks are processed after the budget day resets or the limit is raised.
2. Each raw snapshot gets at most one version.
3. No duplicate versions are created.
"""

from __future__ import annotations

from sqlalchemy import text

from app.llm.mock import MockProvider
from tests.acceptance.budget_support import run_enrichment_rounds, set_budget
from tests.enrichment_support import enrichment_services
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.scan_support import create_source, rows, scalar, scan


async def test_ac_27_enrichment_resumes_after_the_day_resets_and_after_a_raise(db, scan_services, settings,
                                                                             synthetic_web) -> None:
    await set_budget(db, daily_llm_request_budget=2, llm_batch_size=2)
    source = await create_source(db, synthetic_web, Site(make_jobs(12)))
    await scan(db, scan_services, source)
    provider = MockProvider()
    services = enrichment_services(db, settings, provider)
    try:
        await run_enrichment_rounds(db, services)
        assert len(provider.requests) == 2 and await scalar(db, "SELECT count(*) FROM job_versions") == 4
        # 1a. the budget day resets: the calls made so far now belong to yesterday, and the waiting tasks' next
        # check (at most 5 minutes away) is reached
        async with db.begin() as conn:
            await conn.execute(text("UPDATE llm_calls SET requested_at = requested_at - interval '1 day'"))
            await conn.execute(text("UPDATE agent_tasks SET available_at = clock_timestamp() "
                                    "WHERE task_type = 'llm_enrichment' AND task_status = 'queued'"))
        await run_enrichment_rounds(db, services)
        assert len(provider.requests) == 4 and await scalar(db, "SELECT count(*) FROM job_versions") == 8
        # 1b. the limit is raised: the waiting tasks run at once
        await set_budget(db, daily_llm_request_budget=50)
        async with db.begin() as conn:  # what PATCH /system-config does for a raised limit (AC-15 uses the API)
            await conn.execute(text("UPDATE agent_tasks SET available_at = clock_timestamp() "
                                    "WHERE task_type = 'llm_enrichment' AND task_status = 'queued' "
                                    "AND error_message LIKE 'LLM budget unavailable%'"))
        await services["config"].refresh()
        await run_enrichment_rounds(db, services)
        # a repeated run finds nothing left to send
        async with db.begin() as conn:
            await conn.execute(text("UPDATE agent_tasks SET task_status = 'queued', available_at = clock_timestamp(), "
                                    "completed_at = NULL WHERE task_type = 'llm_enrichment'"))
        await run_enrichment_rounds(db, services)
    finally:
        await services["scan"].fetcher.aclose()
    assert len(provider.requests) == 6  # 12 jobs in batches of 2; the repeated run reused every version
    # 2. and 3. one version per raw snapshot, no duplicates
    per_snapshot = await rows(db, "SELECT raw_job_id, count(*) FROM job_versions GROUP BY 1 HAVING count(*) > 1")
    assert per_snapshot == []
    assert await scalar(db, "SELECT count(*) FROM job_versions") == 12
    assert await scalar(db, "SELECT count(DISTINCT current_version_id) FROM jobs") == 12
