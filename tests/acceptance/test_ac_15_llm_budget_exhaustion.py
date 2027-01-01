"""AC-15: LLM budget exhaustion (Requirements 32.3, 32.7, 32.8 and 2.6).

1. No further paid requests are sent.
2. Extracted raw jobs remain available.
3. Pending enrichment tasks stay queued.
4. Processing resumes when budget is available.
5. The CEO report names the budget limitation.

This is also the task 18 demo: a request budget of 3, 50 enrichment tasks, 3 calls and the backlog reported, then
the budget is raised through the API and processing resumes.
"""

from __future__ import annotations

from app.ceo.report import generate_current_report
from app.llm.mock import MockProvider
from tests.acceptance.budget_support import run_enrichment_rounds, set_budget
from tests.conftest import auth
from tests.enrichment_support import enrichment_services
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.scan_support import create_source, rows, scalar, scan


async def test_ac_15_llm_budget_exhaustion(db, scan_services, settings, synthetic_web, api_client) -> None:
    await set_budget(db, daily_llm_request_budget=3, llm_batch_size=1)
    site = Site(make_jobs(50), page_size=25)
    source = await create_source(db, synthetic_web, site)
    await scan(db, scan_services, source)
    assert await scalar(db, "SELECT count(*) FROM agent_tasks WHERE task_type = 'llm_enrichment'") == 50
    provider = MockProvider()
    services = enrichment_services(db, settings, provider)
    try:
        await run_enrichment_rounds(db, services)
        # 1. three requests, then no further request
        assert len(provider.requests) == 3 and await scalar(db, "SELECT count(*) FROM llm_calls") == 3
        # 3. the other 47 tasks stay queued, without a retry spent, until the next budget check
        waiting = await rows(db, "SELECT task_status, retry_count, error_message, count(*) FROM agent_tasks "
                                 "WHERE task_type = 'llm_enrichment' AND task_status <> 'completed' GROUP BY 1, 2, 3")
        assert waiting == [("queued", 0, "LLM budget unavailable: daily_request_budget", 47)]
        # 2. extraction continues and every raw job stays available
        site.jobs.append(make_jobs(1, prefix="N")[0])
        run = await scan(db, scan_services, source, "complete_reconciliation")
        assert run["new_jobs_count"] == 1 and await scalar(db, "SELECT count(*) FROM raw_jobs") == 51
        # 5. the CEO report names the limit and the backlog
        report = await generate_current_report(db, role=None)
        issue = next(i for i in report["critical_issues"] if i["code"] == "llm_budget_exhausted")
        assert issue["limit"] == "daily_request_budget" and issue["backlog"] == 48
        assert report["resource_metrics"]["enrichment_backlog"]["open_tasks"] == 48
        # 4. raising the budget through the API wakes the waiting tasks, and processing resumes
        response = await api_client.patch("/api/v1/system-config", headers=auth(),
                                          json={"daily_llm_request_budget": 100})
        assert response.status_code == 200, response.text
        assert await scalar(db, "SELECT count(*) FROM agent_tasks WHERE task_type = 'llm_enrichment' "
                                "AND task_status = 'queued' AND available_at > clock_timestamp()") == 0
        await services["config"].refresh()
        await run_enrichment_rounds(db, services)
    finally:
        await services["scan"].fetcher.aclose()
    assert len(provider.requests) == 51
    assert await scalar(db, "SELECT count(*) FROM job_versions") == 51
    assert await scalar(db, "SELECT count(*) FROM agent_tasks WHERE task_type = 'llm_enrichment' "
                            "AND task_status <> 'completed'") == 0
    after = await generate_current_report(db, role=None)
    assert not [i for i in after["critical_issues"] if i["code"] == "llm_budget_exhausted"]
