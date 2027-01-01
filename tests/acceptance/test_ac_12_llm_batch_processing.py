"""AC-12: LLM batch processing (Requirements 31.3 to 31.6 and 31.8 to 31.10).

Setup: ten descriptions in one request; the mock returns eight valid records, one invalid record and no
record for the tenth job.
"""

from __future__ import annotations

from tests.enrichment_support import MockProvider, MockScript, drain, enrichment_services
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.scan_support import create_source, rows, scalar, scan


async def test_ac_12_llm_batch_processing(db, scan_services, settings, synthetic_web) -> None:
    source = await create_source(db, synthetic_web, Site(make_jobs(10)))
    await scan(db, scan_services, source)
    provider = MockProvider(MockScript(jobs={"J00004": ["invalid"], "J00009": ["missing"]}))
    await drain(db, enrichment_services(db, settings, provider), workers=1)
    first, *retries = provider.requests
    # 1. Eight valid results are saved from the batch request.
    batch_call, *retry_calls = await rows(db, "SELECT id, batch_size, request_status, input_tokens, output_tokens, "
                                              "provider_request_id FROM llm_calls ORDER BY id")
    items = await rows(db, "SELECT m.external_job_id, i.processing_status, i.validation_status, "
                           "i.resulting_job_version_id IS NOT NULL, i.correlation_id = 'c-' || i.id "
                           "FROM llm_call_items i JOIN raw_jobs r ON r.id = i.raw_job_id "
                           "JOIN source_jobs m ON m.id = r.source_job_id WHERE i.llm_call_id = :c ORDER BY 1",
                       c=batch_call[0])
    saved = [job for job, status, _, has_version, _ in items if status == "succeeded" and has_version]
    assert len(first.jobs) == 10 and len(saved) == 8
    # 2. Only the two failed records are retried, individually.
    assert sorted(job["source_fields"]["external_job_id"] for request in retries for job in request.jobs) == \
        ["J00004", "J00009"]
    assert [len(request.jobs) for request in retries] == [1, 1]
    # 3. The eight successful records are not sent again.
    sent = [job["source_fields"]["external_job_id"] for request in provider.requests for job in request.jobs]
    assert all(sent.count(job) == 1 for job in saved)
    # 4. One llm_calls row and ten llm_call_items rows record usage and per-item status.
    assert batch_call[1:3] == (10, "succeeded") and batch_call[3] > 0 and batch_call[4] > 0 and batch_call[5]
    assert len(items) == 10 and all(item[4] for item in items)
    statuses = {job: (status, validation) for job, status, validation, _, _ in items}
    assert statuses["J00004"] == ("invalid", "invalid") and statuses["J00009"] == ("missing", None)
    assert [call[1:3] for call in retry_calls] == [(1, "succeeded"), (1, "succeeded")]
    assert await scalar(db, "SELECT count(*) FROM job_versions") == 10
    assert await scalar(db, "SELECT count(*) FROM agent_tasks WHERE task_type = 'llm_enrichment' "
                            "AND task_status = 'completed'") == 10
    retried = await rows(db, "SELECT retry_count, execution_payload ->> 'retry_mode' FROM agent_tasks "
                             "WHERE task_type = 'llm_enrichment' AND retry_count > 0")
    assert retried == [(1, "single"), (1, "single")]
    # Monitoring retries are separate: the scan task never counted these retries.
    assert await scalar(db, "SELECT max(retry_count) FROM agent_tasks WHERE task_type <> 'llm_enrichment'") == 0
