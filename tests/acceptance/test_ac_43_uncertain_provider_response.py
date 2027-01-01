"""AC-43: Uncertain provider response (Requirements 32.5 and 31.12).

1. A timeout after sending marks the call uncertain and keeps it counted against the budget.
2. Its jobs return to the queue and are retried under a new call, within budget.
3. No duplicate versions are created.

Both paths are covered: the worker's own timeout, and a worker that dies after sending (the manager's sweeper marks
the call uncertain after ``request_timeout + uncertain_grace_s``).
"""

from __future__ import annotations

from sqlalchemy import text

from app.config.system_config import load_system_config
from app.enrichment.budget import PlannedItem, mark_sent, read_usage, reserve_call, sweep_budget
from app.llm.mock import MockProvider, MockScript
from app.version import PIPELINE_VERSION
from tests import factories
from tests.acceptance.budget_support import run_enrichment_rounds, set_budget
from tests.enrichment_support import enrichment_services
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.scan_support import create_source, rows, scalar, scan


async def test_ac_43_a_timeout_after_sending_is_uncertain_counted_and_retried(db, scan_services, settings,
                                                                           synthetic_web) -> None:
    await set_budget(db, daily_llm_request_budget=2)
    source = await create_source(db, synthetic_web, Site(make_jobs(4)))
    await scan(db, scan_services, source)
    async with db.begin() as conn:  # a short request timeout, so that the scripted timeout fires quickly
        await conn.execute(text("UPDATE system_config SET request_timeout = interval '1 second', "
                                "configuration_version = configuration_version + 1"))
    provider = MockProvider(MockScript(calls=["timeout"]))
    services = enrichment_services(db, settings, provider)
    try:
        await run_enrichment_rounds(db, services, skip_waits=True)
    finally:
        await services["scan"].fetcher.aclose()
    # 1. the first call is uncertain and still counted; 2. the retry is a new call, within the budget of 2
    calls = await rows(db, "SELECT request_status, batch_size FROM llm_calls ORDER BY id")
    assert calls == [("uncertain", 4), ("succeeded", 4)]
    async with db.connect() as conn:
        usage = await read_usage(conn, await load_system_config(conn))
    assert usage.requests == 2
    tasks = await rows(db, "SELECT task_status, retry_count FROM agent_tasks WHERE task_type = 'llm_enrichment'")
    assert tasks == [("completed", 1)] * 4
    # 3. one version per snapshot
    assert await scalar(db, "SELECT count(*) FROM job_versions") == 4
    assert await rows(db, "SELECT raw_job_id FROM job_versions GROUP BY 1 HAVING count(*) > 1") == []


async def test_ac_43_a_call_sent_by_a_worker_that_died_becomes_uncertain(db) -> None:
    async with db.begin() as conn:
        graph = await factories.job_graph(conn)
        values = await load_system_config(conn)
        task = (await conn.execute(text(
            "INSERT INTO agent_tasks (source_id, raw_job_id, task_type, execution_payload, pipeline_version) "
            "VALUES (:s, :r, 'llm_enrichment', '{}'::jsonb, :pv) RETURNING id"),
            {"s": graph["source_id"], "r": graph["raw_job_id"], "pv": PIPELINE_VERSION})).scalar_one()
    async with db.begin() as conn:
        reservation = await reserve_call(conn, values, provider="mock", schema_version="1.0.0",
                                         items=[PlannedItem(task, graph["raw_job_id"], graph["job_id"], 0)],
                                         input_tokens=1000, output_tokens=1000, retry_count=0)
    assert await mark_sent(db, reservation.call_id)
    async with db.begin() as conn:  # the worker died after sending; request_timeout (60 s) + grace (300 s) pass
        await conn.execute(text("UPDATE llm_calls SET requested_at = requested_at - interval '361 seconds'"))
    assert await sweep_budget(db) == {"released": 0, "uncertain": 1}
    assert await rows(db, "SELECT request_status FROM llm_calls") == [("uncertain",)]
    assert await rows(db, "SELECT processing_status FROM llm_call_items") == [("uncertain",)]
    async with db.connect() as conn:
        assert (await read_usage(conn, values)).requests == 1  # still counted
