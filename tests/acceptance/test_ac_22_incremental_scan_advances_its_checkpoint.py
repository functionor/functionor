"""AC-22: Incremental scan advances its checkpoint (Requirements 24.2 to 24.5).

Setup: a Type 1 Source registered through the API; each scan is claimed and executed directly so that the test
can inspect the Source row right after each fenced commit.
"""

from __future__ import annotations

import uuid

from sqlalchemy import text

from app.agents.handlers import build_services
from tests.acceptance.scenarios import register_source
from tests.acceptance.sorted_sites import DEC, dated_jobs, older_jobs, site_of, source_row, type1_extraction
from tests.scan_support import claim_one, execute, queue_scan, run_row, scalar


async def _run(db, services, source_id, operation: str = "incremental_discovery") -> dict:  # type: ignore[no-untyped-def]
    if operation != "initial_full_extraction":
        await queue_scan(db, source_id, operation)
    claim = await claim_one(db)
    await execute(db, services, claim)
    return await run_row(db, claim.run_id)


async def test_ac_22_incremental_scan_advances_its_checkpoint(db, api_client, settings, synthetic_web) -> None:
    site = site_of(dated_jobs("A", DEC[20], 4) + older_jobs(40, first_day=DEC[19]))
    source = await register_source(api_client, db, synthetic_web, site, name="ac22", extraction=type1_extraction())
    source_id = uuid.UUID(source["source_id"])
    services = build_services(db, settings)
    services["scan"].fetcher.retries = 0
    try:
        initial = await _run(db, services, source_id, "initial_full_extraction")  # queued by the activation
        assert initial["scan_coverage"] == "complete"
        before = await source_row(db, source_id)
        reconciliation = before["previous_checkpoint"]["reconciliation"]

        # 1. A validated incremental scan advances the incremental checkpoint without a complete scan.
        site.jobs = dated_jobs("B", DEC[21], 3) + site.jobs
        second = await _run(db, services, source_id)
        after = await source_row(db, source_id)
        assert second["scan_coverage"] == "incremental" and second["validation_status"] == "valid"
        assert after["previous_checkpoint"]["incremental"]["run_id"] == second["id"]
        assert after["previous_checkpoint"]["incremental"]["boundary_ts"] == DEC[21].isoformat()
        # 2. The reconciliation timestamp does not change.
        assert after["previous_checkpoint"]["reconciliation"] == reconciliation
        assert after["last_full_scan_at"] == before["last_full_scan_at"]
        # 4. A scan with pending enrichment advances the checkpoint in the same transaction that stores its
        #    enrichment tasks: the Source row and those task rows carry the same transaction id.
        xmin = await scalar(db, "SELECT xmin::text FROM career_sources WHERE id = :s", s=source_id)
        task_xmins = {r for (r,) in (await _rows(db, "SELECT DISTINCT xmin::text FROM agent_tasks WHERE "
                                                     "task_type = 'llm_enrichment' AND "
                                                     "(execution_payload ->> 'origin_run_id')::bigint = :r",
                                                 r=second["id"]))}
        assert second["new_jobs_count"] == 3 and task_xmins == {xmin}

        # 3. A partial or a failed scan does not advance the checkpoint.
        site.jobs = dated_jobs("C", DEC[22], 12) + site.jobs  # the boundary is now on page 2 ...
        site.missing_page = 2  # ... which fails
        partial = await _run(db, services, source_id)
        assert partial["execution_status"] == "partial" and partial["scan_coverage"] == "partial"
        assert (await source_row(db, source_id))["previous_checkpoint"] == after["previous_checkpoint"]
        site.jobs, site.missing_page = site.jobs[12:], None
        site.errors = {"/api/jobs": [500, 500, 500]}  # every listing request of the next attempt fails
        async with db.begin() as conn:  # the retry is due now, and the Source's failure backoff is cleared
            await conn.execute(text("UPDATE agent_tasks SET available_at = clock_timestamp() "
                                    "WHERE task_status = 'retry_waiting'"))
            await conn.execute(text("UPDATE career_sources SET scan_statistics = scan_statistics - "
                                    "'backoff_until_epoch' WHERE id = :s"), {"s": source_id})
        claim = await claim_one(db)
        await execute(db, services, claim)
        failed = await run_row(db, claim.run_id)
        assert failed["execution_status"] == "failed"
        assert (await source_row(db, source_id))["previous_checkpoint"] == after["previous_checkpoint"]
    finally:
        await services["scan"].fetcher.aclose()


async def _rows(db, sql: str, **params):  # type: ignore[no-untyped-def]
    async with db.connect() as conn:
        return (await conn.execute(text(sql), params)).all()
