"""Feature: job-monitoring-framework, Property 55: Failure handling and selective retry.

Property 55 validates Requirements 31.6 to 31.9: for any provider outcome, the failure class is identified; truncation
and context-limit failures split the batch in halves down to single jobs, and a single job is retried once with
reduced output before it is unresolved; invalid and missing records are retried individually; and a job whose
record was stored is never sent again.
"""

from __future__ import annotations

import math
from typing import Any

from hypothesis import given, settings
from hypothesis import strategies as st
from sqlalchemy import text

from app.llm.mock import MockProvider, MockScript
from tests.conftest import reset_database
from tests.enrichment_support import claim_batches, enrichment_services, execute_batch
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.scan_support import create_source, rows, scan

FATES = ("ok", "invalid", "missing", "oversized_unless_reduced", "oversized_always")


async def _drain(db: Any, services: Any, rounds: int = 60) -> None:
    """One worker, batch after batch, skipping retry delays and the provider's rate-limit block."""
    for _ in range(rounds):
        async with db.begin() as conn:
            await conn.execute(text("UPDATE agent_tasks SET available_at = clock_timestamp() "
                                    "WHERE task_type = 'llm_enrichment' AND task_status IN ('queued', 'retry_waiting')"))
            await conn.execute(text("UPDATE host_limits SET blocked_until = NULL WHERE domain = 'mock.llm'"))
        claims = await claim_batches(db, 1)
        if not claims:
            return
        await execute_batch(db, services, claims[0])
    raise AssertionError("enrichment did not become idle")


def _keys(request: Any) -> list[str]:
    return [job["source_fields"]["external_job_id"] for job in request.jobs]


@settings(deadline=None)
@given(fates=st.lists(st.sampled_from(FATES), min_size=1, max_size=10), cap=st.integers(1, 10),
       first=st.sampled_from(["ok", "error", "rate_limited", "uncertain", "context_limit", "truncated"]))
async def test_each_failure_class_is_handled_and_stored_jobs_are_never_sent_again(db, scan_services, settings,
                                                                                  synthetic_web, fates: list[str],
                                                                                  cap: int, first: str) -> None:
    await reset_database(db)
    jobs = make_jobs(len(fates))
    source = await create_source(db, synthetic_web, Site(jobs, page_size=10))
    await scan(db, scan_services, source)
    fate = {job.id: f for job, f in zip(jobs, fates, strict=True)}
    script = MockScript(calls=[first], max_jobs_per_response=cap,
                        jobs={k: [f] for k, f in fate.items() if f in ("invalid", "missing")},
                        oversized={k: f.removeprefix("oversized_") for k, f in fate.items() if f.startswith("oversized")})
    provider = MockProvider(script)
    await _drain(db, enrichment_services(db, settings, provider))
    calls = await rows(db, "SELECT id, batch_size, request_status, error_details ->> 'provider_status' FROM llm_calls "
                           "ORDER BY id")
    requests = [_keys(r) for r in provider.requests]
    assert [c[1] for c in calls] == [len(r) for r in requests]  # one call row per request (Requirement 31.4)
    stored: dict[str, int] = {}
    consumed: set[str] = set()  # invalid or missing once: the first OK response that contains the job
    for index, ((_, size, status, provider_status), keys) in enumerate(zip(calls, requests, strict=True)):
        outcome = provider_status or "ok"
        # 1. the failure class recorded for each request
        expected = first if index == 0 and first != "ok" else (
            "truncated" if size > cap or any(fate[k] == "oversized_always" or (
                fate[k] == "oversized_unless_reduced" and "Reduced output" not in provider.requests[index].system)
                for k in keys) else "ok")
        assert outcome == expected, (index, keys, outcome, expected)
        assert status == {"ok": "succeeded", "uncertain": "uncertain"}.get(outcome, "failed")
        # 2. a truncated or too long request of several jobs is followed by its first half, then its second half
        if outcome in ("truncated", "context_limit") and size > 1:
            half = math.ceil(size / 2)
            assert requests[index + 1] == keys[:half]
            assert keys[half:] in requests[index + 2:]
        # 4. a job whose record was stored is never sent again
        for key in keys:
            assert key not in stored, (key, index)
        if outcome == "ok":
            for key in keys:
                if fate[key] in ("invalid", "missing") and key not in consumed:
                    consumed.add(key)
                else:
                    stored[key] = index
    for key, f in fate.items():
        attempts = [r for r in requests if key in r]
        # 3. invalid and missing records, and single oversized jobs, are retried alone
        if f in ("invalid", "missing", "oversized_unless_reduced", "oversized_always"):
            assert len(attempts[-1]) == 1
    versions = dict(await rows(db, "SELECT r.source_metadata -> 'listing' ->> 'external_job_id', count(v.id) "
                                   "FROM raw_jobs r LEFT JOIN job_versions v ON v.raw_job_id = r.id GROUP BY 1"))
    statuses = dict(await rows(db, "SELECT r.source_metadata -> 'listing' ->> 'external_job_id', t.task_status "
                                   "FROM agent_tasks t JOIN raw_jobs r ON r.id = t.raw_job_id "
                                   "WHERE t.task_type = 'llm_enrichment'"))
    for key, f in fate.items():
        if f == "oversized_always":  # even alone and with reduced output: unresolved, no version
            assert versions[key] == 0 and statuses[key] == "failed_permanent"
        else:
            assert versions[key] == 1 and statuses[key] == "completed", (key, f)
