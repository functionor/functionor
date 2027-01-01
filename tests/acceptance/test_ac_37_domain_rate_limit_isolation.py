"""AC-37: Domain rate-limit isolation (Requirements 8.3 and 17.6).

Setup: a synthetic site answers its first listing request with HTTP 429 and ``Retry-After: 10``. A second Source
of another company lives on the same domain; three Sources live on other domains. One Worker_Runtime runs the
real scan handlers.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any

from app.agents.handlers import build_services, handlers_for
from app.agents.runtime import WorkerRuntime
from tests import factories as f
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.scan_support import create_source, json_parameters, queue_scan, rows

RETRY_AFTER_S = 10


async def _statuses(db: Any, source_ids: list[Any]) -> dict[Any, list[str]]:
    found = await rows(db, "SELECT source_id, task_status FROM agent_tasks WHERE source_id = ANY(CAST(:s AS uuid[])) "
                           "AND task_type <> 'llm_enrichment' ORDER BY id", s=[str(s) for s in source_ids])
    out: dict[Any, list[str]] = {s: [] for s in source_ids}
    for source_id, status in found:
        out[source_id].append(status)
    return out


async def _until(check: Any, what: str, timeout_s: float = 60) -> None:
    async with asyncio.timeout(timeout_s):
        while not await check():  # noqa: ASYNC110 - polls database state written by another component
            await asyncio.sleep(0.1)


async def test_ac_37_domain_rate_limit_isolation(db, settings, synthetic_web) -> None:
    throttled = await create_source(db, synthetic_web, Site(make_jobs(8), page_size=5, errors={"/api/jobs": [429]},
                                                           retry_after=RETRY_AFTER_S))
    async with db.begin() as conn:  # another company's Source on the same domain
        neighbour = await f.source(conn, await f.company(conn), synthetic_web.base(throttled.host) + "/careers/team-b",
                                   extraction_parameters=json_parameters(5))
    others = [await create_source(db, synthetic_web, Site(make_jobs(8), page_size=5)) for _ in range(3)]
    services = build_services(db, settings)
    runtime = WorkerRuntime(db, settings, handlers_for(["monitoring"]), services=services, poll_interval_s=0.05,
                            sample_resources=False)
    stop = asyncio.Event()
    running = asyncio.create_task(runtime.run(stop, drain_timeout_s=30))
    try:
        await queue_scan(db, throttled.source_id)

        async def throttled_once() -> bool:
            return (await _statuses(db, [throttled.source_id]))[throttled.source_id] == ["retry_waiting"]

        await _until(throttled_once, "the 429 response")
        block = dict(zip(("blocked_until", "status", "now"), (await rows(
            db, "SELECT blocked_until, last_response_status, clock_timestamp() FROM host_limits WHERE domain = :d",
            d=throttled.host))[0], strict=True))
        # The domain is blocked until the time given by Retry-After.
        assert block["status"] == 429
        assert timedelta(seconds=RETRY_AFTER_S - 2) < block["blocked_until"] - block["now"] <= timedelta(
            seconds=RETRY_AFTER_S)
        # While it is blocked, the neighbour on the same domain and three other domains get work.
        await queue_scan(db, neighbour)
        for source in others:
            await queue_scan(db, source.source_id)

        async def others_done() -> bool:
            states = await _statuses(db, [s.source_id for s in others])
            return all(v == ["completed"] for v in states.values())

        await _until(others_done, "the other domains' scans", timeout_s=RETRY_AFTER_S - 3)
        during = await _statuses(db, [throttled.source_id, neighbour])
        # 1. A blocked domain defers only its own tasks: both Sources of that domain still wait ...
        assert during == {throttled.source_id: ["retry_waiting"], neighbour: ["queued"]}
        # 2. ... while the tasks of the other domains completed.
        # After the block ends, both Sources of the domain are scanned.

        async def domain_done() -> bool:
            states = await _statuses(db, [throttled.source_id, neighbour])
            return states == {throttled.source_id: ["completed"], neighbour: ["completed"]}

        await _until(domain_done, "the throttled domain after its block", timeout_s=RETRY_AFTER_S + 30)
    finally:
        stop.set()
        await running
        await services["scan"].fetcher.aclose()
    runs = await rows(db, "SELECT source_id, started_at, execution_status FROM runs ORDER BY id")
    domain_runs = [r for r in runs if r[0] in (throttled.source_id, neighbour)]
    assert [r[2] for r in domain_runs] == ["failed", "extracted_pending_enrichment", "extracted_pending_enrichment"]
    assert all(r[1] >= block["blocked_until"] for r in domain_runs[1:])  # nothing ran on the domain during the block
    assert all(r[2] == "extracted_pending_enrichment" for r in runs if r[0] in {s.source_id for s in others})
    # Throttling is not a Source failure: no Source backoff and no failure count (Requirement 8.5 applies to
    # Sources that fail; the domain block alone deferred these tasks).
    stats = await rows(db, "SELECT coalesce((scan_statistics ->> 'consecutive_failures')::int, 0), "
                           "jsonb_typeof(scan_statistics -> 'backoff_until_epoch') FROM career_sources WHERE id = :s",
                       s=throttled.source_id)
    assert stats[0][0] == 0 and stats[0][1] in (None, "null")
