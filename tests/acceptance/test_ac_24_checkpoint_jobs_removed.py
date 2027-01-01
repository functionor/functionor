"""AC-24: Checkpoint jobs removed (Requirement 13.3).

Setup: a Type 2 Source whose checkpoint holds its top 20 identities (J100 to J081). All of them are removed from
the site, and J101 to J105 appear.
"""

from __future__ import annotations

from tests.acceptance.scenarios import register_source, request_discovery, run_worker_until_idle
from tests.acceptance.sorted_sites import (
    events_of_run,
    listing_pages,
    numbered_jobs,
    site_of,
    type2_extraction,
)
from tests.scan_support import rows


async def test_ac_24_checkpoint_jobs_removed(db, api_client, settings, synthetic_web) -> None:
    site = site_of(numbered_jobs(1, 100))
    source = await register_source(api_client, db, synthetic_web, site, name="ac24", extraction=type2_extraction())
    assert (await run_worker_until_idle(db, settings, source["source_id"]))["scan_coverage"] == "complete"

    site.jobs = numbered_jobs(101, 105) + numbered_jobs(1, 80)  # every checkpoint identity is gone
    synthetic_web.reset_counters(source["host"])
    await request_discovery(api_client, source["source_id"])
    run = await run_worker_until_idle(db, settings, source["source_id"])
    # 1. All stored checkpoint identities are removed from the site; 3. the scan finds no overlap and falls back
    #    to a complete scan: every page is read and the run ends on a valid end condition.
    assert run["scan_coverage"] == "complete" and run["performance_metrics"]["end_reason"] == "total_reached"
    assert listing_pages(synthetic_web, source["host"]) == list(range(1, 10))
    # 2. No data is lost: the new jobs are stored and every earlier job is still there.
    assert (await events_of_run(db, run["id"]))["new"] == {f"J{n}" for n in range(101, 106)}
    stored = dict(await rows(db, "SELECT external_job_id, status FROM source_jobs WHERE source_id = :s",
                             s=source["source_id"]))
    assert len(stored) == 105
    # The complete scan may record the removed jobs' first validated absence; none of them expires at once.
    assert all(stored[f"J{n:03d}"] in ("active", "missing") for n in range(81, 101))
