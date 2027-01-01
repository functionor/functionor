"""AC-3: Sorted website without dates (Requirements 13.1 to 13.3 and 13.5).

Setup: a Type 2 Source that lists J100 down to J001 with no dates; its checkpoint holds the top identities
J100, J099, J098, J097 and onwards. Then J101 to J113 appear at the top.
"""

from __future__ import annotations

from tests.acceptance.scenarios import register_source, request_discovery, run_worker_until_idle
from tests.acceptance.sorted_sites import (
    events_of_run,
    listing_pages,
    numbered_jobs,
    site_of,
    source_row,
    type2_extraction,
)
from tests.scan_support import rows


async def test_ac_3_sorted_website_without_dates(db, api_client, settings, synthetic_web) -> None:
    site = site_of(numbered_jobs(1, 100))
    source = await register_source(api_client, db, synthetic_web, site, name="ac3", extraction=type2_extraction())
    first = await run_worker_until_idle(db, settings, source["source_id"])
    assert first["scan_coverage"] == "complete", first["error_details"]
    stored = (await source_row(db, source["source_id"]))["previous_checkpoint"]["incremental"]["ordered_ids"]
    assert stored[:4] == ["external_job_id:J100", "external_job_id:J099", "external_job_id:J098",
                          "external_job_id:J097"] and len(stored) == 20

    site.jobs = numbered_jobs(101, 113) + site.jobs
    synthetic_web.reset_counters(source["host"])
    await request_discovery(api_client, source["source_id"])
    run = await run_worker_until_idle(db, settings, source["source_id"])
    # 1. The 13 new records J113 to J101 are extracted.
    assert (await events_of_run(db, run["id"]))["new"] == {f"J{n:03d}" for n in range(101, 114)}
    # 2. The checkpoint sequence is recognized.
    assert run["scan_coverage"] == "incremental" and run["performance_metrics"]["end_reason"] == "boundary_reached"
    # 3. Pagination stops after the configured number (3) of consecutive known identities: J100, J099 and J098
    #    are on page 2, so pages 3 to 12 are never requested.
    assert listing_pages(synthetic_web, source["host"]) == [1, 2]
    following = (await source_row(db, source["source_id"]))["previous_checkpoint"]["incremental"]["ordered_ids"]
    assert following[0] == "external_job_id:J113" and len(following) == 20

    # 4. Removing J100 from the site causes no data loss.
    site.jobs = numbered_jobs(114, 114) + [j for j in site.jobs if j.id != "J100"]
    await request_discovery(api_client, source["source_id"])
    again = await run_worker_until_idle(db, settings, source["source_id"])
    assert again["scan_coverage"] == "incremental"
    assert (await events_of_run(db, again["id"])).get("new") == {"J114"}
    memberships = dict(await rows(db, "SELECT external_job_id, status FROM source_jobs WHERE source_id = :s",
                                  s=source["source_id"]))
    assert len(memberships) == 114 and memberships["J100"] == "active"
    assert set(memberships.values()) == {"active"}
