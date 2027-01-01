"""AC-2: Sorted website with dates (Requirements 12.1 to 12.4).

Setup: a Type 1 Source sorted by posting date, whose previous checkpoint is December 25 (five jobs posted that
day, 190 older jobs); then 13 new jobs dated December 26 appear, and two more jobs posted later on December 25.
"""

from __future__ import annotations

from tests.acceptance.scenarios import register_source, request_discovery, run_worker_until_idle
from tests.acceptance.sorted_sites import (
    DEC,
    dated_jobs,
    events_of_run,
    listing_pages,
    older_jobs,
    site_of,
    source_row,
    type1_extraction,
)


async def test_ac_2_sorted_website_with_dates(db, api_client, settings, synthetic_web) -> None:
    known_25 = dated_jobs("K25-", DEC[25], 5)
    site = site_of(known_25 + older_jobs(190))
    source = await register_source(api_client, db, synthetic_web, site, name="ac2", extraction=type1_extraction())
    first = await run_worker_until_idle(db, settings, source["source_id"])  # the initial full extraction
    assert first["scan_coverage"] == "complete", first["error_details"]
    checkpoint = (await source_row(db, source["source_id"]))["previous_checkpoint"]["incremental"]
    assert checkpoint["boundary_ts"] == DEC[25].isoformat()
    assert sorted(checkpoint["boundary_ids"]) == sorted(f"external_job_id:{j.id}" for j in known_25)

    new_26 = dated_jobs("N26-", DEC[26], 13)
    later_25 = dated_jobs("L25-", DEC[25], 2)  # posted later on December 25, after the checkpoint was taken
    site.jobs = new_26 + later_25 + site.jobs  # newest first; the same date has no order among its jobs
    synthetic_web.reset_counters(source["host"])
    await request_discovery(api_client, source["source_id"])
    run = await run_worker_until_idle(db, settings, source["source_id"])
    events = await events_of_run(db, run["id"])
    # 1. All 13 new jobs are discovered.
    assert {j.id for j in new_26} <= events["new"]
    # 2. The previous checkpoint is recognized: an incremental run that ended at the checkpoint boundary.
    mode = run["performance_metrics"]["scan_mode"]
    assert mode["incremental"] and run["scan_coverage"] == "incremental"
    assert run["performance_metrics"]["end_reason"] == "boundary_reached"
    # 3. Unnecessary older pages are not requested: 3 of the 21 listing pages, and descriptions only for new jobs.
    assert listing_pages(synthetic_web, source["host"]) == [1, 2, 3]
    described = {p.removeprefix("/jobs/") for p in synthetic_web.paths[source["host"]] if p.startswith("/jobs/")}
    assert described == {j.id for j in new_26 + later_25}
    # 4. Jobs posted later on December 25 that are not in the checkpoint are treated as new.
    assert events["new"] == {j.id for j in new_26 + later_25}
    following = (await source_row(db, source["source_id"]))["previous_checkpoint"]["incremental"]
    assert following["boundary_ts"] == DEC[26].isoformat() and following["run_id"] == run["id"]
    assert sorted(following["boundary_ids"]) == sorted(f"external_job_id:{j.id}" for j in new_26)
