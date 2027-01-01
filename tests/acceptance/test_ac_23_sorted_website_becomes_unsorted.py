"""AC-23: Sorted website becomes unsorted (Requirements 13.4 and 25.5).

Setup: a Type 1 Source with a checkpoint; then the site stops sorting by date and five new jobs appear at
random positions.
"""

from __future__ import annotations

import random

from tests.acceptance.scenarios import register_source, request_discovery, run_worker_until_idle
from tests.acceptance.sorted_sites import (
    DEC,
    dated_jobs,
    events_of_run,
    older_jobs,
    site_of,
    source_row,
    type1_extraction,
)
from tests.scan_support import rows


async def test_ac_23_sorted_website_becomes_unsorted(db, api_client, settings, synthetic_web) -> None:
    site = site_of(dated_jobs("S", DEC[20], 3) + older_jobs(97, first_day=DEC[19]))
    source = await register_source(api_client, db, synthetic_web, site, name="ac23", extraction=type1_extraction())
    assert (await run_worker_until_idle(db, settings, source["source_id"]))["scan_coverage"] == "complete"
    assert (await source_row(db, source["source_id"]))["sorting_verified"] is True

    new = dated_jobs("U", DEC[22], 5)
    shuffled = list(site.jobs)
    random.Random(23).shuffle(shuffled)
    for job in new:
        shuffled.insert(random.Random(job.id).randint(0, len(shuffled)), job)
    site.jobs = shuffled
    await request_discovery(api_client, source["source_id"])
    run = await run_worker_until_idle(db, settings, source["source_id"])
    mode = run["performance_metrics"]["scan_mode"]
    # 1. Sorting drift is detected.
    assert mode["drift"] == "order_inversion"
    # 2. The run falls back to a complete lightweight scan.
    assert run["scan_coverage"] == "complete" and run["validated_complete"] is True
    assert run["observed_job_count"] == 105
    # 3. No job is missed and no job expires because of the drift.
    assert (await events_of_run(db, run["id"]))["new"] == {j.id for j in new}
    statuses = {s for (s,) in await rows(db, "SELECT status FROM source_jobs WHERE source_id = :s",
                                         s=source["source_id"])}
    assert statuses == {"active"}
    # 4. The Source is flagged for sorting re-verification, and it is read completely until then.
    row = await source_row(db, source["source_id"])
    assert row["sorting_verified"] is False and row["scan_statistics"]["sorting_drift"]["reason"] == "order_inversion"
    await request_discovery(api_client, source["source_id"])
    again = await run_worker_until_idle(db, settings, source["source_id"])
    assert again["performance_metrics"]["scan_mode"]["reason"] == "sorting_not_verified"
    assert again["scan_coverage"] == "complete"
