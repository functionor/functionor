"""AC-50: No unchanged events (Requirement 23.5).

A rescan with 1,180 unchanged jobs (1,203 scanned, 8 modified and 15 removed; 15 new jobs added)
writes no ``job_events`` rows for them and records 1,180 in the Run's unchanged count.
"""

from __future__ import annotations

from sqlalchemy import text

from tests.acceptance.scenarios import (
    register_type3_source,
    request_complete_scan,
    rescan_changes,
    run_worker_until_idle,
    unsorted_site,
)


async def test_ac_50_no_unchanged_events(db, api_client, settings, synthetic_web) -> None:
    site = unsorted_site()
    source = await register_type3_source(api_client, db, synthetic_web, site, name="ac50")
    await run_worker_until_idle(db, settings, source["source_id"])
    changes = rescan_changes(site)
    await request_complete_scan(api_client, source["source_id"])
    run = await run_worker_until_idle(db, settings, source["source_id"])
    changed = {job.id for job in changes["new"] + changes["modified"]}
    removed = {job.id for job in changes["removed"]}
    async with db.connect() as conn:
        events = [(r[0], r[1]) for r in await conn.execute(text(
            "SELECT m.external_job_id, e.event_type FROM job_events e JOIN source_jobs m ON m.id = e.source_job_id "
            "WHERE e.run_id = :r"), {"r": run["id"]})]
        unchanged_rewrites = (await conn.execute(text(
            "SELECT count(*) FROM source_jobs WHERE source_id = :s AND updated_at >= "
            "(SELECT started_at FROM runs WHERE id = :r) AND external_job_id NOT LIKE 'N%'"),
            {"s": source["source_id"], "r": run["id"]})).scalar_one()
    assert run["unchanged_jobs_count"] == 1180
    # Events only for the 23 new and modified jobs, plus the first validated absence of the 15 removed ones.
    assert sorted(kind for _, kind in events) == sorted(["new"] * 15 + ["modified"] * 8 + ["missing"] * 15)
    assert {job_id for job_id, kind in events if kind != "missing"} == changed
    assert {job_id for job_id, kind in events if kind == "missing"} == removed
    # The unchanged memberships were last seen less than six hours ago, so not even last_seen_at is rewritten; only
    # the modified and the removed memberships change.
    assert unchanged_rewrites == len(changes["modified"]) + len(removed)
