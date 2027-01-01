"""AC-41: Type 4 qualification (Requirements 11.3 to 11.5, 15.1 to 15.4).

Setup: a synthetic JSON API with cursor pagination. Without a synchronization capability it cannot be Type 4;
with a synchronization token and a deletion list it is synchronized incrementally. Onboarding's automatic
classification of the same cases is covered by task 15.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import parse_qs

from tests.acceptance.scenarios import API, register_source, request_discovery, run_worker_until_idle
from tests.acceptance.sorted_sites import events_of_run, source_row
from tests.conftest import auth
from tests.fixtures.synthetic_site import Site, SyntheticJob, make_jobs
from tests.scan_support import json_parameters, rows


def _type4(sync: dict[str, Any] | None) -> dict[str, Any]:
    parameters = json_parameters(10, pagination="cursor")
    if sync is not None:
        parameters["sync"] = sync
    return {"extraction_type": 4, "extraction_method": "public_api", "pagination_type": "cursor",
            "sorting_mode": "unsorted", "extraction_parameters": parameters}


SYNC = {"kind": "sync_token", "param": "sync_token", "cursor_path": "sync_token", "deleted_path": "deleted",
        "closure_feed": True, "verified_at": "2026-01-01T00:00:00+00:00"}


async def test_ac_41_type4_qualification(db, api_client, settings, synthetic_web) -> None:
    # 1. A JSON API with only ordinary pagination cannot be Type 4: it stays Type 1, 2 or 3.
    plain = await register_source(api_client, db, synthetic_web, Site(make_jobs(5), pagination="cursor"),
                                  name="ac41plain", extraction={**_type4(None), "extraction_type": 3})
    refused = await api_client.put(f"{API}/sources/{plain['source_id']}/extraction", headers=auth(), json=_type4(None))
    assert refused.status_code == 422 and "incremental capability" in refused.json()["errors"][0]["message"]
    updated_since = {"kind": "updated_since", "param": "updated_since", "deleted_path": "deleted"}
    accepted = await api_client.put(f"{API}/sources/{plain['source_id']}/extraction", headers=auth(),
                                    json=_type4(updated_since))
    assert accepted.status_code == 200, accepted.text
    # Without a closure feed the Source keeps a separate complete reconciliation schedule (Requirement 15.4).
    reminders = await rows(db, "SELECT reminder_type FROM reminders WHERE source_id = :s", s=plain["source_id"])
    assert reminders == [("complete_reconciliation",)]

    # 2. A Source with a verified synchronization token is Type 4 and is synchronized incrementally.
    site = Site(make_jobs(25), pagination="cursor", sync=True)
    source = await register_source(api_client, db, synthetic_web, site, name="ac41sync", extraction=_type4(SYNC))
    assert await rows(db, "SELECT reminder_type FROM reminders WHERE source_id = :s", s=source["source_id"]) == []
    initial = await run_worker_until_idle(db, settings, source["source_id"])
    assert initial["scan_coverage"] == "complete"
    token = (await source_row(db, source["source_id"]))["previous_checkpoint"]["incremental"]["sync_cursor"]
    assert token == site.sync_token()

    now = datetime.now(UTC)
    changed = [site.jobs[3], site.jobs[7]]
    changed[0].modify("<p>New salary: INR 2,000,000 per year.</p>", at=now)
    changed[1].modify("<p>Now a remote role.</p>", at=now)
    added = [SyntheticJob(id=f"T{n}", title=f"Fresh role {n}", posted_at=now + timedelta(seconds=n)) for n in range(3)]
    site.jobs[:0] = added
    removed = [site.remove(job_id, at=now) for job_id in (site.jobs[15].id, site.jobs[20].id)]
    synthetic_web.reset_counters(source["host"])
    await request_discovery(api_client, source["source_id"])
    run = await run_worker_until_idle(db, settings, source["source_id"])
    assert run["scan_coverage"] == "incremental" and run["validation_status"] == "valid", run["error_details"]
    # Only the changes were requested and read: one listing request with the stored token, five changed listings.
    listing = [p for p in synthetic_web.paths[source["host"]] if p.startswith("/api/jobs?")]
    assert len(listing) == 1 and parse_qs(listing[0].split("?", 1)[1])["sync_token"] == [token]
    assert run["observed_job_count"] == 5
    events = await events_of_run(db, run["id"])
    assert events["new"] == {j.id for j in added} and events["modified"] == {j.id for j in changed}
    # Explicit deletions are closure evidence: those memberships expire directly (Requirement 15.3).
    assert events["expired"] == {j.id for j in removed}
    expired = await rows(db, """
        SELECT m.external_job_id, j.status, e.event_evidence ->> 'closure' FROM source_jobs m
          JOIN jobs j ON j.id = m.job_id JOIN job_events e ON e.source_job_id = m.id AND e.event_type = 'expired'
         WHERE m.source_id = :s AND m.status = 'expired'""", s=source["source_id"])
    assert sorted(expired) == sorted((j.id, "expired", "explicit") for j in removed)
    # 3. A pagination cursor is never stored as a synchronization cursor: the checkpoint holds the API's new
    #    synchronization token, and no value of the checkpoint is a pagination cursor.
    checkpoint = (await source_row(db, source["source_id"]))["previous_checkpoint"]
    assert checkpoint["incremental"]["sync_cursor"] == site.sync_token() != token
    assert "pc2" not in json.dumps(checkpoint) and "pc3" not in json.dumps(checkpoint)  # the cursors served
    assert checkpoint["reconciliation"]["run_id"] == initial["id"]  # unchanged by the incremental run
