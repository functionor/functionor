"""AC-45: Broken extraction cannot expire jobs (Requirements 25.5, 18.4, 18.5 and 18.7).

1. Broken selectors, empty responses, truncated pagination and listings duplicated across pages during a
   reconciliation run leave every job's state unchanged.
2. The run is recorded as not validated.
"""

from __future__ import annotations

from typing import Any

import pytest

from tests.fixtures.synthetic_site import Site, make_jobs
from tests.scan_support import create_source, html_parameters, json_parameters, rows, scan


async def _states(db: Any, source_id: Any) -> list[tuple[Any, ...]]:
    return await rows(db, "SELECT m.external_job_id, m.status, m.consecutive_missing_count, m.last_absence_run_id, "
                          "j.status, j.closed_at FROM source_jobs m JOIN jobs j ON j.id = m.job_id "
                          "WHERE m.source_id = :s ORDER BY 1", s=source_id)


def _break(site: Site, case: str) -> None:
    if case == "broken_selectors":
        site.rename = {"job": "opening"}  # the listing markup changed: li.job matches nothing
    elif case == "empty_response":
        site.jobs.clear()  # a 200 response with no jobs at all
    elif case == "truncated_pagination":
        site.stop_cursor_after = 1  # the cursor ends after the first page while the total says 14
    elif case == "duplicated_listings":
        site.shift_after_page = 1  # a new job pushes a listing from page 1 onto page 2 during the scan


CASES = {"broken_selectors": dict(format="html", pagination="page_number"),
         "empty_response": dict(pagination="page_number"),
         "truncated_pagination": dict(pagination="cursor"),
         "duplicated_listings": dict(pagination="page_number")}


@pytest.mark.parametrize("case", sorted(CASES))
async def test_ac_45_broken_extraction_leaves_every_job_unchanged(db, scan_services, synthetic_web, case: str) -> None:
    site = Site(make_jobs(15), page_size=5, **CASES[case])
    parameters = html_parameters() if site.format == "html" else json_parameters(5, pagination=site.pagination)
    source = await create_source(db, synthetic_web, site, parameters=parameters)
    await scan(db, scan_services, source)
    site.jobs.pop(0)  # one job is missing after a first validated absence, so both states are present
    await scan(db, scan_services, source, "complete_reconciliation")
    before = await _states(db, source.source_id)
    assert {s[1] for s in before} == {"active", "missing"}
    _break(site, case)
    run = await scan(db, scan_services, source, "complete_reconciliation")
    # 2. not validated: partial or invalid, or suspect for an unexpected empty result
    assert not run["validated_complete"], run["error_details"]
    assert run["validation_status"] in ("invalid", "suspect"), run["validation_status"]
    # 1. every job's state is unchanged, and no lifecycle event was written
    assert await _states(db, source.source_id) == before
    lifecycle = await rows(db, "SELECT count(*) FROM job_events WHERE run_id = :r AND event_type IN "
                               "('missing', 'expired', 'restored', 'reopened')", r=run["id"])
    assert lifecycle == [(0,)]
