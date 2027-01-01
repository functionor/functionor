"""Feature: job-monitoring-framework, Properties 28, 42 and 48.
Property 28 (Type 3 set comparison and minimal description fetches) validates Requirements 14.1 to 14.3.
Property 42 (no unchanged events) validates Requirement 23.5.
Property 48 (enrichment coverage) validates Requirements 30.1 to 30.3.
"""

from __future__ import annotations

import math
import random
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

from hypothesis import given
from hypothesis import strategies as st

from tests.conftest import reset_database
from tests.fixtures.synthetic_site import Site, SyntheticJob, make_jobs
from tests.scan_support import ScanSource, create_source, json_parameters, rows, run_next, scalar, scan


@dataclass
class Scenario:
    count: int
    page_size: int
    pagination: str
    with_ids: bool
    removed: set[int]
    described: set[int]  # the description changes and the listing shows a newer modification time
    relisted: set[int]  # a listing field changes (location) and the description does not
    touched: set[int]  # only the modification time moves
    added: int
    seed: int

    @property
    def modified(self) -> set[int]:
        return self.described | self.relisted


@st.composite
def scenarios(draw: Any) -> Scenario:
    count = draw(st.integers(0, 24))
    ids = set(range(count))

    def subset(pool: set[int]) -> set[int]:
        return draw(st.sets(st.sampled_from(sorted(pool)), max_size=len(pool))) if pool else set()

    removed = subset(ids)
    described = subset(ids - removed)
    relisted = subset(ids - removed - described)
    touched = subset(ids - removed - described - relisted)
    return Scenario(count, draw(st.sampled_from([4, 5, 10])),
                    draw(st.sampled_from(["page_number", "offset_limit", "cursor", "next_link"])),
                    draw(st.booleans()), removed, described, relisted, touched, draw(st.integers(0, 8)),
                    draw(st.integers(0, 2**32 - 1)))


@dataclass
class Outcome:
    source: ScanSource
    first: dict[str, Any]
    second: dict[str, Any]
    original: list[SyntheticJob]
    new_jobs: list[SyntheticJob]
    paths: list[str] = field(default_factory=list)


async def run_scenario(db: Any, services: dict[str, Any], web: Any, sc: Scenario) -> Outcome:
    await reset_database(db)
    jobs = make_jobs(sc.count)
    for job in jobs:
        job.updated_at = job.posted_at
    for index in sc.relisted:  # a description that does not repeat the listing fields
        jobs[index].description = f"<p>Fixed description {index}.</p>"
    site = Site(list(jobs), pagination=sc.pagination, page_size=sc.page_size, include_ids=sc.with_ids)
    source = await create_source(db, web, site, parameters=json_parameters(sc.page_size, pagination=sc.pagination))
    first = await scan(db, services, source)
    for index in sc.described:
        jobs[index].modify(f"<p>New salary for {index}: INR 3,000,000 per year.</p>")
    for index in sc.relisted:
        jobs[index].location = "Kochi, Kerala, IN"
    for index in sc.touched:
        jobs[index].updated_at = jobs[index].updated_at + timedelta(days=1)  # type: ignore[operator]
    new_jobs = make_jobs(sc.added, prefix="N")
    listed = [job for index, job in enumerate(jobs) if index not in sc.removed] + new_jobs
    random.Random(sc.seed).shuffle(listed)  # unsorted: new jobs appear anywhere
    site.jobs[:] = listed
    web.reset_counters(source.host)
    second = await scan(db, services, source, "complete_reconciliation")
    return Outcome(source, first, second, jobs, new_jobs, list(web.paths[source.host]))


def _suspect(sc: Scenario) -> bool:
    """The second scan observes fewer than 70 percent of the first scan's jobs: a suspect mass drop, which the
    Reconciler does not apply (Requirement 25.6)."""
    after = sc.count - len(sc.removed) + sc.added
    return sc.count > 0 and after < sc.count * 0.7


def _ids(jobs: list[SyntheticJob], indexes: set[int] | None = None) -> set[str]:
    return {job.id for n, job in enumerate(jobs) if indexes is None or n in indexes}


def _job_id(url: str) -> str:
    return url.rsplit("/jobs/", 1)[1]


@given(sc=scenarios())
async def test_type3_classification_equals_set_differences_with_minimal_fetches(db, scan_services, synthetic_web,
                                                                                sc: Scenario) -> None:
    out = await run_scenario(db, scan_services, synthetic_web, sc)
    assert out.first["validated_complete"], out.first["error_details"]
    assert out.second["scan_coverage"] == "complete", out.second["error_details"]
    assert out.second["validated_complete"] is (not _suspect(sc))
    assert out.second["validation_status"] == ("suspect" if _suspect(sc) else "valid")
    stored = _ids(out.original)
    observed = (stored - _ids(out.original, sc.removed)) | _ids(out.new_jobs)
    items = await rows(db, "SELECT listing_metadata ->> 'url', matching_status FROM scan_items WHERE run_id = :r",
                       r=out.second["id"])
    by_status: dict[str, set[str]] = {}
    for url, status in items:
        by_status.setdefault(status, set()).add(_job_id(url))
    assert by_status.get("new", set()) == observed - stored
    assert by_status.get("matched", set()) == observed & stored
    members = {_job_id(url) for (url,) in await rows(db, "SELECT canonical_job_url FROM source_jobs "
                                                         "WHERE source_id = :s", s=out.source.source_id)}
    assert members - observed == stored - observed  # absent memberships
    # every listing page exactly once
    listing = [p for p in out.paths if p.startswith("/api/jobs")]
    assert len(listing) == len(set(listing)) == max(1, math.ceil(len(observed) / sc.page_size))
    # descriptions only for new jobs and jobs with a modification signal, each once
    details = [_job_id(p) for p in out.paths if p.startswith("/jobs/")]
    signalled = _ids(out.original, sc.modified | sc.touched)
    assert sorted(details) == sorted((observed - stored) | signalled)
    assert out.second["new_jobs_count"] == sc.added
    assert out.second["modified_jobs_count"] == len(sc.modified)


@given(sc=scenarios(), shared=st.integers(0, 6), extra=st.integers(0, 4))
async def test_events_equal_non_unchanged_classifications(db, scan_services, synthetic_web, sc: Scenario,
                                                          shared: int, extra: int) -> None:
    out = await run_scenario(db, scan_services, synthetic_web, sc)

    async def events(run: dict[str, Any]) -> list[str]:
        return sorted(t for (t,) in await rows(db, "SELECT event_type FROM job_events WHERE run_id = :r", r=run["id"]))

    assert await events(out.first) == ["new"] * sc.count and out.first["unchanged_jobs_count"] == 0
    unchanged = sc.count - len(sc.removed) - len(sc.modified)
    absent = [] if _suspect(sc) else ["missing"] * len(sc.removed)  # the first validated absence of each
    assert await events(out.second) == sorted(["new"] * sc.added + ["modified"] * len(sc.modified) + absent)
    assert out.second["unchanged_jobs_count"] == unchanged
    if _suspect(sc):  # the queued expiration verification scans again and finds the removed jobs' pages gone (404)
        verification = await run_next(db, scan_services)
        assert verification["source_id"] == out.source.source_id
        assert verification["performance_metrics"]["expiration_verification"]["confirmed"]
        assert verification["validated_complete"] and verification["validation_status"] == "valid"
        assert await events(verification) == ["missing"] * len(sc.removed)
    # A second Source of the same company lists some of the same jobs: reliable keys link them.
    current = [job for job in out.source.site.jobs if not job.id.startswith("N")]
    copies = [SyntheticJob(id=job.id, title=job.title, location=job.location, department=job.department,
                           posted_at=job.posted_at, description=job.description) for job in current[:shared]]
    extras = make_jobs(extra, prefix="B")
    for n, job in enumerate(extras):  # titles unlike any missing job, so similarity review stays out of this test
        job.title = f"Warehouse Associate {n}"
    other = Site(copies + extras, page_size=5, include_ids=sc.with_ids)
    second_source = await create_source(db, synthetic_web, other, parameters=json_parameters(5),
                                        company_id=out.source.company_id)
    linked_run = await scan(db, scan_services, second_source)
    linked = len(copies) if sc.with_ids else 0  # URLs differ between hosts, so URL-only jobs cannot be linked
    assert await events(linked_run) == sorted(["linked"] * linked + ["new"] * (len(other.jobs) - linked))
    assert linked_run["unchanged_jobs_count"] == 0
    again = await scan(db, scan_services, second_source, "complete_reconciliation")
    assert await events(again) == [] and again["unchanged_jobs_count"] == len(other.jobs)


@given(sc=scenarios())
async def test_enrichment_tasks_cover_exactly_new_and_modified_descriptions(db, scan_services, synthetic_web,
                                                                            sc: Scenario) -> None:
    out = await run_scenario(db, scan_services, synthetic_web, sc)

    async def created(run: dict[str, Any]) -> set[str]:
        found = await rows(db, "SELECT r.source_metadata -> 'listing' ->> 'url' FROM agent_tasks t "
                               "JOIN raw_jobs r ON r.id = t.raw_job_id WHERE t.task_type = 'llm_enrichment' "
                               "AND t.execution_payload ->> 'origin_run_id' = :r", r=str(run["id"]))
        assert len(found) == len({u for (u,) in found})
        return {_job_id(u) for (u,) in found}

    assert await created(out.first) == _ids(out.original)
    assert await created(out.second) == _ids(out.new_jobs) | _ids(out.original, sc.modified)
    assert out.second["performance_metrics"]["enrichment_tasks_created"] == sc.added + len(sc.modified)
    third = await scan(db, scan_services, out.source, "complete_reconciliation")
    assert await created(third) == set() and third["execution_status"] == "fully_processed"
    assert await scalar(db, "SELECT count(*) FROM job_versions") == 0  # no version without an LLM call item
    assert await scalar(db, "SELECT count(*) FROM llm_call_items") == 0
