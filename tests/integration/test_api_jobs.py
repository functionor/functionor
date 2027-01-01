"""Job endpoints over real scans and enrichment (Requirement 39.1): detail, history, versions, events and the lists
of new, modified, expired and reopened jobs, plus the task 20 demo query."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from tests.acceptance.scenarios import run_enrichment_until_idle
from tests.conftest import auth
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.scan_support import create_source, scalar, scan
from tests.search_support import SeedJob, day, seed_jobs

API = "/api/v1/jobs"


async def _get(client, path: str, **params):  # type: ignore[no-untyped-def]
    response = await client.get(f"{API}{path}", params=params, headers=auth("read_only"))
    assert response.status_code == 200, response.text
    return response.json()


async def test_detail_history_versions_and_events_of_a_job(db, scan_services, settings, synthetic_web,
                                                          api_client) -> None:
    jobs = make_jobs(5)
    for job in jobs:
        job.updated_at = job.posted_at
    site = Site(jobs, page_size=5)
    source = await create_source(db, synthetic_web, site)
    await scan(db, scan_services, source)
    await run_enrichment_until_idle(db, settings)
    jobs[1].modify("<p>Salary: INR 3,100,000 per year. 6+ years of experience with Python.</p>")
    await scan(db, scan_services, source, "complete_reconciliation")
    await run_enrichment_until_idle(db, settings)
    job_id = await scalar(db, "SELECT job_id::text FROM source_jobs WHERE external_job_id = :e", e=jobs[1].id)
    detail = (await _get(api_client, f"/{job_id}"))["data"]
    assert detail["job_id"] == job_id and detail["status"] == "active" and detail["version_number"] == 2
    assert Decimal(detail["salary_min"]) == 3_100_000 and detail["memberships"][0]["external_job_id"] == jobs[1].id
    versions = await _get(api_client, f"/{job_id}/versions", limit=1)
    assert [v["version_number"] for v in versions["data"]] == [2] and versions["meta"]["next_cursor"] == 2
    older = await _get(api_client, f"/{job_id}/versions", limit=1, cursor=versions["meta"]["next_cursor"])
    assert [v["version_number"] for v in older["data"]] == [1] and older["meta"]["next_cursor"] is None
    assert Decimal(older["data"][0]["salary_min"]) == 1_200_000  # versions keep their original content
    events = (await _get(api_client, f"/{job_id}/events"))["data"]
    assert [e["event_type"] for e in events] == ["modified", "new"]
    assert (events[0]["previous_version_number"], events[0]["new_version_number"]) == (1, 2)
    history = (await _get(api_client, f"/{job_id}/history"))["data"]
    assert [v["version_number"] for v in history["versions"]] == [1, 2]
    assert [e["event_type"] for e in history["events"]] == ["new", "modified"]
    assert history["memberships"][0]["status"] == "active"
    for path in (f"/{uuid.uuid4()}", f"/{uuid.uuid4()}/versions", f"/{uuid.uuid4()}/events", f"/{uuid.uuid4()}/history"):
        response = await api_client.get(f"{API}{path}", headers=auth("read_only"))
        assert response.status_code == 404 and response.json()["errors"][0]["code"] == "not_found"
    assert (await api_client.get(f"{API}/{job_id}")).status_code == 401


async def test_new_modified_expired_and_reopened_lists_with_since(db, scan_services, settings, synthetic_web,
                                                                  api_client) -> None:
    jobs = make_jobs(8)
    for job in jobs:
        job.updated_at = job.posted_at
    site = Site(jobs, page_size=5)
    source = await create_source(db, synthetic_web, site)
    start = datetime.now(UTC) - timedelta(seconds=1)
    await scan(db, scan_services, source)
    jobs[2].modify("<p>Remote now.</p>")
    closed = site.jobs.pop(5)
    for _ in range(2):
        await scan(db, scan_services, source, "complete_reconciliation")
    site.jobs.append(closed)
    await scan(db, scan_services, source, "complete_reconciliation")
    external = {str(await scalar(db, "SELECT job_id FROM source_jobs WHERE external_job_id = :e", e=j.id)): j.id
                for j in jobs}

    async def listed(kind: str, **params) -> list[str]:  # type: ignore[no-untyped-def]
        body = await _get(api_client, f"/{kind}", since=start.isoformat(), **params)
        return [external[row["job_id"]] for row in body["data"]]

    assert sorted(await listed("new")) == sorted(j.id for j in jobs)
    assert await listed("modified") == [jobs[2].id]
    assert await listed("expired") == [closed.id]
    assert await listed("reopened") == [closed.id]
    later = datetime.now(UTC) + timedelta(minutes=1)
    assert (await _get(api_client, "/new", since=later.isoformat()))["data"] == []
    first = await _get(api_client, "/new", since=start.isoformat(), limit=3)
    second = await _get(api_client, "/new", since=start.isoformat(), limit=3, cursor=first["meta"]["next_cursor"])
    assert len(first["data"]) == 3 and not {r["event_id"] for r in first["data"]} & {r["event_id"] for r in second["data"]}


async def test_demo_active_jobs_in_one_country_with_a_skill_a_graduation_year_and_a_salary_range(db,
                                                                                               api_client) -> None:
    """Task 20 demo: active jobs in IN with Python for the 2026 graduates, paying in 1.0M to 2.0M INR, newest
    postings first."""

    def version(country: str, skill: str, year: int, low: int, high: int, posted: int) -> dict[str, object]:
        return {"countries": [country], "cities": ["Pune"], "required_skills": [skill], "eligible_graduation_years": [year],
                "salary_min": Decimal(low), "salary_max": Decimal(high), "salary_currency": "INR",
                "posted_at": day(posted), "job_title": f"{skill} role"}

    seeded = [SeedJob(uuid.uuid4(), 0, "active", day(1), version=version("IN", "Python", 2026, 900_000, 1_400_000, 3)),
              SeedJob(uuid.uuid4(), 0, "active", day(1), version=version("IN", "Python", 2026, 1_500_000, 2_500_000, 5)),
              SeedJob(uuid.uuid4(), 0, "expired", day(1), version=version("IN", "Python", 2026, 1_200_000, 1_300_000, 6)),
              SeedJob(uuid.uuid4(), 0, "active", day(1), version=version("US", "Python", 2026, 1_200_000, 1_300_000, 4)),
              SeedJob(uuid.uuid4(), 0, "active", day(1), version=version("IN", "Go", 2026, 1_200_000, 1_300_000, 4)),
              SeedJob(uuid.uuid4(), 0, "active", day(1), version=version("IN", "Python", 2027, 1_200_000, 1_300_000, 4)),
              SeedJob(uuid.uuid4(), 0, "active", day(1), version=version("IN", "Python", 2026, 2_100_000, 2_900_000, 4))]
    await seed_jobs(db, seeded, companies=1)
    body = await _get(api_client, "", country="IN", skills="Python", graduation_year=2026, salary_min=1_000_000,
                      salary_max=2_000_000, salary_currency="INR", sort="posted_at", order="desc")
    assert [row["job_id"] for row in body["data"]] == [str(seeded[1].id), str(seeded[0].id)]
    bad = await api_client.get(API, params={"graduation_year": "soon"}, headers=auth("read_only"))
    assert bad.status_code == 422 and bad.json()["errors"][0]["code"] == "validation_error"
    wrong = await api_client.get(API, params={"cursor": "not-a-cursor"}, headers=auth("read_only"))
    assert wrong.status_code == 400 and wrong.json()["errors"][0]["code"] == "bad_request"
