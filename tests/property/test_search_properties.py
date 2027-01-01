"""Feature: job-monitoring-framework, Property 65: Search correctness.

Property 65 validates Requirements 39.2 and 39.3: for any combination of filters and sort order over seeded jobs,
``GET /jobs`` returns the same set as an in-memory filter of the same data, and concatenating all pages returns
every result exactly once in sort order. The last test checks that the main filters are served by indexes.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

from hypothesis import given, settings
from hypothesis import strategies as st
from sqlalchemy import text

from app.services.job_search import JobFilters, search_sql
from tests import factories
from tests.conftest import auth, reset_database
from tests.search_support import SeedJob, day, seed_jobs

SORTS = ("posted_at", "application_deadline", "salary_max", "last_seen_at")
_some = lambda pool: st.lists(st.sampled_from(pool), max_size=3, unique=True)  # noqa: E731


@st.composite
def _version(draw: Any) -> dict[str, Any]:
    experience_min = draw(st.one_of(st.none(), st.integers(0, 8)))
    experience_max = draw(st.one_of(st.none(), st.integers(experience_min or 0, 12)))
    salary_min = draw(st.one_of(st.none(), st.integers(1, 30).map(lambda n: n * 100_000)))
    salary_max = draw(st.one_of(st.none(), st.integers((salary_min or 100_000) // 100_000, 40)
                                .map(lambda n: n * 100_000)))
    return {
        "countries": draw(_some(["IN", "US", "DE"])), "states": draw(_some(["KA", "MH", "TX"])),
        "cities": draw(_some(["Pune", "Austin", "Berlin"])), "required_skills": draw(_some(["Python", "SQL", "Go"])),
        "preferred_skills": draw(_some(["SQL", "Java", "Go"])),
        "minimum_qualification": draw(st.sampled_from([None, "bachelor", "master"])),
        "eligible_degrees": draw(_some(["B.Tech", "MBA", "bachelor"])),
        "eligible_graduation_years": draw(_some([2025, 2026, 2027])),
        "experience_min_years": None if experience_min is None else Decimal(experience_min),
        "experience_max_years": None if experience_max is None else Decimal(experience_max),
        "salary_min": None if salary_min is None else Decimal(salary_min),
        "salary_max": None if salary_max is None else Decimal(salary_max),
        "salary_currency": draw(st.sampled_from([None, "INR", "USD"])),
        "employment_type": draw(st.sampled_from([None, "full_time", "internship"])),
        "work_mode": draw(st.sampled_from([None, "remote", "onsite", "hybrid"])),
        "fresher_eligible": draw(st.sampled_from([None, True, False])),
        "job_category": draw(st.sampled_from([None, "engineering", "sales"])),
        "posted_at": draw(st.one_of(st.none(), st.integers(0, 6).map(day))),
        "application_deadline": draw(st.one_of(st.none(), st.integers(7, 12).map(day))),
        "job_title": "Role",
    }


_jobs = st.lists(st.builds(lambda company, status, seen, merged, version: SeedJob(
    uuid.uuid4(), company, status, day(seen), merged, version),
    st.integers(0, 1), st.sampled_from(["active", "active", "missing", "expired", "review"]), st.integers(0, 5),
    st.sampled_from([False, False, False, False, True]),
    st.one_of(st.none(), _version())), max_size=18)

_filters = st.fixed_dictionaries({}, optional={
    "company": st.integers(0, 1), "country": _some(["IN", "US", "DE"]).filter(bool),
    "state": _some(["KA", "MH", "TX"]).filter(bool), "city": _some(["Pune", "Austin", "Berlin"]).filter(bool),
    "skills": _some(["Python", "SQL", "Go", "Java"]).filter(bool),
    "qualification": st.sampled_from(["bachelor", "master", "MBA"]), "graduation_year": st.sampled_from([2025, 2026, 2027]),
    "experience_min": st.integers(0, 10), "experience_max": st.integers(0, 10),
    "salary_min": st.integers(1, 40).map(lambda n: n * 100_000), "salary_max": st.integers(1, 40).map(lambda n: n * 100_000),
    "salary_currency": st.sampled_from(["INR", "USD"]), "employment_type": st.sampled_from(["full_time", "internship"]),
    "work_mode": st.sampled_from(["remote", "onsite", "hybrid"]), "fresher_eligible": st.booleans(),
    "job_category": st.sampled_from(["engineering", "sales"]),
    "posted_from": st.integers(0, 6), "posted_to": st.integers(0, 6),
    "deadline_from": st.integers(7, 12), "deadline_to": st.integers(7, 12),
    "status": st.sampled_from(["active", "missing", "expired", "review", "any"]),
})


def _matches(job: SeedJob, f: dict[str, Any], merged: set[uuid.UUID]) -> bool:
    if job.id in merged or (f.get("status", "active") != "any" and job.status != f.get("status", "active")):
        return False
    if "company" in f and job.company != f["company"]:
        return False
    v = job.version or {}

    def within(low: Any, high: Any) -> tuple[Any, Any]:
        return (high if high is not None else low), (low if low is not None else high)

    checks = [
        all(set(v.get(column) or []) & set(f[name]) for name, column in
            (("country", "countries"), ("state", "states"), ("city", "cities")) if name in f),
        all(s in (v.get("required_skills") or []) or s in (v.get("preferred_skills") or [])
            for s in f.get("skills", [])),
        "qualification" not in f or v.get("minimum_qualification") == f["qualification"]
        or f["qualification"] in (v.get("eligible_degrees") or []),
        "graduation_year" not in f or f["graduation_year"] in (v.get("eligible_graduation_years") or []),
    ]
    upper, lower = within(v.get("experience_min_years"), v.get("experience_max_years"))
    checks += ["experience_min" not in f or (upper is not None and upper >= f["experience_min"]),
               "experience_max" not in f or (lower is not None and lower <= f["experience_max"])]
    upper, lower = within(v.get("salary_min"), v.get("salary_max"))
    checks += ["salary_min" not in f or (upper is not None and upper >= f["salary_min"]),
               "salary_max" not in f or (lower is not None and lower <= f["salary_max"])]
    checks += [name not in f or v.get(name) == f[name]
               for name in ("salary_currency", "employment_type", "work_mode", "fresher_eligible", "job_category")]
    for name, column, sign in (("posted_from", "posted_at", 1), ("posted_to", "posted_at", -1),
                               ("deadline_from", "application_deadline", 1), ("deadline_to", "application_deadline", -1)):
        if name in f:
            value = v.get(column)
            checks.append(value is not None and (value >= day(f[name]) if sign > 0 else value <= day(f[name])))
    return all(checks)


def _params(f: dict[str, Any], companies: list[uuid.UUID]) -> list[tuple[str, Any]]:
    params: list[tuple[str, Any]] = []
    for name, value in f.items():
        if name == "company":
            params.append(("company_id", str(companies[value])))
        elif isinstance(value, list):
            params += [(name, item) for item in value]
        elif name in ("posted_from", "posted_to", "deadline_from", "deadline_to"):
            params.append((name, day(value).isoformat()))
        elif isinstance(value, bool):
            params.append((name, "true" if value else "false"))
        else:
            params.append((name, value))
    return params


@settings(deadline=None)
@given(jobs=_jobs, filters=_filters, sort=st.sampled_from(SORTS), order=st.sampled_from(["asc", "desc"]),
       limit=st.integers(1, 7))
async def test_search_equals_an_in_memory_filter_and_pages_return_each_result_once(db, api_client, jobs: list[SeedJob],
                                                                                   filters: dict[str, Any], sort: str,
                                                                                   order: str, limit: int) -> None:
    await reset_database(db)
    companies = await seed_jobs(db, jobs)
    async with db.connect() as conn:
        merged = {r[0] for r in await conn.execute(text("SELECT id FROM jobs WHERE merged_into_job_id IS NOT NULL"))}
    got: list[str] = []
    cursor = None
    for _ in range(len(jobs) + 2):
        params = [*_params(filters, companies), ("sort", sort), ("order", order), ("limit", limit)]
        if cursor:
            params.append(("cursor", cursor))
        response = await api_client.get("/api/v1/jobs", params=params, headers=auth("read_only"))
        assert response.status_code == 200, response.text
        body = response.json()
        assert len(body["data"]) <= limit
        got += [row["job_id"] for row in body["data"]]
        cursor = body["meta"]["next_cursor"]
        if cursor is None:
            break
    matched = [j for j in jobs if _matches(j, filters, merged)]

    def value(job: SeedJob) -> Any:
        return job.last_seen_at if sort == "last_seen_at" else (job.version or {}).get(sort)

    present = sorted((j for j in matched if value(j) is not None), key=lambda j: (value(j), j.id),
                     reverse=order == "desc")
    absent = sorted((j for j in matched if value(j) is None), key=lambda j: j.id, reverse=order == "desc")
    expected = [str(j.id) for j in present + absent]  # NULL values last, the job ID breaks ties
    assert got == expected
    assert len(got) == len(set(got))


async def test_the_main_filters_are_served_by_indexes(db) -> None:
    """20,000 jobs with versions; each selective filter's plan reads the index made for it."""
    async with db.begin() as conn:
        company = await factories.company(conn)
        source = await factories.source(conn, company)
        await conn.execute(text("""
            INSERT INTO jobs (id, company_id, status, first_seen_at, last_seen_at)
            SELECT gen_random_uuid(), :c, CASE WHEN g % 10 = 0 THEN 'expired' ELSE 'active' END, now(),
                   now() - g * interval '1 minute' FROM generate_series(1, 20000) g"""), {"c": company})
        await conn.execute(text("""
            INSERT INTO source_jobs (source_id, company_id, job_id, matching_method, first_seen_at, last_seen_at)
            SELECT :s, :c, id, 'fingerprint', now(), now() FROM jobs"""), {"s": source, "c": company})
        await conn.execute(text("""
            INSERT INTO raw_jobs (company_id, source_id, source_job_id, job_id, content_hash, captured_at)
            SELECT company_id, source_id, id, job_id, md5(job_id::text), now() FROM source_jobs"""))
        await conn.execute(text("""
            WITH v AS (
                INSERT INTO job_versions (job_id, raw_job_id, version_number, schema_version, model_name,
                                          processing_pipeline_version, generated_at, countries, required_skills,
                                          eligible_graduation_years, salary_min, salary_max, employment_type, posted_at)
                SELECT r.job_id, r.id, 1, '1.0.0', 'seed', 'seed', now(),
                       CASE WHEN r.id % 200 = 0 THEN ARRAY['NZ'] ELSE ARRAY['IN', 'US'] END,
                       CASE WHEN r.id % 250 = 0 THEN ARRAY['Rust'] ELSE ARRAY['Python'] END,
                       CASE WHEN r.id % 300 = 0 THEN ARRAY[2031] ELSE ARRAY[2025] END,
                       (r.id % 50) * 100000, (r.id % 50) * 100000 + CASE WHEN r.id % 400 = 0 THEN 90000000 ELSE 50000 END,
                       CASE WHEN r.id % 350 = 0 THEN 'apprenticeship' ELSE 'full_time' END,
                       now() - (r.id % 5000) * interval '1 hour'
                  FROM raw_jobs r
             RETURNING id, job_id)
            UPDATE jobs SET current_version_id = v.id FROM v WHERE jobs.id = v.job_id"""))
    async with db.begin() as conn:
        await conn.execute(text("ANALYZE jobs, job_versions"))
    async with db.connect() as conn:
        cases = {
            "ix_job_versions_countries": JobFilters(country=["NZ"]),
            "ix_job_versions_required_skills": JobFilters(skills=["Rust"]),
            "ix_job_versions_eligible_graduation_years": JobFilters(graduation_year=2031),
            "ix_job_versions_salary_upper": JobFilters(salary_min=Decimal(80_000_000)),
            "ix_job_versions_posted_at": JobFilters(posted_from=datetime.now(UTC) - timedelta(hours=3)),
            "ix_job_versions_employment_type": JobFilters(employment_type="apprenticeship"),
        }
        for index, filters in cases.items():
            sql, params = search_sql(filters, sort="posted_at", limit=50)
            plan = (await conn.execute(text(f"EXPLAIN (FORMAT JSON) {sql}"), params)).scalar_one()
            assert index in _indexes(plan[0]["Plan"]), (index, plan)


def _indexes(node: dict[str, Any]) -> set[str]:
    found = {node["Index Name"]} if "Index Name" in node else set()
    for child in node.get("Plans", []):
        found |= _indexes(child)
    return found
