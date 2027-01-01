"""Seeded jobs with structured versions for the search tests, written with a few bulk statements."""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

from sqlalchemy import text

from tests import factories

T0 = datetime(2026, 6, 1, tzinfo=UTC)
SEARCH_FIELDS = {"countries": "text[]", "states": "text[]", "cities": "text[]", "required_skills": "text[]",
                 "preferred_skills": "text[]", "minimum_qualification": "text", "eligible_degrees": "text[]",
                 "eligible_graduation_years": "int[]", "experience_min_years": "numeric",
                 "experience_max_years": "numeric", "salary_min": "numeric", "salary_max": "numeric",
                 "salary_currency": "text", "employment_type": "text", "work_mode": "text", "fresher_eligible": "boolean",
                 "job_category": "text", "posted_at": "timestamptz", "application_deadline": "timestamptz",
                 "job_title": "text"}


@dataclass
class SeedJob:
    id: uuid.UUID
    company: int  # index of the seeded company
    status: str
    last_seen_at: datetime
    merged: bool = False
    version: dict[str, Any] | None = None  # catalogue field -> value; None: no version yet
    extra: dict[str, Any] = field(default_factory=dict)


def _json(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    return value


async def seed_jobs(engine: Any, jobs: list[SeedJob], companies: int = 2) -> list[uuid.UUID]:
    """Companies, one Source each, and the jobs with their memberships, snapshots and current versions. A merged
    job points to the first unmerged job of its company. Returns the company ids."""
    async with engine.begin() as conn:
        company_ids = [await factories.company(conn) for _ in range(companies)]
        source_ids = [await factories.source(conn, c) for c in company_ids]
        await conn.execute(text("""
            INSERT INTO jobs (id, company_id, status, first_seen_at, last_seen_at)
            SELECT x.id, x.company_id, x.status, x.seen, x.seen
              FROM jsonb_to_recordset(CAST(:rows AS jsonb)) AS x(id uuid, company_id uuid, status text, seen timestamptz)"""),
                           {"rows": json.dumps([{"id": str(j.id), "company_id": str(company_ids[j.company]),
                                                 "status": j.status, "seen": j.last_seen_at.isoformat()} for j in jobs])})
        targets: dict[int, uuid.UUID] = {}
        for job in jobs:
            if not job.merged:
                targets.setdefault(job.company, job.id)
        merged = [{"id": str(j.id), "t": str(targets[j.company])} for j in jobs
                  if j.merged and targets.get(j.company) not in (None, j.id)]
        if merged:
            await conn.execute(text("UPDATE jobs SET merged_into_job_id = x.t FROM jsonb_to_recordset(CAST(:rows AS jsonb)) "
                                    "AS x(id uuid, t uuid) WHERE jobs.id = x.id"), {"rows": json.dumps(merged)})
        versioned = [j for j in jobs if j.version is not None]
        if versioned:
            rows = [{"job": str(j.id), "company": str(company_ids[j.company]), "source": str(source_ids[j.company]),
                     **{name: _json(j.version.get(name)) for name in SEARCH_FIELDS}} for j in versioned]
            await conn.execute(text("""
                WITH m AS (
                    INSERT INTO source_jobs (source_id, company_id, job_id, matching_method, first_seen_at, last_seen_at)
                    SELECT x.source, x.company, x.job, 'fingerprint', :t0, :t0
                      FROM jsonb_to_recordset(CAST(:rows AS jsonb)) AS x(job uuid, company uuid, source uuid)
                 RETURNING id, job_id, source_id, company_id)
                INSERT INTO raw_jobs (company_id, source_id, source_job_id, job_id, raw_title, raw_description,
                                      content_hash, processing_status, captured_at)
                SELECT m.company_id, m.source_id, m.id, m.job_id, 'seeded', 'seeded', md5(m.job_id::text),
                       'processed', :t0 FROM m"""), {"rows": json.dumps(rows), "t0": T0})
            typed = ", ".join(f"{name} {kind}" for name, kind in SEARCH_FIELDS.items())
            names = ", ".join(SEARCH_FIELDS)
            await conn.execute(text(f"""
                WITH v AS (
                    INSERT INTO job_versions (job_id, raw_job_id, version_number, schema_version, model_name,
                                              processing_pipeline_version, generated_at, {names})
                    SELECT x.job, r.id, 1, '1.0.0', 'seed', 'seed', :t0, {", ".join(f"x.{n}" for n in SEARCH_FIELDS)}
                      FROM jsonb_to_recordset(CAST(:rows AS jsonb)) AS x(job uuid, {typed})
                      JOIN raw_jobs r ON r.job_id = x.job
                 RETURNING id, job_id)
                UPDATE jobs SET current_version_id = v.id FROM v WHERE jobs.id = v.job_id"""),
                               {"rows": json.dumps(rows), "t0": T0})
    return company_ids


def day(n: int) -> datetime:
    return T0 + timedelta(days=n)
