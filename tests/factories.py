"""Small helpers that insert valid rows for tests. All SQL is parameterized."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

NOW = datetime(2026, 1, 5, 12, 0, tzinfo=UTC)


async def company(conn: AsyncConnection, name: str | None = None) -> uuid.UUID:
    return (await conn.execute(
        text("INSERT INTO companies (company_name, company_website) VALUES (:n, :w) RETURNING id"),
        {"n": name or f"Company {uuid.uuid4().hex[:8]}", "w": f"https://{uuid.uuid4().hex[:8]}.example"},
    )).scalar_one()


async def source(conn: AsyncConnection, company_id: uuid.UUID, url: str | None = None, **fields: Any) -> uuid.UUID:
    url = url or f"http://{uuid.uuid4().hex[:8]}.synthetic.test/careers"
    domain = url.split("//", 1)[1].split("/", 1)[0].split(":", 1)[0]
    params = {"c": company_id, "u": url, "d": domain, "t": fields.pop("extraction_type", 3),
              "m": fields.pop("extraction_method", "http_json"),
              "p": json.dumps(fields.pop("extraction_parameters", {})),
              "s": fields.pop("configuration_status", "active"), "v": fields.pop("configuration_version", 1)}
    return (await conn.execute(
        text("INSERT INTO career_sources (company_id, career_url, normalized_url, domain, extraction_type, "
             "extraction_method, extraction_parameters, configuration_status, configuration_version) "
             "VALUES (:c, :u, :u, :d, :t, :m, CAST(:p AS jsonb), :s, :v) RETURNING id"),
        params,
    )).scalar_one()


async def job(conn: AsyncConnection, company_id: uuid.UUID, status: str = "active") -> uuid.UUID:
    return (await conn.execute(
        text("INSERT INTO jobs (company_id, status, first_seen_at, last_seen_at) VALUES (:c, :s, :t, :t) "
             "RETURNING id"),
        {"c": company_id, "s": status, "t": NOW},
    )).scalar_one()


async def membership(conn: AsyncConnection, source_id: uuid.UUID, company_id: uuid.UUID, job_id: uuid.UUID,
                     external_job_id: str | None = None) -> uuid.UUID:
    return (await conn.execute(
        text("INSERT INTO source_jobs (source_id, company_id, job_id, external_job_id, matching_method, "
             "first_seen_at, last_seen_at) VALUES (:s, :c, :j, :e, 'req_id', :t, :t) RETURNING id"),
        {"s": source_id, "c": company_id, "j": job_id, "e": external_job_id, "t": NOW},
    )).scalar_one()


async def raw_job(conn: AsyncConnection, company_id: uuid.UUID, source_id: uuid.UUID, source_job_id: uuid.UUID,
                  job_id: uuid.UUID, content_hash: str | None = None, description: str = "Build things.") -> int:
    return (await conn.execute(
        text("INSERT INTO raw_jobs (company_id, source_id, source_job_id, job_id, raw_title, raw_description, "
             "content_hash, captured_at) VALUES (:c, :s, :sj, :j, 'Engineer', :d, :h, :t) RETURNING id"),
        {"c": company_id, "s": source_id, "sj": source_job_id, "j": job_id, "d": description,
         "h": content_hash or uuid.uuid4().hex, "t": NOW},
    )).scalar_one()


async def queued_task(conn: AsyncConnection, source_id: uuid.UUID, task_type: str = "incremental_discovery",
                      occurrences: list[dict[str, Any]] | None = None, priority: int = 100) -> int:
    operation = {"incremental_discovery": "discover", "complete_reconciliation": "reconcile",
                 "initial_full_extraction": "initial_full"}[task_type]
    payload = {"operations": [operation], "occurrences": occurrences or [], "origin": "test"}
    return (await conn.execute(
        text("INSERT INTO agent_tasks (source_id, task_type, task_priority, execution_payload, pipeline_version) "
             "VALUES (:s, :t, :p, CAST(:pl AS jsonb), 'pipeline-1') RETURNING id"),
        {"s": source_id, "t": task_type, "p": priority, "pl": json.dumps(payload)})).scalar_one()


async def sources_with_tasks(conn: AsyncConnection, count: int, **fields: Any) -> list[tuple[uuid.UUID, int]]:
    company_id = await company(conn)
    result = []
    for _ in range(count):
        s = await source(conn, company_id, **fields)
        result.append((s, await queued_task(conn, s)))
    return result


async def job_graph(conn: AsyncConnection) -> dict[str, Any]:
    """Company, Source, job, membership and one raw snapshot."""
    c = await company(conn)
    s = await source(conn, c)
    j = await job(conn, c)
    m = await membership(conn, s, c, j, external_job_id=f"R-{uuid.uuid4().hex[:6]}")
    r = await raw_job(conn, c, s, m, j)
    return {"company_id": c, "source_id": s, "job_id": j, "source_job_id": m, "raw_job_id": r}


async def bulk_sources_with_tasks(conn: AsyncConnection, count: int, *, prefix: str = "bulk",
                                  task_type: str = "incremental_discovery") -> uuid.UUID:
    """``count`` active Sources of one company, each with one queued task, in two statements."""
    company_id = await company(conn)
    operation = {"incremental_discovery": "discover", "complete_reconciliation": "reconcile",
                 "initial_full_extraction": "initial_full"}[task_type]
    await conn.execute(text("""
        INSERT INTO career_sources (company_id, career_url, normalized_url, domain, extraction_type, extraction_method,
                                    configuration_status, configuration_version)
        SELECT :c, u, u, d, 3, 'http_json', 'active', 1
          FROM (SELECT 'http://' || :p || g || '.synthetic.test/careers' AS u, :p || g || '.synthetic.test' AS d
                  FROM generate_series(1, :n) AS g) AS x"""), {"c": company_id, "p": prefix, "n": count})
    await conn.execute(text("""
        INSERT INTO agent_tasks (source_id, task_type, task_priority, execution_payload, pipeline_version)
        SELECT id, :t, 100, CAST(:pl AS jsonb), 'pipeline-1' FROM career_sources WHERE company_id = :c"""),
        {"c": company_id, "t": task_type,
         "pl": json.dumps({"operations": [operation], "occurrences": [], "origin": "test"})})
    return company_id
