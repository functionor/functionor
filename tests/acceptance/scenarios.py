"""Shared setup for the scan acceptance scenarios: Sources registered through the API and scanned by a real
Worker_Runtime (claim, lease, heartbeat and fenced commit) against the synthetic career site."""

from __future__ import annotations

import asyncio
import random
from typing import Any

from sqlalchemy import text

from app.agents.handlers import build_services, handlers_for
from app.agents.runtime import WorkerRuntime
from tests.conftest import auth
from tests.fixtures.synthetic_site import Site, SyntheticJob, make_jobs
from tests.scan_support import json_parameters

API = "/api/v1"
JOBS, PAGE_SIZE, PAGES = 1203, 10, 121


def unsorted_site(count: int = JOBS, seed: int = 1203) -> Site:
    """``count`` jobs in no particular order, each listed with a reliable modification time."""
    jobs = make_jobs(count)
    for job in jobs:
        job.updated_at = job.posted_at
    random.Random(seed).shuffle(jobs)
    return Site(jobs, page_size=PAGE_SIZE, max_page_size=PAGE_SIZE)


async def register_type3_source(client: Any, engine: Any, web: Any, site: Site, *, name: str) -> dict[str, Any]:
    """Company, Source and an active Type 3 configuration, created through the documented API."""
    response = await client.post(f"{API}/companies", headers=auth(),
                                 json={"company_name": f"{name} Inc", "company_website": f"https://{name}.example"})
    assert response.status_code == 201, response.text
    company_id = response.json()["data"]["id"]
    host = web.add(name, site)
    response = await client.post(f"{API}/sources", headers=auth(),
                                 json={"company_id": company_id, "career_url": web.base(host) + "/careers"})
    assert response.status_code == 201, response.text
    source_id = response.json()["data"]["id"]
    response = await client.put(f"{API}/sources/{source_id}/extraction", headers=auth(), json={
        "extraction_type": 3, "extraction_method": "http_json", "pagination_type": "page_number",
        "sorting_mode": "unsorted", "extraction_parameters": json_parameters(PAGE_SIZE)})
    assert response.status_code == 200, response.text
    async with engine.begin() as conn:  # the synthetic server needs no politeness delay
        await conn.execute(text("UPDATE host_limits SET max_parallel_requests = 8, minimum_request_interval_ms = 0, "
                                "requests_per_minute = 1000000 WHERE domain = :d"), {"d": host})
    return {"company_id": company_id, "source_id": source_id, "host": host}


async def register_source(client: Any, engine: Any, web: Any, site: Site, *, name: str,
                          extraction: dict[str, Any]) -> dict[str, Any]:
    """Company, Source and an active configuration of any type, created through the documented API."""
    response = await client.post(f"{API}/companies", headers=auth(),
                                 json={"company_name": f"{name} Inc", "company_website": f"https://{name}.example"})
    assert response.status_code == 201, response.text
    company_id = response.json()["data"]["id"]
    host = web.add(name, site)
    response = await client.post(f"{API}/sources", headers=auth(),
                                 json={"company_id": company_id, "career_url": web.base(host) + "/careers"})
    assert response.status_code == 201, response.text
    source_id = response.json()["data"]["id"]
    response = await client.put(f"{API}/sources/{source_id}/extraction", headers=auth(), json=extraction)
    assert response.status_code == 200, response.text
    async with engine.begin() as conn:  # the synthetic server needs no politeness delay
        await conn.execute(text("UPDATE host_limits SET max_parallel_requests = 8, minimum_request_interval_ms = 0, "
                                "requests_per_minute = 1000000 WHERE domain = :d"), {"d": host})
    return {"company_id": company_id, "source_id": source_id, "host": host}


async def request_discovery(client: Any, source_id: str) -> int:
    """An incremental discovery run, requested through the API."""
    response = await client.post(f"{API}/sources/{source_id}:extract", headers=auth(role="operator"),
                                 json={"complete": False})
    assert response.status_code == 202, response.text
    return int(response.json()["data"]["task_id"])


async def request_complete_scan(client: Any, source_id: str) -> int:
    response = await client.post(f"{API}/sources/{source_id}:extract", headers=auth(role="operator"),
                                 json={"complete": True})
    assert response.status_code == 202, response.text
    return int(response.json()["data"]["task_id"])


async def run_worker_until_idle(engine: Any, settings: Any, source_id: str, *, timeout_s: float = 300) -> dict[str, Any]:
    """Run a monitoring Worker_Runtime until the Source has no queued or running monitoring task.
    Returns the Source's latest run."""
    services = build_services(engine, settings)
    runtime = WorkerRuntime(engine, settings, handlers_for(["monitoring"]), services=services, poll_interval_s=0.2, sample_resources=False)
    stop = asyncio.Event()
    running = asyncio.create_task(runtime.run(stop, drain_timeout_s=30))
    try:
        async with asyncio.timeout(timeout_s):
            while True:
                await asyncio.sleep(0.2)
                async with engine.connect() as conn:
                    open_tasks = (await conn.execute(text(
                        "SELECT count(*) FROM agent_tasks WHERE source_id = :s AND task_type <> 'llm_enrichment' "
                        "AND task_type <> 'website_learning' AND task_status IN ('queued', 'running', "
                        "'retry_waiting')"), {"s": source_id})).scalar_one()
                if open_tasks == 0:
                    break
    finally:
        stop.set()
        await running
        await services["scan"].fetcher.aclose()
    async with engine.connect() as conn:
        return dict((await conn.execute(text("SELECT * FROM runs WHERE source_id = :s ORDER BY id DESC LIMIT 1"),
                                        {"s": source_id})).mappings().one())


def rescan_changes(site: Site, *, new: int = 15, modified: int = 8, removed: int = 15,
                   seed: int = 4) -> dict[str, list[SyntheticJob]]:
    """Insert new jobs at random positions, change some descriptions (with a newer modification time) and
    remove some jobs. Returns the affected jobs."""
    rng = random.Random(seed)
    gone = rng.sample(site.jobs, removed)
    for job in gone:
        site.jobs.remove(job)
    changed = rng.sample(site.jobs, modified)
    for job in changed:
        job.modify(f"<h2>{job.title}</h2><p>Salary: INR 2,400,000 per year.</p><ul><li>5+ years of Python</li></ul>")
    added = make_jobs(new, prefix="N")
    for job in added:
        site.jobs.insert(rng.randint(0, len(site.jobs)), job)
    return {"new": added, "modified": changed, "removed": gone}


async def run_enrichment_until_idle(engine: Any, settings: Any, *, timeout_s: float = 300) -> int:
    """Run an enrichment Worker_Runtime with the MockProvider until no enrichment task is open, then apply the
    manager's fully-processed rule. Returns the number of LLM calls made."""
    from app.enrichment.progress import mark_fully_processed

    services = build_services(engine, settings)
    runtime = WorkerRuntime(engine, settings, handlers_for(["enrichment"]), services=services, poll_interval_s=0.1, sample_resources=False)
    stop = asyncio.Event()
    running = asyncio.create_task(runtime.run(stop, drain_timeout_s=30))
    try:
        async with asyncio.timeout(timeout_s):
            while True:
                await asyncio.sleep(0.2)
                async with engine.connect() as conn:
                    open_tasks = (await conn.execute(text(
                        "SELECT count(*) FROM agent_tasks WHERE task_type = 'llm_enrichment' "
                        "AND task_status IN ('queued', 'running', 'retry_waiting')"))).scalar_one()
                if open_tasks == 0:
                    break
    finally:
        stop.set()
        await running
        await services["scan"].fetcher.aclose()
    async with engine.begin() as conn:
        await mark_fully_processed(conn)
        return int((await conn.execute(text("SELECT count(*) FROM llm_calls"))).scalar_one())
