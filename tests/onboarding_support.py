"""Register fixture Sources through the API and let a Worker_Runtime run their website-learning tasks."""

from __future__ import annotations

import asyncio
from typing import Any

from sqlalchemy import text

from app.agents.handlers import build_services, close_services, handlers_for
from app.agents.runtime import WorkerRuntime
from tests.conftest import auth
from tests.fixtures.synthetic_site import Site

API = "/api/v1"


async def register(client: Any, engine: Any, web: Any, site: Site, *, name: str, path: str = "/careers",
                   undocumented: list[str] | None = None) -> dict[str, Any]:
    response = await client.post(f"{API}/companies", headers=auth(),
                                 json={"company_name": f"{name} Inc", "company_website": f"https://{name}.example"})
    assert response.status_code == 201, response.text
    host = web.add(name, site)
    response = await client.post(f"{API}/sources", headers=auth(),
                                 json={"company_id": response.json()["data"]["id"], "career_url": web.base(host) + path})
    assert response.status_code == 201, response.text
    source = response.json()["data"]
    if undocumented:
        response = await client.put(f"{API}/sources/{source['id']}/access-authorization", headers=auth(),
                                    json={"scope": "fixture", "robots_reviewed": True, "terms_reviewed": True,
                                          "undocumented_adapters": undocumented})
        assert response.status_code == 200, response.text
    async with engine.begin() as conn:
        await conn.execute(text("UPDATE host_limits SET max_parallel_requests = 8, minimum_request_interval_ms = 0, "
                                "requests_per_minute = 1000000 WHERE domain = :d"), {"d": host})
    return {"source_id": source["id"], "host": host}


async def learn_until_done(engine: Any, settings: Any, source_ids: list[str], *, timeout_s: float = 240,
                           services: dict[str, Any] | None = None) -> dict[str, dict[str, Any]]:
    """Run a monitoring Worker_Runtime until no learning task of these Sources is open; the initial full
    extractions that activation queues stay queued. Returns each Source row."""
    own = services is None
    services = services or build_services(engine, settings)
    handlers = {"website_learning": handlers_for(["monitoring"])["website_learning"]}
    runtime = WorkerRuntime(engine, settings, handlers, services=services, poll_interval_s=0.05,
                            sample_resources=False, browser_slots=services["browser_slots"])
    stop = asyncio.Event()
    running = asyncio.create_task(runtime.run(stop, drain_timeout_s=60))
    try:
        async with asyncio.timeout(timeout_s):
            while True:
                async with engine.connect() as conn:
                    open_tasks = (await conn.execute(text(
                        "SELECT count(*) FROM agent_tasks WHERE source_id = ANY(CAST(:s AS uuid[])) "
                        "AND task_type = 'website_learning' AND task_status IN ('queued', 'running', 'retry_waiting')"),
                        {"s": source_ids})).scalar_one()
                if not open_tasks:
                    break
                await asyncio.sleep(0.1)
    finally:
        stop.set()
        await running
        if own:
            await close_services(services)
    async with engine.connect() as conn:
        rows = (await conn.execute(text("SELECT * FROM career_sources WHERE id = ANY(CAST(:s AS uuid[]))"),
                                   {"s": source_ids})).mappings().all()
    return {str(r["id"]): dict(r) for r in rows}
