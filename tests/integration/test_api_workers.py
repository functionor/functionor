"""Worker management API (tasks.md, task 13.4; Requirements 38.2, 38.3, 38.4, 5.6 and 6.3)."""

from __future__ import annotations

import json
from typing import Any

from sqlalchemy import text

from app.queue.claim import claim_monitoring_tasks
from app.queue.lease import Lease, fail_task
from tests import factories as f
from tests.conftest import auth

API = "/api/v1"
TYPES = ["initial_full_extraction", "incremental_discovery", "complete_reconciliation"]


async def _running(db: Any, http: int, browser: int, instance: str = "srv-a/1") -> list[Any]:
    """Claim ``http`` HTTP tasks and ``browser`` browser tasks through the real claim transaction."""
    async with db.begin() as conn:
        company = await f.company(conn)
        for _ in range(http):
            await f.queued_task(conn, await f.source(conn, company))
        for _ in range(browser):
            source = await f.source(conn, company, extraction_type=5, extraction_method="browser",
                                    extraction_parameters={"scan_strategy": 3})
            await f.queued_task(conn, source)
    return await claim_monitoring_tasks(db, [f"{instance}/{n}" for n in range(http + browser)], instance_id=instance,
                                        supported_types=TYPES, browser_capacity=browser)


async def test_capacity_reports_separate_values_per_server_and_in_total(db, api_client) -> None:
    claims = await _running(db, http=3, browser=1)
    assert len(claims) == 4
    async with db.begin() as conn:
        await conn.execute(text("UPDATE system_config SET max_agents = 10, max_browser_workers = 2"))
        await conn.execute(text("""
            INSERT INTO agent_workers (worker_id, instance_id, worker_status, last_heartbeat_at) VALUES
              ('srv-a/1/idle', 'srv-a/1', 'available', clock_timestamp()),
              ('srv-b/7/0', 'srv-b/7', 'available', clock_timestamp()),
              ('srv-c/3/0', 'srv-c/3', 'busy', clock_timestamp() - interval '1 hour')"""))
    body = (await api_client.get(f"{API}/workers/capacity", headers=auth("read_only"))).json()["data"]
    assert body["monitoring"] == {"configured_maximum": 10, "running_tasks": 4, "available_capacity": 6,
                                  "allocation_paused": False, "min_agents": body["monitoring"]["min_agents"]}
    assert body["browser"] == {"configured_maximum": 2, "running_tasks": 1, "available_capacity": 1}
    servers = {s["instance_id"]: s for s in body["servers"]}
    assert set(servers) == {"srv-a/1", "srv-b/7"}  # the server without a heartbeat for an hour is not counted
    assert (servers["srv-a/1"]["existing"], servers["srv-a/1"]["busy"], servers["srv-a/1"]["available"]) == (5, 4, 1)
    assert body["totals"] == {"existing": 6, "available": 2, "busy": 4, "draining": 0}
    assert body["http"]["live_processes"] == 2


async def test_active_workers_show_running_leases_without_tokens(db, api_client) -> None:
    claims = await _running(db, http=2, browser=0)
    body = (await api_client.get(f"{API}/workers/active", headers=auth("read_only"))).json()
    tasks = body["data"]["running_tasks"]
    assert {t["task_id"] for t in tasks} == {c.task_id for c in claims} and body["meta"]["running"] == 2
    assert all("lease_token" not in t for t in tasks)
    assert {w["worker_id"] for w in body["data"]["workers"]} == {c.worker_id for c in claims}


async def test_task_status_and_execution_history_with_cursor_pagination(db, api_client) -> None:
    claims = await _running(db, http=5, browser=0)
    task = (await api_client.get(f"{API}/tasks/{claims[0].task_id}", headers=auth("read_only"))).json()["data"]
    assert task["task_status"] == "running" and "lease_token" not in task
    assert [r["id"] for r in task["runs"]] == [claims[0].run_id]
    missing = await api_client.get(f"{API}/tasks/999999", headers=auth("read_only"))
    assert missing.status_code == 404 and missing.json()["errors"][0]["code"]
    seen: list[int] = []
    cursor = None
    while True:
        params = {"limit": 2, **({"cursor": cursor} if cursor else {})}
        page = (await api_client.get(f"{API}/runs", params=params, headers=auth("read_only"))).json()
        seen += [r["id"] for r in page["data"]]
        cursor = page["meta"].get("next_cursor")
        if not cursor:
            break
    assert sorted(seen) == sorted(c.run_id for c in claims) and len(seen) == len(set(seen)) == 5
    one = (await api_client.get(f"{API}/runs", params={"source_id": str(claims[1].source_id)},
                                headers=auth("read_only"))).json()["data"]
    assert [r["id"] for r in one] == [claims[1].run_id]
    bad = await api_client.get(f"{API}/runs", params={"cursor": "not-a-cursor"}, headers=auth("read_only"))
    assert bad.status_code in (400, 422)


async def test_system_config_patch_validates_before_writing(db, api_client) -> None:
    before = (await api_client.get(f"{API}/system-config", headers=auth("read_only"))).json()["data"]
    changed = await api_client.patch(f"{API}/system-config", headers=auth(), json={"max_agents": 100})
    assert changed.status_code == 200, changed.text
    after = changed.json()["data"]
    assert after["max_agents"] == 100 and after["configuration_version"] == before["configuration_version"] + 1
    for body in ({"min_agents": 101}, {"max_agents": -1}, {"no_such_setting": 1}, {"configuration_version": 99},
                 {"runtime_settings": {"claim_batch_size": 0}}):
        response = await api_client.patch(f"{API}/system-config", headers=auth(), json=body)
        assert response.status_code == 422, (body, response.text)
    current = (await api_client.get(f"{API}/system-config", headers=auth("read_only"))).json()["data"]
    assert current == after  # nothing was written by the rejected changes
    for role in ("operator", "read_only"):
        denied = await api_client.patch(f"{API}/system-config", headers=auth(role), json={"max_agents": 5})
        assert denied.status_code == 403


async def test_allocation_pause_stops_new_claims_only(db, api_client) -> None:
    running = await _running(db, http=1, browser=0)
    async with db.begin() as conn:
        await f.queued_task(conn, await f.source(conn, await f.company(conn)))
    assert (await api_client.post(f"{API}/allocation:pause", headers=auth("operator"))).status_code == 403
    paused = await api_client.post(f"{API}/allocation:pause", headers=auth())
    assert paused.status_code == 200 and paused.json()["data"]["allocation_paused"] is True
    assert await claim_monitoring_tasks(db, ["w/1"], instance_id="w", supported_types=TYPES) == []
    async with db.connect() as conn:  # the running task was not touched
        status = (await conn.execute(text("SELECT task_status FROM agent_tasks WHERE id = :t"),
                                     {"t": running[0].task_id})).scalar_one()
    assert status == "running"
    capacity = (await api_client.get(f"{API}/workers/capacity", headers=auth("read_only"))).json()["data"]
    assert capacity["monitoring"]["allocation_paused"] is True
    resumed = await api_client.post(f"{API}/allocation:resume", headers=auth())
    assert resumed.json()["data"]["allocation_paused"] is False
    assert len(await claim_monitoring_tasks(db, ["w/1"], instance_id="w", supported_types=TYPES)) == 1


async def test_retry_requeues_permanently_failed_tasks(db, api_client) -> None:
    async with db.begin() as conn:
        await conn.execute(text("UPDATE system_config SET max_retries = 0"))
    claim = (await _running(db, http=1, browser=0))[0]
    await fail_task(db, Lease(claim.task_id, claim.worker_id, claim.lease_token, claim.run_id), "boom")
    async with db.connect() as conn:
        failed = (await conn.execute(text("SELECT task_status FROM agent_tasks WHERE id = :t"),
                                     {"t": claim.task_id})).scalar_one()
        backoff = (await conn.execute(text("SELECT scan_statistics -> 'backoff_until_epoch' FROM career_sources "
                                           "WHERE id = :s"), {"s": claim.source_id})).scalar_one()
    assert failed == "failed_permanent" and backoff is not None
    denied = await api_client.post(f"{API}/tasks/{claim.task_id}:retry", headers=auth("read_only"), json={})
    assert denied.status_code == 403
    response = await api_client.post(f"{API}/tasks/{claim.task_id}:retry", headers=auth("operator"),
                                     json={"reason": "site fixed"})
    assert response.status_code == 202, response.text
    new_id = response.json()["data"]["task_id"]
    async with db.connect() as conn:
        task = (await conn.execute(text("SELECT task_status, execution_payload FROM agent_tasks WHERE id = :t"),
                                   {"t": new_id})).mappings().one()
        stats = (await conn.execute(text("SELECT scan_statistics FROM career_sources WHERE id = :s"),
                                    {"s": claim.source_id})).scalar_one()
    assert task["task_status"] == "queued" and task["execution_payload"]["operations"] == ["discover"]
    assert task["execution_payload"]["retry_of"] == claim.task_id
    assert stats.get("consecutive_failures") == 0 and "backoff_until_epoch" not in stats
    # A second request for the same failure is idempotent; a task that did not fail permanently is rejected.
    again = await api_client.post(f"{API}/tasks/{claim.task_id}:retry", headers=auth("operator"), json={})
    assert again.status_code == 202 and again.json()["data"]["task_id"] == new_id
    conflict = await api_client.post(f"{API}/tasks/{new_id}:retry", headers=auth("operator"), json={})
    assert conflict.status_code == 409


async def test_retry_of_a_failed_enrichment_task_resets_its_retry_count(db, api_client) -> None:
    async with db.begin() as conn:
        graph = await f.job_graph(conn)
        task_id = (await conn.execute(text("""
            INSERT INTO agent_tasks (source_id, raw_job_id, task_type, task_status, retry_count, completed_at,
                                     execution_payload, pipeline_version)
            VALUES (:s, :r, 'llm_enrichment', 'failed_permanent', 3, clock_timestamp(), CAST(:p AS jsonb), 'pipeline-1')
            RETURNING id"""), {"s": graph["source_id"], "r": graph["raw_job_id"],
                               "p": json.dumps({"retry_mode": "single"})})).scalar_one()
        await conn.execute(text("UPDATE raw_jobs SET processing_status = 'unresolved' WHERE id = :r"),
                           {"r": graph["raw_job_id"]})
    response = await api_client.post(f"{API}/tasks/{task_id}:retry", headers=auth("operator"), json={})
    assert response.status_code == 202, response.text
    async with db.connect() as conn:
        task = (await conn.execute(text("SELECT task_status, retry_count, execution_payload FROM agent_tasks "
                                        "WHERE id = :t"), {"t": task_id})).mappings().one()
        raw = (await conn.execute(text("SELECT processing_status FROM raw_jobs WHERE id = :r"),
                                  {"r": graph["raw_job_id"]})).scalar_one()
    assert (task["task_status"], task["retry_count"], task["execution_payload"]["retry_mode"]) == ("queued", 0, "batch")
    assert raw == "pending"
