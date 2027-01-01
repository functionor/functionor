"""Milestone 1 checkpoint (tasks.md, task 11): the 17-step minimum lifecycle, end to end.

Real ``api``, ``manager``, ``worker`` and ``reporting`` processes run against the test database, the
synthetic career sites and the MockProvider. The test drives everything through the documented REST API
and observes the results in PostgreSQL. Requirements 1.1, 1.4, 1.5, 4.2, 4.3, 5.3, 10.5, 30.1, 30.4, 42.1.
"""

from __future__ import annotations

import math
import shutil
import signal
import tempfile
from pathlib import Path
from typing import Any

import httpx
import pytest
from sqlalchemy import text

from tests.conftest import API_KEYS, ROOT
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.process_support import Process, environment, free_port, until
from tests.scan_support import json_parameters

pytestmark = pytest.mark.slow
API = "/api/v1"


async def test_milestone_1_lifecycle(db, migrated_url, synthetic_web) -> None:
    async def scalar(sql: str, **params: Any) -> Any:
        async with db.connect() as conn:
            return (await conn.execute(text(sql), params)).scalar_one()

    async def rows(sql: str, **params: Any) -> list[Any]:
        async with db.connect() as conn:
            return [tuple(r) for r in (await conn.execute(text(sql), params)).all()]

    async with db.begin() as conn:  # snapshots every 2 s instead of 60 s, so the test stays short
        await conn.execute(text("UPDATE system_config SET runtime_settings = runtime_settings || "
                                "'{\"progress_snapshot_interval_s\": 2}', cpu_threshold = 100, memory_threshold = 100, "
                                "configuration_version = configuration_version + 1"))  # a busy test machine must not gate claims
    logs = Path(tempfile.mkdtemp(prefix="m1-", dir=ROOT / ".pgtest"))
    sites = {"m1a": Site(make_jobs(60), page_size=10), "m1b": Site(make_jobs(40, prefix="B"), page_size=10)}
    for site in sites.values():
        for job in site.jobs:
            job.updated_at = job.posted_at
    hosts = {name: synthetic_web.add(name, site) for name, site in sites.items()}
    port = free_port()
    processes: list[Process] = [Process("api", ["api", "--host", "127.0.0.1", "--port", str(port)],
                                        environment(migrated_url, "m1-api"), logs)]
    admin = {"X-API-Key": API_KEYS["admin"]}
    try:
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", timeout=30) as client:
            async def healthy() -> bool:
                try:
                    return (await client.get(f"{API}/health")).status_code == 200
                except httpx.TransportError:
                    return False

            await until(healthy, timeout_s=30, what="the API process", processes=processes)
            sources: dict[str, str] = {}
            for name, host in hosts.items():
                # 1. Register a synthetic company.
                company = await client.post(f"{API}/companies", headers=admin,
                                            json={"company_name": f"{name} Corp", "company_website": f"https://{name}.example"})
                assert company.status_code == 201, company.text
                # 2. Register its career URL (a website-learning task is queued).
                source = await client.post(f"{API}/sources", headers=admin, json={
                    "company_id": company.json()["data"]["id"], "career_url": synthetic_web.base(host) + "/careers"})
                assert source.status_code == 201, source.text
                source_id = sources[name] = source.json()["data"]["id"]
                # 3. Assign an extraction type: Type 3 over JSON (the learning task is replaced).
                assigned = await client.put(f"{API}/sources/{source_id}/extraction", headers=admin, json={
                    "extraction_type": 3, "extraction_method": "http_json", "pagination_type": "page_number",
                    "sorting_mode": "unsorted", "extraction_parameters": json_parameters(10)})
                assert assigned.status_code == 200, assigned.text
                # 4. Create a reminder (a complete reconciliation every hour, due now).
                reminder = await client.post(f"{API}/sources/{source_id}/reminders", headers=admin, json={
                    "reminder_type": "complete_reconciliation", "schedule_type": "interval",
                    "interval_seconds": 3600})
                assert reminder.status_code == 201, reminder.text
            async with db.begin() as conn:  # the synthetic servers need no politeness delay
                await conn.execute(text("UPDATE host_limits SET max_parallel_requests = 8, "
                                        "minimum_request_interval_ms = 0, requests_per_minute = 1000000"))
            # 5. The manager finds the due reminders and attaches their Occurrences to the waiting tasks.
            processes.append(Process("manager", ["manager"], environment(migrated_url, "m1-manager"), logs))
            await until(lambda: scalar("SELECT count(*) = 2 FROM reminders WHERE status = 'dispatched'"),
                         timeout_s=30, what="the manager to dispatch both reminders", processes=processes)
            payloads = await rows("SELECT task_type, execution_payload FROM agent_tasks WHERE task_status = 'queued'")
            assert sorted(t for t, _ in payloads) == ["initial_full_extraction"] * 2
            assert all(p["operations"] == ["initial_full", "reconcile"] and len(p["occurrences"]) == 1
                       for _, p in payloads)
            # 6. to 14. One worker process: the Allocator creates a worker, which claims the tasks, scans, stores
            # raw descriptions and creates enrichment tasks; the mock LLM processes them in batches.
            processes.append(Process("worker", ["worker", "--pools", "monitoring,enrichment"],
                                     environment(migrated_url, "m1-worker"), logs))
            processes.append(Process("reporting", ["reporting"], environment(migrated_url, "m1-reporting"), logs))
            await until(lambda: scalar("SELECT count(*) = 2 FROM runs WHERE execution_status = 'fully_processed'"),
                         timeout_s=180, what="both initial runs to be fully processed", processes=processes)
            # 9. A rescan compares identities with PostgreSQL: only changed jobs cause work.
            site = sites["m1a"]
            for job in site.jobs[:2]:
                job.modify(f"<p>{job.title}: 6+ years of experience with Kotlin. Salary: INR 3,000,000 to "
                           f"3,600,000 per year.</p>")
            site.jobs.extend(make_jobs(3, prefix="N"))
            synthetic_web.reset_counters(hosts["m1a"])
            extract = await client.post(f"{API}/sources/{sources['m1a']}:extract",
                                        headers={"X-API-Key": API_KEYS["operator"]}, json={"complete": True})
            assert extract.status_code == 202, extract.text
            await until(lambda: scalar("SELECT count(*) = 3 FROM runs WHERE execution_status = 'fully_processed'"),
                         timeout_s=120, what="the rescan to be fully processed", processes=processes)
            # 17. The manager reports progress to the CEO: the reporting process writes current reports.
            await until(lambda: scalar("SELECT count(*) FROM management_reports WHERE report_type = 'current' "
                                        "AND (resource_metrics -> 'extraction' ->> 'runs_fully_processed')::int = 3"),
                         timeout_s=30, what="a current report covering all three runs", processes=processes)
            ceo = await client.get(f"{API}/reports/ceo", params={"type": "current"},
                                   headers={"X-API-Key": API_KEYS["read_only"]})
            assert ceo.status_code == 200, ceo.text
            report = ceo.json()["data"]
            progress = (await client.get(f"{API}/reports/manager-progress", params={"limit": 100},
                                         headers=admin)).json()["data"]
    finally:
        codes = {p.name: p.stop() for p in reversed(processes)}
    # Every process shut down gracefully on SIGTERM. Uvicorn re-raises the signal after its own graceful
    # shutdown, so the API process reports -SIGTERM once it has logged the completed shutdown.
    api_log = processes[0].log_path.read_text(errors="replace")
    assert {k: v for k, v in codes.items() if k != "api"} == {"reporting": 0, "worker": 0, "manager": 0}, \
        "\n".join(p.tail() for p in processes)
    assert codes["api"] in (0, -signal.SIGTERM) and "Application shutdown complete" in api_log

    runs = await rows("SELECT r.source_id::text, r.execution_type, r.worker_id, r.new_jobs_count, "
                      "r.modified_jobs_count, r.unchanged_jobs_count, r.pages_processed, r.validated_complete "
                      "FROM runs r ORDER BY r.id")
    first_a, first_b, rescan = runs
    # 7. and 8. The worker claimed each task and ran a complete Type 3 extraction.
    assert {first_a[0], first_b[0]} == set(sources.values()) and rescan[0] == sources["m1a"]
    assert [r[1] for r in runs] == ["initial_full_extraction", "initial_full_extraction", "complete_reconciliation"]
    assert all(r[7] for r in runs) and sorted(r[6] for r in runs[:2]) == [4, 6] and rescan[6] == 7
    # 9. The rescan matched every stored identity: 3 new, 2 modified, 58 unchanged, 5 description requests.
    assert rescan[3:6] == (3, 2, 58)
    assert len([p for p in synthetic_web.paths[hosts["m1a"]] if p.startswith("/jobs/")]) == 5
    assert await scalar("SELECT count(*) FROM job_events WHERE run_id = (SELECT max(id) FROM runs)") == 5
    # 10. and 11. Raw descriptions were stored and one enrichment task was created per new or changed snapshot.
    assert await scalar("SELECT count(*) FROM raw_jobs") == 60 + 40 + 3 + 2
    assert await scalar("SELECT count(*) FROM agent_tasks WHERE task_type = 'llm_enrichment'") == 105
    # 12. to 14. The mock LLM processed them in batches of at most 10; every record was validated and stored.
    batches = [r[0] for r in await rows("SELECT batch_size FROM llm_calls WHERE request_status = 'succeeded'")]
    assert sum(batches) == 105 and max(batches) <= 10 and len(batches) >= math.ceil(105 / 10)
    assert await scalar("SELECT count(*) FROM llm_call_items WHERE validation_status = 'valid' "
                        "AND processing_status = 'succeeded'") == 105
    assert await scalar("SELECT count(*) FROM current_jobs WHERE version_id IS NOT NULL") == 103
    assert await scalar("SELECT count(*) FROM job_versions WHERE version_number = 2") == 2
    # 15. Each assignment was released and the same worker was reused for both companies and for enrichment.
    assert len({r[2] for r in runs}) == 1
    workers = await rows("SELECT DISTINCT worker_id FROM agent_tasks WHERE worker_id IS NOT NULL")
    assert workers == [(runs[0][2],)]
    assert await scalar("SELECT count(*) FROM agent_tasks WHERE task_status = 'running'") == 0
    # 16. Progress was reported to the manager: snapshots with capacity and the fully processed runs.
    assert progress and all(p["report_type"] == "manager_progress" for p in progress)
    processed = sorted(r for p in progress for r in p["resource_metrics"]["runs_fully_processed_now"])
    assert len(processed) == 3 and "capacity" in progress[0]["resource_metrics"]
    # 17. The CEO's current report separates extraction from LLM processing.
    assert report["total_companies"] == 2 and report["total_sources"] == 2
    assert report["new_jobs"] == 103 and report["modified_jobs"] == 2
    assert report["resource_metrics"]["extraction"]["runs_extraction_complete"] == 3
    assert report["resource_metrics"]["extraction"]["runs_fully_processed"] == 3
    assert report["resource_metrics"]["enrichment_backlog"]["open_tasks"] == 0
    assert report["llm_calls_count"] == len(batches) and report["critical_issues"] == []
    # The reminders' Occurrences were satisfied, so both reminders are back on their schedule.
    assert await rows("SELECT status, last_success_at IS NOT NULL FROM reminders") == [("scheduled", True)] * 2
    shutil.rmtree(logs, ignore_errors=True)  # process logs are kept only when the test fails
