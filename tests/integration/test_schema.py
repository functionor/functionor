"""Schema tests for the initial migration (tasks.md, task 2.3)."""

from __future__ import annotations

import uuid

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError, IntegrityError, ProgrammingError
from sqlalchemy.ext.asyncio import create_async_engine

from app.database.models import TABLE_NAMES
from tests import factories as f
from tests.conftest import run_migrations

pytestmark = pytest.mark.usefixtures("db")


async def _tables(eng) -> set[str]:  # type: ignore[no-untyped-def]
    async with eng.connect() as conn:
        rows = await conn.execute(text(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' "
            "AND table_type = 'BASE TABLE' AND table_name <> 'alembic_version'"))
        return {r[0] for r in rows}


async def test_exactly_the_19_tables_exist(engine) -> None:
    assert await _tables(engine) == set(TABLE_NAMES)
    assert len(TABLE_NAMES) == 19


async def test_current_jobs_view_exists(engine) -> None:
    async with engine.connect() as conn:
        kind = (await conn.execute(text(
            "SELECT table_type FROM information_schema.tables WHERE table_name = 'current_jobs'"))).scalar_one()
    assert kind == "VIEW"


def test_upgrade_downgrade_round_trip(pg_server) -> None:
    name = f"jm_mig_{uuid.uuid4().hex[:8]}"
    pg_server.psql(f"CREATE DATABASE {name}")
    url = pg_server.url(name)
    run_migrations(url)
    count = lambda: pg_server.psql(  # noqa: E731
        "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'public' "
        "AND table_name <> 'alembic_version'", database=name)
    assert count() == "20"  # 19 tables and the current_jobs view
    run_migrations(url, "base", downgrade=True)
    assert count() == "0"
    run_migrations(url)
    assert count() == "20"
    pg_server.psql(f"DROP DATABASE {name}")


async def test_system_config_is_a_single_row_with_approved_defaults(engine) -> None:
    async with engine.connect() as conn:
        row = (await conn.execute(text("SELECT * FROM system_config"))).mappings().one()
    assert row["max_agents"] == 50 and row["min_agents"] == 0 and row["max_browser_workers"] == 2
    assert row["max_http_requests_per_worker"] == 5 and row["max_global_http_requests"] == 100
    assert row["max_enrichment_workers"] == 10 and row["llm_batch_size"] == 10 and row["max_retries"] == 3
    assert row["daily_llm_request_budget"] == 500 and row["daily_llm_token_budget"] == 3_000_000
    assert float(row["daily_llm_cost_budget"]) == 2.0 and float(row["monthly_llm_cost_budget"]) == 60.0
    assert row["heartbeat_interval"].total_seconds() == 30 and row["lease_duration"].total_seconds() == 120
    assert row["worker_idle_timeout"].total_seconds() == 60
    assert float(row["cpu_threshold"]) == 75 and float(row["memory_threshold"]) == 80
    assert row["llm_settings"]["enabled"] is False
    with pytest.raises(IntegrityError):
        async with engine.begin() as conn:
            await conn.execute(text("INSERT INTO system_config (id) VALUES (2)"))


async def test_one_running_and_one_waiting_task_per_source(engine) -> None:
    async with engine.begin() as conn:
        s = await f.source(conn, await f.company(conn))
        await conn.execute(text("INSERT INTO agent_tasks (source_id, task_type, pipeline_version) "
                                "VALUES (:s, 'incremental_discovery', 'p1')"), {"s": s})
    with pytest.raises(IntegrityError):
        async with engine.begin() as conn:
            await conn.execute(text("INSERT INTO agent_tasks (source_id, task_type, pipeline_version, task_status) "
                                    "VALUES (:s, 'complete_reconciliation', 'p1', 'retry_waiting')"), {"s": s})
    running = ("INSERT INTO agent_tasks (source_id, task_type, pipeline_version, task_status, worker_id, "
               "lease_token, lease_expires_at) VALUES (:s, 'incremental_discovery', 'p1', 'running', 'w', "
               "gen_random_uuid(), now())")
    async with engine.begin() as conn:
        await conn.execute(text(running), {"s": s})
    with pytest.raises(IntegrityError):
        async with engine.begin() as conn:
            await conn.execute(text(running), {"s": s})


async def test_running_tasks_must_carry_a_lease(engine) -> None:
    async with engine.begin() as conn:
        s = await f.source(conn, await f.company(conn))
    with pytest.raises(IntegrityError):
        async with engine.begin() as conn:
            await conn.execute(text("INSERT INTO agent_tasks (source_id, task_type, pipeline_version, task_status) "
                                    "VALUES (:s, 'incremental_discovery', 'p1', 'running')"), {"s": s})


async def test_one_open_enrichment_task_per_raw_snapshot(engine) -> None:
    async with engine.begin() as conn:
        g = await f.job_graph(conn)
        sql = text("INSERT INTO agent_tasks (source_id, raw_job_id, task_type, pipeline_version, idempotency_key) "
                   "VALUES (:s, :r, 'llm_enrichment', 'p1', :k)")
        await conn.execute(sql, {"s": g["source_id"], "r": g["raw_job_id"], "k": "enrich:a"})
    with pytest.raises(IntegrityError):
        async with engine.begin() as conn:
            await conn.execute(sql, {"s": g["source_id"], "r": g["raw_job_id"], "k": "enrich:b"})


async def test_duplicate_source_url_and_scope_is_rejected(engine) -> None:
    async with engine.begin() as conn:
        c = await f.company(conn)
        await f.source(conn, c, url="http://acme.synthetic.test/careers")
    with pytest.raises(IntegrityError):
        async with engine.begin() as conn:
            await f.source(conn, c, url="http://acme.synthetic.test/careers")


async def test_event_dedupe_key_is_required_and_unique(engine) -> None:
    async with engine.begin() as conn:
        g = await f.job_graph(conn)
    sql = text("INSERT INTO job_events (job_id, event_type, event_evidence) VALUES (:j, 'new', CAST(:e AS jsonb))")
    async with engine.begin() as conn:
        await conn.execute(sql, {"j": g["job_id"], "e": '{"dedupe_key": "k1"}'})
    for evidence in ('{"dedupe_key": "k1"}', "{}"):
        with pytest.raises(IntegrityError):
            async with engine.begin() as conn:
                await conn.execute(sql, {"j": g["job_id"], "e": evidence})


async def test_job_version_idempotency_key(engine) -> None:
    async with engine.begin() as conn:
        g = await f.job_graph(conn)
    sql = text("INSERT INTO job_versions (job_id, raw_job_id, version_number, schema_version, model_name, "
               "processing_pipeline_version, generated_at) VALUES (:j, :r, :n, 's1', 'm', 'p1', now())")
    async with engine.begin() as conn:
        await conn.execute(sql, {"j": g["job_id"], "r": g["raw_job_id"], "n": 1})
    with pytest.raises(IntegrityError):
        async with engine.begin() as conn:
            await conn.execute(sql, {"j": g["job_id"], "r": g["raw_job_id"], "n": 2})


async def test_raw_snapshot_is_unique_per_job_and_content(engine) -> None:
    async with engine.begin() as conn:
        g = await f.job_graph(conn)
        content = (await conn.execute(text("SELECT content_hash FROM raw_jobs WHERE id = :r"),
                                      {"r": g["raw_job_id"]})).scalar_one()
    with pytest.raises(IntegrityError):
        async with engine.begin() as conn:
            await f.raw_job(conn, g["company_id"], g["source_id"], g["source_job_id"], g["job_id"], content)


async def test_type5_sources_need_a_scan_strategy(engine) -> None:
    async with engine.begin() as conn:
        c = await f.company(conn)
    with pytest.raises(IntegrityError):
        async with engine.begin() as conn:
            await f.source(conn, c, extraction_type=5, extraction_method="browser")
    async with engine.begin() as conn:
        s = await f.source(conn, c, extraction_type=5, extraction_method="browser",
                           extraction_parameters={"scan_strategy": 3})
        needs_browser = (await conn.execute(text("SELECT requires_browser FROM career_sources WHERE id = :s"),
                                            {"s": s})).scalar_one()
    assert needs_browser is True


async def test_role_grants(engine) -> None:
    async with engine.begin() as conn:
        g = await f.job_graph(conn)
        await conn.execute(text(
            "INSERT INTO job_versions (job_id, raw_job_id, version_number, schema_version, model_name, "
            "processing_pipeline_version, generated_at) VALUES (:j, :r, 1, 's1', 'm', 'p1', now())"),
            {"j": g["job_id"], "r": g["raw_job_id"]})
    for role, statement in (
        ("jm_app", "UPDATE job_versions SET job_title = 'x'"),
        ("jm_app", "DELETE FROM job_versions"),
        ("jm_reporting", "UPDATE agent_tasks SET task_priority = 1"),
        ("jm_reporting", "DELETE FROM jobs"),
    ):
        with pytest.raises((ProgrammingError, DBAPIError)):
            async with engine.begin() as conn:
                await conn.execute(text(f"SET LOCAL ROLE {role}"))
                await conn.execute(text(statement))
    async with engine.begin() as conn:
        await conn.execute(text("SET LOCAL ROLE jm_reporting"))
        await conn.execute(text("SELECT count(*) FROM agent_tasks"))
        await conn.execute(text("INSERT INTO management_reports (report_type, reporting_period_start, "
                                "reporting_period_end) VALUES ('current', now(), now())"))
    async with engine.begin() as conn:
        await conn.execute(text("SET LOCAL ROLE jm_app"))
        await conn.execute(text("UPDATE jobs SET status = 'active'"))


async def test_agent_workers_reference_is_informational(engine) -> None:
    """Deleting a task clears the registry reference instead of blocking (Requirement 33.7)."""
    async with engine.begin() as conn:
        s = await f.source(conn, await f.company(conn))
        task_id = (await conn.execute(text(
            "INSERT INTO agent_tasks (source_id, task_type, pipeline_version) "
            "VALUES (:s, 'incremental_discovery', 'p1') RETURNING id"), {"s": s})).scalar_one()
        await conn.execute(text("INSERT INTO agent_workers (worker_id, instance_id, worker_status, current_task_id) "
                                "VALUES ('h/1/0', 'h/1', 'busy', :t)"), {"t": task_id})
        await conn.execute(text("DELETE FROM agent_tasks WHERE id = :t"), {"t": task_id})
        current = (await conn.execute(text("SELECT current_task_id FROM agent_workers"))).scalar_one()
        fillfactor = (await conn.execute(text(
            "SELECT reloptions FROM pg_class WHERE relname = 'agent_workers'"))).scalar_one()
    assert current is None
    assert "fillfactor=50" in fillfactor


async def test_engine_url_round_trip(migrated_url) -> None:
    eng = create_async_engine(migrated_url)
    async with eng.connect() as conn:
        assert (await conn.execute(text("SELECT 1"))).scalar_one() == 1
    await eng.dispose()
