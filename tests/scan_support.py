"""Helpers for scan tests: synthetic Sources, task execution and run-independent database views."""

from __future__ import annotations

import contextlib
import itertools
import json
import uuid
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any
from unittest import mock

from sqlalchemy import text

from app.agents.runtime import TaskContext
from app.agents.worker import WorkerAgent
from app.queue.claim import Claim, claim_monitoring_tasks
from app.queue.lease import Lease
from app.queue.tasks import upsert_waiting_task
from app.scans.full_set import SCAN_TASK_TYPES, run_full_set_scan
from tests import factories
from tests.fixtures.synthetic_site import Site

_names = (f"scan{n}" for n in itertools.count())
OPERATION = {"initial_full_extraction": "initial_full", "complete_reconciliation": "reconcile",
             "incremental_discovery": "discover"}


def json_parameters(page_size: int = 10, *, pagination: str = "page_number",
                    boilerplate: tuple[str, ...] = ("Equal opportunity employer",)) -> dict[str, Any]:
    paging: dict[str, Any] = {"type": pagination, "page_size": page_size, "page_size_param": "per_page"}
    if pagination == "offset_limit":
        paging["page_size_param"] = None
    if pagination == "cursor":
        paging["next_cursor_path"] = "next_cursor"
    if pagination == "next_link":
        paging["next_link_path"] = "next"
    return {
        "listing": {"url": "/api/jobs", "format": "json", "items_path": "jobs", "total_path": "total",
                    "fields": {"external_job_id": {"path": "id"}, "title": {"path": "title"},
                               "url": {"path": "url"}, "location": {"path": "location"},
                               "department": {"path": "department"}, "posted_at": {"path": "posted_at"},
                               "updated_at": {"path": "updated_at"}}},
        "pagination": paging,
        "description": {"source": "page", "url_field": "url", "format": "html", "selector": "#description"},
        "boilerplate": list(boilerplate),
    }


def keyless_parameters(page_size: int = 10) -> dict[str, Any]:
    """A JSON feed without identifiers or URLs whose rows carry the full description (the synthetic site needs
    ``listing_descriptions=True``): listings are matched by identity fingerprint only."""
    parameters = json_parameters(page_size)
    parameters["listing"]["fields"] = {name: {"path": name} for name in
                                       ("title", "location", "department", "posted_at", "description")}
    parameters["description"] = {"source": "listing", "format": "html"}
    return parameters


def html_parameters() -> dict[str, Any]:
    """HTML listing with next links; the synthetic site must use ``pagination="page_number"``."""
    return {
        "listing": {"url": "/careers", "format": "html", "item_selector": "li.job", "total_selector": "#total",
                    "fields": {"external_job_id": {"attr": "data-id"}, "title": {"css": "a.title"},
                               "url": {"css": "a.title", "attr": "href"}, "location": {"css": "span.location"},
                               "updated_at": {"css": "time.updated", "attr": "datetime"}}},
        "pagination": {"type": "next_link", "next_link_selector": "a[rel=next]"},
        "description": {"source": "page", "url_field": "url", "format": "html", "selector": "#description"},
    }


@dataclass
class ScanSource:
    company_id: uuid.UUID
    source_id: uuid.UUID
    host: str
    site: Site


async def create_source(engine: Any, web: Any, site: Site, *, parameters: dict[str, Any] | None = None,
                        company_id: uuid.UUID | None = None, name: str | None = None) -> ScanSource:
    """An active Type 3 Source for ``site`` with fast host limits (no pacing delays in tests)."""
    host = web.add(name or next(_names), site)
    async with engine.begin() as conn:
        company_id = company_id or await factories.company(conn)
        source_id = await factories.source(conn, company_id, web.base(host) + "/careers",
                                           extraction_parameters=parameters or json_parameters(site.page_size),
                                           configuration_version=1)
        await conn.execute(text(
            "INSERT INTO host_limits (domain, max_parallel_requests, minimum_request_interval_ms, requests_per_minute) "
            "VALUES (:d, 8, 0, 1000000) ON CONFLICT (domain) DO NOTHING"), {"d": host})
    return ScanSource(company_id, source_id, host, site)


async def queue_scan(engine: Any, source_id: uuid.UUID, task_type: str = "initial_full_extraction",
                     occurrences: list[dict[str, Any]] | None = None) -> int | None:
    async with engine.begin() as conn:
        return await upsert_waiting_task(conn, source_id=source_id, operations=[OPERATION[task_type]],
                                         occurrences=occurrences or [], origin="manual", priority=100)


async def claim_one(engine: Any, worker_id: str | None = None) -> Claim:
    claims = await claim_monitoring_tasks(engine, [worker_id or f"test-host/1/{uuid.uuid4().hex[:6]}"],
                                          instance_id="test-host/1", supported_types=list(SCAN_TASK_TYPES))
    assert len(claims) == 1, claims
    return claims[0]


def context(engine: Any, services: dict[str, Any], claim: Claim) -> TaskContext:
    worker = WorkerAgent(claim.worker_id)
    worker.ready()
    worker.assign(claim)
    return TaskContext(claim, Lease(claim.task_id, claim.worker_id, claim.lease_token, claim.run_id), worker,
                       engine, services)


async def execute(engine: Any, services: dict[str, Any], claim: Claim) -> None:
    ctx = context(engine, services, claim)
    try:
        await run_full_set_scan(ctx)
    finally:
        ctx.worker.finish()


async def scan(engine: Any, services: dict[str, Any], source: ScanSource,
               task_type: str = "initial_full_extraction") -> dict[str, Any]:
    """Queue, claim and execute one scan task; returns its run row."""
    await queue_scan(engine, source.source_id, task_type)
    claim = await claim_one(engine)
    await execute(engine, services, claim)
    return await run_row(engine, claim.run_id)


async def run_next(engine: Any, services: dict[str, Any]) -> dict[str, Any]:
    """Claim and execute the next queued scan task (a follow-up the system queued itself); returns its run row."""
    claim = await claim_one(engine)
    await execute(engine, services, claim)
    return await run_row(engine, claim.run_id)


async def run_row(engine: Any, run_id: int | None) -> dict[str, Any]:
    async with engine.connect() as conn:
        return dict((await conn.execute(text("SELECT * FROM runs WHERE id = :r"), {"r": run_id})).mappings().one())


async def scalar(engine: Any, sql: str, **params: Any) -> Any:
    async with engine.connect() as conn:
        return (await conn.execute(text(sql), params)).scalar_one()


async def rows(engine: Any, sql: str, **params: Any) -> list[tuple[Any, ...]]:
    async with engine.connect() as conn:
        return [tuple(r) for r in (await conn.execute(text(sql), params)).all()]


def _plain(value: Any) -> Any:
    return json.dumps(value, sort_keys=True) if isinstance(value, (dict, list)) else value


async def business_state(engine: Any, source: ScanSource) -> dict[str, list[tuple[Any, ...]]]:
    """Business rows of one Source without generated ids, run ids or timestamps, as sorted multisets."""
    queries = {
        "jobs": "SELECT m.external_job_id, j.status FROM jobs j JOIN source_jobs m ON m.job_id = j.id "
                "WHERE j.company_id = :c AND m.source_id = :s",
        "orphan_jobs": "SELECT j.status FROM jobs j WHERE j.company_id = :c "
                       "AND NOT EXISTS (SELECT 1 FROM source_jobs m WHERE m.job_id = j.id)",
        "keys": "SELECT k.identifier_namespace, k.identifier_value, m.external_job_id FROM job_keys k "
                "JOIN source_jobs m ON m.job_id = k.job_id AND m.source_id = :s",
        "memberships": "SELECT external_job_id, canonical_job_url, matching_method, listing_hash, description_hash, "
                       "status FROM source_jobs WHERE source_id = :s",
        "raw": "SELECT m.external_job_id, r.content_hash, r.raw_description, r.processing_status FROM raw_jobs r "
               "JOIN source_jobs m ON m.id = r.source_job_id WHERE r.source_id = :s",
        "events": "SELECT e.event_type, m.external_job_id, e.new_status, e.changed_fields FROM job_events e "
                  "JOIN source_jobs m ON m.id = e.source_job_id WHERE e.source_id = :s",
        "enrichment": "SELECT t.task_status, m.external_job_id, r.content_hash FROM agent_tasks t "
                      "JOIN raw_jobs r ON r.id = t.raw_job_id JOIN source_jobs m ON m.id = r.source_job_id "
                      "WHERE t.source_id = :s AND t.task_type = 'llm_enrichment'",
        "versions": "SELECT r.content_hash FROM job_versions v JOIN raw_jobs r ON r.id = v.raw_job_id "
                    "WHERE r.source_id = :s",
    }
    state: dict[str, list[tuple[Any, ...]]] = {}
    for name, sql in queries.items():
        found = await rows(engine, sql, s=source.source_id, c=source.company_id)
        state[name] = sorted((tuple(_plain(v) for v in row) for row in found), key=repr)
    return state


@contextlib.contextmanager
def chunk_rows(services: dict[str, Any], rows_per_chunk: int) -> Iterator[None]:
    """Temporarily change ``runtime_defaults.persist_chunk_rows`` for the scans run with ``services``."""
    defaults = services["scan"].shared.current.website.runtime_defaults
    previous = defaults.persist_chunk_rows
    defaults.persist_chunk_rows = rows_per_chunk
    try:
        yield
    finally:
        defaults.persist_chunk_rows = previous


@contextlib.contextmanager
def on_persist(callback: Any) -> Iterator[None]:
    """Call ``callback()`` when a scan starts its fenced persistence (after all network work)."""
    import app.scans.full_set as full_set

    original = full_set.persist_scan

    async def wrapper(*args: Any, **kwargs: Any) -> Any:
        callback()
        return await original(*args, **kwargs)

    with mock.patch.object(full_set, "persist_scan", wrapper):
        yield
