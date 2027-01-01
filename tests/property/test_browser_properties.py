"""Feature: job-monitoring-framework, Property 34 (browser part) and Property 69 (Type 5 part).
Property 34 (access rules respected, resource-type allowlist) validates Requirements 17.7, 19.6 and 16.3.
Property 69 (no LLM calls during extraction) validates Requirement 11.7 for Type 5 Sources.

One Chromium serves every example; each example runs in a new browser context, as an assignment does.
"""

from __future__ import annotations

import itertools
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st
from sqlalchemy import text

from app.agents.handlers import build_services, close_services
from app.config.models import SourceConfig
from app.extraction.http import AccessContext
from app.queue.claim import claim_monitoring_tasks
from app.scans.full_set import SCAN_TASK_TYPES, run_scan
from tests.browser_support import HAS_BROWSER, browser_parameters, create_browser_source
from tests.conftest import reset_database
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.scan_support import context, queue_scan, scalar

pytestmark = pytest.mark.skipif(not HAS_BROWSER, reason="Playwright or Chromium is not available")

_names = (f"bp{n}" for n in itertools.count())
ASSETS = {"/static/logo.png": "image", "/static/site.css": "stylesheet", "/static/brand.woff2": "font",
          "/static/intro.mp4": "media"}
OPTIONAL = sorted(set(ASSETS.values()))


@pytest.fixture(scope="module")
async def browser_services(engine, settings):  # type: ignore[no-untyped-def]
    services = build_services(engine, settings)
    yield services
    await close_services(services)


@given(allowed=st.sets(st.sampled_from(OPTIONAL)), block_ads=st.booleans())
async def test_the_browser_requests_only_allowed_resource_types(engine, browser_services, synthetic_web,
                                                                allowed: set[str], block_ads: bool) -> None:
    host = synthetic_web.add(next(_names), Site(make_jobs(3), page_size=10))
    async with engine.begin() as conn:  # no politeness delay for the synthetic host
        await conn.execute(text("INSERT INTO host_limits (domain, max_parallel_requests, minimum_request_interval_ms, "
                                "requests_per_minute) VALUES (:d, 8, 0, 1000000), ('ads.synthetic.test', 8, 0, 1000000) "
                                "ON CONFLICT (domain) DO NOTHING"), {"d": host})
    parameters = browser_parameters("load_more", allowed=["document", "script", "xhr", "fetch", *sorted(allowed)])
    parameters["browser"]["blocked_hosts"] = ["ads.synthetic.test"] if block_ads else []
    config = SourceConfig.model_validate({**parameters, "requires_browser": True})
    before_ads = synthetic_web.requests.get("ads.synthetic.test", 0)
    session = await browser_services["scan"].browser.session(config, AccessContext())
    try:
        body = await session.render_listing(synthetic_web.base(host) + "/app/careers")
        blocked = dict(session.blocked)
    finally:
        await session.close()
    assert b'class="job"' in body  # the JavaScript listing rendered
    requested = {ASSETS[p.split("?")[0]] for p in synthetic_web.paths[host] if p.split("?")[0] in ASSETS}
    # A resource type the Source does not allow never reaches the network (Requirement 16.3) ...
    assert requested <= allowed
    assert all(blocked.get(kind, 0) == 0 for kind in allowed)
    # ... and a blocked ad or analytics host is never contacted; an allowed one goes through the proxy.
    ads = synthetic_web.requests.get("ads.synthetic.test", 0) - before_ads
    assert (ads == 0) if block_ads else (ads >= 1)


class _Tripwire:
    """Stands in for the LLM provider; any use during a monitoring task fails the test."""

    def __init__(self) -> None:
        self.calls: list[str] = []

    def __getattr__(self, name: str) -> Any:
        self.calls.append(name)
        raise AssertionError(f"LLM provider used during extraction: {name}")


@given(mode=st.sampled_from(["load_more", "next_button", "scroll"]), strategy=st.sampled_from([1, 2, 3]),
       count=st.integers(0, 8), task_type=st.sampled_from(["initial_full_extraction", "incremental_discovery"]))
async def test_browser_scans_make_no_llm_calls(db, browser_services, synthetic_web, mode: str, strategy: int,
                                               count: int, task_type: str) -> None:
    await reset_database(db)
    source = await create_browser_source(db, synthetic_web, Site(make_jobs(count), page_size=5),
                                         name=next(_names), mode=mode, strategy=strategy)
    tripwire = _Tripwire()
    services = {**browser_services, "llm": tripwire, "provider": tripwire}
    await queue_scan(db, source.source_id, task_type)
    claims = await claim_monitoring_tasks(db, ["p69/1/0"], instance_id="p69/1", supported_types=list(SCAN_TASK_TYPES),
                                          browser_capacity=1)
    ctx = context(db, services, claims[0])
    try:
        await run_scan(ctx)
    finally:
        ctx.worker.finish()
    status = await scalar(db, "SELECT execution_status FROM runs WHERE id = :r", r=claims[0].run_id)
    assert status in ("extracted_pending_enrichment", "fully_processed"), status
    assert tripwire.calls == []
    assert await scalar(db, "SELECT count(*) FROM llm_calls") == 0
    assert await scalar(db, "SELECT count(*) FROM source_jobs WHERE source_id = :s", s=source.source_id) == count
