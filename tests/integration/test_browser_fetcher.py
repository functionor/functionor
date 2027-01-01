"""Type 5 BrowserFetcher (tasks.md, task 14.5; Requirements 16.1 to 16.5, 11.6 and 41.4).

Chromium renders JavaScript-only synthetic career pages. Every browser request goes through the session's
validating proxy; images, media, fonts, stylesheets and the analytics host are aborted before they are sent.
"""

from __future__ import annotations

import pytest
from sqlalchemy import text

from app.agents.handlers import build_services, close_services
from app.queue.claim import claim_monitoring_tasks
from app.scans.full_set import SCAN_TASK_TYPES, run_scan
from tests.browser_support import HAS_BROWSER, create_browser_source
from tests.conftest import reset_database
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.scan_support import context, queue_scan, rows, run_row, scalar

pytestmark = pytest.mark.skipif(not HAS_BROWSER, reason="Playwright or Chromium is not available")

ASSETS = ("/static/logo.png", "/static/site.css", "/static/brand.woff2", "/static/intro.mp4", "/static/photo.png")


async def _scan_browser(db, services, source) -> dict:  # type: ignore[no-untyped-def]
    await queue_scan(db, source.source_id)
    claims = await claim_monitoring_tasks(db, ["browser-test/1/0"], instance_id="browser-test/1",
                                          supported_types=list(SCAN_TASK_TYPES), browser_capacity=1)
    assert len(claims) == 1 and claims[0].requires_browser
    ctx = context(db, services, claims[0])
    try:
        await run_scan(ctx)
    finally:
        ctx.worker.finish()
    return await run_row(db, claims[0].run_id)


@pytest.mark.parametrize("mode", ["load_more", "next_button", "scroll"])
async def test_javascript_listings_are_extracted_with_blocked_resources(db, settings, synthetic_web, mode) -> None:
    await reset_database(db)
    site = Site(make_jobs(23), page_size=10)
    source = await create_browser_source(db, synthetic_web, site, name=f"js-{mode}", mode=mode)
    services = build_services(db, settings)
    ads_before = synthetic_web.requests.get("ads.synthetic.test", 0)
    try:
        run = await _scan_browser(db, services, source)
    finally:
        await close_services(services)
    assert run["execution_status"] == "extracted_pending_enrichment", run["error_details"]
    assert run["scan_coverage"] == "complete" and run["observed_job_count"] == 23
    found = {r[0] for r in await rows(db, "SELECT external_job_id FROM source_jobs WHERE source_id = :s",
                                      s=source.source_id)}
    assert found == {j.id for j in site.jobs}
    browser = run["performance_metrics"]["browser"]
    # Images, media, fonts, stylesheets and the analytics host never reach the network (Requirement 16.3).
    paths = synthetic_web.paths[source.host]
    assert not [p for p in paths if p.split("?")[0] in ASSETS]
    assert synthetic_web.requests.get("ads.synthetic.test", 0) == ads_before
    assert browser["blocked_requests"].get("image", 0) >= 1 and browser["blocked_requests"].get("blocked_host") == 1
    # Every request the browser sent went through the validating proxy, which forwarded only the fixture host
    # and refused Chromium's own background requests to public hosts (live access is off in tests).
    assert browser["proxy"]["forwarded"] >= 3 and set(browser["proxy"]["hosts"]) == {source.host}
    assert set(browser["proxy"]["refused"]) <= {"live_access_disabled"}
    # Descriptions are static pages here and were read with the HTTP fetcher, one request each.
    assert sum(1 for p in paths if p.startswith("/jobs/")) == 23


async def test_declarative_actions_run_with_caps_and_no_script_action_exists(db, engine, settings,
                                                                             synthetic_web) -> None:
    from pydantic import ValidationError

    from app.config.models import BrowserConfig, SourceConfig
    from app.extraction.http import AccessContext
    from tests.browser_support import browser_parameters

    host = synthetic_web.add("js-actions", Site(make_jobs(14), page_size=5))
    async with engine.begin() as conn:
        await conn.execute(text("INSERT INTO host_limits (domain, max_parallel_requests, minimum_request_interval_ms, "
                                "requests_per_minute) VALUES (:d, 8, 0, 1000000)"), {"d": host})
    parameters = browser_parameters("load_more")
    parameters["browser"]["actions"] = [
        {"action": "goto", "url": "/app/careers"},
        {"action": "wait_for_selector", "selector": "li.job"},
        {"action": "click", "selector": "#load-more"},
        {"action": "scroll_until", "selector": "li.job:nth-of-type(10)", "max_iterations": 40},
        {"action": "extract", "selector": "#jobs"},
    ]
    config = SourceConfig.model_validate({**parameters, "requires_browser": True})
    services = build_services(engine, settings)
    try:
        session = await services["scan"].browser.session(config, AccessContext())
        try:
            body = await session.render_listing(synthetic_web.base(host) + "/app/careers")
        finally:
            await session.close()
    finally:
        await close_services(services)
    # The extract action limits the markup to the listing element; the click loaded a second page.
    assert body.startswith(b"<html><body><li") and body.count(b'class="job"') == 10
    assert session.actions == 5 and session.navigations == 2
    # Only the six declarative actions exist: nothing that evaluates script text can be configured.
    for bad in ({"action": "evaluate", "selector": "body"}, {"action": "click"}, {"action": "select_option",
                                                                                   "selector": "#sort"}):
        with pytest.raises(ValidationError):
            BrowserConfig.model_validate({"actions": [bad]})
    with pytest.raises(ValidationError):  # the document itself can never be blocked
        BrowserConfig.model_validate({"allowed_resource_types": ["script"]})


async def test_javascript_description_pages_and_context_isolation(db, settings, synthetic_web) -> None:
    await reset_database(db)
    site = Site(make_jobs(4), page_size=10, app_descriptions=True, set_cookie=True)
    source = await create_browser_source(db, synthetic_web, site, name="js-describe", render_descriptions=True)
    services = build_services(db, settings)
    try:
        first = await _scan_browser(db, services, source)
        issued_until = synthetic_web.requests[source.host]  # cookies "session=<host>-<n>" with n <= this
        seen_before = len(synthetic_web.cookies.get(source.host, []))
        async with db.begin() as conn:  # scan the same Source again in a new assignment
            await conn.execute(text("UPDATE agent_tasks SET task_status = 'completed' WHERE source_id = :s "
                                    "AND task_status IN ('queued', 'retry_waiting')"), {"s": source.source_id})
        second = await _scan_browser(db, services, source)
    finally:
        await close_services(services)
    assert first["execution_status"] == "extracted_pending_enrichment", first["error_details"]
    descriptions = await rows(db, "SELECT raw_description FROM raw_jobs WHERE source_id = :s", s=source.source_id)
    assert len(descriptions) == 4 and all("Python" in d[0] for d in descriptions)
    assert second["execution_status"] in ("fully_processed", "extracted_pending_enrichment"), second["error_details"]
    # A new context per assignment (Requirement 16.5): the site saw its own cookie within the first assignment,
    # but no cookie issued in the first assignment ever came back in the second one.
    later = synthetic_web.cookies.get(source.host, [])[seen_before:]
    assert seen_before >= 1
    assert all(int(c.rsplit("-", 1)[1]) > issued_until for c in later), (issued_until, later)
    assert await scalar(db, "SELECT count(*) FROM source_jobs WHERE source_id = :s", s=source.source_id) == 4
