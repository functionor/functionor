"""Helpers for Type 5 (browser) tests: JavaScript-only synthetic Sources and their extraction parameters."""

from __future__ import annotations

from typing import Any

from sqlalchemy import text

from app.extraction.browser import browser_available
from tests import factories
from tests.fixtures.synthetic_site import Site
from tests.scan_support import ScanSource

BROWSER_PAGINATION = {"load_more": "load_more", "next_button": "next_link", "scroll": "infinite_scroll"}


def browser_parameters(mode: str = "load_more", *, strategy: int = 3, render_descriptions: bool = False,
                       allowed: list[str] | None = None) -> dict[str, Any]:
    """Parameters for ``/app/careers`` of the synthetic site, rendered in ``mode``."""
    browser: dict[str, Any] = {"ready_selector": "#total:not(:empty)", "settle_ms": 50, "blocked_hosts": ["ads.synthetic.test"],
                               "render_descriptions": render_descriptions, "max_iterations": 100}
    if allowed is not None:
        browser["allowed_resource_types"] = allowed
    if mode == "load_more":
        browser["load_more_selector"] = "#load-more"
    elif mode == "next_button":
        browser["next_button_selector"] = "#next:not([disabled])"
    else:
        browser["end_selector"] = "#end"
    if render_descriptions:
        browser["description_ready_selector"] = "#description"
    pagination: dict[str, Any] = {"type": BROWSER_PAGINATION[mode]}
    if mode == "next_button":
        pagination["next_link_selector"] = "#next"
    return {
        "scan_strategy": strategy,
        "listing": {"url": "/app/careers", "format": "html", "item_selector": "li.job", "total_selector": "#total",
                    "fields": {"external_job_id": {"attr": "data-id"}, "title": {"css": "a.title"},
                               "url": {"css": "a.title", "attr": "href"}, "location": {"css": "span.location"},
                               "posted_at": {"css": "time.posted", "attr": "datetime"}}},
        "pagination": pagination,
        "description": {"source": "page", "url_field": "url", "format": "html", "selector": "#description"},
        "browser": browser,
    }


async def create_browser_source(engine: Any, web: Any, site: Site, *, name: str, mode: str = "load_more",
                                strategy: int = 3, render_descriptions: bool = False,
                                allowed: list[str] | None = None) -> ScanSource:
    site.app_mode = mode
    host = web.add(name, site)
    parameters = browser_parameters(mode, strategy=strategy, render_descriptions=render_descriptions,
                                    allowed=allowed)
    async with engine.begin() as conn:
        company_id = await factories.company(conn)
        source_id = await factories.source(conn, company_id, web.base(host) + "/careers", extraction_type=5,
                                           extraction_method="browser", extraction_parameters=parameters,
                                           configuration_version=1)
        if strategy in (1, 2):
            await conn.execute(text("UPDATE career_sources SET sorting_verified = true WHERE id = :s"),
                               {"s": source_id})
        await conn.execute(text(
            "INSERT INTO host_limits (domain, max_parallel_requests, minimum_request_interval_ms, requests_per_minute) "
            "VALUES (:d, 8, 0, 1000000) ON CONFLICT (domain) DO NOTHING"), {"d": host})
    return ScanSource(company_id, source_id, host, site)


HAS_BROWSER = browser_available()
