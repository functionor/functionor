"""Platform fixture Sources (tests/fixtures/platforms.py): one helper per adapter and variant."""

from __future__ import annotations

from typing import Any

from sqlalchemy import text

from tests import factories
from tests.fixtures.synthetic_site import Site, SyntheticJob, make_jobs
from tests.scan_support import ScanSource, html_parameters, json_parameters

OPTIONS = {"greenhouse": {"board": "acme"}, "lever": {"site": "acme"}, "smartrecruiters": {"company": "Acme"},
           "workday": {"tenant": "acme", "site": "External"}, "oracle_recruiting": {"site": "CX_1"}}
METHOD = {"greenhouse": "public_api", "lever": "public_api", "smartrecruiters": "public_api", "workday": "http_json",
          "oracle_recruiting": "http_json", "generic_json": "http_json", "generic_html": "http_html",
          "json_ld": "json_ld"}
# Variant b of the paginated platforms lists more jobs than fit on one page.
JOBS = {("lever", "b"): 25, ("smartrecruiters", "b"): 25, ("workday", "b"): 45, ("oracle_recruiting", "b"): 60}
PAGE_SIZE = {("lever", "b"): 10, ("smartrecruiters", "b"): 10}
GENERIC_PAGINATION = {"a": "page_number", "b": "cursor", "c": "next_link"}


def platform_site(platform: str, variant: str, count: int | None = None) -> Site:
    jobs: list[SyntheticJob] = make_jobs(count if count is not None else JOBS.get((platform, variant), 12),
                                         prefix=f"{platform[:2].upper()}{variant}")
    if platform == "generic_json":
        return Site(jobs, page_size=5, pagination=GENERIC_PAGINATION[variant])
    if platform == "generic_html":
        return Site(jobs, format="html", page_size=5, variant=variant)
    if platform == "json_ld":
        return Site(jobs, format="json_ld", page_size=5, variant=variant)
    return Site(jobs, page_size=10, platform=platform, variant=variant, platform_options=dict(OPTIONS[platform]))


def adapter_parameters(platform: str, variant: str, base: str) -> dict[str, Any]:
    """Source parameters for a platform fixture, as an administrator (or onboarding) would record them."""
    if platform == "generic_json":
        return json_parameters(5, pagination=GENERIC_PAGINATION[variant])
    if platform == "generic_html":
        if variant == "a":
            parameters = html_parameters()
            parameters["listing"]["fields"].pop("updated_at")
            return parameters
        selector, link, where, ident = {"b": ("tr.posting", "a.job-link", "td.where", "data-req"),
                                        "c": ("div.card", "a", "p.meta", None)}[variant]
        fields: dict[str, Any] = {"title": {"css": link}, "url": {"css": link, "attr": "href"},
                                  "location": {"css": where}}
        if ident:
            fields["external_job_id"] = {"attr": ident}
        return {"listing": {"url": "/careers", "format": "html", "item_selector": selector,
                            "total_selector": "#total", "fields": fields},
                "pagination": {"type": "next_link", "next_link_selector": "a[rel=next]"},
                "description": {"source": "page", "url_field": "url", "format": "html", "selector": "#description"}}
    if platform == "json_ld":
        return {"listing": {"url": "/careers", "format": "json_ld",
                            "fields": {"external_job_id": {"path": "identifier.value"}, "title": {"path": "title"},
                                       "url": {"path": "url"}, "posted_at": {"path": "datePosted"},
                                       "location": {"path": "jobLocation.address.addressLocality"},
                                       "description": {"path": "description"}}},
                "pagination": {"type": "next_link", "next_link_selector": "a[rel=next]"},
                "description": {"source": "listing"}}
    options = {"name": platform, **OPTIONS[platform], "api_base": base}
    if (platform, variant) in PAGE_SIZE:
        options["page_size"] = PAGE_SIZE[(platform, variant)]
    return {"adapter": options}


async def create_platform_source(engine: Any, web: Any, platform: str, variant: str, *, name: str,
                                 count: int | None = None, authorized: bool = True) -> ScanSource:
    site = platform_site(platform, variant, count)
    host = web.add(name, site)
    parameters = adapter_parameters(platform, variant, web.base(host))
    async with engine.begin() as conn:
        company_id = await factories.company(conn)
        source_id = await factories.source(conn, company_id, web.base(host) + "/careers", extraction_type=3,
                                           extraction_method=METHOD[platform], extraction_parameters=parameters)
        if authorized and platform in ("workday", "oracle_recruiting"):
            await conn.execute(text("UPDATE career_sources SET access_policy = jsonb_build_object("
                                    "'undocumented_adapters', jsonb_build_array(CAST(:p AS text))) WHERE id = :s"),
                               {"p": platform, "s": source_id})
        await conn.execute(text(
            "INSERT INTO host_limits (domain, max_parallel_requests, minimum_request_interval_ms, requests_per_minute) "
            "VALUES (:d, 8, 0, 1000000) ON CONFLICT (domain) DO NOTHING"), {"d": host})
    return ScanSource(company_id, source_id, host, site)
