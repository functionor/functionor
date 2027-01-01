"""Onboarding (tasks.md, tasks 15.2 and 15.3; Requirements 20.1 to 20.7, 11.2 and 16.4).

Fixture Sources are registered through the API; the Worker_Runtime's website-learning handler probes them,
recommends a type and method, validates the candidate and activates it with its initial full extraction.
"""

from __future__ import annotations

import pytest
from sqlalchemy import text

from tests.browser_support import HAS_BROWSER
from tests.conftest import auth, reset_database
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.onboarding_support import API, learn_until_done, register
from tests.platform_support import platform_site
from tests.scan_support import rows


async def _initial_tasks(db, source_id: str) -> list[str]:  # type: ignore[no-untyped-def]
    found = await rows(db, "SELECT task_type FROM agent_tasks WHERE source_id = :s AND task_status = 'queued'",
                       s=source_id)
    return [r[0] for r in found]


@pytest.mark.parametrize(("platform", "expected_type", "method"), [
    ("greenhouse", 3, "public_api"), ("lever", 1, "public_api"), ("smartrecruiters", 1, "public_api"),
    ("workday", 3, "http_json"), ("oracle_recruiting", 1, "http_json"),
    ("generic_json", 1, "http_json"), ("generic_html", 3, "http_html"), ("json_ld", 1, "json_ld")])
async def test_fixture_sources_are_learned_and_activated(db, api_client, settings, synthetic_web, platform: str,
                                                         expected_type: int, method: str) -> None:
    await reset_database(db)
    site = platform_site(platform, "a", 23 if platform in ("lever", "smartrecruiters", "generic_json") else None)
    if platform in ("lever", "smartrecruiters"):  # several pages, so sorting can matter
        site.page_size = 10
    undocumented = [platform] if platform in ("workday", "oracle_recruiting") else None
    source = await register(api_client, db, synthetic_web, site, name=f"ob-{platform}", undocumented=undocumented)
    row = (await learn_until_done(db, settings, [source["source_id"]]))[source["source_id"]]
    onboarding = row["scan_statistics"]["onboarding"]
    assert row["configuration_status"] == "active", onboarding
    recommendation = onboarding["recommendation"]
    assert (row["extraction_type"], row["extraction_method"]) == (expected_type, method), recommendation
    assert onboarding["validation"]["passed"] is True
    assert onboarding["validation"]["checks"]["listings"] == len(site.jobs)
    assert await _initial_tasks(db, source["source_id"]) == ["initial_full_extraction"]  # Requirement 20.7
    history = row["configuration_history"]
    assert history[-1]["status"] == "active" and history[-1]["reason"] == "onboarding"


async def test_a_verified_updated_since_filter_makes_a_type4_source(db, api_client, settings, synthetic_web) -> None:
    await reset_database(db)
    site = Site(make_jobs(23), page_size=10, sync=True)
    source = await register(api_client, db, synthetic_web, site, name="ob-sync")
    row = (await learn_until_done(db, settings, [source["source_id"]]))[source["source_id"]]
    assert row["configuration_status"] == "active", row["scan_statistics"]["onboarding"]
    assert row["extraction_type"] == 4
    sync = row["extraction_parameters"]["sync"]
    assert sync["kind"] == "updated_since" and sync["param"] == "updated_since" and sync["verified_at"]
    # No verified closure feed: a separate reconciliation schedule exists (Requirement 15.4).
    assert await rows(db, "SELECT reminder_type FROM reminders WHERE source_id = :s",
                      s=source["source_id"]) == [("complete_reconciliation",)]


async def test_page_size_discovery_uses_the_largest_size_the_source_honours(db, api_client, settings,
                                                                           synthetic_web) -> None:
    await reset_database(db)
    site = Site(make_jobs(120), page_size=10, max_page_size=50)
    source = await register(api_client, db, synthetic_web, site, name="ob-size")
    row = (await learn_until_done(db, settings, [source["source_id"]]))[source["source_id"]]
    assert row["scan_statistics"]["onboarding"]["page_size"] == 50
    assert row["extraction_parameters"]["pagination"]["page_size"] == 50


async def test_a_page_with_no_listings_fails_onboarding_without_activation(db, api_client, settings,
                                                                           synthetic_web) -> None:
    await reset_database(db)
    site = Site([], format="html")
    source = await register(api_client, db, synthetic_web, site, name="ob-empty")
    row = (await learn_until_done(db, settings, [source["source_id"]]))[source["source_id"]]
    assert row["configuration_status"] == "failed"
    assert row["configuration_history"][-1]["status"] == "rejected"
    assert await _initial_tasks(db, source["source_id"]) == []


async def test_an_unauthorized_undocumented_adapter_is_not_activated(db, api_client, settings,
                                                                     synthetic_web) -> None:
    await reset_database(db)
    source = await register(api_client, db, synthetic_web, platform_site("workday", "a"), name="ob-wd-gate")
    row = (await learn_until_done(db, settings, [source["source_id"]]))[source["source_id"]]
    assert row["configuration_status"] == "failed"
    assert "undocumented" in row["scan_statistics"]["onboarding"]["problems"][0]
    assert synthetic_web.requests[source["host"]] == 2  # robots.txt and the probe only: no platform API request


@pytest.mark.skipif(not HAS_BROWSER, reason="Playwright or Chromium is not available")
async def test_a_javascript_source_switches_to_the_browser_and_becomes_type5(db, api_client, settings,
                                                                            synthetic_web) -> None:
    await reset_database(db)
    site = Site(make_jobs(14), page_size=5)
    site.app_mode = "load_more"
    source = await register(api_client, db, synthetic_web, site, name="ob-js", path="/app/careers")
    row = (await learn_until_done(db, settings, [source["source_id"]]))[source["source_id"]]
    onboarding = row["scan_statistics"]["onboarding"]
    assert row["configuration_status"] == "active", onboarding
    assert row["requires_browser"] is True and row["extraction_type"] == 5 and row["extraction_method"] == "browser"
    assert row["extraction_parameters"]["scan_strategy"] in (1, 3)
    assert row["extraction_parameters"]["browser"]["load_more_selector"] == "#load-more"
    runs = await rows(db, "SELECT execution_status FROM runs WHERE source_id = :s ORDER BY id", s=source["source_id"])
    # The HTTP probe released the task once (not a retry); the browser phase finished it.
    assert [r[0] for r in runs] == ["released", "fully_processed"]
    retries = await rows(db, "SELECT retry_count FROM agent_tasks WHERE source_id = :s AND task_type = "
                             "'website_learning'", s=source["source_id"])
    assert retries == [(0,)]


async def test_learn_and_validate_endpoints(db, api_client, settings, synthetic_web) -> None:
    await reset_database(db)
    site = Site(make_jobs(8), page_size=5)
    source = await register(api_client, db, synthetic_web, site, name="ob-endpoints")
    await learn_until_done(db, settings, [source["source_id"]])
    learn = await api_client.post(f"{API}/sources/{source['source_id']}:learn", headers=auth("operator"), json={})
    assert learn.status_code == 202 and learn.json()["data"]["task_id"]
    async with db.begin() as conn:  # the initial extraction is not under test here
        await conn.execute(text("UPDATE agent_tasks SET task_status = 'cancelled' WHERE source_id = :s "
                                "AND task_type <> 'website_learning' AND task_status = 'queued'"),
                           {"s": source["source_id"]})
    candidate = {"extraction_type": 3, "extraction_method": "http_json", "pagination_type": "page_number",
                 "extraction_parameters": {"listing": {"url": "/api/jobs", "format": "json", "items_path": "nope",
                                                       "fields": {"title": {"path": "title"}}}}}
    check = await api_client.post(f"{API}/sources/{source['source_id']}:validate", headers=auth("operator"),
                                  json={**candidate, "activate": True})
    assert check.status_code == 202, check.text
    row = (await learn_until_done(db, settings, [source["source_id"]]))[source["source_id"]]
    history = row["configuration_history"]
    rejected = next(e for e in history if e.get("candidate_id") == check.json()["data"]["candidate_id"])
    assert rejected["status"] == "rejected" and rejected["validation_report"]["passed"] is False
    assert row["configuration_status"] == "active" and row["extraction_parameters"]["listing"]["items_path"] == "jobs"
    denied = await api_client.post(f"{API}/sources/{source['source_id']}:validate", headers=auth("read_only"),
                                   json=candidate)
    assert denied.status_code == 403
