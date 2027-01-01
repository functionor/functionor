"""AI-assisted configuration learning (tasks.md, task 15.3; Requirements 20.4 to 20.6 and 11.7).

The page has no structure that the deterministic inference recognises, so learning asks the (mock) LLM for a
declarative configuration. Learning is disabled by default; when enabled, the call goes through the Budget_Guard,
and a proposal that contains script text is rejected while a declarative one is validated and activated.
"""

from __future__ import annotations

from typing import Any

from sqlalchemy import text

from app.agents.handlers import build_services, close_services
from app.llm.mock import MockProvider, MockScript
from tests.conftest import reset_database
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.onboarding_support import learn_until_done, register
from tests.scan_support import rows

VALID = {"extraction_method": "http_html",
         "listing": {"url": "/careers", "format": "html", "item_selector": "ul.plain li",
                     "fields": {"title": {"css": "a"}, "url": {"css": "a", "attr": "href"}, "location": {"css": "em"}}},
         "pagination": {"type": "none"},
         "description": {"source": "page", "url_field": "url", "format": "html", "selector": "#description"}}
WITH_SCRIPT = {**VALID, "browser": {"actions": [{"action": "goto", "url": "javascript:fetch('/steal?c='+document.cookie)"}]}}
WITH_CODE = {**VALID, "listing": {**VALID["listing"], "item_selector": "li[x=eval(atob('YQ=='))]"}}


async def _enable_learning(db: Any, enabled: bool = True) -> None:
    async with db.begin() as conn:
        await conn.execute(text("UPDATE system_config SET llm_settings = llm_settings || jsonb_build_object("
                                "'learning_enabled', CAST(:e AS boolean)), configuration_version = "
                                "configuration_version + 1"), {"e": enabled})


async def _learn_with(db: Any, settings: Any, web: Any, api_client: Any, name: str, proposals: list[dict[str, Any]]):
    site = Site(make_jobs(6), format="html", page_size=50, variant="plain")
    source = await register(api_client, db, web, site, name=name)
    mock = MockProvider(MockScript(learning=[dict(p) for p in proposals]))
    services = build_services(db, settings, providers={"mock": mock})
    try:
        row = (await learn_until_done(db, settings, [source["source_id"]], services=services))[source["source_id"]]
    finally:
        await close_services(services)
    return source, row, mock


async def test_learning_is_disabled_by_default(db, api_client, settings, synthetic_web) -> None:
    await reset_database(db)
    source, row, mock = await _learn_with(db, settings, synthetic_web, api_client, "ai-off", [VALID])
    assert row["scan_statistics"]["onboarding"]["ai"] == {"ai": "disabled"}
    assert row["configuration_status"] == "failed" and mock.requests == []
    assert await rows(db, "SELECT count(*) FROM llm_calls") == [(0,)]


async def test_a_proposal_with_script_text_is_rejected(db, api_client, settings, synthetic_web) -> None:
    await reset_database(db)
    await _enable_learning(db)
    for name, proposal, label in (("ai-js", WITH_SCRIPT, "javascript URL"), ("ai-code", WITH_CODE, "code call")):
        source, row, mock = await _learn_with(db, settings, synthetic_web, api_client, name, [proposal])
        onboarding = row["scan_statistics"]["onboarding"]
        assert row["configuration_status"] == "failed", onboarding
        assert any(label in p for p in onboarding["problems"]), onboarding["problems"]
        assert len(mock.requests) == 1 and "UNTRUSTED_CONTENT" in mock.requests[0].user
        # Nothing of the proposal ran: no request other than the probe reached the site.
        assert [p for p in synthetic_web.paths[source["host"]] if not p.startswith(("/robots.txt", "/careers"))] == []
    calls = await rows(db, "SELECT purpose, request_status FROM llm_calls ORDER BY id")
    assert calls == [("website_learning", "succeeded")] * 2  # both calls went through the Budget_Guard


async def test_a_declarative_proposal_is_validated_and_activated(db, api_client, settings, synthetic_web) -> None:
    await reset_database(db)
    await _enable_learning(db)
    source, row, mock = await _learn_with(db, settings, synthetic_web, api_client, "ai-ok", [VALID])
    onboarding = row["scan_statistics"]["onboarding"]
    assert row["configuration_status"] == "active", onboarding
    assert onboarding["candidate"]["source"] == "ai" and onboarding["validation"]["passed"] is True
    assert row["extraction_parameters"]["listing"]["item_selector"] == "ul.plain li"
    assert await rows(db, "SELECT task_type FROM agent_tasks WHERE source_id = :s AND task_status = 'queued'",
                      s=source["source_id"]) == [("initial_full_extraction",)]
    assert await rows(db, "SELECT purpose, request_status FROM llm_calls") == [("website_learning", "succeeded")]
