"""Feature: job-monitoring-framework, Property 62 (onboarding part).
Property 62 (onboarding and repair activation invariant) validates Requirements 20.1, 20.4, 20.5, 20.6, 21.5 and
21.6. The manual rollback part is added with task 22.5.

Each example registers a Source through the API and applies a random sequence of configuration changes:
validation requests with a passing or failing candidate (activating or not), manual assignments with valid or
invalid parameters, and learning runs. After every step the active configuration is one that passed validation.
"""

from __future__ import annotations

import itertools
from typing import Any

from hypothesis import given
from hypothesis import strategies as st
from sqlalchemy import text

from app.agents.handlers import build_services, close_services
from app.onboarding.learning import run_learning
from app.queue.claim import claim_monitoring_tasks
from tests.conftest import auth, reset_database
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.onboarding_support import API, register
from tests.scan_support import context, json_parameters

_names = (f"act{n}" for n in itertools.count())
GOOD = {"extraction_type": 3, "extraction_method": "http_json", "pagination_type": "page_number",
        "extraction_parameters": json_parameters(5)}
BAD = {"extraction_type": 3, "extraction_method": "http_json", "pagination_type": "page_number",
       "extraction_parameters": {**json_parameters(5), "listing": {**json_parameters(5)["listing"],
                                                                   "items_path": "missing"}}}
STEPS = st.lists(st.sampled_from(["validate_good", "validate_good_activate", "validate_bad_activate", "manual_good",
                                  "manual_invalid", "learn"]), min_size=1, max_size=4)


async def _run_learning_tasks(db: Any, services: dict[str, Any]) -> None:
    """Run every claimable learning task of the test, one after the other."""
    for _ in range(6):
        claims = await claim_monitoring_tasks(db, ["p62/1/0"], instance_id="p62/1", supported_types=["website_learning"])
        if not claims:
            return
        ctx = context(db, services, claims[0])
        try:
            await run_learning(ctx)
        finally:
            ctx.worker.finish()


async def _state(db: Any, source_id: str) -> dict[str, Any]:
    async with db.connect() as conn:
        row = dict((await conn.execute(text("SELECT * FROM career_sources WHERE id = :s"),
                                       {"s": source_id})).mappings().one())
        row["cache_versions"] = sorted({v for (v,) in (await conn.execute(text(
            "SELECT configuration_version FROM page_cache WHERE source_id = :s"), {"s": source_id})).all()})
        row["initial_tasks"] = (await conn.execute(text(
            "SELECT count(*) FROM agent_tasks WHERE source_id = :s AND task_type = 'initial_full_extraction'"),
            {"s": source_id})).scalar_one()
    return row


@given(steps=STEPS)
async def test_only_validated_configurations_become_active(db, api_client, settings, synthetic_web,
                                                           steps: list[str]) -> None:
    await reset_database(db)
    source = await register(api_client, db, synthetic_web, Site(make_jobs(7), page_size=5), name=next(_names))
    source_id = source["source_id"]
    services = build_services(db, settings)
    versions_seen: list[int] = []
    try:
        await _run_learning_tasks(db, services)  # the registration's learning task
        for step in steps:
            before = await _state(db, source_id)
            async with db.begin() as conn:  # a cached page of the current version, to see incompatible rows go
                await conn.execute(text("""
                    INSERT INTO page_cache (source_id, configuration_version, request_key, page_identifier, page_hash,
                                            expires_at)
                    VALUES (:s, :v, :k, 'page=1', 'h', now() + interval '1 day')
                    ON CONFLICT DO NOTHING"""), {"s": source_id, "v": before["configuration_version"],
                                                  "k": f"k{before['configuration_version']}"})
            if step.startswith("validate"):
                body = {**(GOOD if "good" in step else BAD), "activate": step.endswith("activate")}
                response = await api_client.post(f"{API}/sources/{source_id}:validate", headers=auth("operator"),
                                                 json=body)
                assert response.status_code == 202, response.text
                await _run_learning_tasks(db, services)
            elif step.startswith("manual"):
                body = GOOD if step == "manual_good" else {**GOOD, "extraction_parameters": {"listing": {}}}
                response = await api_client.put(f"{API}/sources/{source_id}/extraction", headers=auth(), json=body)
                assert response.status_code == (200 if step == "manual_good" else 422), response.text
            else:
                response = await api_client.post(f"{API}/sources/{source_id}:learn", headers=auth("operator"),
                                                 json={})
                assert response.status_code == 202, response.text
                await _run_learning_tasks(db, services)
            after = await _state(db, source_id)
            history = after["configuration_history"]
            active = [e for e in history if e.get("status") == "active"]
            if after["configuration_status"] == "active":
                # The active configuration is the last activated snapshot, and it passed validation.
                assert active and active[-1]["version"] == after["configuration_version"]
                assert after["extraction_parameters"] == active[-1]["snapshot"]["extraction_parameters"]
                report = active[-1]["validation_report"]
                assert report.get("schema") == "passed" and report.get("passed", True) is True
                # Activation deleted every cached page of an earlier configuration version (Requirement 17.8).
                assert set(after["cache_versions"]) <= {after["configuration_version"]}
                # A new Source got its initial complete extraction (Requirement 20.7).
                assert after["initial_tasks"] >= 1
            # A rejected candidate never became active, and nothing is left pending after the learning runs.
            assert not any(e.get("status") == "pending_validation" for e in history)
            for entry in history:
                if entry.get("status") == "rejected":
                    assert entry.get("validation_report", {}).get("passed") is False
            assert (after["extraction_parameters"].get("listing") or {}).get("items_path") != "missing"  # never BAD
            # Versions only ever grow.
            versions_seen.append(after["configuration_version"])
            assert versions_seen == sorted(versions_seen)
            if after["configuration_version"] > before["configuration_version"]:
                assert after["configuration_version"] == before["configuration_version"] + 1
    finally:
        await close_services(services)
