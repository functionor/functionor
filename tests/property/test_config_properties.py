"""Feature: job-monitoring-framework, Properties 20, 21 and 22.

Property 20 (effective configuration merge) validates Requirement 10.5.
Property 21 (invalid configuration is never activated) validates Requirements 6.5, 6.6 and 10.3.
Property 22 (configured pricing) validates Requirements 6.4 and 32.6.
"""

from __future__ import annotations

import json
import pathlib
import shutil
from decimal import Decimal

import pytest
from hypothesis import given
from hypothesis import strategies as st
from sqlalchemy import text

from app.config.merge import deep_merge, effective_source_config, source_defaults
from app.config.models import ModelLimits
from app.config.shared import LLM_FILE, WEBSITE_FILE, SharedConfigStore, load_shared_config
from app.config.system_config import InvalidConfiguration, load_system_config, update_system_config
from app.llm.cost import estimate_cost
from tests.conftest import ROOT, reset_database

SHARED = load_shared_config(ROOT / "configurations").website

_page_size = st.integers(1, 500)
_listing_override = st.fixed_dictionaries(
    {"url": st.sampled_from(["/api/jobs", "/careers", "/jobs.json"])},
    optional={"query": st.dictionaries(st.sampled_from(["lang", "team"]), st.sampled_from(["en", "eng"]), max_size=2)},
)


@st.composite
def _parameters(draw):  # type: ignore[no-untyped-def]
    method = draw(st.sampled_from(["http_json", "http_html", "public_api"]))
    fields = {"title": {"path": "title"} if method != "http_html" else {"css": ".title"},
              "url": {"path": "url"} if method != "http_html" else {"css": "a", "attr": "href"}}
    listing = {**draw(_listing_override), "fields": fields}
    listing["items_path" if method != "http_html" else "item_selector"] = "jobs" if method != "http_html" else ".job"
    params = {"listing": listing,
              "pagination": {"page_size": draw(_page_size), "concurrency": draw(st.integers(1, 10))},
              "boilerplate": draw(st.lists(st.sampled_from(["Apply now", "Equal opportunity employer"]), max_size=2))}
    return method, draw(st.sampled_from(["page_number", "offset_limit"])), params


@given(case=_parameters())
def test_effective_configuration_is_defaults_overlaid_with_overrides(case) -> None:  # type: ignore[no-untyped-def]
    method, pagination_type, params = case
    effective = effective_source_config(SHARED, method, pagination_type, params)
    expected = deep_merge(source_defaults(SHARED, method, pagination_type), params)
    dumped = effective.model_dump(exclude_unset=True)
    assert dumped["listing"]["url"] == expected["listing"]["url"]
    assert dumped["listing"]["format"] == expected["listing"]["format"]
    assert dumped["pagination"]["type"] == pagination_type
    assert dumped["pagination"]["page_size"] == params["pagination"]["page_size"]
    assert dumped["pagination"]["concurrency"] == params["pagination"]["concurrency"]
    assert effective.boilerplate == params["boilerplate"]
    # Overrides win, untouched defaults survive.
    if pagination_type == "page_number":
        assert effective.pagination.page_param == "page"


_invalid_changes = st.one_of(
    st.builds(lambda n: {"max_agents": n}, st.integers(-100, -1)),
    st.builds(lambda n: {"min_agents": 51 + n}, st.integers(0, 50)),
    st.builds(lambda n: {"llm_batch_size": n}, st.one_of(st.integers(-5, 0), st.integers(101, 500))),
    st.builds(lambda n: {"cpu_threshold": n}, st.integers(101, 1000)),
    st.just({"heartbeat_interval": "200 seconds"}),
    st.builds(lambda m: {"llm_settings": {"model": m}}, st.text("xyz", min_size=3, max_size=8)),
    st.builds(lambda b: {"daily_llm_token_budget": b}, st.integers(-10**6, -1)),
    st.just({"runtime_settings": {"claim_batch_size": 0}}),
    st.just({"configuration_version": 99}),
    st.just({"no_such_setting": 1}),
)


@given(change=_invalid_changes, valid_max=st.integers(1, 400))
async def test_invalid_updates_are_rejected_and_versions_increase(engine, change, valid_max: int) -> None:
    await reset_database(engine)
    async with engine.begin() as conn:
        before = await load_system_config(conn)
    with pytest.raises(InvalidConfiguration):
        async with engine.begin() as conn:
            await update_system_config(conn, change)
    async with engine.begin() as conn:
        unchanged = await load_system_config(conn)
        assert unchanged == before
        accepted = await update_system_config(conn, {"max_agents": valid_max})
    assert accepted.configuration_version == before.configuration_version + 1
    assert accepted.max_agents == valid_max


def _copy_configs(tmp_path: pathlib.Path) -> pathlib.Path:
    for name in (WEBSITE_FILE, LLM_FILE):
        shutil.copy(ROOT / "configurations" / name, tmp_path / name)
    return tmp_path


@given(breakage=st.sampled_from(["not json", "missing_key", "wrong_type", "loose_schema", "extra_field"]))
def test_invalid_shared_files_keep_the_last_valid_version(tmp_path_factory, breakage: str) -> None:
    directory = _copy_configs(tmp_path_factory.mktemp("cfg"))
    store = SharedConfigStore(directory)
    original = store.current
    target = directory / (LLM_FILE if breakage in ("loose_schema", "extra_field") else WEBSITE_FILE)
    data = json.loads(target.read_text())
    if breakage == "not json":
        target.write_text("{ broken")
    else:
        if breakage == "missing_key":
            data.pop("runtime_defaults")
        elif breakage == "wrong_type":
            data["runtime_defaults"]["max_pages"] = "many"
        elif breakage == "loose_schema":
            data["output_schema"]["properties"]["records"]["items"]["additionalProperties"] = True
        else:
            data["field_definitions"]["unexpected_field"] = {"type": "text"}
        target.write_text(json.dumps(data))
    assert store.reload_if_changed() is False
    assert store.current is original and store.last_error
    # A valid change is accepted afterwards.
    shutil.copy(ROOT / "configurations" / target.name, target)
    data = json.loads(target.read_text())
    data["config_version"] = "1.0.1"
    target.write_text(json.dumps(data))
    assert store.reload_if_changed() is True and store.last_error is None


_price = st.decimals(min_value=0, max_value=100, places=4, allow_nan=False, allow_infinity=False)
_tokens = st.integers(0, 5_000_000)


@given(pin=_price, pcached=_price, pout=_price, inp=_tokens, out=_tokens, cached=_tokens)
def test_cost_follows_configured_prices(pin, pcached, pout, inp: int, out: int, cached: int) -> None:
    limits = ModelLimits(context_window=128000, max_output_tokens=16000, price_input_per_mtok=pin,
                         price_cached_input_per_mtok=pcached, price_output_per_mtok=pout)
    cached = min(cached, inp)
    expected = (Decimal(inp - cached) * pin + Decimal(cached) * pcached + Decimal(out) * pout) / Decimal(10**6)
    assert abs(estimate_cost(limits, inp, out, cached) - expected) <= Decimal("0.0000005")


def test_no_price_constants_in_source_code() -> None:
    """AC-48: pricing lives only in system_config.llm_settings."""
    import re

    assignment = re.compile(r"price_\w*_per_mtok[\"']?\s*[:=]\s*(?:Decimal\()?[\"']?\d")
    offenders = [str(path) for path in (ROOT / "app").rglob("*.py") if assignment.search(path.read_text())]
    assert offenders == []


async def test_running_cache_sees_a_new_max_agents_value(engine) -> None:
    from app.config.system_config import SystemConfigCache

    await reset_database(engine)
    cache = SystemConfigCache(engine, reload_interval_s=0.0)
    assert (await cache.get()).max_agents == 50
    async with engine.begin() as conn:
        await update_system_config(conn, {"max_agents": 100})
    assert (await cache.get()).max_agents == 100
    async with engine.connect() as conn:
        version = (await conn.execute(text("SELECT configuration_version FROM system_config"))).scalar_one()
    assert version == 2
