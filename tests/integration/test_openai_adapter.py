"""The OpenAI adapter against an HTTP mock of the documented Responses API formats (Requirements 29.3, 29.4, 31.10).

No test reaches api.openai.com: every request goes to an ``httpx.MockTransport`` that checks the request against the
documented format and answers with documented response shapes.
"""

from __future__ import annotations

import json
from decimal import Decimal
from typing import Any

import httpx
import pytest
from pydantic import SecretStr
from sqlalchemy import text

from app.agents.handlers import build_services, default_providers
from app.llm.mock import mock_job
from app.llm.openai import OpenAIProvider, parse_response
from app.llm.provider import StructuredRequest
from tests.conftest import make_settings
from tests.enrichment_support import drain
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.scan_support import create_source, rows, scalar, scan

MODEL = "gpt-test-structured"  # a configured model name; the adapter has no model value of its own
PRICES = {"context_window": 128000, "max_output_tokens": 16000, "price_input_per_mtok": 2.5,
          "price_cached_input_per_mtok": 1.25, "price_output_per_mtok": 10}


def _request(**overrides: Any) -> StructuredRequest:
    values = dict(model=MODEL, system="instructions", user=json.dumps({"jobs": []}), jobs=[],
                  schema={"type": "object", "properties": {}, "required": [], "additionalProperties": False},
                  schema_name="job_records_1_0_0", max_output_tokens=4000, timeout_s=5.0,
                  endpoint="https://llm.example.test/v1")
    values.update(overrides)
    return StructuredRequest(**values)


def _message(text_value: str) -> dict[str, Any]:
    return {"type": "message", "role": "assistant", "status": "completed",
            "content": [{"type": "output_text", "text": text_value, "annotations": []}]}


def _completed(output: dict[str, Any], *, cached: int = 0) -> dict[str, Any]:
    return {"id": "resp_test", "object": "response", "status": "completed", "error": None,
            "incomplete_details": None, "output": [_message(json.dumps(output))],
            "usage": {"input_tokens": 1200, "input_tokens_details": {"cached_tokens": cached},
                      "output_tokens": 300, "output_tokens_details": {"reasoning_tokens": 0}, "total_tokens": 1500}}


async def test_the_request_uses_the_responses_api_with_a_strict_json_schema() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json=_completed({"records": []}), headers={"x-request-id": "req_123"})

    provider = OpenAIProvider("sk-test", client=httpx.AsyncClient(transport=httpx.MockTransport(handler)))
    result = await provider.complete_structured(_request())
    (request,) = seen
    body = json.loads(request.content)
    assert str(request.url) == "https://llm.example.test/v1/responses" and request.method == "POST"
    assert request.headers["authorization"] == "Bearer sk-test"
    assert body["model"] == MODEL and body["instructions"] == "instructions" and body["store"] is False
    assert body["input"] == [{"role": "user", "content": json.dumps({"jobs": []})}]
    assert body["max_output_tokens"] == 4000
    assert body["text"]["format"] == {"type": "json_schema", "name": "job_records_1_0_0", "strict": True,
                                      "schema": _request().schema}
    assert result.status == "ok" and result.output_json == {"records": []}
    assert result.provider_request_id == "req_123"
    assert (result.usage.input_tokens, result.usage.output_tokens, result.usage.cached_input_tokens) == (1200, 300, 0)


@pytest.mark.parametrize(("status", "body", "headers", "expected"), [
    (200, {"status": "incomplete", "incomplete_details": {"reason": "max_output_tokens"}, "output": [],
           "usage": {"input_tokens": 10, "output_tokens": 4000}}, {}, "truncated"),
    (429, {"error": {"code": "rate_limit_exceeded", "message": "slow down"}}, {"retry-after": "7"}, "rate_limited"),
    (400, {"error": {"code": "context_length_exceeded", "message": "too long"}}, {}, "context_limit"),
    (400, {"error": {"code": "invalid_request_error", "message": "bad"}}, {}, "error"),
    (500, {"error": {"message": "server error"}}, {}, "error"),
    (401, {"error": {"code": "invalid_api_key"}}, {}, "error"),
    (200, {"status": "completed", "output": [{"type": "message", "content": [{"type": "refusal",
                                                                             "refusal": "no"}]}]}, {}, "error"),
    (200, {"status": "completed", "output": [_message("{not json")]}, {}, "error"),
    (200, {"status": "failed", "output": []}, {}, "error"),
])
def test_documented_responses_map_to_the_failure_classes(status: int, body: dict[str, Any], headers: dict[str, str],
                                                         expected: str) -> None:
    result = parse_response(status, httpx.Headers(headers), json.dumps(body).encode())
    assert result.status == expected
    if expected == "rate_limited":
        assert result.retry_after_s == 7
    if expected == "truncated":
        assert result.usage.output_tokens == 4000  # usage is recorded even for a failed request


async def test_a_lost_connection_after_sending_is_uncertain_and_a_refused_connection_is_an_error() -> None:
    def timeout(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("read timed out", request=request)

    def refused(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    for handler, expected in ((timeout, "uncertain"), (refused, "error")):
        provider = OpenAIProvider("sk-test", client=httpx.AsyncClient(transport=httpx.MockTransport(handler)))
        assert (await provider.complete_structured(_request())).status == expected


async def test_the_adapter_is_disabled_by_default(db, settings) -> None:
    assert "openai" not in default_providers(settings)  # no key in the test settings
    keyed = make_settings(settings.database_url.get_secret_value(), openai_api_key=SecretStr("sk-test"))
    assert isinstance(default_providers(keyed)["openai"], OpenAIProvider)
    services = build_services(db, keyed)
    try:
        values = await services["config"].get()
        assert values.llm_settings.provider == "mock" and values.llm_settings.enabled is False
        enrichment = services["enrichment"]
        assert enrichment.provider_for(values.llm_settings).name == "mock"
        paid = values.llm_settings.model_copy(update={"provider": "openai"})
        assert enrichment.provider_for(paid) is None  # configured but not enabled: never called
    finally:
        await services["scan"].fetcher.aclose()


async def test_enrichment_through_the_adapter_stores_versions_usage_and_cost(db, scan_services, settings,
                                                                             synthetic_web) -> None:
    calls: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        assert body["text"]["format"]["strict"] is True and body["model"] == MODEL
        jobs = json.loads(body["input"][0]["content"])["jobs"]
        calls.append(body)
        records = [{"correlation_id": job["correlation_id"], "extraction_status": "ok", "job": mock_job(job)}
                   for job in jobs]
        return httpx.Response(200, json=_completed({"records": records}, cached=200),
                              headers={"x-request-id": f"req_{len(calls)}"})

    source = await create_source(db, synthetic_web, Site(make_jobs(3)))
    await scan(db, scan_services, source)
    async with db.begin() as conn:
        await conn.execute(text("""
            UPDATE system_config SET llm_settings = llm_settings || jsonb_build_object(
                'provider', 'openai', 'enabled', true, 'model', CAST(:m AS text),
                'endpoint', 'https://llm.example.test/v1',
                'models', (llm_settings -> 'models') || jsonb_build_object(CAST(:m AS text), CAST(:p AS jsonb))),
                configuration_version = configuration_version + 1"""), {"m": MODEL, "p": json.dumps(PRICES)})
    provider = OpenAIProvider("sk-test", client=httpx.AsyncClient(transport=httpx.MockTransport(handler)))
    services = build_services(db, settings, providers={"openai": provider})
    try:
        await drain(db, services, workers=1)
    finally:
        await services["scan"].fetcher.aclose()
    assert len(calls) == 1 and len(json.loads(calls[0]["input"][0]["content"])["jobs"]) == 3
    assert await scalar(db, "SELECT count(*) FROM job_versions") == 3
    call = (await rows(db, "SELECT provider, model, request_status, provider_request_id, input_tokens, output_tokens, "
                           "cached_input_tokens, estimated_cost FROM llm_calls"))[0]
    # cost from the configured prices: (1200 - 200) x 2.5 + 200 x 1.25 + 300 x 10 per million tokens
    assert call == ("openai", MODEL, "succeeded", "req_1", 1200, 300, 200, Decimal("0.005750"))
