"""OpenAI adapter for the Responses API (design.md section 10; Requirements 29.3, 29.4 and 31.10).

Disabled by default: the Enrichment_Service uses it only when ``llm_settings.provider = "openai"``,
``llm_settings.enabled = true`` and ``OPENAI_API_KEY`` is set. The model, the endpoint and the limits come from
``llm_settings``; no model value is written here.

Request: ``POST {endpoint}/responses`` with ``instructions``, one user input message holding the JSON job payload,
``max_output_tokens``, ``store: false`` and ``text.format = {"type": "json_schema", "name", "schema", "strict":
true}`` [Documented]. Response: ``output[].content[]`` items of type ``output_text`` (or ``refusal``),
``status`` and ``incomplete_details.reason`` (``max_output_tokens`` means truncated), and ``usage`` with
``input_tokens``, ``input_tokens_details.cached_tokens`` and ``output_tokens`` [Documented].

Outcome mapping: HTTP 429 is ``rate_limited`` (with ``Retry-After``); an HTTP 400 whose error code is
``context_length_exceeded`` is ``context_limit``; other error responses are ``error``; a timeout or a lost connection
after the request was written is ``uncertain`` (the provider may have processed it); an incomplete response cut
at ``max_output_tokens`` is ``truncated``; a refusal or text that is not JSON is ``error``.
"""

from __future__ import annotations

import json
import logging
from functools import lru_cache
from typing import Any

import httpx

from app.llm.provider import ProviderResult, StructuredRequest, Usage, conservative_tokens

log = logging.getLogger(__name__)
DEFAULT_ENDPOINT = "https://api.openai.com/v1"


@lru_cache(maxsize=4)
def _encoding(name: str) -> Any:
    """The tiktoken encoding, or None when tiktoken or its encoding file is not available (loaded once)."""
    try:
        import tiktoken

        return tiktoken.get_encoding(name)
    except Exception:  # no package, or the encoding file cannot be downloaded (no network)
        return None


def _usage(data: dict[str, Any]) -> Usage | None:
    usage = data.get("usage")
    if not isinstance(usage, dict):
        return None
    details = usage.get("input_tokens_details") or {}
    return Usage(int(usage.get("input_tokens") or 0), int(usage.get("output_tokens") or 0),
                 int(details.get("cached_tokens") or 0))


def _retry_after(headers: httpx.Headers) -> float | None:
    value = headers.get("retry-after")
    try:
        return float(value) if value is not None else None
    except ValueError:
        return None


def parse_response(status_code: int, headers: httpx.Headers, body: bytes) -> ProviderResult:
    """Map one HTTP response of the Responses API to a ``ProviderResult``."""
    request_id = headers.get("x-request-id")
    try:
        data = json.loads(body) if body else {}
    except ValueError:
        data = {}
    if not isinstance(data, dict):
        data = {}
    request_id = request_id or data.get("id")
    usage = _usage(data)
    if status_code == 429:
        return ProviderResult("rate_limited", None, usage, request_id, retry_after_s=_retry_after(headers),
                              error="rate limited (429)")
    if status_code >= 400:
        error = data.get("error") if isinstance(data.get("error"), dict) else {}
        code = str(error.get("code") or error.get("type") or status_code)
        if status_code == 400 and code == "context_length_exceeded":
            return ProviderResult("context_limit", None, usage, request_id, error=code)
        return ProviderResult("error", None, usage, request_id, error=f"HTTP {status_code}: {code}"[:200])
    if data.get("status") == "incomplete":
        reason = (data.get("incomplete_details") or {}).get("reason")
        if reason == "max_output_tokens":
            return ProviderResult("truncated", None, usage, request_id, error="max_output_tokens")
        return ProviderResult("error", None, usage, request_id, error=f"incomplete: {reason}")
    if data.get("status") not in (None, "completed"):
        return ProviderResult("error", None, usage, request_id, error=f"status {data.get('status')}")
    texts, refusal = [], None
    for item in data.get("output") or []:
        if not isinstance(item, dict) or item.get("type") != "message":
            continue
        for part in item.get("content") or []:
            if isinstance(part, dict) and part.get("type") == "output_text":
                texts.append(str(part.get("text") or ""))
            elif isinstance(part, dict) and part.get("type") == "refusal":
                refusal = str(part.get("refusal") or "refused")
    if refusal is not None and not texts:
        return ProviderResult("error", None, usage, request_id, error=f"refusal: {refusal[:150]}")
    try:
        output = json.loads("".join(texts))
    except ValueError:
        return ProviderResult("error", None, usage, request_id, error="output is not JSON")
    if not isinstance(output, dict):
        return ProviderResult("error", None, usage, request_id, error="output is not a JSON object")
    return ProviderResult("ok", output, usage, request_id)


class OpenAIProvider:
    """``LLMProvider`` for the OpenAI Responses API."""

    name = "openai"

    def __init__(self, api_key: str, *, endpoint: str | None = None, client: httpx.AsyncClient | None = None,
                 encoding: str = "o200k_base"):
        self._key = api_key
        self.endpoint = (endpoint or DEFAULT_ENDPOINT).rstrip("/")
        self._client = client
        self._encoding = encoding

    def estimate_tokens(self, text: str, model: str) -> int:
        """tiktoken when its encoding is available locally, otherwise the conservative estimate."""
        encoding = _encoding(self._encoding)
        return len(encoding.encode(text)) if encoding is not None else conservative_tokens(text)

    def body(self, request: StructuredRequest) -> dict[str, Any]:
        return {"model": request.model, "instructions": request.system,
                "input": [{"role": "user", "content": request.user}],
                "max_output_tokens": request.max_output_tokens, "store": False,
                "text": {"format": {"type": "json_schema", "name": request.schema_name, "schema": request.schema,
                                    "strict": True}}}

    async def complete_structured(self, request: StructuredRequest) -> ProviderResult:
        endpoint = (request.endpoint or self.endpoint).rstrip("/")
        client = self._client or httpx.AsyncClient(timeout=request.timeout_s, follow_redirects=False)
        try:
            response = await client.post(f"{endpoint}/responses", json=self.body(request),
                                         headers={"Authorization": f"Bearer {self._key}"}, timeout=request.timeout_s)
        except (httpx.ConnectError, httpx.ConnectTimeout) as exc:  # nothing was sent
            return ProviderResult("error", None, None, error=f"connect failed: {type(exc).__name__}")
        except (httpx.TimeoutException, httpx.RemoteProtocolError, httpx.ReadError) as exc:
            return ProviderResult("uncertain", None, None, error=f"no response after send: {type(exc).__name__}")
        finally:
            if self._client is None:
                await client.aclose()
        return parse_response(response.status_code, response.headers, response.content)
