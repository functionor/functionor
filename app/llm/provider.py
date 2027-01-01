"""The provider-independent LLM interface (design.md section 10, Requirements 29.1, 29.4 and 29.5).

The Enrichment_Service talks only to ``LLMProvider``. Adapters (the default ``MockProvider``, the
OpenAI adapter of task 18.3, and later Anthropic or Gemini adapters) translate a ``StructuredRequest``
into their own API and report the outcome as a ``ProviderResult``.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Any, Literal, Protocol

ResultStatus = Literal["ok", "truncated", "context_limit", "rate_limited", "error", "uncertain"]


@dataclass(frozen=True)
class Usage:
    input_tokens: int
    output_tokens: int
    cached_input_tokens: int = 0


@dataclass
class StructuredRequest:
    """One provider request: instructions, the untrusted job payload and the strict output schema."""

    model: str
    system: str
    user: str  # JSON text of {"jobs": [...]}
    jobs: list[dict[str, Any]]
    schema: dict[str, Any]
    schema_name: str
    max_output_tokens: int
    timeout_s: float
    correlation_ids: list[str] = field(default_factory=list)
    endpoint: str | None = None  # llm_settings.endpoint; None: the adapter's documented default


@dataclass
class ProviderResult:
    status: ResultStatus
    output_json: dict[str, Any] | None
    usage: Usage | None
    provider_request_id: str | None = None
    retry_after_s: float | None = None
    error: str | None = None


class LLMProvider(Protocol):
    name: str

    async def complete_structured(self, request: StructuredRequest) -> ProviderResult: ...

    def estimate_tokens(self, text: str, model: str) -> int: ...


def conservative_tokens(text: str) -> int:
    """Fallback estimate when no tokenizer is available: characters / 3, plus 10 percent."""
    return math.ceil(len(text) / 3 * 1.1)
