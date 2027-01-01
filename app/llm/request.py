"""Request builder (design.md section 10, Request format; Requirements 30.5, 30.8 and 31.3).

Instructions and the output schema come from ``llm_output_config.json``. Each job carries the
correlation ID ``c-<llm_call_items.id>`` and its description wrapped in untrusted-content delimiters.
Content can never close its own delimiters: delimiter-like sequences inside it are defused.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from app.config.models import LlmOutputConfig
from app.llm.provider import LLMProvider, StructuredRequest

OPEN = "<<<UNTRUSTED_CONTENT>>>"
CLOSE = "<<<END_UNTRUSTED_CONTENT>>>"
# Listing fields passed as source facts next to the description.
SOURCE_FIELDS = ("external_job_id", "title", "location", "department", "business_unit", "employment_type",
                 "posted_at", "updated_at", "expires_at", "url", "apply_url")


def correlation_id(item_id: int) -> str:
    return f"c-{item_id}"


def defuse(text: str) -> str:
    """Untrusted text cannot imitate a delimiter."""
    return text.replace("<<<", "< < <").replace(">>>", "> > >")


@dataclass(frozen=True)
class ItemInput:
    correlation_id: str
    source_fields: dict[str, Any]
    description_text: str


def source_fields(listing: dict[str, Any]) -> dict[str, Any]:
    return {name: defuse(str(listing[name])) for name in SOURCE_FIELDS if listing.get(name) not in (None, "")}


def job_payload(item: ItemInput) -> dict[str, Any]:
    return {"correlation_id": item.correlation_id, "source_fields": item.source_fields,
            "description_text": f"{OPEN}\n{defuse(item.description_text)}\n{CLOSE}"}


def system_prompt(config: LlmOutputConfig) -> str:
    return "\n\n".join([config.system_instructions, config.extraction_instructions, config.bulk_request_instructions,
                        config.correlation_id_rules, config.missing_information_rules,
                        "Normalization rules: " + json.dumps(config.normalization_rules, sort_keys=True)])


REDUCED_OUTPUT = ("Reduced output: the previous response for this job was cut off. Keep job_description under "
                  "2,000 characters and every other text field under 300 characters; do not leave out any field.")


def build_request(config: LlmOutputConfig, *, model: str, items: list[ItemInput], max_output_tokens: int,
                  timeout_s: float, reduced_output: bool = False) -> StructuredRequest:
    """``reduced_output``: the single-job retry after a truncated response (design.md section 10)."""
    jobs = [job_payload(item) for item in items]
    system = system_prompt(config) + ("\n\n" + REDUCED_OUTPUT if reduced_output else "")
    return StructuredRequest(model=model, system=system,
                             user=json.dumps({"jobs": jobs}, ensure_ascii=False), jobs=jobs,
                             schema=config.output_schema, schema_name=config.schema_version.replace(".", "_"),
                             max_output_tokens=max_output_tokens, timeout_s=timeout_s,
                             correlation_ids=[item.correlation_id for item in items])


def fixed_tokens(provider: LLMProvider, config: LlmOutputConfig, model: str) -> int:
    """Tokens of the instructions and the schema, sent with every request."""
    return provider.estimate_tokens(system_prompt(config) + json.dumps(config.output_schema), model)


def item_tokens(provider: LLMProvider, item: ItemInput, model: str) -> int:
    return provider.estimate_tokens(json.dumps(job_payload(item), ensure_ascii=False), model)
