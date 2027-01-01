"""MockProvider: the default LLM_Provider for development and tests (Requirement 29.2).

It builds deterministic records from each job's source fields and description, with no network
access and no cost. Tests script it per call (``error``, ``rate_limited``, ``truncated``,
``context_limit``, ``timeout``, ``uncertain``, ``late``) and per job (``invalid``, ``invalid_schema``, ``missing``,
``duplicate``, ``conflict``), and can add records with unknown correlation IDs. Records are returned
in reverse order by default, so that nothing can depend on array position.
"""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from app.llm.provider import ProviderResult, StructuredRequest, Usage, conservative_tokens
from app.llm.request import CLOSE, OPEN, REDUCED_OUTPUT

_SALARY = re.compile(r"\b([A-Z]{3})\s*([\d,]+(?:\.\d+)?)\s*(?:to|-|–)\s*([\d,]+(?:\.\d+)?)\s*(?:per\s+)?"
                     r"(hour|day|week|month|year)?")
_SINGLE_SALARY = re.compile(r"\bSalary:\s*([A-Z]{3})\s*([\d,]+(?:\.\d+)?)\s*(?:per\s+)?(hour|day|week|month|year)?")
_EXPERIENCE = re.compile(r"(?i)(\d+)\s*\+?\s*years?")
_SKILL = re.compile(r"(?i:experience with|years of)\s+([A-Z][A-Za-z0-9+#.]*)")
_DEGREE = re.compile(r"(?i)degree in ([A-Za-z ]+?)(?:[.<,\n]|$)")
_EMPLOYMENT = ("full_time", "part_time", "contract", "temporary", "internship", "apprenticeship", "freelance", "other")


def job_key(job: dict[str, Any]) -> str:
    fields = job.get("source_fields", {})
    return str(fields.get("external_job_id") or fields.get("title") or job.get("correlation_id"))


@dataclass
class MockScript:
    """What the mock returns. Outcomes are consumed in order; an exhausted list means ``ok``."""

    calls: list[str] = field(default_factory=list)
    jobs: dict[str, list[str]] = field(default_factory=dict)
    unknown_records: int = 0
    reverse: bool = True
    delay_s: float = 0.0
    key: Callable[[dict[str, Any]], str] = job_key
    learning: list[dict[str, Any]] = field(default_factory=list)  # configurations returned to learning requests
    # Output-size emulation: a response for more than ``max_jobs_per_response`` jobs is truncated, and so is any
    # response that contains a job of ``oversized`` ("always", or "unless_reduced": fine with reduced output).
    max_jobs_per_response: int | None = None
    oversized: dict[str, str] = field(default_factory=dict)

    def next_call(self) -> str:
        return self.calls.pop(0) if self.calls else "ok"

    def next_for(self, job: dict[str, Any]) -> str:
        queue = self.jobs.get(self.key(job))
        return queue.pop(0) if queue else "ok"


def _number(text: str) -> float:
    value = float(text.replace(",", ""))
    return int(value) if value.is_integer() else value


def mock_job(job: dict[str, Any]) -> dict[str, Any]:
    """A deterministic catalogue record for one job, using only what its input states."""
    from app.database.catalogue import JOB_FIELD_NAMES

    record: dict[str, Any] = dict.fromkeys(JOB_FIELD_NAMES)
    fields = job.get("source_fields", {})
    text = job.get("description_text", "").replace(OPEN, "").replace(CLOSE, "").strip()
    record.update(external_job_id=fields.get("external_job_id"), job_title=fields.get("title"),
                  department=fields.get("department"), job_url=fields.get("url"),
                  application_url=fields.get("apply_url"), job_description=text or None,
                  job_summary=(text.split("\n")[0][:300] or None) if text else None)
    if fields.get("employment_type") in _EMPLOYMENT:
        record["employment_type"] = fields["employment_type"]
    location = [part.strip() for part in str(fields.get("location", "")).split(",") if part.strip()]
    if len(location) == 3 and re.fullmatch(r"[A-Z]{2}", location[2]):
        city, state, country = location
        record.update(cities=[city], states=[state], countries=[country],
                      locations=[{"city": city, "state": state, "country": country}])
    for name in ("posted_at",):
        if fields.get(name):
            record[name] = fields[name]
    if fields.get("updated_at"):
        record["source_modified_at"] = fields["updated_at"]
    match = _SALARY.search(text)
    if match:
        low, high = _number(match.group(2)), _number(match.group(3))
        record.update(salary_currency=match.group(1).upper(), salary_min=min(low, high), salary_max=max(low, high),
                      salary_period=(match.group(4) or "year").lower())
    else:
        single = _SINGLE_SALARY.search(text)
        if single:
            amount = _number(single.group(2))
            record.update(salary_currency=single.group(1).upper(), salary_min=amount, salary_max=amount,
                          salary_period=(single.group(3) or "year").lower())
    years = [int(m.group(1)) for m in _EXPERIENCE.finditer(text)]
    if years:
        record["experience_min_years"] = min(years)
    skills = sorted({m.group(1).rstrip(".") for m in _SKILL.finditer(text)})
    if skills:
        record["required_skills"] = skills
    degrees = sorted({m.group(1).strip() for m in _DEGREE.finditer(text)})
    if degrees:
        record["eligible_degrees"] = degrees
    return record


class MockProvider:
    name = "mock"

    def __init__(self, script: MockScript | None = None):
        self.script = script or MockScript()
        self.requests: list[StructuredRequest] = []

    def estimate_tokens(self, text: str, model: str) -> int:
        return conservative_tokens(text)

    async def complete_structured(self, request: StructuredRequest) -> ProviderResult:
        self.requests.append(request)
        number = len(self.requests)
        outcome = self.script.next_call()
        if outcome == "timeout":  # the caller's timeout fires first
            await asyncio.sleep(request.timeout_s * 2 + 1)
        if outcome == "uncertain":  # the connection is lost after the request was sent
            return ProviderResult("uncertain", None, None, error="scripted lost connection")
        if self.script.delay_s or outcome == "late":
            await asyncio.sleep(self.script.delay_s or 0.5)
        input_tokens = self.estimate_tokens(request.system + request.user, request.model)
        if request.schema_name == "source_config":  # a website-learning request: a scripted configuration
            if outcome != "ok" or not self.script.learning:
                return ProviderResult("error", None, Usage(input_tokens, 0), f"mock-{number}",
                                      error="no scripted configuration")
            proposal = self.script.learning.pop(0)
            return ProviderResult("ok", proposal, Usage(input_tokens, self.estimate_tokens(json.dumps(proposal),
                                                                                            request.model)),
                                  f"mock-{number}")
        reduced = REDUCED_OUTPUT in request.system
        too_big = any(self.script.oversized.get(self.script.key(job)) in
                      (("always",) if reduced else ("always", "unless_reduced")) for job in request.jobs)
        if outcome == "ok" and (too_big or (self.script.max_jobs_per_response is not None
                                            and len(request.jobs) > self.script.max_jobs_per_response)):
            outcome = "truncated"
        if outcome in ("error", "rate_limited", "truncated", "context_limit"):
            return ProviderResult(outcome, None, Usage(input_tokens, 0), f"mock-{number}",
                                  retry_after_s=1.0 if outcome == "rate_limited" else None, error=f"scripted {outcome}")
        records: list[dict[str, Any]] = []
        for job in request.jobs:
            result = self.script.next_for(job)
            record = {"correlation_id": job["correlation_id"], "extraction_status": "ok", "job": mock_job(job)}
            if result == "missing":
                continue
            if result == "invalid":  # violates a cross-field rule
                record["job"].update(salary_min=200, salary_max=100, salary_currency="USD", salary_period="year")
            elif result == "invalid_schema":  # violates the strict schema
                record["job"]["status"] = "expired"
            records.append(record)
            if result == "duplicate":
                records.append(json.loads(json.dumps(record)))
            elif result == "conflict":
                other = json.loads(json.dumps(record))
                other["job"]["job_title"] = f"{other['job']['job_title']} (other)"
                records.append(other)
        records += [{"correlation_id": f"c-unknown-{number}-{n}", "extraction_status": "ok",
                     "job": mock_job({"source_fields": {}})} for n in range(self.script.unknown_records)]
        if self.script.reverse:
            records.reverse()
        output = {"records": records}
        usage = Usage(input_tokens, self.estimate_tokens(json.dumps(output), request.model))
        return ProviderResult("ok", output, usage, f"mock-{number}")
