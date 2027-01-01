"""Output models and per-record validation generated from ``llm_output_config.json``
(design.md section 10, Requirements 30.5 to 30.7, Property 50).

A returned record is accepted only when it passes the strict JSON Schema of one record, converts into
the Pydantic model generated from the same schema, and satisfies the cross-field rules of
``validation_rules``. Fields that the backend controls are then overwritten with backend values, so a
record can never change identifiers or URLs that the Source supplied.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from functools import lru_cache
from typing import Any, Literal

from jsonschema import Draft202012Validator
from pydantic import AwareDatetime, BaseModel, ConfigDict, ValidationError, create_model

from app.config.models import LlmOutputConfig
from app.database.catalogue import JOB_FIELD_NAMES

# Overwritten with the backend's value whenever the Source supplied one (Requirement 30.7).
BACKEND_FIELDS = ("external_job_id", "job_url", "application_url")
URL_FIELDS = ("job_url", "application_url")
_COUNTRY = re.compile(r"^[A-Z]{2}$")
_CURRENCY = re.compile(r"^[A-Z]{3}$")


def _annotation(schema: dict[str, Any], name: str) -> Any:
    types = schema.get("type", "string")
    types = [types] if isinstance(types, str) else list(types)
    nullable = "null" in types
    base = next((t for t in types if t != "null"), "null")
    if "enum" in schema:
        values = tuple(v for v in schema["enum"] if v is not None)
        annotation: Any = Literal[values]  # type: ignore[valid-type]
    elif base == "string":
        annotation = AwareDatetime if schema.get("format") == "date-time" else str
    elif base == "number":
        annotation = Decimal
    elif base == "integer":
        annotation = int
    elif base == "boolean":
        annotation = bool
    elif base == "array":
        annotation = list[_annotation(schema.get("items", {}), f"{name}Item")]  # type: ignore[misc]
    elif base == "object":
        annotation = model_from_schema(name, schema)
    else:
        annotation = type(None)
    return annotation | None if nullable and annotation is not type(None) else annotation


def model_from_schema(name: str, schema: dict[str, Any]) -> type[BaseModel]:
    """A Pydantic model for one strict JSON Schema object: every property required, no extra keys."""
    fields = {key: (_annotation(child, f"{name}_{key}"), ...) for key, child in schema.get("properties", {}).items()}
    return create_model(name, __config__=ConfigDict(extra="forbid"), **fields)  # type: ignore[call-overload]


@dataclass(frozen=True)
class RecordSchema:
    record_validator: Draft202012Validator
    job_model: type[BaseModel]
    rules: dict[str, Any]
    schema_version: str


def _record_schema(config: LlmOutputConfig) -> dict[str, Any]:
    return config.output_schema["properties"]["records"]["items"]


@lru_cache(maxsize=8)
def _compiled(schema_json: str, rules_json: str, schema_version: str) -> RecordSchema:
    record = json.loads(schema_json)
    return RecordSchema(Draft202012Validator(record), model_from_schema("JobRecord", record["properties"]["job"]),
                        json.loads(rules_json), schema_version)


def record_schema(config: LlmOutputConfig) -> RecordSchema:
    return _compiled(json.dumps(_record_schema(config), sort_keys=True), json.dumps(config.validation_rules,
                                                                                    sort_keys=True),
                     config.schema_version)


def schema_digest(config: LlmOutputConfig) -> str:
    return hashlib.sha256(json.dumps(config.output_schema, sort_keys=True).encode()).hexdigest()


@dataclass
class RecordCheck:
    valid: bool
    job: dict[str, Any] | None = None
    errors: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)


def _cross_field(job: dict[str, Any], rules: dict[str, Any], now: datetime) -> list[str]:
    errors: list[str] = []
    for low, high in rules.get("ranges", []):
        if job.get(low) is not None and job.get(high) is not None and job[low] > job[high]:
            errors.append(f"{low} must not exceed {high}")
    first = int(rules.get("graduation_year_min", 1950))
    last = now.year + int(rules.get("graduation_year_max_offset", 10))
    for year in job.get("eligible_graduation_years") or []:
        if not first <= year <= last:
            errors.append(f"graduation year {year} is outside {first} to {last}")
    max_text = int(rules.get("max_text_length", 100_000))
    max_items = int(rules.get("max_list_items", 200))
    for name, value in job.items():
        if isinstance(value, str) and len(value) > max_text:
            errors.append(f"{name} is longer than {max_text} characters")
        if isinstance(value, list) and len(value) > max_items:
            errors.append(f"{name} has more than {max_items} items")
    for code in job.get("countries") or []:
        if not _COUNTRY.match(code):
            errors.append(f"country {code!r} is not an ISO 3166-1 alpha-2 code")
    if job.get("salary_currency") is not None and not _CURRENCY.match(job["salary_currency"]):
        errors.append("salary_currency is not an ISO 4217 code")
    for key, plural in (("country", "countries"), ("state", "states"), ("city", "cities")):
        listed = set(job.get(plural) or [])
        for location in job.get("locations") or []:
            value = location.get(key)
            if value is not None and value not in listed:
                errors.append(f"location {key} {value!r} is missing from {plural}")
    return errors


def validate_record(config: LlmOutputConfig, record: Any, *, backend: dict[str, Any], now: datetime,
                    input_text: str | None = None) -> RecordCheck:
    """Validate one returned record and return the catalogue values to store.

    With ``input_text``, a URL that the backend did not supply must appear in the job's input: a URL the
    model invented is a value not supported by the input (Requirement 30.6).
    """
    compiled = record_schema(config)
    problems = sorted(compiled.record_validator.iter_errors(record), key=lambda e: list(e.absolute_path))
    if problems:
        return RecordCheck(False, errors=[f"{'/'.join(map(str, p.absolute_path)) or 'record'}: {p.message}"[:300]
                                          for p in problems[:20]])
    try:
        model = compiled.job_model.model_validate(record["job"])
    except ValidationError as exc:
        return RecordCheck(False, errors=[f"{'/'.join(map(str, e['loc']))}: {e['msg']}"[:300]
                                          for e in exc.errors()[:20]])
    job = {name: _plain(getattr(model, name)) for name in JOB_FIELD_NAMES}
    errors = _cross_field(job, compiled.rules, now)
    if errors:
        return RecordCheck(False, errors=errors)
    warnings = []
    if record["extraction_status"] == "insufficient_content":
        warnings.append("insufficient_content")
        if any(value is not None for value in job.values()):
            return RecordCheck(False, errors=["insufficient_content records must leave every job field null"])
    if input_text is not None:
        for name in URL_FIELDS:
            value = job.get(name)
            if backend.get(name) is None and value is not None and value not in input_text:
                return RecordCheck(False, errors=[f"{name} does not appear in the input"])
    for name in BACKEND_FIELDS:  # the backend's value wins whenever it has one
        if backend.get(name) is not None:
            job[name] = backend[name]
    return RecordCheck(True, job=job, warnings=warnings)


def _plain(value: Any) -> Any:
    if isinstance(value, BaseModel):
        return value.model_dump(mode="python")
    if isinstance(value, list):
        return [_plain(v) for v in value]
    return value
