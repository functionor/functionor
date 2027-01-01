"""Career Source endpoints (Requirements 37.2 to 37.6)."""

from __future__ import annotations

import uuid
from datetime import timedelta
from typing import Any, Literal

from fastapi import APIRouter, Body, Query, Request
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import text

from app.api.common import (
    ADMIN,
    EVERYONE,
    OPERATORS,
    Envelope,
    Principal,
    context,
    decode_cursor,
    encode_cursor,
    envelope,
    require,
)
from app.services import sources as svc

router = APIRouter(prefix="/sources", tags=["sources"])

_HIDDEN = ("configuration_history",)


def _out(row: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in row.items() if k not in _HIDDEN}


class SourceIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    company_id: uuid.UUID
    career_url: str = Field(min_length=8, max_length=2000)
    monitoring_scope: str = Field(default="all", min_length=1, max_length=200)
    priority: int = Field(default=100, ge=0, le=1000)


class SourcePatch(BaseModel):
    model_config = ConfigDict(extra="forbid")

    priority: int | None = Field(default=None, ge=0, le=1000)
    missing_threshold: int | None = Field(default=None, ge=1, le=20)
    verification_interval_s: int | None = Field(default=None, ge=3600)
    reconciliation_interval_s: int | None = Field(default=None, ge=3600)
    recruitment_platform: str | None = None


class ExtractionIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    extraction_type: int = Field(ge=1, le=5)
    extraction_method: Literal["public_api", "http_json", "http_html", "json_ld", "browser"]
    pagination_type: Literal["page_number", "offset_limit", "cursor", "next_link", "load_more", "infinite_scroll",
                             "none"] = "none"
    sorting_mode: Literal["newest_first", "oldest_first", "stable_custom", "unsorted", "unknown"] = "unsorted"
    recruitment_platform: str | None = "generic_json"
    extraction_parameters: dict[str, Any]
    identity_strategy: dict[str, Any] = Field(default_factory=dict)
    change_detection_strategy: dict[str, Any] = Field(default_factory=dict)


class ParametersPatch(BaseModel):
    model_config = ConfigDict(extra="forbid")

    extraction_parameters: dict[str, Any]


class AccessAuthorizationIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    scope: str = Field(min_length=1, max_length=500)
    robots_reviewed: bool
    terms_reviewed: bool
    notes: str | None = Field(default=None, max_length=4000)
    live_validation_status: Literal["pending", "passed", "failed"] = "pending"
    # Adapters that rely on undocumented endpoints (Workday, Oracle Recruiting) stay disabled for the Source
    # until they are listed here (Requirement 19.5).
    undocumented_adapters: list[Literal["workday", "oracle_recruiting"]] = Field(default_factory=list)


class ExtractRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    complete: bool = False
    request_id: str = Field(default_factory=lambda: uuid.uuid4().hex, min_length=1, max_length=100)


@router.post("", status_code=201, response_model=Envelope[dict[str, Any]], dependencies=[require(*ADMIN)])
async def register_source(body: SourceIn, request: Request) -> Any:
    ctx = context(request)
    async with ctx.engine.begin() as conn:
        row = await svc.register_source(conn, ctx.guard, ctx.shared.current.website, body.company_id,
                                        body.career_url, body.monitoring_scope, body.priority)
    return envelope(_out(row), status=201)


@router.post(":import-csv", response_model=Envelope[list[dict[str, Any]]], dependencies=[require(*ADMIN)],
             openapi_extra={"requestBody": {"content": {"text/csv": {"schema": {"type": "string"}}}}})
async def import_csv(request: Request) -> Any:
    ctx = context(request)
    raw = await request.body()
    if len(raw) > 5_000_000:
        raise svc.ServiceError("CSV body is larger than 5 MB")
    async with ctx.engine.begin() as conn:
        results = await svc.import_csv(conn, ctx.guard, ctx.shared.current.website, raw.decode("utf-8-sig"))
    counts: dict[str, int] = {}
    for r in results:
        counts[r.status] = counts.get(r.status, 0) + 1
    return envelope([r.__dict__ for r in results], {"counts": counts})


@router.get("", response_model=Envelope[list[dict[str, Any]]], dependencies=[require(*EVERYONE)])
async def list_sources(request: Request, company_id: uuid.UUID | None = None, limit: int = Query(50, ge=1, le=200),
                       cursor: str | None = None) -> Any:
    after = decode_cursor(cursor)
    sql = "SELECT * FROM career_sources WHERE (CAST(:c AS uuid) IS NULL OR company_id = CAST(:c AS uuid))"
    params: dict[str, Any] = {"c": company_id, "limit": limit + 1}
    if after:
        sql += " AND (created_at, id) > (CAST(:ca AS timestamptz), CAST(:cid AS uuid))"
        params.update(ca=after[0], cid=after[1])
    sql += " ORDER BY created_at, id LIMIT :limit"
    async with context(request).engine.connect() as conn:
        rows = [dict(r) for r in (await conn.execute(text(sql), params)).mappings()]
    more = len(rows) > limit
    rows = rows[:limit]
    return envelope([_out(r) for r in rows],
                    {"next_cursor": encode_cursor(rows[-1]["created_at"], rows[-1]["id"]) if more and rows else None})


@router.get("/{source_id}", response_model=Envelope[dict[str, Any]], dependencies=[require(*EVERYONE)])
async def get_source(source_id: uuid.UUID, request: Request) -> Any:
    async with context(request).engine.connect() as conn:
        return envelope(await svc.get_source(conn, source_id))


@router.patch("/{source_id}", response_model=Envelope[dict[str, Any]], dependencies=[require(*ADMIN)])
async def update_source(source_id: uuid.UUID, body: SourcePatch, request: Request) -> Any:
    changes = body.model_dump(exclude_unset=True)
    sets, params = [], {"i": source_id}
    for key, value in changes.items():
        column = key.removesuffix("_s")
        if key.endswith("_interval_s"):
            value = timedelta(seconds=value) if value is not None else None
        sets.append(f"{column} = :{column}")
        params[column] = value
    async with context(request).engine.begin() as conn:
        await svc.get_source(conn, source_id, lock=True)
        if sets:
            await conn.execute(text(f"UPDATE career_sources SET {', '.join(sets)}, updated_at = now() WHERE id = :i"),
                               params)
        return envelope(_out(await svc.get_source(conn, source_id)))


@router.put("/{source_id}/extraction", response_model=Envelope[dict[str, Any]], dependencies=[require(*ADMIN)])
async def assign_extraction(source_id: uuid.UUID, body: ExtractionIn, request: Request) -> Any:
    ctx = context(request)
    async with ctx.engine.begin() as conn:
        row = await svc.activate_configuration(conn, ctx.shared.current.website, source_id, body.model_dump(),
                                               reason="manual_assignment", queue_initial_extraction=True)
    return envelope(_out(row))


@router.patch("/{source_id}/parameters", response_model=Envelope[dict[str, Any]], dependencies=[require(*ADMIN)])
async def update_parameters(source_id: uuid.UUID, body: ParametersPatch, request: Request) -> Any:
    from app.config.merge import deep_merge

    ctx = context(request)
    async with ctx.engine.begin() as conn:
        current = await svc.get_source(conn, source_id, lock=True)
        merged = deep_merge(current["extraction_parameters"] or {}, body.extraction_parameters)
        row = await svc.activate_configuration(conn, ctx.shared.current.website, source_id,
                                               {"extraction_parameters": merged}, reason="parameter_update",
                                               queue_initial_extraction=False)
    return envelope(_out(row))


@router.post("/{source_id}:enable", response_model=Envelope[dict[str, Any]], dependencies=[require(*ADMIN)])
async def enable_source(source_id: uuid.UUID, request: Request) -> Any:
    async with context(request).engine.begin() as conn:
        return envelope(_out(await svc.set_source_active(conn, source_id, True)))


@router.post("/{source_id}:disable", response_model=Envelope[dict[str, Any]], dependencies=[require(*ADMIN)])
async def disable_source(source_id: uuid.UUID, request: Request) -> Any:
    async with context(request).engine.begin() as conn:
        return envelope(_out(await svc.set_source_active(conn, source_id, False)))


@router.post("/{source_id}:extract", status_code=202, response_model=Envelope[dict[str, Any]],
             dependencies=[require(*OPERATORS)])
async def trigger_extraction(source_id: uuid.UUID, request: Request,
                             body: ExtractRequest = Body(default_factory=ExtractRequest)) -> Any:
    async with context(request).engine.begin() as conn:
        task_id = await svc.request_extraction(conn, source_id, complete=body.complete, request_id=body.request_id)
    return envelope({"task_id": task_id, "request_id": body.request_id, "duplicate": task_id is None}, status=202)


class LearnRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    request_id: str = Field(default_factory=lambda: uuid.uuid4().hex, min_length=1, max_length=100)


class ValidateRequest(ExtractionIn):
    activate: bool = False


@router.post("/{source_id}:learn", status_code=202, response_model=Envelope[dict[str, Any]],
             dependencies=[require(*OPERATORS)])
async def trigger_learning(source_id: uuid.UUID, request: Request, body: LearnRequest | None = None) -> Any:
    """Queue website learning: probe, recommend, validate and activate (design.md section 11)."""
    body = body or LearnRequest()
    async with context(request).engine.begin() as conn:
        task_id = await svc.request_learning(conn, source_id, request_id=body.request_id)
    return envelope({"task_id": task_id, "request_id": body.request_id}, status=202)


@router.post("/{source_id}:validate", status_code=202, response_model=Envelope[dict[str, Any]])
async def validate_configuration(source_id: uuid.UUID, body: ValidateRequest, request: Request,
                                 principal: Principal = require(*OPERATORS)) -> Any:
    """Validate a candidate configuration on the live listing; with ``activate`` it becomes active if it passes.
    The result is recorded in the Source's configuration history."""
    settings = body.model_dump(exclude={"activate"})
    async with context(request).engine.begin() as conn:
        result = await svc.request_validation(conn, context(request).shared.current.website, source_id, settings,
                                              activate=body.activate, requested_by=principal.name)
    return envelope(result, status=202)


@router.get("/{source_id}/configuration-history", response_model=Envelope[list[dict[str, Any]]],
            dependencies=[require(*EVERYONE)])
async def configuration_history(source_id: uuid.UUID, request: Request) -> Any:
    async with context(request).engine.connect() as conn:
        row = await svc.get_source(conn, source_id)
    return envelope(row["configuration_history"] or [])


@router.put("/{source_id}/access-authorization", response_model=Envelope[dict[str, Any]])
async def authorize_access(source_id: uuid.UUID, body: AccessAuthorizationIn, request: Request,
                           principal: Principal = require(*ADMIN)) -> Any:
    policy = body.model_dump(exclude={"live_validation_status"})
    policy["live_validation"] = {"status": body.live_validation_status, "reviewed_by": principal.name}
    async with context(request).engine.begin() as conn:
        row = await svc.record_access_authorization(conn, source_id, policy, principal.name)
    return envelope(_out(row))
