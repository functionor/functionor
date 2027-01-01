"""Company endpoints (Requirement 37.1)."""

from __future__ import annotations

import uuid
from typing import Any

from fastapi import APIRouter, Query, Request
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import text

from app.api.common import ADMIN, EVERYONE, Envelope, context, decode_cursor, encode_cursor, envelope, require
from app.services import sources as svc

router = APIRouter(prefix="/companies", tags=["companies"])


class CompanyIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    company_name: str = Field(min_length=1, max_length=300)
    company_website: str | None = Field(default=None, max_length=2000)
    company_logo: str | None = Field(default=None, max_length=2000)
    industry: str | None = Field(default=None, max_length=200)
    headquarters: str | None = Field(default=None, max_length=300)
    country: str | None = Field(default=None, min_length=2, max_length=2)
    metadata: dict[str, Any] = Field(default_factory=dict)


class CompanyPatch(BaseModel):
    model_config = ConfigDict(extra="forbid")

    company_name: str | None = Field(default=None, min_length=1, max_length=300)
    company_website: str | None = Field(default=None, max_length=2000)
    company_logo: str | None = Field(default=None, max_length=2000)
    industry: str | None = Field(default=None, max_length=200)
    headquarters: str | None = Field(default=None, max_length=300)
    country: str | None = Field(default=None, min_length=2, max_length=2)
    metadata: dict[str, Any] | None = None


def _out(row: dict[str, Any]) -> dict[str, Any]:
    return {**row, "metadata": row.get("metadata") or {}}


@router.post("", status_code=201, response_model=Envelope[dict[str, Any]], dependencies=[require(*ADMIN)])
async def create_company(body: CompanyIn, request: Request) -> Any:
    async with context(request).engine.begin() as conn:
        row = await svc.create_company(conn, body.model_dump())
    return envelope(_out(row), status=201)


@router.get("", response_model=Envelope[list[dict[str, Any]]], dependencies=[require(*EVERYONE)])
async def list_companies(request: Request, limit: int = Query(50, ge=1, le=200), cursor: str | None = None,
                         active: bool | None = None) -> Any:
    after = decode_cursor(cursor)
    sql = ("SELECT * FROM companies WHERE (CAST(:active AS boolean) IS NULL "
           "OR is_active = CAST(:active AS boolean))")
    params: dict[str, Any] = {"active": active, "limit": limit + 1}
    if after:
        sql += " AND (created_at, id) > (CAST(:ca AS timestamptz), CAST(:cid AS uuid))"
        params.update(ca=after[0], cid=after[1])
    sql += " ORDER BY created_at, id LIMIT :limit"
    async with context(request).engine.connect() as conn:
        rows = [dict(r) for r in (await conn.execute(text(sql), params)).mappings()]
    more = len(rows) > limit
    rows = rows[:limit]
    meta = {"next_cursor": encode_cursor(rows[-1]["created_at"], rows[-1]["id"]) if more and rows else None}
    return envelope([_out(r) for r in rows], meta)


@router.get("/{company_id}", response_model=Envelope[dict[str, Any]], dependencies=[require(*EVERYONE)])
async def get_company(company_id: uuid.UUID, request: Request) -> Any:
    async with context(request).engine.connect() as conn:
        return envelope(_out(await svc.get_company(conn, company_id)))


@router.patch("/{company_id}", response_model=Envelope[dict[str, Any]], dependencies=[require(*ADMIN)])
async def update_company(company_id: uuid.UUID, body: CompanyPatch, request: Request) -> Any:
    async with context(request).engine.begin() as conn:
        row = await svc.update_company(conn, company_id, body.model_dump(exclude_unset=True))
    return envelope(_out(row))


@router.post("/{company_id}:enable", response_model=Envelope[dict[str, Any]], dependencies=[require(*ADMIN)])
async def enable_company(company_id: uuid.UUID, request: Request) -> Any:
    async with context(request).engine.begin() as conn:
        return envelope(_out(await svc.update_company(conn, company_id, {"is_active": True})))


@router.post("/{company_id}:disable", response_model=Envelope[dict[str, Any]], dependencies=[require(*ADMIN)])
async def disable_company(company_id: uuid.UUID, request: Request) -> Any:
    async with context(request).engine.begin() as conn:
        row = await svc.update_company(conn, company_id, {"is_active": False})
        source_ids = (await conn.execute(text("SELECT id FROM career_sources WHERE company_id = :c"),
                                         {"c": company_id})).scalars().all()
        for source_id in source_ids:
            await svc.cancel_open_tasks(conn, source_id, reason="company_disabled")
    return envelope(_out(row))
