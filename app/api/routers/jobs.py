"""Job endpoints (Requirements 39.1 to 39.4, 22.5 to 22.7).

Search, detail, history, version and event endpoints read ``current_jobs``, ``job_versions`` and ``job_events``
(app/services/job_search.py). Review resolution is part of identity matching: a listing that could not be matched
safely stays in review until an administrator links it to an existing job or confirms it as a separate opening
(design.md section 9).
"""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any, Literal

from fastapi import APIRouter, Query, Request
from pydantic import BaseModel, ConfigDict, model_validator
from sqlalchemy import text

from app.api.common import EVERYONE, Envelope, Principal, context, envelope, require
from app.services import job_search, reviews

router = APIRouter(prefix="/jobs", tags=["jobs"])
Limit = Query(50, ge=1, le=200)


def _plain(row: dict[str, Any]) -> dict[str, Any]:
    return {k: (v.isoformat() if isinstance(v, datetime) else str(v) if isinstance(v, uuid.UUID | Decimal) else v)
            for k, v in row.items()}


@router.get("", response_model=Envelope[list[dict[str, Any]]], dependencies=[require(*EVERYONE)])
async def search_jobs(request: Request, company_id: uuid.UUID | None = None,
                      country: list[str] | None = Query(None), state: list[str] | None = Query(None),
                      city: list[str] | None = Query(None), skills: list[str] | None = Query(None),
                      qualification: str | None = None, graduation_year: int | None = Query(None, ge=1900, le=2200),
                      experience_min: Decimal | None = Query(None, ge=0), experience_max: Decimal | None = Query(None, ge=0),
                      salary_min: Decimal | None = Query(None, ge=0), salary_max: Decimal | None = Query(None, ge=0),
                      salary_currency: str | None = Query(None, min_length=3, max_length=3),
                      employment_type: str | None = None, work_mode: str | None = None,
                      fresher_eligible: bool | None = None, job_category: str | None = None,
                      posted_from: datetime | None = None, posted_to: datetime | None = None,
                      deadline_from: datetime | None = None, deadline_to: datetime | None = None,
                      status: Literal["active", "missing", "expired", "review", "any"] = "active",
                      sort: Literal["posted_at", "application_deadline", "salary_max", "last_seen_at"] = "posted_at",
                      order: Literal["asc", "desc"] = "desc", limit: int = Limit, cursor: str | None = None) -> Any:
    """Jobs matching every given filter (all are optional and combinable), sorted by ``sort`` with NULL values last
    and the job ID as tie-breaker, in pages of ``limit`` with a ``next_cursor`` (Requirements 39.2 and 39.3)."""
    filters = job_search.JobFilters(
        company_id=company_id, country=country or [], state=state or [], city=city or [], skills=skills or [],
        qualification=qualification, graduation_year=graduation_year, experience_min=experience_min,
        experience_max=experience_max, salary_min=salary_min, salary_max=salary_max, salary_currency=salary_currency,
        employment_type=employment_type, work_mode=work_mode, fresher_eligible=fresher_eligible,
        job_category=job_category, posted_from=posted_from, posted_to=posted_to, deadline_from=deadline_from,
        deadline_to=deadline_to, status=status)
    async with context(request).engine.connect() as conn:
        found, next_cursor = await job_search.search_jobs(conn, filters, sort=sort, order=order, limit=limit,
                                                          cursor=cursor)
    return envelope([_plain(r) for r in found], {"next_cursor": next_cursor, "limit": limit, "sort": sort,
                                                 "order": order})


async def _event_list(request: Request, kind: str, since: datetime | None, limit: int, cursor: int | None) -> Any:
    async with context(request).engine.connect() as conn:
        if since is None:
            since = (await conn.execute(text("SELECT clock_timestamp()"))).scalar_one() - timedelta(days=1)
        found, next_cursor = await job_search.jobs_with_event(conn, kind, since=since, limit=limit, before=cursor)
    return envelope([_plain(r) for r in found], {"next_cursor": next_cursor, "since": since.isoformat()})


def _register_event_list(kind: str) -> None:
    async def endpoint(request: Request, since: datetime | None = None, limit: int = Limit,
                       cursor: int | None = Query(None, ge=1)) -> Any:
        return await _event_list(request, kind, since, limit, cursor)

    endpoint.__name__ = f"{kind}_jobs"
    endpoint.__doc__ = (f"Jobs with a {kind.upper()} event since ``since`` (default: the last 24 hours), newest event "
                        f"first; ``cursor`` is the ``next_cursor`` of the previous page.")
    router.add_api_route(f"/{kind}", endpoint, methods=["GET"], response_model=Envelope[list[dict[str, Any]]],
                         dependencies=[require(*EVERYONE)])


for _kind in job_search.EVENT_LISTS:
    _register_event_list(_kind)


@router.get("/{job_id}", response_model=Envelope[dict[str, Any]], dependencies=[require(*EVERYONE)])
async def get_job(job_id: uuid.UUID, request: Request) -> Any:
    """The job with its current structured version and its Source memberships."""
    async with context(request).engine.connect() as conn:
        detail = await job_search.job_detail(conn, job_id)
    detail["memberships"] = [_plain(m) for m in detail["memberships"]]
    return envelope(_plain(detail))


@router.get("/{job_id}/history", response_model=Envelope[dict[str, Any]], dependencies=[require(*EVERYONE)])
async def get_job_history(job_id: uuid.UUID, request: Request) -> Any:
    """The job, its memberships, every version (summary) and every event, oldest first."""
    async with context(request).engine.connect() as conn:
        history = await job_search.job_history(conn, job_id)
    return envelope({"job": _plain(history["job"]), "memberships": [_plain(m) for m in history["memberships"]],
                     "versions": [_plain(v) for v in history["versions"]],
                     "events": [_plain(e) for e in history["events"]]})


@router.get("/{job_id}/versions", response_model=Envelope[list[dict[str, Any]]], dependencies=[require(*EVERYONE)])
async def get_job_versions(job_id: uuid.UUID, request: Request, limit: int = Limit,
                           cursor: int | None = Query(None, ge=1)) -> Any:
    """Every stored version with all catalogue fields, newest first (versions are never changed or deleted)."""
    async with context(request).engine.connect() as conn:
        found, next_cursor = await job_search.job_versions(conn, job_id, limit=limit, before=cursor)
    return envelope([_plain(v) for v in found], {"next_cursor": next_cursor})


@router.get("/{job_id}/events", response_model=Envelope[list[dict[str, Any]]], dependencies=[require(*EVERYONE)])
async def get_job_events(job_id: uuid.UUID, request: Request, limit: int = Limit,
                         cursor: int | None = Query(None, ge=1)) -> Any:
    """Lifecycle events newest first, with the version numbers a NEW or MODIFIED event produced."""
    async with context(request).engine.connect() as conn:
        found, next_cursor = await job_search.job_events(conn, job_id, limit=limit, before=cursor)
    return envelope([_plain(e) for e in found], {"next_cursor": next_cursor})


class ReviewResolution(BaseModel):
    model_config = ConfigDict(extra="forbid")

    action: Literal["confirm_separate", "link_to"]
    target_job_id: uuid.UUID | None = None
    note: str | None = None

    @model_validator(mode="after")
    def _target(self) -> ReviewResolution:
        if (self.action == "link_to") != (self.target_job_id is not None):
            raise ValueError("link_to needs target_job_id; confirm_separate takes none")
        return self


@router.post("/{job_id}/review-resolution", response_model=Envelope[dict[str, Any]])
async def resolve_review(job_id: uuid.UUID, body: ReviewResolution, request: Request,
                         principal: Principal = require("admin")) -> Any:
    """Resolve a job in review (admin only). ``confirm_separate`` makes it a job of its own: its memberships become
    active and keep the listing's keys that no other job owns. ``link_to`` merges it into another job of the same
    company: ``merged_into_job_id`` is set, and the target takes over its Source memberships (Requirements 22.5,
    22.7 and 39.4). A job that is not in review returns 409."""
    ctx = context(request)
    async with ctx.engine.begin() as conn:
        result = await reviews.resolve_review(conn, ctx.shared, job_id=job_id, action=body.action,
                                              target_job_id=body.target_job_id, actor=principal.name, note=body.note)
    return envelope(result)
