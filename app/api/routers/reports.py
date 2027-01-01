"""Report endpoints (design.md section 13; Requirements 2.1 to 2.3, 2.5 and 40.1).

``GET /reports/ceo?type=current`` builds a current-status report on request and stores it. The daily,
weekly, monthly and custom reports follow in task 21.1. ``GET /reports/manager-progress`` returns the
latest manager snapshots.
"""

from __future__ import annotations

from typing import Any, Literal

from fastapi import APIRouter, Query, Request

from app.api.common import EVERYONE, Envelope, context, envelope, require
from app.ceo.report import generate_current_report, latest_progress
from app.services.sources import Unprocessable

router = APIRouter(prefix="/reports", tags=["reports"])


def _jsonable(report: dict[str, Any]) -> dict[str, Any]:
    out = {}
    for key, value in report.items():
        out[key] = value.isoformat() if hasattr(value, "isoformat") else (str(value) if key.endswith("cost") else value)
    return out


@router.get("/ceo", response_model=Envelope[dict[str, Any]], dependencies=[require(*EVERYONE)])
async def ceo_report(request: Request,
                     type: Literal["current", "daily", "weekly", "monthly", "custom"] = "current") -> Any:  # noqa: A002
    if type != "current":
        raise Unprocessable("only the current-status report is available in this build (periodic reports: task 21)",
                            {"supported_types": ["current"]})
    ctx = context(request)
    report = await generate_current_report(ctx.engine, timezone=ctx.settings.report_timezone,
                                           role=ctx.settings.reporting_role or None)
    return envelope(_jsonable(report))


@router.get("/manager-progress", response_model=Envelope[list[dict[str, Any]]], dependencies=[require(*EVERYONE)])
async def manager_progress(request: Request, limit: int = Query(1, ge=1, le=100)) -> Any:
    snapshots = await latest_progress(context(request).engine, limit)
    return envelope([_jsonable(s) for s in snapshots], meta={"count": len(snapshots)})
