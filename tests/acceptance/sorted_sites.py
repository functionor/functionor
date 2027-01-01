"""Shared setup for the sorted-Source scenarios (AC-2, AC-3, AC-22, AC-23 and AC-24)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import text

from tests.fixtures.synthetic_site import Site, SyntheticJob
from tests.scan_support import json_parameters

DEC = {day: datetime(2025, 12, day, tzinfo=UTC) for day in range(1, 32)}


def dated_jobs(prefix: str, day: datetime, count: int) -> list[SyntheticJob]:
    """``count`` jobs posted on ``day`` (the listing shows the same timestamp for all of them)."""
    return [SyntheticJob(id=f"{prefix}{n:02d}", title=f"{prefix} role {n}", posted_at=day) for n in range(1, count + 1)]


def older_jobs(count: int, *, per_day: int = 10, first_day: datetime = DEC[24]) -> list[SyntheticJob]:
    return [SyntheticJob(id=f"OLD{n:04d}", title=f"Older role {n}", posted_at=first_day - timedelta(days=n // per_day))
            for n in range(count)]


def type1_extraction(page_size: int = 10, sort_field: str = "posted_at") -> dict[str, Any]:
    return {"extraction_type": 1, "extraction_method": "http_json", "pagination_type": "page_number",
            "sorting_mode": "newest_first", "extraction_parameters": {**json_parameters(page_size),
                                                                      "sort_field": sort_field}}


def type2_extraction(page_size: int = 10) -> dict[str, Any]:
    parameters = json_parameters(page_size)
    for name in ("posted_at", "updated_at"):  # a Type 2 Source lists no dates
        parameters["listing"]["fields"].pop(name)
    return {"extraction_type": 2, "extraction_method": "http_json", "pagination_type": "page_number",
            "sorting_mode": "stable_custom", "extraction_parameters": parameters}


def numbered_jobs(first: int, last: int) -> list[SyntheticJob]:
    """J<last> down to J<first>: the newest first, as a stable-order Source lists them."""
    return [SyntheticJob(id=f"J{n:03d}", title=f"Role {n}") for n in range(last, first - 1, -1)]


def listing_pages(web: Any, host: str) -> list[int]:
    """Listing page numbers requested from the site since its counters were reset."""
    pages = []
    for path in web.paths.get(host, []):
        if path.startswith("/api/jobs?"):
            query = dict(part.split("=", 1) for part in path.split("?", 1)[1].split("&"))
            pages.append(int(query.get("page", 1)))
    return pages


async def source_row(engine: Any, source_id: Any) -> dict[str, Any]:
    async with engine.connect() as conn:
        return dict((await conn.execute(text("SELECT * FROM career_sources WHERE id = :s"),
                                        {"s": source_id})).mappings().one())


async def events_of_run(engine: Any, run_id: int) -> dict[str, set[str]]:
    async with engine.connect() as conn:
        rows = (await conn.execute(text("""
            SELECT e.event_type, m.external_job_id FROM job_events e JOIN source_jobs m ON m.id = e.source_job_id
             WHERE e.run_id = :r"""), {"r": run_id})).all()
    out: dict[str, set[str]] = {}
    for kind, external in rows:
        out.setdefault(kind, set()).add(external)
    return out


def site_of(jobs: list[SyntheticJob], page_size: int = 10) -> Site:
    return Site(list(jobs), page_size=page_size, max_page_size=page_size)
