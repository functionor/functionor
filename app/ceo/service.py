"""The ``app reporting`` entry point: the CEO_Agent process (Requirements 1.2, 2.3, 2.8 and 42.1).

In Milestone 1 it writes a current-status report at a fixed interval (``JM_REPORT_INTERVAL_S``,
default 300 s). The periodic daily, weekly and monthly reports follow in task 21.1.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Callable

from app.ceo.report import generate_current_report
from app.core.settings import Settings
from app.database.engine import create_engine

log = logging.getLogger(__name__)


async def run_reporting(settings: Settings, stop_event: Callable[[], asyncio.Event]) -> None:
    stop = stop_event()
    engine = create_engine(settings, pool_size=2, max_overflow=1)
    try:
        while not stop.is_set():
            try:
                report = await generate_current_report(engine, timezone=settings.report_timezone,
                                                       role=settings.reporting_role or None)
                log.info("current-status report stored", extra={"report_id": report["id"],
                                                                "issues": len(report["critical_issues"])})
            except Exception:  # a failed report must not stop the CEO process
                log.exception("current-status report failed")
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=settings.report_interval_s)
    finally:
        await engine.dispose()
