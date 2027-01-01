"""AC-42: Abandoned reservation recovery (Requirement 32.4).

1. A reservation older than its time-to-live that was never sent is released.
2. Its budget becomes available again.

A worker that wakes up after its reservation was released must not send: the compare-and-set to ``sent`` fails.
"""

from __future__ import annotations

from sqlalchemy import text

from app.config.system_config import load_system_config
from app.enrichment.budget import BudgetExhausted, mark_sent, reserve_call
from app.manager.service import ManagerService
from tests.acceptance.budget_support import set_budget
from tests.scan_support import rows, scalar


async def _reserve(db, values):  # type: ignore[no-untyped-def]
    async with db.begin() as conn:
        return await reserve_call(conn, values, provider="mock", schema_version="1.0.0", items=[],
                                  input_tokens=1000, output_tokens=1000, retry_count=0)


async def test_ac_42_an_abandoned_reservation_is_released_and_its_budget_returns(db) -> None:
    await set_budget(db, daily_llm_request_budget=1)
    async with db.connect() as conn:
        values = await load_system_config(conn)
    abandoned = await _reserve(db, values)  # the worker dies before it sends
    try:
        await _reserve(db, values)
        raise AssertionError("the budget should be used up")
    except BudgetExhausted as exc:
        assert exc.reason == "daily_request_budget"
    async with db.begin() as conn:  # the reservation is now older than reservation_ttl_s (120 s)
        await conn.execute(text("UPDATE llm_calls SET requested_at = requested_at - interval '121 seconds'"))
    manager = ManagerService(db)
    assert "budget" in manager.loops  # the leader runs the sweeper
    assert await manager.step()  # one leader iteration runs every loop once
    await manager.leadership.release()
    # 1. released
    assert await rows(db, "SELECT request_status, error_details ->> 'released' FROM llm_calls WHERE id = :c",
                      c=abandoned.call_id) == [("released", "reservation_ttl")]
    # the worker that reserved it can no longer send it
    assert await mark_sent(db, abandoned.call_id) is False
    # 2. the budget is available again
    again = await _reserve(db, values)
    assert again.call_id != abandoned.call_id
    assert await scalar(db, "SELECT count(*) FROM llm_calls WHERE request_status <> 'released'") == 1
