"""Reminder API and scheduler integration (tasks.md, tasks 5.2 and 5.3)."""

from __future__ import annotations

from datetime import timedelta

import pytest
from sqlalchemy import text

from app.manager.scheduler import scheduler_tick
from tests import factories as f
from tests.conftest import auth

pytestmark = pytest.mark.usefixtures("db")


async def test_due_interval_reminder_becomes_one_task_and_moves_on_the_grid(api_client, engine) -> None:
    async with engine.begin() as conn:
        source = await f.source(conn, await f.company(conn))
        start = (await conn.execute(text("SELECT clock_timestamp() - interval '150 minutes'"))).scalar_one()
    response = await api_client.post(f"/api/v1/sources/{source}/reminders", headers=auth("operator"), json={
        "reminder_type": "incremental_discovery", "schedule_type": "interval", "interval_seconds": 3600,
        "start_at": start.isoformat()})
    assert response.status_code == 201, response.text
    reminder = response.json()["data"][0]
    assert await scheduler_tick(engine) == 1
    assert await scheduler_tick(engine) == 0
    async with engine.connect() as conn:
        task = (await conn.execute(text("SELECT task_type, execution_payload, idempotency_key FROM agent_tasks"))
                ).mappings().one()
        row = (await conn.execute(text("SELECT status, last_execution_at, next_execution_at FROM reminders"))
               ).mappings().one()
    occurrence = task["execution_payload"]["occurrences"][0]
    assert task["task_type"] == "incremental_discovery" and task["idempotency_key"] == occurrence["key"]
    assert occurrence["reminder_id"] == reminder["id"] and occurrence["operation"] == "discover"
    assert occurrence["missed_count"] == 2  # the slots 60 and 120 minutes after the start were missed
    assert row["status"] == "dispatched"
    assert row["next_execution_at"] - row["last_execution_at"] == timedelta(hours=3)  # stays on the grid


async def test_several_fixed_times_create_one_reminder_each(api_client, engine) -> None:
    async with engine.begin() as conn:
        source = await f.source(conn, await f.company(conn))
    response = await api_client.post(f"/api/v1/sources/{source}/reminders", headers=auth(), json={
        "reminder_type": "complete_reconciliation", "schedule_type": "fixed_time",
        "scheduled_local_times": ["02:00", "14:00"], "timezone": "Asia/Kolkata"})
    assert response.status_code == 201
    assert [r["scheduled_local_time"] for r in response.json()["data"]] == ["02:00:00", "14:00:00"]
    duplicate = await api_client.post(f"/api/v1/sources/{source}/reminders", headers=auth(), json={
        "reminder_type": "complete_reconciliation", "schedule_type": "fixed_time",
        "scheduled_local_times": ["14:00"], "timezone": "Asia/Kolkata"})
    assert duplicate.status_code == 409
    upcoming = (await api_client.get("/api/v1/reminders/upcoming", headers=auth("read_only"))).json()["data"]
    assert len(upcoming) == 2 and upcoming[0]["next_execution_at"] <= upcoming[1]["next_execution_at"]


@pytest.mark.parametrize("body", [
    {"reminder_type": "incremental_discovery", "schedule_type": "interval", "interval_seconds": 30},
    {"reminder_type": "incremental_discovery", "schedule_type": "fixed_time", "scheduled_local_times": []},
    {"reminder_type": "incremental_discovery", "schedule_type": "interval", "interval_seconds": 3600,
     "scheduled_local_times": ["01:00"]},
    {"reminder_type": "unknown", "schedule_type": "interval", "interval_seconds": 3600},
])
async def test_invalid_reminders_are_rejected(api_client, engine, body) -> None:  # type: ignore[no-untyped-def]
    async with engine.begin() as conn:
        source = await f.source(conn, await f.company(conn))
    response = await api_client.post(f"/api/v1/sources/{source}/reminders", headers=auth(), json=body)
    assert response.status_code == 422


async def test_unknown_time_zone_is_a_bad_request(api_client, engine) -> None:
    async with engine.begin() as conn:
        source = await f.source(conn, await f.company(conn))
    response = await api_client.post(f"/api/v1/sources/{source}/reminders", headers=auth(), json={
        "reminder_type": "incremental_discovery", "schedule_type": "fixed_time", "scheduled_local_times": ["03:00"],
        "timezone": "Nowhere/City"})
    assert response.status_code == 400


async def test_reminders_of_unconfigured_sources_wait(engine) -> None:
    async with engine.begin() as conn:
        source = await f.source(conn, await f.company(conn), configuration_status="pending_onboarding")
        await conn.execute(text("INSERT INTO reminders (source_id, reminder_type, schedule_type, interval_seconds, "
                                "next_execution_at) VALUES (:s, 'incremental_discovery', 'interval', 3600, now())"),
                           {"s": source})
    assert await scheduler_tick(engine) == 0


async def _interval_reminder(api_client, engine, *, minutes_ago: int = 0):  # type: ignore[no-untyped-def]
    async with engine.begin() as conn:
        source = await f.source(conn, await f.company(conn))
        start = (await conn.execute(text("SELECT clock_timestamp() - make_interval(mins => :m)"),
                                    {"m": minutes_ago})).scalar_one()
    response = await api_client.post(f"/api/v1/sources/{source}/reminders", headers=auth("operator"), json={
        "reminder_type": "complete_reconciliation", "schedule_type": "interval", "interval_seconds": 3600,
        "start_at": start.isoformat()})
    assert response.status_code == 201, response.text
    return source, response.json()["data"][0]


async def test_a_paused_reminder_is_not_dispatched_and_resumes_on_the_grid(api_client, engine) -> None:
    source, reminder = await _interval_reminder(api_client, engine, minutes_ago=150)
    paused = await api_client.post(f"/api/v1/reminders/{reminder['id']}:pause", headers=auth("operator"))
    assert paused.status_code == 200 and paused.json()["data"]["status"] == "paused"
    assert await scheduler_tick(engine) == 0  # never dispatched while paused
    resumed = (await api_client.post(f"/api/v1/reminders/{reminder['id']}:resume", headers=auth("operator"))).json()
    data = resumed["data"]
    async with engine.connect() as conn:
        now = (await conn.execute(text("SELECT clock_timestamp()"))).scalar_one()
    from datetime import datetime

    next_at = datetime.fromisoformat(data["next_execution_at"])
    start = datetime.fromisoformat(reminder["next_execution_at"])
    assert data["status"] == "scheduled" and next_at > now and (next_at - start) == timedelta(hours=3)
    assert next_at - now <= timedelta(hours=1)
    assert await scheduler_tick(engine) == 0  # the paused slots create no catch-up Occurrence
    again = await api_client.post(f"/api/v1/reminders/{reminder['id']}:resume", headers=auth("operator"))
    assert again.status_code == 409


async def test_a_reminder_paused_while_dispatched_stays_paused_after_its_occurrence(api_client, engine) -> None:
    from app.queue.occurrences import resolve_occurrences

    source, reminder = await _interval_reminder(api_client, engine)
    assert await scheduler_tick(engine) == 1
    await api_client.post(f"/api/v1/reminders/{reminder['id']}:pause", headers=auth("operator"))
    async with engine.begin() as conn:
        task = (await conn.execute(text("SELECT id, execution_payload FROM agent_tasks"))).mappings().one()
        outcome = await resolve_occurrences(conn, task_id=task["id"], source_id=source,
                                            payload=task["execution_payload"], performed={"reconcile"}, priority=100)
        await conn.execute(text("UPDATE agent_tasks SET task_status = 'completed' WHERE id = :t"), {"t": task["id"]})
    assert outcome["satisfied"] == [task["execution_payload"]["occurrences"][0]["key"]]
    detail = (await api_client.get(f"/api/v1/reminders/{reminder['id']}", headers=auth("read_only"))).json()["data"]
    assert detail["status"] == "paused" and detail["last_success_at"] is not None
    resumed = (await api_client.post(f"/api/v1/reminders/{reminder['id']}:resume", headers=auth("operator"))).json()
    assert resumed["data"]["status"] == "scheduled"


async def test_resume_while_an_open_task_holds_the_occurrence_keeps_it_dispatched(api_client, engine) -> None:
    source, reminder = await _interval_reminder(api_client, engine)
    assert await scheduler_tick(engine) == 1
    await api_client.post(f"/api/v1/reminders/{reminder['id']}:pause", headers=auth("operator"))
    resumed = (await api_client.post(f"/api/v1/reminders/{reminder['id']}:resume", headers=auth("operator"))).json()
    assert resumed["data"]["status"] == "dispatched"
    listed = (await api_client.get(f"/api/v1/sources/{source}/reminders", headers=auth("read_only"))).json()["data"]
    assert [r["id"] for r in listed] == [reminder["id"]]


async def test_updating_a_schedule_recomputes_the_next_slot_and_rejects_duplicates(api_client, engine) -> None:
    async with engine.begin() as conn:
        source = await f.source(conn, await f.company(conn))
    created = (await api_client.post(f"/api/v1/sources/{source}/reminders", headers=auth("operator"), json={
        "reminder_type": "incremental_discovery", "schedule_type": "fixed_time",
        "scheduled_local_times": ["06:00", "18:00"], "timezone": "Asia/Kolkata"})).json()["data"]
    morning = next(r for r in created if r["scheduled_local_time"].startswith("06:00"))
    changed = await api_client.patch(f"/api/v1/reminders/{morning['id']}", headers=auth("operator"),
                                     json={"scheduled_local_time": "07:30", "priority": 300})
    assert changed.status_code == 200, changed.text
    data = changed.json()["data"]
    from datetime import datetime
    from zoneinfo import ZoneInfo

    local = datetime.fromisoformat(data["next_execution_at"]).astimezone(ZoneInfo("Asia/Kolkata"))
    assert (local.hour, local.minute) == (7, 30) and data["priority"] == 300
    clash = await api_client.patch(f"/api/v1/reminders/{morning['id']}", headers=auth("operator"),
                                   json={"scheduled_local_time": "18:00"})
    assert clash.status_code == 409
    wrong = await api_client.patch(f"/api/v1/reminders/{morning['id']}", headers=auth("operator"),
                                   json={"interval_seconds": 3600})
    assert wrong.status_code == 400
    forbidden = await api_client.post(f"/api/v1/reminders/{morning['id']}:pause", headers=auth("read_only"))
    assert forbidden.status_code == 403


async def test_the_orphan_sweep_returns_unreferenced_dispatched_reminders(api_client, engine) -> None:
    from app.manager.orphans import sweep_orphan_reminders

    source, reminder = await _interval_reminder(api_client, engine)
    assert await scheduler_tick(engine) == 1
    assert await sweep_orphan_reminders(engine) == []  # its Occurrence is in a waiting task
    async with engine.begin() as conn:  # a bug or a manual change loses the task
        await conn.execute(text("DELETE FROM agent_tasks"))
    assert await sweep_orphan_reminders(engine) == [reminder["id"]]
    async with engine.connect() as conn:
        assert (await conn.execute(text("SELECT status FROM reminders"))).scalar_one() == "scheduled"
