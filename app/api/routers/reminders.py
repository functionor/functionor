"""Reminder endpoints (Requirement 38.1). Pause, resume and updates follow in task 12."""

from __future__ import annotations

import uuid
from datetime import datetime, time
from typing import Any, Literal

from fastapi import APIRouter, Query, Request
from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.api.common import EVERYONE, OPERATORS, Envelope, context, envelope, require
from app.services import reminders as svc

router = APIRouter(tags=["reminders"])


class ReminderIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reminder_type: Literal["incremental_discovery", "complete_reconciliation", "description_verification",
                           "expiration_verification"]
    schedule_type: Literal["interval", "fixed_time"]
    interval_seconds: int | None = Field(default=None, ge=60, le=31 * 86400)
    scheduled_local_times: list[time] = Field(default_factory=list, max_length=48)
    timezone: str = Field(default="UTC", min_length=1, max_length=64)
    priority: int = Field(default=100, ge=0, le=1000)
    start_at: datetime | None = None

    @model_validator(mode="after")
    def _shape(self) -> ReminderIn:
        if self.schedule_type == "interval" and (self.interval_seconds is None or self.scheduled_local_times):
            raise ValueError("interval schedules need interval_seconds and no scheduled_local_times")
        if self.schedule_type == "fixed_time" and (self.interval_seconds is not None or not self.scheduled_local_times):
            raise ValueError("fixed_time schedules need scheduled_local_times and no interval_seconds")
        if self.start_at is not None and self.start_at.tzinfo is None:
            raise ValueError("start_at must include a time zone offset")
        return self


@router.post("/sources/{source_id}/reminders", status_code=201, response_model=Envelope[list[dict[str, Any]]],
             dependencies=[require(*OPERATORS)])
async def create_reminders(source_id: uuid.UUID, body: ReminderIn, request: Request) -> Any:
    async with context(request).engine.begin() as conn:
        rows = await svc.create_reminders(conn, source_id, reminder_type=body.reminder_type,
                                          schedule_type=body.schedule_type, interval_seconds=body.interval_seconds,
                                          local_times=body.scheduled_local_times, timezone=body.timezone,
                                          priority=body.priority, start_at=body.start_at)
    return envelope(rows, status=201)


@router.get("/reminders/upcoming", response_model=Envelope[list[dict[str, Any]]], dependencies=[require(*EVERYONE)])
async def upcoming(request: Request, source_id: uuid.UUID | None = None,
                   limit: int = Query(50, ge=1, le=200)) -> Any:
    async with context(request).engine.connect() as conn:
        return envelope(await svc.upcoming(conn, source_id=source_id, limit=limit))


class ReminderPatch(BaseModel):
    model_config = ConfigDict(extra="forbid")

    interval_seconds: int | None = Field(default=None, ge=60, le=31 * 86400)
    scheduled_local_time: time | None = None
    timezone: str | None = Field(default=None, min_length=1, max_length=64)
    priority: int | None = Field(default=None, ge=0, le=1000)
    is_active: bool | None = None


@router.get("/reminders/{reminder_id}", response_model=Envelope[dict[str, Any]], dependencies=[require(*EVERYONE)])
async def get_reminder(reminder_id: uuid.UUID, request: Request) -> Any:
    async with context(request).engine.connect() as conn:
        return envelope(await svc.get_reminder(conn, reminder_id))


@router.get("/sources/{source_id}/reminders", response_model=Envelope[list[dict[str, Any]]],
            dependencies=[require(*EVERYONE)])
async def list_source_reminders(source_id: uuid.UUID, request: Request) -> Any:
    async with context(request).engine.connect() as conn:
        return envelope(await svc.list_reminders(conn, source_id))


@router.patch("/reminders/{reminder_id}", response_model=Envelope[dict[str, Any]], dependencies=[require(*OPERATORS)])
async def update_reminder(reminder_id: uuid.UUID, body: ReminderPatch, request: Request) -> Any:
    async with context(request).engine.begin() as conn:
        return envelope(await svc.update_reminder(conn, reminder_id, body.model_dump(exclude_unset=True)))


@router.post("/reminders/{reminder_id}:pause", response_model=Envelope[dict[str, Any]],
             dependencies=[require(*OPERATORS)])
async def pause_reminder(reminder_id: uuid.UUID, request: Request) -> Any:
    async with context(request).engine.begin() as conn:
        return envelope(await svc.pause_reminder(conn, reminder_id))


@router.post("/reminders/{reminder_id}:resume", response_model=Envelope[dict[str, Any]],
             dependencies=[require(*OPERATORS)])
async def resume_reminder(reminder_id: uuid.UUID, request: Request) -> Any:
    async with context(request).engine.begin() as conn:
        return envelope(await svc.resume_reminder(conn, reminder_id))
