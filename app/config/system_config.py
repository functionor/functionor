"""Access to the single ``system_config`` row (Requirements 6.1 to 6.6)."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Any

from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from app.config.models import SystemConfigValues

log = logging.getLogger(__name__)

_COLUMNS = tuple(SystemConfigValues.model_fields)
_JSON_COLUMNS = ("llm_settings", "runtime_settings")


class InvalidConfiguration(ValueError):
    pass


async def load_system_config(conn: AsyncConnection) -> SystemConfigValues:
    row = (await conn.execute(text(f"SELECT {', '.join(_COLUMNS)} FROM system_config WHERE id = 1"))).mappings().one()
    return SystemConfigValues.model_validate(dict(row))


async def update_system_config(conn: AsyncConnection, changes: dict[str, Any]) -> SystemConfigValues:
    """Validate the merged row, then write it and increment ``configuration_version``.

    Runs inside the caller's transaction. Nested ``llm_settings`` and ``runtime_settings`` changes are
    merged one level deep. An invalid result raises ``InvalidConfiguration`` and writes nothing.
    """
    unknown = set(changes) - set(_COLUMNS) or {"configuration_version"} & set(changes)
    if unknown:
        raise InvalidConfiguration(f"unknown or read-only settings: {sorted(unknown)}")
    row = (await conn.execute(text(f"SELECT {', '.join(_COLUMNS)} FROM system_config WHERE id = 1 FOR UPDATE"))
           ).mappings().one()
    merged = dict(row)
    for key, value in changes.items():
        if key in _JSON_COLUMNS and isinstance(value, dict):
            merged[key] = {**(merged[key] or {}), **value}
        else:
            merged[key] = value
    merged["configuration_version"] = int(row["configuration_version"]) + 1
    try:
        values = SystemConfigValues.model_validate(merged)
    except ValidationError as exc:
        raise InvalidConfiguration(str(exc)) from exc
    data = values.model_dump(mode="python")
    assignments = ", ".join(f"{c} = CAST(:{c} AS jsonb)" if c in _JSON_COLUMNS else f"{c} = :{c}" for c in _COLUMNS)
    params = {c: (json.dumps(values.model_dump(mode="json")[c]) if c in _JSON_COLUMNS else data[c]) for c in _COLUMNS}
    await conn.execute(text(f"UPDATE system_config SET {assignments}, updated_at = now() WHERE id = 1"), params)
    await conn.execute(text("SELECT pg_notify('jm_config', :v)"), {"v": str(values.configuration_version)})
    if _budget_raised(row, values):  # enrichment held back by the budget or the provider resumes now (32.8)
        woken = await conn.execute(text("""
            UPDATE agent_tasks SET available_at = clock_timestamp(), updated_at = clock_timestamp()
             WHERE task_type = 'llm_enrichment' AND task_status = 'queued' AND available_at > clock_timestamp()
               AND (error_message LIKE 'LLM budget unavailable%' OR error_message LIKE 'llm provider % unavailable')"""))
        if woken.rowcount:
            await conn.execute(text("SELECT pg_notify('jm_tasks', 'enrichment')"))
    return values


BUDGET_LIMITS = ("daily_llm_request_budget", "daily_llm_token_budget", "daily_llm_cost_budget",
                 "monthly_llm_cost_budget", "max_enrichment_workers")


def _budget_raised(before: Any, after: SystemConfigValues) -> bool:
    """A budget limit went up, or the LLM provider settings changed."""
    if any(getattr(after, name) > before[name] for name in BUDGET_LIMITS):
        return True
    old = before["llm_settings"] or {}
    return (old.get("provider"), old.get("enabled")) != (after.llm_settings.provider, after.llm_settings.enabled)


class SystemConfigCache:
    """Per-process cache that reloads when ``configuration_version`` changes (Requirement 6.5).

    Claim transactions always read limits fresh from the row; this cache serves everything else.
    """

    def __init__(self, engine: AsyncEngine, reload_interval_s: float = 10.0):
        self.engine = engine
        self.reload_interval_s = reload_interval_s
        self._values: SystemConfigValues | None = None
        self._checked_at = 0.0
        self._lock = asyncio.Lock()

    async def get(self) -> SystemConfigValues:
        if self._values is None or time.monotonic() - self._checked_at >= self.reload_interval_s:
            await self.refresh()
        assert self._values is not None
        return self._values

    async def refresh(self) -> SystemConfigValues:
        async with self._lock:
            async with self.engine.connect() as conn:
                version = (await conn.execute(text("SELECT configuration_version FROM system_config WHERE id = 1"))
                           ).scalar_one()
                if self._values is None or version != self._values.configuration_version:
                    values = await load_system_config(conn)
                    if self._values is not None:
                        log.info("system configuration reloaded",
                                 extra={"configuration_version": values.configuration_version,
                                        "max_agents": values.max_agents})
                    self._values = values
            self._checked_at = time.monotonic()
            return self._values
