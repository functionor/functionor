"""Async engine construction. Every process uses one pooled engine (Requirement 34.7)."""

from __future__ import annotations

from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.core.logging import register_secret
from app.core.settings import Settings


def create_engine(settings: Settings, *, pool_size: int | None = None, max_overflow: int | None = None) -> AsyncEngine:
    url = settings.database_url.get_secret_value()
    engine = create_async_engine(
        url,
        pool_size=pool_size if pool_size is not None else settings.db_pool_size,
        max_overflow=max_overflow if max_overflow is not None else settings.db_max_overflow,
        pool_pre_ping=True,
    )
    if engine.url.password:
        register_secret(engine.url.password)
    return engine
