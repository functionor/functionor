"""FastAPI application factory (Requirement 40)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

from fastapi import APIRouter, FastAPI, Request
from sqlalchemy import text

from app.api.common import AppContext, context, envelope, install_error_handlers
from app.api.routers import companies, jobs, reminders, reports, sources, workers
from app.config.shared import SharedConfigStore
from app.core.settings import Settings, get_settings
from app.database.engine import create_engine
from app.security.url_guard import UrlGuard

API_PREFIX = "/api/v1"


def build_context(settings: Settings) -> AppContext:
    return AppContext(settings=settings, engine=create_engine(settings), shared=SharedConfigStore(settings.config_dir),
                      guard=UrlGuard(settings))


def create_app(ctx: AppContext | None = None) -> FastAPI:
    owns_engine = ctx is None

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        app.state.context = ctx or build_context(get_settings())
        yield
        if owns_engine:
            await app.state.context.engine.dispose()

    app = FastAPI(title="Job Monitoring Framework API", version="0.1.0", lifespan=lifespan,
                  description="Backend API for companies, career Sources, schedules, workers, jobs and reports. "
                              "Every endpoint except /health requires an X-API-Key header.")
    if ctx is not None:
        app.state.context = ctx
    install_error_handlers(app)

    health = APIRouter(tags=["health"])

    @health.get(f"{API_PREFIX}/health")
    async def get_health(request: Request) -> Any:
        async with context(request).engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
        shared = context(request).shared
        return envelope({"status": "ok", "database": "ok", "shared_config": shared.current.versions,
                         "shared_config_error": shared.last_error})

    app.include_router(health)
    for router in (companies.router, sources.router, reminders.router, reports.router, workers.router,
                   jobs.router):
        app.include_router(router, prefix=API_PREFIX)
    return app
