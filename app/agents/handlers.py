"""Builds a Worker_Runtime with the handlers and shared services of this build."""

from __future__ import annotations

from typing import Any

from sqlalchemy.ext.asyncio import AsyncEngine

from app.agents.runtime import Handler, WorkerRuntime
from app.config.shared import SharedConfigStore
from app.config.system_config import SystemConfigCache
from app.core.settings import Settings
from app.enrichment.service import EnrichmentServices, run_enrichment
from app.extraction.browser import BrowserPool
from app.extraction.host_limiter import HostLimiter
from app.extraction.http import HttpFetcher
from app.llm.mock import MockProvider
from app.llm.provider import LLMProvider
from app.scans.full_set import SCAN_TASK_TYPES, ScanServices, run_full_set_scan
from app.security.url_guard import UrlGuard


def default_providers(settings: Settings | None = None) -> dict[str, LLMProvider]:
    """The providers of this build: the MockProvider, and the OpenAI adapter when ``OPENAI_API_KEY`` is set. The
    adapter is still used only when ``llm_settings.provider = "openai"`` and ``llm_settings.enabled = true``."""
    providers: dict[str, LLMProvider] = {"mock": MockProvider()}
    key = settings.openai_api_key.get_secret_value() if settings is not None and settings.openai_api_key else None
    if key:
        from app.llm.openai import OpenAIProvider

        providers["openai"] = OpenAIProvider(key)
    return providers


def build_services(engine: AsyncEngine, settings: Settings, shared: SharedConfigStore | None = None,
                   providers: dict[str, LLMProvider] | None = None) -> dict[str, Any]:
    shared = shared or SharedConfigStore(settings.config_dir)
    defaults = shared.current.website.runtime_defaults
    limiter = HostLimiter(engine, processes=settings.worker_processes)
    fetcher = HttpFetcher(UrlGuard(settings), live_access_enabled=settings.live_access_enabled,
                          user_agent=settings.user_agent, max_redirects=defaults.max_redirects,
                          retries=defaults.http_retries, robots_ttl_s=defaults.robots_cache_ttl_s,
                          limiter=limiter.request)
    config = SystemConfigCache(engine, reload_interval_s=5.0)
    enrichment = EnrichmentServices(providers or default_providers(settings), shared, config)
    slots = settings.resolved_browser_slots()
    browser = BrowserPool(fetcher.guard, fetcher, limiter=limiter.request, executable=settings.browser_executable,
                          no_sandbox=settings.browser_no_sandbox, slots=slots) if slots else None
    return {"scan": ScanServices(fetcher, limiter, shared, config, browser=browser), "enrichment": enrichment,
            "shared": shared, "config": config, "settings": settings, "browser_slots": slots}


async def close_services(services: dict[str, Any]) -> None:
    """Close the shared HTTP client and the browser of a Worker_Runtime's services."""
    scan = services.get("scan")
    if scan is None:
        return
    if getattr(scan, "browser", None) is not None:
        await scan.browser.close()
    await scan.fetcher.aclose()


def monitoring_handlers() -> dict[str, Handler]:
    from app.onboarding.learning import run_learning

    return {**{task_type: run_full_set_scan for task_type in SCAN_TASK_TYPES}, "website_learning": run_learning}


def handlers_for(pools: list[str]) -> dict[str, Handler]:
    """Handlers per pool: ``monitoring`` (Source scans) and ``enrichment`` (LLM batches). Unknown pools are
    rejected so that a typo cannot start a runtime that claims nothing."""
    unknown = set(pools) - {"monitoring", "enrichment"}
    if unknown:
        raise ValueError(f"unknown worker pools: {sorted(unknown)}")
    handlers: dict[str, Handler] = {}
    if "monitoring" in pools:
        handlers.update(monitoring_handlers())
    if "enrichment" in pools:
        handlers["llm_enrichment"] = run_enrichment
    return handlers


async def build_runtime(engine: AsyncEngine, settings: Settings, pools: list[str]) -> WorkerRuntime:
    services = build_services(engine, settings)
    slots = services["browser_slots"] if "monitoring" in pools else 0
    return WorkerRuntime(engine, settings, handlers_for(pools), services=services, browser_slots=slots)
