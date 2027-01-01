"""Type 5 browser fetcher (design.md section 8, Requirements 16.1 to 16.5, 11.6 and 41.4).

* One Chromium process per Worker_Runtime (``BrowserPool``), started on the first browser task.
* One new ``BrowserContext`` per assignment (``BrowserSession``), closed afterwards, so no cookies or storage
  carry into the next assignment (Requirement 16.5).
* ``context.route`` aborts every request whose resource type the Source does not need (images, media, fonts and
  stylesheets by default) and every request to a configured ad or analytics host (Requirement 16.3). Service
  workers are blocked, so routing sees every request.
* All browser traffic goes through the session's local validating proxy (``browser_proxy``); the browser itself
  is launched with a proxy that refuses everything, so no request can bypass validation.
* Navigation and pagination use declarative actions only (``goto``, ``wait_for_selector``, ``click``,
  ``scroll_until``, ``select_option``, ``extract``) with timeouts and iteration caps. No script text from
  configuration or an LLM is evaluated.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import shutil
from collections import Counter
from pathlib import Path
from typing import Any
from urllib.parse import urljoin, urlsplit

from app.config.models import BrowserConfig, SourceConfig
from app.extraction.browser_proxy import ValidatingProxy
from app.extraction.http import AccessContext, FetchError, HttpFetcher
from app.extraction.listing import listing_identity
from app.extraction.pagination import ListingPage, PageRef, PaginationOutcome, Paginator, StopRule
from app.extraction.parsing import ParsedListing, parse_listing
from app.security.url_guard import UrlGuard

log = logging.getLogger(__name__)

SYSTEM_BROWSERS = ("/usr/bin/chromium", "/usr/bin/chromium-browser", "/usr/bin/google-chrome",
                   "/usr/bin/google-chrome-stable")
LAUNCH_ARGS = ["--disable-background-networking", "--disable-component-update", "--disable-default-apps",
               "--disable-domain-reliability", "--disable-sync", "--metrics-recording-only", "--no-first-run",
               "--dns-prefetch-disable", "--disable-features=Translate,OptimizationHints,MediaRouter"]


class BrowserUnavailable(RuntimeError):
    """Playwright or a Chromium executable is missing on this machine."""


def browser_executable(configured: str | None = None) -> str | None:
    """The Chromium to launch: the configured path, Playwright's own download, or a system Chromium."""
    if configured:
        return configured
    cache = Path.home() / ".cache" / "ms-playwright"
    if any(cache.glob("chromium*/chrome-linux*/chrome")) or any(cache.glob("chromium_headless_shell*/*/chrome-headless-shell")):
        return None  # Playwright finds its own build
    for candidate in SYSTEM_BROWSERS:
        if shutil.which(candidate):
            return candidate
    return None


def browser_available(configured: str | None = None) -> bool:
    try:
        import playwright.async_api  # noqa: F401
    except ImportError:
        return False
    if browser_executable(configured):
        return True
    cache = Path.home() / ".cache" / "ms-playwright"
    return cache.exists() and any(cache.iterdir())


class BrowserPool:
    """The Worker_Runtime's one Chromium process and its sessions."""

    def __init__(self, guard: UrlGuard, fetcher: HttpFetcher, *, limiter: Any = None,
                 executable: str | None = None, no_sandbox: bool = False, slots: int = 2):
        self.guard, self.fetcher, self.limiter = guard, fetcher, limiter
        self.executable, self.no_sandbox = executable, no_sandbox
        self.semaphore = asyncio.Semaphore(max(1, slots))  # the process's browser share (design.md section 8)
        self._playwright: Any = None
        self._browser: Any = None
        self._deny: ValidatingProxy | None = None
        self._lock = asyncio.Lock()
        self.launches = 0

    async def _ensure(self) -> Any:
        async with self._lock:
            if self._browser is not None and self._browser.is_connected():
                return self._browser
            try:
                from playwright.async_api import async_playwright
            except ImportError as exc:
                raise BrowserUnavailable("playwright is not installed") from exc
            if self._playwright is None:
                self._playwright = await async_playwright().start()
            if self._deny is None:
                self._deny = await ValidatingProxy.deny_all(self.guard).start()
            options: dict[str, Any] = {"headless": True, "args": list(LAUNCH_ARGS),
                                       # everything not routed through a session proxy is refused
                                       "proxy": {"server": self._deny.url, "bypass": "<-loopback>"}}
            executable = browser_executable(self.executable)
            if executable:
                options["executable_path"] = executable
            if self.no_sandbox:
                options["args"].append("--no-sandbox")
            try:
                self._browser = await self._playwright.chromium.launch(**options)
            except Exception as exc:  # no executable, missing system libraries
                raise BrowserUnavailable(f"Chromium could not start: {exc}") from exc
            self.launches += 1
            return self._browser

    async def session(self, config: SourceConfig, access: AccessContext) -> BrowserSession:
        await self.semaphore.acquire()
        try:
            browser = await self._ensure()
            proxy = await ValidatingProxy(self.guard, self.fetcher, access, limiter=self.limiter).start()
            session = BrowserSession(self, browser, config.browser or BrowserConfig(), config, access, proxy)
            await session.open()
            return session
        except BaseException:
            self.semaphore.release()
            raise

    async def close(self) -> None:
        if self._browser is not None:
            try:
                await self._browser.close()
            except Exception:
                log.exception("browser close failed")
            self._browser = None
        if self._playwright is not None:
            await self._playwright.stop()
            self._playwright = None
        if self._deny is not None:
            await self._deny.close()
            self._deny = None


class BrowserSession:
    """One assignment's browser context (Requirement 16.5)."""

    def __init__(self, pool: BrowserPool, browser: Any, browser_config: BrowserConfig, config: SourceConfig,
                 access: AccessContext, proxy: ValidatingProxy):
        self.pool, self.browser, self.settings, self.config = pool, browser, browser_config, config
        self.access, self.proxy = access, proxy
        self.context: Any = None
        self.page: Any = None
        self.allowed: Counter[str] = Counter()
        self.blocked: Counter[str] = Counter()
        self.robots_refused = 0
        self.navigations = 0
        self.actions = 0
        self._closed = False

    def use(self, config: SourceConfig) -> None:
        """Read with ``config`` from now on: the assignment's own configuration, or a candidate under validation
        (the context, its cookies and its proxy stay the same)."""
        self.config = config
        self.settings = config.browser or BrowserConfig()

    async def open(self) -> None:
        self.context = await self.browser.new_context(
            service_workers="block", proxy={"server": self.proxy.url, "bypass": "<-loopback>"},
            accept_downloads=False, java_script_enabled=True, user_agent=self.pool.fetcher.user_agent)
        self.context.set_default_timeout(self.settings.navigation_timeout_ms)
        await self.context.route("**/*", self._route)
        self.page = await self.context.new_page()

    async def _route(self, route: Any) -> None:
        request = route.request
        kind = request.resource_type
        host = (urlsplit(request.url).hostname or "").lower()
        blocked_host = any(host == h or host.endswith("." + h) for h in self.settings.blocked_hosts)
        if kind not in self.settings.allowed_resource_types or blocked_host:
            self.blocked["blocked_host" if blocked_host else kind] += 1
            await route.abort("blockedbyclient")
            return
        if kind == "document":
            try:
                allowed = await self.pool.fetcher.robots_allowed(request.url, self.access)
            except (FetchError, ValueError):
                allowed = False
            if not allowed:
                self.robots_refused += 1
                self.blocked["robots"] += 1
                await route.abort("blockedbyclient")
                return
        self.allowed[kind] += 1
        await route.continue_()

    # ------------------------------------------------------------------ actions

    async def _goto(self, url: str, page: Any = None) -> None:
        self.navigations += 1
        response = await (page or self.page).goto(url, wait_until="domcontentloaded",
                                                  timeout=self.settings.navigation_timeout_ms)
        if response is None:
            raise FetchError("connect", f"browser navigation to {url} failed", url=url)
        if response.status in (429, 503):
            raise FetchError("rate_limited", f"HTTP {response.status} from {urlsplit(url).hostname}",
                             status=response.status, url=url)
        if response.status >= 400:
            raise FetchError("http_status" if response.status < 500 else "server_error",
                             f"HTTP {response.status} from {url}", status=response.status, url=url)

    async def run_actions(self, base_url: str) -> str | None:
        """Run the configured actions; returns the selector of an ``extract`` action, if any."""
        extract = None
        for action in self.settings.actions:
            self.actions += 1
            if action.action == "goto":
                await self._goto(urljoin(base_url, action.url or ""))
            elif action.action == "wait_for_selector":
                await self.page.wait_for_selector(action.selector, timeout=action.timeout_ms)
            elif action.action == "click":
                await self.page.click(action.selector, timeout=action.timeout_ms)
                await self._settle()
            elif action.action == "select_option":
                await self.page.select_option(action.selector, action.value, timeout=action.timeout_ms)
                await self._settle()
            elif action.action == "scroll_until":
                for _ in range(action.max_iterations):
                    if await self.page.locator(action.selector).count():
                        break
                    await self.page.mouse.wheel(0, 4000)
                    await self._settle()
            elif action.action == "extract":
                extract = action.selector
        return extract

    async def _settle(self) -> None:
        if self.settings.settle_ms:
            await asyncio.sleep(self.settings.settle_ms / 1000)

    async def _ready(self) -> None:
        if self.settings.wait_for_network_idle:
            await self.page.wait_for_load_state("networkidle", timeout=self.settings.navigation_timeout_ms)
        if self.settings.ready_selector:
            await self.page.wait_for_selector(self.settings.ready_selector, state="attached")

    async def _html(self, extract: str | None) -> bytes:
        """The rendered markup, or only the element an ``extract`` action names."""
        if extract:
            inner = await self.page.locator(extract).first.inner_html()
            return f"<html><body>{inner}</body></html>".encode()
        return (await self.page.content()).encode()

    # ------------------------------------------------------------------ fetcher interface

    async def render_listing(self, url: str) -> bytes:
        """A listing page reached by URL (page number, offset, cursor or next-link pagination)."""
        await self._goto(url)
        extract = await self.run_actions(url)
        await self._ready()
        return await self._html(extract)

    async def render_description(self, url: str) -> bytes:
        """A JavaScript description page, in a page of its own (descriptions are read concurrently)."""
        page = await self.context.new_page()
        try:
            await self._goto(url, page)
            if self.settings.description_ready_selector:
                await page.wait_for_selector(self.settings.description_ready_selector, state="attached")
            return (await page.content()).encode()
        except FetchError:
            raise
        except Exception as exc:  # a Playwright timeout or navigation error: this description is not read
            raise FetchError("browser", f"browser could not render {url}: {exc}"[:500], url=url) from exc
        finally:
            await page.close()

    async def scan_listing(self, scanner: Any, *, stop: StopRule | None = None) -> PaginationOutcome:
        """Listings paginated inside the page: a next button, a load-more button or infinite scrolling. Each step
        is one ``ListingPage`` with the listings that step added; the usual completeness checks apply."""
        url = scanner.listing_url
        kind = self.config.pagination.type
        pages: list[ListingPage] = []
        seen: set[str] = set()
        paginator = Paginator(self.config.pagination, url, max_pages=scanner.defaults.max_pages,
                              tolerance=scanner.defaults.count_tolerance,
                              allow_duplicate_listings=self.config.allow_duplicate_listings,
                              identity=_identity)
        try:
            await self._goto(url)
            extract = await self.run_actions(url)
            await self._ready()
            for step in range(1, self.settings.max_iterations + 2):
                if step > self.settings.max_iterations:
                    return paginator.check(PaginationOutcome(pages, "partial", "runaway", _total(pages)))
                if not scanner.time_left():
                    return PaginationOutcome(pages, "partial", "fetch_error", _total(pages),
                                             [{"kind": "time_budget", "message": "max_task_duration reached"}])
                body = await self._html(extract)
                listing = parse_listing(self.config.listing, self.config.pagination, body, base_url=self.page.url)
                if kind == "next_link":  # a button replaces the listings: every step is a page of its own
                    fresh = listing.items
                else:  # load more and infinite scroll append: a step holds the listings it added
                    fresh = [i for i in listing.items if _identity(i) not in seen]
                    seen.update(k for k in (_identity(i) for i in listing.items) if k)
                digest = hashlib.sha256(repr([sorted(i.items()) for i in fresh]).encode()).hexdigest()
                page = ListingPage(PageRef(step, self.page.url), ParsedListing(fresh, listing.total, None, None), digest)
                if fresh or not pages:
                    pages.append(page)
                if stop is not None and fresh and stop(page):
                    return paginator.check(PaginationOutcome(pages, "incremental", "boundary_reached", _total(pages)))
                advanced = await self._advance(kind, len(listing.items))
                if advanced is None:  # a valid end: no next button, no load-more button, or the end marker
                    return paginator.check(PaginationOutcome(pages, "complete", f"{kind}_end", _total(pages)))
                if advanced is False:
                    return paginator.check(PaginationOutcome(pages, "partial", "scroll_stalled", _total(pages)))
        except FetchError as exc:
            return PaginationOutcome(pages, "partial", "fetch_error", _total(pages),
                                     [{"kind": exc.kind, "status": exc.status, "url": exc.url,
                                       "retry_after": exc.retry_after, "message": str(exc)[:500]}])
        except Exception as exc:  # Playwright timeouts and navigation errors: the scan is not complete
            return PaginationOutcome(pages, "partial", "structural_error", _total(pages),
                                     [{"kind": "structural", "message": f"browser: {exc}"[:500]}])
        return PaginationOutcome(pages, "partial", "runaway", _total(pages))

    async def _advance(self, kind: str, count: int) -> bool | None:
        """One pagination step. None: a valid end was reached. False: nothing changed (not a valid end)."""
        s = self.settings
        if kind == "next_link":
            selector = s.next_button_selector or self.config.pagination.next_link_selector
            button = self.page.locator(selector).first
            if not await button.count() or not await button.is_enabled():
                return None
            before = await self.page.content()
            await button.click()
            self.actions += 1
            for _ in range(50):  # wait until the listings changed
                await asyncio.sleep(max(0.02, s.settle_ms / 1000 / 5))
                if await self.page.content() != before:
                    break
            await self._settle()
            return True
        if kind == "load_more":
            button = self.page.locator(s.load_more_selector).first
            if not await button.count() or not await button.is_visible() or not await button.is_enabled():
                return None
            await button.click()
            self.actions += 1
            await self._wait_for_more(count)
            return True
        # infinite scroll: only an end marker makes the listing complete
        if s.end_selector and await self.page.locator(s.end_selector).count():
            return None
        await self.page.mouse.wheel(0, 20_000)
        self.actions += 1
        grown = await self._wait_for_more(count)
        if not grown and s.end_selector and await self.page.locator(s.end_selector).count():
            return None
        return True if grown else False

    async def _wait_for_more(self, count: int) -> bool:
        selector = self.config.listing.item_selector or "*"
        for _ in range(max(1, int(self.settings.settle_ms / 50)) + 20):
            await asyncio.sleep(0.05)
            if await self.page.locator(selector).count() > count:
                await self._settle()
                return True
        return False

    def metrics(self) -> dict[str, Any]:
        return {"allowed_requests": dict(self.allowed), "blocked_requests": dict(self.blocked),
                "navigations": self.navigations, "actions": self.actions, "proxy": self.proxy.stats.as_dict()}

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            if self.context is not None:
                await self.context.close()
        finally:
            await self.proxy.close()
            self.pool.semaphore.release()


def _identity(item: dict[str, Any]) -> str | None:
    return listing_identity(item)


def _total(pages: list[ListingPage]) -> int | None:
    return next((p.listing.total for p in pages if p.listing.total is not None), None)
