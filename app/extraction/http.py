"""Safe, polite HTTP fetching (design.md section 8, Requirements 17 and 41.4, Property 31).

* Every hop (first request and each redirect, at most ``max_redirects``) is validated by the
  URL_Guard, and the connection goes to the validated address only: the URL carries the IP and the
  ``Host`` header and TLS SNI carry the name, so DNS cannot change between check and connect.
* Bodies are streamed with a byte limit; requests have connect, read and total time limits.
* robots.txt is honoured per host, and requests to non-fixture hosts pass the live-access gate.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import time
import urllib.robotparser
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from http.cookiejar import CookieJar, DefaultCookiePolicy
from typing import Any
from urllib.parse import urljoin, urlsplit, urlunsplit

import httpx

from app.agents.resources import WaitStats
from app.security.url_guard import Target, UrlBlocked, UrlGuard

# The worker on whose behalf the current asyncio task makes requests (set by the Worker_Runtime).
CURRENT_WORKER: ContextVar[str | None] = ContextVar("jm_current_worker", default=None)

log = logging.getLogger(__name__)

REDIRECT_STATUSES = {301, 302, 303, 307, 308}


class FetchError(Exception):
    """A request failed. ``kind`` tells retryable network problems from structural ones."""

    def __init__(self, kind: str, message: str, *, status: int | None = None, retry_after: float | None = None,
                 url: str | None = None):
        super().__init__(message)
        self.kind, self.status, self.retry_after, self.url = kind, status, retry_after, url

    @property
    def temporary(self) -> bool:
        return self.kind in ("timeout", "connect", "server_error", "rate_limited", "domain_blocked")


@dataclass
class AccessContext:
    """What the live-access gate needs to know about the request's Source (Requirement 19.6, 19.9)."""

    authorized: bool = False
    live_validation_passed: bool = False
    scheduled: bool = False

    @classmethod
    def from_source(cls, access_policy: dict[str, Any] | None, *, scheduled: bool) -> AccessContext:
        policy = access_policy or {}
        return cls(authorized=bool(policy.get("authorized_at")),
                   live_validation_passed=(policy.get("live_validation") or {}).get("status") == "passed",
                   scheduled=scheduled)


@dataclass
class FetchResult:
    url: str
    status: int
    headers: dict[str, str]
    body: bytes
    elapsed_ms: float
    redirects: list[str] = field(default_factory=list)

    @property
    def not_modified(self) -> bool:
        return self.status == 304

    def text(self) -> str:
        charset = "utf-8"
        content_type = self.headers.get("content-type", "")
        if "charset=" in content_type:
            charset = content_type.split("charset=", 1)[1].split(";")[0].strip() or "utf-8"
        return self.body.decode(charset, errors="replace")


@dataclass
class FetchStats:
    requests: int = 0
    bytes: int = 0
    not_modified: int = 0
    errors: int = 0
    duration_ms: float = 0.0

    def as_dict(self) -> dict[str, Any]:
        return {"requests": self.requests, "bytes": self.bytes, "not_modified": self.not_modified,
                "errors": self.errors, "duration_ms": round(self.duration_ms, 1)}


Limiter = Callable[[str], Any]  # returns an async context manager for one request to the domain


class LiveAccessDenied(FetchError):
    def __init__(self, message: str):
        super().__init__("access_denied", message)


class HttpFetcher:
    def __init__(self, guard: UrlGuard, *, live_access_enabled: bool, user_agent: str, connect_timeout_s: float = 10.0,
                 read_timeout_s: float = 30.0, total_timeout_s: float = 60.0, max_redirects: int = 5,
                 retries: int = 2, robots: bool = True, robots_ttl_s: float = 86400.0,
                 limiter: Limiter | None = None, client: httpx.AsyncClient | None = None,
                 http_share: int | None = None, per_worker: int | None = None):
        self.guard = guard
        self.live_access_enabled = live_access_enabled
        self.user_agent = user_agent
        self.total_timeout_s = total_timeout_s
        self.max_redirects = max_redirects
        self.retries = retries
        self.robots = robots
        self.robots_ttl_s = robots_ttl_s
        self.limiter = limiter
        self.permit_waits = WaitStats()
        self.configure_permits(http_share, per_worker)
        self._robots: dict[tuple[str, str, int], tuple[float, urllib.robotparser.RobotFileParser | None]] = {}
        self._robots_lock = asyncio.Lock()
        # The client is shared by every worker of the process, so it keeps no cookies: a session cookie is
        # company-specific state and must never outlive an assignment (Requirement 5.2). Connection pools are
        # kept across assignments, because they hold no company-specific state (Requirement 5.9).
        self.client = client or httpx.AsyncClient(
            timeout=httpx.Timeout(read_timeout_s, connect=connect_timeout_s), follow_redirects=False,
            limits=httpx.Limits(max_connections=200, max_keepalive_connections=50), trust_env=False,
            headers={"User-Agent": user_agent, "Accept-Encoding": "gzip, deflate"},
            cookies=CookieJar(policy=DefaultCookiePolicy(allowed_domains=[])))  # a Cookies copy would drop the policy

    async def aclose(self) -> None:
        await self.client.aclose()

    # ------------------------------------------------------------------ HTTP permits

    def configure_permits(self, http_share: int | None, per_worker: int | None) -> None:
        """HTTP limits cap requests, not workers (design.md section 5): ``http_share`` permits for the whole
        process (``floor(max_global_http_requests / live processes)``) and ``per_worker`` for each worker."""
        if http_share != getattr(self, "http_share", object()):
            self.http_share = http_share
            self._process_permits = asyncio.Semaphore(http_share) if http_share else None
        if per_worker != getattr(self, "per_worker", object()):
            self.per_worker = per_worker
            self._worker_permits: dict[str, asyncio.Semaphore] = {}

    def forget_worker(self, worker_id: str) -> None:
        self._worker_permits.pop(worker_id, None)

    @asynccontextmanager
    async def _permits(self) -> AsyncIterator[None]:
        started = time.perf_counter()
        worker = CURRENT_WORKER.get()
        own = None
        if worker is not None and self.per_worker:
            own = self._worker_permits.setdefault(worker, asyncio.Semaphore(self.per_worker))
        shared = self._process_permits
        async with own if own is not None else contextlib.nullcontext():  # a worker waits on its own permits first
            async with shared if shared is not None else contextlib.nullcontext():
                self.permit_waits.add(time.perf_counter() - started)
                yield

    # ------------------------------------------------------------------ gate

    def _check_access(self, target: Target, access: AccessContext) -> None:
        if target.fixture:
            return
        if not self.live_access_enabled:
            raise LiveAccessDenied(f"live access is disabled; refusing {target.host}")
        if not access.authorized:
            raise LiveAccessDenied(f"no recorded access authorization for {target.host}")
        if access.scheduled and not access.live_validation_passed:
            raise LiveAccessDenied(f"{target.host} has not passed live validation; scheduled monitoring refused")

    # ------------------------------------------------------------------ public

    def check_access(self, target: Target, access: AccessContext) -> None:
        """The live-access gate for one resolved target; raises ``LiveAccessDenied``. The browser's validating
        proxy applies it to every request the browser makes (design.md section 8, Browser fetcher)."""
        self._check_access(target, access)

    async def robots_allowed(self, url: str, access: AccessContext, stats: FetchStats | None = None) -> bool:
        """Whether robots.txt of the URL's host allows the URL for this user agent (cached per host)."""
        if not self.robots:
            return True
        target = await self.guard.resolve(url)
        self._check_access(target, access)
        return await self._robots_allow(target, url, access, stats if stats is not None else FetchStats())

    async def get(self, url: str, *, access: AccessContext, max_bytes: int, stats: FetchStats | None = None,
                  headers: dict[str, str] | None = None, etag: str | None = None,
                  last_modified: str | None = None, check_robots: bool = True, method: str = "GET",
                  json_body: dict[str, Any] | None = None) -> FetchResult:
        """A validated request. ``method`` is GET, or POST with ``json_body`` for a platform's search endpoint
        (read-only, never a form submission); a POST follows no redirect."""
        stats = stats if stats is not None else FetchStats()
        conditional = dict(headers or {})
        if etag:
            conditional["If-None-Match"] = etag
        if last_modified:
            conditional["If-Modified-Since"] = last_modified
        body = None
        if method == "POST":
            body = json.dumps(json_body or {}, separators=(",", ":")).encode()
            conditional["Content-Type"] = "application/json"
        elif method != "GET":
            raise ValueError(f"unsupported method {method}")
        attempt = 0
        while True:
            try:
                async with asyncio.timeout(self.total_timeout_s):
                    return await self._get_once(url, access, max_bytes, stats, conditional, check_robots,
                                                method=method, body=body)
            except TimeoutError as exc:
                error: FetchError = FetchError("timeout", f"request to {url} timed out", url=url)
                error.__cause__ = exc
            except FetchError as exc:
                error = exc
            stats.errors += 1
            if not error.temporary or error.kind in ("rate_limited", "domain_blocked") or attempt >= self.retries:
                raise error
            attempt += 1
            await asyncio.sleep(min(0.2 * 2 ** attempt, 2.0))

    async def _get_once(self, url: str, access: AccessContext, max_bytes: int, stats: FetchStats,
                        headers: dict[str, str], check_robots: bool, *, method: str = "GET",
                        body: bytes | None = None) -> FetchResult:
        redirects: list[str] = []
        current = url
        for _ in range(self.max_redirects + 1 if method == "GET" else 1):
            try:
                target = await self.guard.resolve(current)
            except UrlBlocked as exc:
                raise FetchError("blocked", str(exc), url=current) from exc
            self._check_access(target, access)
            if check_robots and self.robots and not await self._robots_allow(target, current, access, stats):
                raise FetchError("robots_disallowed", f"robots.txt disallows {current}", url=current)
            result = await self._request(target, current, headers, max_bytes, stats, method=method, body=body)
            if result.status in REDIRECT_STATUSES and "location" in result.headers and method == "GET":
                current = urljoin(current, result.headers["location"])
                redirects.append(current)
                continue
            result.redirects = redirects
            if result.status == 429 or result.status == 503:
                raise FetchError("rate_limited", f"HTTP {result.status} from {target.host}", status=result.status,
                                 retry_after=_retry_after(result.headers.get("retry-after")), url=current)
            if result.status >= 500:
                raise FetchError("server_error", f"HTTP {result.status} from {current}", status=result.status,
                                 url=current)
            if result.status >= 400:
                raise FetchError("http_status", f"HTTP {result.status} from {current}", status=result.status,
                                 url=current)
            return result
        raise FetchError("too_many_redirects", f"more than {self.max_redirects} redirects from {url}", url=url)

    async def _request(self, target: Target, url: str, headers: dict[str, str], max_bytes: int,
                       stats: FetchStats, *, method: str = "GET", body: bytes | None = None) -> FetchResult:
        parts = urlsplit(url)
        address = target.addresses[0]
        ip_host = f"[{address}]" if ":" in address else address
        default = 443 if target.scheme == "https" else 80
        pinned = urlunsplit((target.scheme, ip_host if target.port == default else f"{ip_host}:{target.port}",
                             parts.path or "/", parts.query, ""))
        host_header = target.host if target.port == default else f"{target.host}:{target.port}"
        extensions = {"sni_hostname": target.host} if target.scheme == "https" else {}
        started = time.perf_counter()
        context = self.limiter(target.host) if self.limiter else _null_context()
        async with context, self._permits():
            try:
                async with self.client.stream(method, pinned, headers={**headers, "Host": host_header},
                                              content=body, extensions=extensions) as response:
                    declared = response.headers.get("content-length")
                    if declared and declared.isdigit() and int(declared) > max_bytes:
                        raise FetchError("too_large", f"{url} declares {declared} bytes (limit {max_bytes})", url=url)
                    chunks, size = [], 0
                    async for chunk in response.aiter_bytes():
                        size += len(chunk)
                        if size > max_bytes:
                            raise FetchError("too_large", f"{url} exceeded {max_bytes} bytes", url=url)
                        chunks.append(chunk)
                    status, response_headers = response.status_code, {k.lower(): v for k, v in response.headers.items()}
            except httpx.TimeoutException as exc:
                raise FetchError("timeout", f"timeout fetching {url}", url=url) from exc
            except httpx.TransportError as exc:
                raise FetchError("connect", f"connection to {url} failed: {exc}", url=url) from exc
        elapsed = (time.perf_counter() - started) * 1000
        body = b"".join(chunks)
        stats.requests += 1
        stats.bytes += len(body)
        stats.duration_ms += elapsed
        if status == 304:
            stats.not_modified += 1
        return FetchResult(url, status, response_headers, body, elapsed)

    async def _robots_allow(self, target: Target, url: str, access: AccessContext, stats: FetchStats) -> bool:
        key = (target.scheme, target.host, target.port)
        cached = self._robots.get(key)
        if cached is None or time.monotonic() - cached[0] > self.robots_ttl_s:
            async with self._robots_lock:
                cached = self._robots.get(key)
                if cached is None or time.monotonic() - cached[0] > self.robots_ttl_s:
                    default = 443 if target.scheme == "https" else 80
                    netloc = target.host if target.port == default else f"{target.host}:{target.port}"
                    robots_url = f"{target.scheme}://{netloc}/robots.txt"
                    parser: urllib.robotparser.RobotFileParser | None = None
                    try:
                        result = await self._get_once(robots_url, access, 500_000, stats, {}, False)
                        parser = urllib.robotparser.RobotFileParser()
                        parser.parse(result.text().splitlines())
                    except FetchError as exc:
                        if exc.kind not in ("http_status",):  # 4xx means no robots.txt: everything allowed
                            log.info("robots.txt unavailable", extra={"host": target.host, "error": str(exc)})
                    cached = (time.monotonic(), parser)
                    self._robots[key] = cached
        parser = cached[1]
        return True if parser is None else parser.can_fetch(self.user_agent.split("/")[0], url)


class _null_context:
    async def __aenter__(self) -> None:
        return None

    async def __aexit__(self, *exc: object) -> None:
        return None


def _retry_after(value: str | None) -> float | None:
    if not value:
        return None
    if value.strip().isdigit():
        return float(value.strip())
    from email.utils import parsedate_to_datetime

    try:
        moment = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    return max(0.0, moment.timestamp() - time.time())


Fetch = Callable[..., Awaitable[FetchResult]]
