"""Configurable synthetic career websites served on 127.0.0.1 (tasks.md, task 7.1).

One ASGI app serves many virtual hosts (``<name>.synthetic.test``). Each site is configured per
test: job count, page size, pagination style, JSON or HTML, identifiers, validators, delays,
injected errors, duplicate or missing pages and structural changes. Request and byte counters
let tests check network metrics.
"""

from __future__ import annotations

import asyncio
import hashlib
import html
import json
import threading
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from typing import Any
from urllib.parse import parse_qs

import uvicorn

from tests.fixtures import platforms


@dataclass
class SyntheticJob:
    id: str
    title: str
    location: str = "Bengaluru, Karnataka, IN"
    department: str = "Engineering"
    posted_at: datetime = field(default_factory=lambda: datetime(2026, 1, 5, tzinfo=UTC))
    description: str = ""
    updated_at: datetime | None = None  # listed when set: a reliable modification timestamp
    url: str | None = None  # listing URL path when it is not /jobs/<id> (a reused or moved URL)
    apply_url: str | None = None  # listed as apply_url when set

    def modify(self, description: str, at: datetime | None = None) -> None:
        """A content change that the listing shows through a newer modification time."""
        self.description = description
        self.updated_at = at or (self.updated_at or self.posted_at) + timedelta(hours=1)

    def body(self) -> str:
        return self.description or (
            f"<h2>{self.title}</h2><p>Join the {self.department} team in {self.location}.</p>"
            f"<ul><li>3+ years of experience with Python</li><li>Degree in Computer Science</li></ul>"
            f"<p>Salary: INR 1,200,000 to 1,800,000 per year.</p>")


@dataclass
class Site:
    jobs: list[SyntheticJob]
    format: str = "json"  # json or html
    pagination: str = "page_number"  # page_number, offset_limit, cursor, next_link, none
    page_size: int = 10
    max_page_size: int = 100
    include_ids: bool = True
    include_total: bool = True
    validators: bool = True
    delay_s: float = 0.0
    duplicate_page: int | None = None  # this page repeats the previous page
    missing_page: int | None = None  # this page always fails with HTTP 500
    stop_cursor_after: int | None = None  # cursor pagination ends early after this many pages
    errors: dict[str, list[int]] = field(default_factory=dict)  # path -> statuses served first
    retry_after: int | None = None
    robots_disallow: list[str] = field(default_factory=list)
    redirects: dict[str, str] = field(default_factory=dict)  # path -> Location
    rename: dict[str, str] = field(default_factory=dict)  # structural change: JSON key renames
    shift_after_page: int | None = None  # a new job is inserted at the top after this page is served
    padding_bytes: int = 0
    set_cookie: bool = False  # listing responses set a session cookie
    # Type 4: /api/jobs accepts updated_since (ISO time) and sync_token; removed jobs are reported in "deleted"
    # until their removal is older than the request's point in time.
    sync: bool = False
    removed: dict[str, datetime] = field(default_factory=dict)
    # Type 5: /app/careers renders the listing with JavaScript (mode: load_more, next_button or scroll) and
    # requests an image, a stylesheet, a font, a video and an analytics script that a browser fetcher must block.
    app_mode: str = "load_more"
    app_descriptions: bool = False  # the app's listings link to JavaScript-rendered description pages
    # Platform-shaped responses (tests/fixtures/platforms.py): the platform, its variant (a, b or c) and the
    # company's options on that platform (board, site, company, tenant).
    platform: str | None = None
    variant: str = "a"
    platform_options: dict[str, str] = field(default_factory=dict)
    listing_descriptions: bool = False  # JSON listing rows carry the full description

    def visible(self) -> list[SyntheticJob]:
        return list(self.jobs)

    def remove(self, job_id: str, at: datetime | None = None) -> SyntheticJob:
        job = next(j for j in self.jobs if j.id == job_id)
        self.jobs.remove(job)
        self.removed[job_id] = at or datetime.now(UTC)
        return job

    def changes_since(self, since: datetime) -> tuple[list[SyntheticJob], list[str]]:
        changed = [j for j in self.jobs if max(j.posted_at, j.updated_at or j.posted_at) > since]
        deleted = [k for k, at in self.removed.items() if at > since]
        return changed, deleted

    def sync_token(self) -> str:
        times = [max(j.posted_at, j.updated_at or j.posted_at) for j in self.jobs] + list(self.removed.values())
        return "t:" + (max(times) if times else datetime(2000, 1, 1, tzinfo=UTC)).isoformat()


class SyntheticWeb:
    def __init__(self) -> None:
        self.sites: dict[str, Site] = {}
        self.requests: Counter[str] = Counter()
        self.bytes: Counter[str] = Counter()
        self.paths: dict[str, list[str]] = {}
        self.in_flight: Counter[str] = Counter()
        self.times: dict[str, list[float]] = {}
        self.max_in_flight: Counter[str] = Counter()
        self.cookies: dict[str, list[str]] = {}  # Cookie headers received, per host
        self.port = 0
        self._lock = threading.Lock()

    # ------------------------------------------------------------------ test helpers

    def add(self, name: str, site: Site) -> str:
        host = f"{name}.synthetic.test"
        self.sites[host] = site
        self.reset_counters(host)
        return host

    def base(self, host: str) -> str:
        return f"http://{host}:{self.port}"

    def reset_counters(self, host: str) -> None:
        with self._lock:
            self.requests[host] = 0
            self.bytes[host] = 0
            self.paths[host] = []
            self.max_in_flight[host] = 0
            self.times[host] = []
            self.cookies[host] = []

    # ------------------------------------------------------------------ ASGI

    async def __call__(self, scope, receive, send) -> None:  # type: ignore[no-untyped-def]
        if scope["type"] != "http":
            return
        headers = {k.decode().lower(): v.decode() for k, v in scope["headers"]}
        host = headers.get("host", "").split(":")[0].lower()
        path = scope["path"]
        method = scope.get("method", "GET")
        request_body = b""
        while True:
            message = await receive()
            request_body += message.get("body", b"")
            if not message.get("more_body"):
                break
        query = {k: v[0] for k, v in parse_qs(scope["query_string"].decode()).items()}
        site = self.sites.get(host)
        with self._lock:
            self.requests[host] += 1
            self.times.setdefault(host, []).append(time.monotonic())
            self.paths.setdefault(host, []).append(path + ("?" + scope["query_string"].decode()
                                                         if scope["query_string"] else ""))
            if "cookie" in headers:
                self.cookies.setdefault(host, []).append(headers["cookie"])
            self.in_flight[host] += 1
            self.max_in_flight[host] = max(self.max_in_flight[host], self.in_flight[host])
        try:
            if site is not None and site.delay_s:
                await asyncio.sleep(site.delay_s)
            status, extra, body, content_type = self._respond(site, path, query, headers, method=method,
                                                              request_body=request_body, host=host)
        finally:
            with self._lock:
                self.in_flight[host] -= 1
        with self._lock:
            self.bytes[host] += len(body)
        response_headers = [(b"content-type", content_type.encode()), (b"content-length", str(len(body)).encode())]
        response_headers += [(k.encode(), v.encode()) for k, v in extra.items()]
        if site is not None and site.set_cookie and path in ("/api/jobs", "/careers"):
            response_headers.append((b"set-cookie", f"session={host}-{self.requests[host]}; Path=/".encode()))
        await send({"type": "http.response.start", "status": status, "headers": response_headers})
        await send({"type": "http.response.body", "body": body})

    def _respond(self, site: Site | None, path: str, query: dict[str, str], headers: dict[str, str], *,  # type: ignore[no-untyped-def]
                 method: str = "GET", request_body: bytes = b"", host: str = ""):
        if site is None:
            return 404, {}, b"unknown site", "text/plain"
        if site.platform in ("greenhouse", "lever", "smartrecruiters", "workday", "oracle_recruiting"):
            answered = platforms.respond(site, self.base(host), method, path, query, request_body)
            if answered is not None:
                return answered
            if path == "/careers":
                return platforms.career_page(site, self.base(host))
        queued = site.errors.get(path)
        if queued:
            status = queued.pop(0)
            extra = {"retry-after": str(site.retry_after)} if site.retry_after and status in (429, 503) else {}
            return status, extra, b"injected error", "text/plain"
        if path in site.redirects:
            return 302, {"location": site.redirects[path]}, b"", "text/plain"
        if path == "/robots.txt":
            lines = ["User-agent: *"] + [f"Disallow: {p}" for p in site.robots_disallow] + ["Allow: /"]
            return 200, {}, "\n".join(lines).encode(), "text/plain"
        if path in ("/api/jobs", "/careers"):
            return self._listing(site, path, query)
        if path == "/app/careers":
            return 200, {}, _app_shell(site, self.port).encode(), "text/html; charset=utf-8"
        if path.startswith("/app/jobs/"):
            return 200, {}, _description_shell(path.removeprefix("/app/jobs/")).encode(), "text/html; charset=utf-8"
        if path == "/static/app.js":
            return 200, {}, APP_JS.encode(), "application/javascript"
        if path == "/static/describe.js":
            return 200, {}, DESCRIBE_JS.encode(), "application/javascript"
        if path.startswith("/static/"):  # assets a browser fetcher must never download
            kind = {".png": "image/png", ".css": "text/css", ".woff2": "font/woff2", ".mp4": "video/mp4",
                    ".js": "application/javascript"}.get(path[path.rfind("."):], "application/octet-stream")
            return 200, {}, b"x" * 2048, kind
        for prefix, fmt in (("/api/jobs/", "json"), ("/jobs/", "html")):
            if path.startswith(prefix):
                return self._detail(site, path.removeprefix(prefix), fmt, headers)
        return 404, {}, b"not found", "text/plain"

    def _page_bounds(self, site: Site, query: dict[str, str]) -> tuple[int, int, int]:
        """(page index starting at 1, offset, size)"""
        size = min(int(query.get("per_page", query.get("limit", site.page_size))), site.max_page_size)
        if site.pagination == "offset_limit":
            offset = int(query.get("offset", 0))
            return offset // max(size, 1) + 1, offset, size
        if site.pagination in ("cursor", "next_link"):
            page = int(str(query.get("cursor", query.get("after", 1))).removeprefix("pc"))
            return page, (page - 1) * size, size
        page = int(query.get("page", 1))
        return page, (page - 1) * size, size

    def _listing(self, site: Site, path: str, query: dict[str, str]):  # type: ignore[no-untyped-def]
        page, offset, size = self._page_bounds(site, query)
        if site.missing_page is not None and page == site.missing_page:
            return 500, {}, b"page unavailable", "text/plain"
        jobs = site.visible()
        deleted: list[str] | None = None
        if site.sync and ("updated_since" in query or "sync_token" in query):
            raw = query.get("updated_since") or query["sync_token"].removeprefix("t:")
            try:
                since = datetime.fromisoformat(raw)
            except ValueError:
                return 400, {}, b"bad synchronization point", "text/plain"
            jobs, deleted = site.changes_since(since)
        source_page = page - 1 if site.duplicate_page is not None and page == site.duplicate_page else page
        start = (source_page - 1) * size if site.pagination != "offset_limit" else offset - (size if source_page != page else 0)
        items = jobs[start:start + size] if site.pagination != "none" else jobs
        last_page = max(1, -(-len(jobs) // max(size, 1)))
        more = page < last_page
        if site.stop_cursor_after is not None and page >= site.stop_cursor_after:
            more = False
        if site.shift_after_page is not None and page == site.shift_after_page:
            site.jobs.insert(0, SyntheticJob(id=f"SHIFT-{len(site.jobs)}", title="Inserted during scan"))
            site.shift_after_page = None
        if site.format == "json_ld":
            return platforms.json_ld_listing(site, items, page, more, self.base(site_host(self, site)))
        if site.format == "html" or path == "/careers":
            if site.variant in ("b", "c", "plain"):
                return platforms.html_listing(site, items, page, more, len(jobs))
            return self._html_listing(site, items, page, more, len(jobs))
        rows = []
        for job in items:
            dynamic = "app" in query and site.app_descriptions  # descriptions that need JavaScript too
            row = {"title": job.title, "url": job.url or f"/{'app/' if dynamic else ''}jobs/{job.id}",
                   "location": job.location,
                   "department": job.department, "posted_at": job.posted_at.isoformat()}
            if job.updated_at is not None:
                row["updated_at"] = job.updated_at.isoformat()
            if job.apply_url is not None:
                row["apply_url"] = job.apply_url
            if site.listing_descriptions:
                row["description"] = job.body()
            if site.include_ids:
                row["id"] = job.id
            rows.append({site.rename.get(k, k): v for k, v in row.items()})
        payload: dict[str, Any] = {site.rename.get("jobs", "jobs"): rows}
        if site.include_total:
            payload["total"] = len(jobs)
        if site.sync:
            if deleted is not None and page == 1:
                payload["deleted"] = deleted
            if not more:  # the synchronization token comes with the last page only
                payload["sync_token"] = site.sync_token()
        if site.pagination == "cursor":
            payload["next_cursor"] = f"pc{page + 1}" if more else None  # an opaque pagination cursor
        if site.pagination == "next_link":
            payload["next"] = f"/api/jobs?after={page + 1}&per_page={size}" if more else None
        if site.padding_bytes:
            payload["padding"] = "x" * site.padding_bytes
        return 200, {}, json.dumps(payload).encode(), "application/json"

    def _html_listing(self, site: Site, items: list[SyntheticJob], page: int, more: bool, total: int):  # type: ignore[no-untyped-def]
        cls = site.rename.get("job", "job")
        lis = "".join(
            f'<li class="{cls}"{" data-id=" + chr(34) + j.id + chr(34) if site.include_ids else ""}>'
            f'<a class="title" href="/jobs/{j.id}">{html.escape(j.title)}</a>'
            f'<span class="location">{html.escape(j.location)}</span>'
            f'{"<time class=" + chr(34) + "updated" + chr(34) + " datetime=" + chr(34) + j.updated_at.isoformat() + chr(34) + "></time>" if j.updated_at else ""}'
            f'</li>' for j in items)
        nxt = f'<a rel="next" href="/careers?page={page + 1}">Next</a>' if more else ""
        total_html = f'<span id="total">{total}</span>' if site.include_total else ""
        # A JSON Source's career page advertises its API, as many career pages do for their own front end.
        api = '<link rel="alternate" type="application/json" href="/api/jobs">' if site.format == "json" else ""
        body = f"<html><head>{api}</head><body><nav>Home | Careers</nav>{total_html}<ul>{lis}</ul>{nxt}</body></html>"
        return 200, {}, body.encode(), "text/html; charset=utf-8"

    def _detail(self, site: Site, job_id: str, fmt: str, headers: dict[str, str]):  # type: ignore[no-untyped-def]
        job = next((j for j in site.jobs if (j.url or f"/jobs/{j.id}").rsplit("/", 1)[-1] == job_id), None)
        if job is None:
            return 404, {}, b"no such job", "text/plain"
        content = job.body()
        etag = '"' + hashlib.sha256(content.encode()).hexdigest()[:16] + '"'
        modified = format_datetime(job.posted_at + timedelta(hours=1), usegmt=True)
        extra = {"etag": etag, "last-modified": modified} if site.validators else {}
        if site.validators and (headers.get("if-none-match") == etag):
            return 304, extra, b"", "text/plain"
        if fmt == "json":
            body = json.dumps({"id": job.id, "title": job.title, "description": content}).encode()
            return 200, extra, body, "application/json"
        page = (f"<html><body><header>Acme careers</header><div id=\"description\">{content}</div>"
                f"<footer>Equal opportunity employer</footer></body></html>")
        return 200, extra, page.encode(), "text/html; charset=utf-8"


class SyntheticServer:
    """Runs a ``SyntheticWeb`` with uvicorn in a background thread on 127.0.0.1."""

    def __init__(self, web: SyntheticWeb):
        self.web = web
        self._server = uvicorn.Server(uvicorn.Config(web, host="127.0.0.1", port=0, log_level="warning",
                                                     lifespan="off", access_log=False))
        self._thread = threading.Thread(target=self._server.run, daemon=True)

    def start(self) -> None:
        self._thread.start()
        deadline = time.monotonic() + 10
        while not self._server.started:
            if time.monotonic() > deadline:
                raise RuntimeError("synthetic server did not start")
            time.sleep(0.01)
        self.web.port = self._server.servers[0].sockets[0].getsockname()[1]

    def stop(self) -> None:
        self._server.should_exit = True
        self._thread.join(timeout=5)


def make_jobs(count: int, prefix: str = "J", start: int = 1, posted: datetime | None = None) -> list[SyntheticJob]:
    posted = posted or datetime(2026, 1, 5, tzinfo=UTC)
    titles = ["Software Engineer", "Data Analyst", "Product Manager", "QA Engineer", "DevOps Engineer"]
    cities = ["Bengaluru, Karnataka, IN", "Pune, Maharashtra, IN", "Austin, Texas, US", "Berlin, Berlin, DE"]
    return [SyntheticJob(id=f"{prefix}{n:05d}", title=f"{titles[n % len(titles)]} {n}",
                         location=cities[n % len(cities)], department=["Engineering", "Data", "Product"][n % 3],
                         posted_at=posted - timedelta(minutes=n))
            for n in range(start, start + count)]


def _app_shell(site: Site, port: int) -> str:
    """A page whose listings exist only after JavaScript ran (Type 5 fixture)."""
    return f"""<html><head><title>Careers</title>
<link rel="stylesheet" href="/static/site.css">
<style>@font-face {{ font-family: Brand; src: url(/static/brand.woff2); }} body {{ font-family: Brand; }}</style>
<script src="http://ads.synthetic.test:{port}/static/track.js"></script>
</head><body data-mode="{site.app_mode}" data-size="{site.page_size}">
<img src="/static/logo.png" alt="logo"><video src="/static/intro.mp4" autoplay muted></video>
<span id="total"></span><ul id="jobs"></ul>
<button id="load-more" style="display:none">Load more</button>
<button id="next" style="display:none">Next</button>
<script src="/static/app.js"></script>
</body></html>"""


def _description_shell(job_id: str) -> str:
    safe = html.escape(job_id)
    return (f'<html><body data-job="{safe}"><div id="description-root"></div>'
            f'<img src="/static/photo.png"><script src="/static/describe.js"></script></body></html>')


# The fixture's own page scripts. They run inside Chromium; the fetcher itself never evaluates script text.
APP_JS = """
(function () {
  const mode = document.body.dataset.mode, size = document.body.dataset.size;
  const list = document.getElementById('jobs');
  let page = 0, busy = false, done = false;
  function render(job) {
    const li = document.createElement('li');
    li.className = 'job'; li.dataset.id = job.id; li.style.minHeight = '120px';
    li.innerHTML = '<a class="title"></a><span class="location"></span><time class="posted"></time>';
    li.querySelector('a').textContent = job.title; li.querySelector('a').href = job.url;
    li.querySelector('.location').textContent = job.location;
    li.querySelector('time').setAttribute('datetime', job.posted_at);
    return li;
  }
  async function load() {
    if (busy || done) return; busy = true; page += 1;
    const response = await fetch('/api/jobs?app=1&page=' + page + '&per_page=' + size);
    const data = await response.json();
    document.getElementById('total').textContent = data.total;
    if (mode === 'next_button') list.innerHTML = '';
    data.jobs.forEach(function (job) { list.appendChild(render(job)); });
    const more = page * size < data.total;
    done = !more; busy = false;
    document.getElementById('load-more').style.display = (mode === 'load_more' && more) ? 'inline' : 'none';
    const next = document.getElementById('next');
    next.style.display = (mode === 'next_button' && more) ? 'inline' : 'none';
    next.disabled = !more;
    if (mode === 'scroll' && !more && !document.getElementById('end')) {
      const end = document.createElement('div'); end.id = 'end'; document.body.appendChild(end);
    }
  }
  document.getElementById('load-more').addEventListener('click', load);
  document.getElementById('next').addEventListener('click', load);
  if (mode === 'scroll') {
    window.addEventListener('wheel', load);
    window.addEventListener('scroll', function () {
      if (window.innerHeight + window.scrollY >= document.body.scrollHeight - 50) load();
    });
  }
  load();
})();
"""

DESCRIBE_JS = """
(async function () {
  const id = document.body.dataset.job;
  const data = await (await fetch('/api/jobs/' + id)).json();
  const root = document.getElementById('description-root');
  root.innerHTML = '<div id="description"></div>';
  root.firstChild.innerHTML = data.description;
})();
"""


def site_host(web: SyntheticWeb, site: Site) -> str:
    return next(host for host, candidate in web.sites.items() if candidate is site)
