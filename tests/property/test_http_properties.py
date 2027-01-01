"""Feature: job-monitoring-framework, Properties 29, 31, 32, 33, 34 and 35.

Property 29 (pagination safety) validates Requirements 18.3 to 18.7 and 25.5.
Property 31 (safe HTTP fetching) validates Requirements 17.1, 17.2, 41.4 and 41.5.
Property 32 (conditional request reuse) validates Requirements 17.3, 17.8 and 26.3.
Property 33 (domain pacing across workers) validates Requirement 17.5.
Property 34 (access rules respected, robots.txt and live-access parts) validates Requirements 17.7 and 19.6.
Property 35 (network metrics accuracy) validates Requirement 17.4.
"""

from __future__ import annotations

import asyncio
import contextlib
import ipaddress
import itertools
import time

import pytest
from hypothesis import given
from hypothesis import strategies as st
from sqlalchemy import text

from app.config.models import RuntimeDefaults, SourceConfig
from app.extraction.host_limiter import HostLimiter
from app.extraction.http import AccessContext, FetchError, FetchStats, HttpFetcher
from app.extraction.listing import ListingScanner
from app.extraction.page_cache import load_entries, store_entries
from app.security.url_guard import UrlBlocked, UrlGuard, ip_blocked
from tests.conftest import make_settings, reset_database
from tests.fixtures.synthetic_site import Site, make_jobs

_names = (f"p{n}" for n in itertools.count())
ACCESS = AccessContext()


def _guard() -> UrlGuard:
    return UrlGuard(make_settings("postgresql+asyncpg://unused@/x"))


def _fetcher(**kwargs) -> HttpFetcher:  # type: ignore[no-untyped-def]
    return HttpFetcher(_guard(), live_access_enabled=False, user_agent="JobMonitorBot/test", retries=0, **kwargs)


def _config(style: str, fmt: str = "json", page_size: int = 10, concurrency: int = 3) -> SourceConfig:
    if fmt == "json":
        listing = {"url": "/api/jobs", "format": "json", "items_path": "jobs", "total_path": "total",
                   "fields": {"external_job_id": {"path": "id"}, "title": {"path": "title"}, "url": {"path": "url"}}}
    else:
        listing = {"url": "/careers", "format": "html", "item_selector": "li.job", "total_selector": "#total",
                   "fields": {"external_job_id": {"attr": "data-id"}, "title": {"css": "a.title"},
                              "url": {"css": "a.title", "attr": "href"}}}
    pagination = {"type": style, "page_size": page_size, "page_size_param": "per_page", "concurrency": concurrency}
    if style == "offset_limit":
        pagination["page_size_param"] = None
    if style == "cursor":
        pagination["next_cursor_path"] = "next_cursor"
    if style == "next_link":
        pagination.update(next_link_path="next" if fmt == "json" else None,
                          next_link_selector=None if fmt == "json" else "a[rel=next]")
    return SourceConfig.model_validate({"listing": listing, "pagination": pagination})


_styles = st.sampled_from(["page_number", "offset_limit", "cursor", "next_link"])
_anomalies = st.sampled_from(["none", "duplicate_page", "missing_page", "early_cursor_end", "runaway",
                              "shifted_listing"])


@given(style=_styles, jobs=st.integers(0, 60), page_size=st.sampled_from([5, 10, 25]), anomaly=_anomalies,
       concurrency=st.integers(1, 5))
async def test_only_valid_end_conditions_yield_complete_scans(synthetic_web, style: str, jobs: int, page_size: int,
                                                              anomaly: str, concurrency: int) -> None:
    pages = max(1, -(-jobs // page_size))
    site = Site(make_jobs(jobs), pagination=style, page_size=page_size, max_page_size=100)
    applicable = anomaly
    if anomaly == "duplicate_page" and pages >= 2 and style in ("page_number", "offset_limit"):
        site.duplicate_page = 2
    elif anomaly == "missing_page" and pages >= 2:
        site.missing_page = 2
    elif anomaly == "early_cursor_end" and pages >= 3 and style in ("cursor", "next_link") \
            and jobs - 2 * page_size > max(2, int(jobs * 0.005)):  # a loss the count tolerance cannot absorb
        site.stop_cursor_after = 2
    elif anomaly == "shifted_listing" and pages >= 2 and style in ("page_number", "offset_limit"):
        site.shift_after_page = 1
    elif anomaly != "runaway" or pages < 3:
        applicable = "none"
    host = synthetic_web.add(next(_names), site)
    defaults = RuntimeDefaults(max_pages=2 if applicable == "runaway" else 2000)
    fetcher = _fetcher(robots=False)
    scanner = ListingScanner(fetcher, _config(style, page_size=page_size, concurrency=concurrency),
                             synthetic_web.base(host) + "/careers", ACCESS, defaults)
    outcome = await scanner.scan()
    await fetcher.aclose()
    if applicable == "none":
        assert outcome.coverage == "complete", outcome.end_reason
        assert len(outcome.items) == jobs
    else:
        assert outcome.coverage == "partial", (applicable, outcome.end_reason)
    if style in ("cursor", "next_link"):
        assert synthetic_web.max_in_flight[host] <= 1  # cursors are followed one at a time
    else:
        assert outcome.max_in_flight <= concurrency


async def test_html_listings_paginate_by_next_link(synthetic_web) -> None:
    host = synthetic_web.add(next(_names), Site(make_jobs(23), format="html", pagination="page_number",
                                                page_size=10))
    fetcher = _fetcher(robots=False)
    config = _config("next_link", fmt="html")
    outcome = await ListingScanner(fetcher, config, synthetic_web.base(host) + "/careers", ACCESS,
                                   RuntimeDefaults()).scan()
    await fetcher.aclose()
    assert outcome.coverage == "complete" and len(outcome.items) == 23
    assert outcome.items[0]["url"].startswith(synthetic_web.base(host) + "/jobs/")


_blocked_networks = ["0.0.0.0/8", "10.0.0.0/8", "100.64.0.0/10", "127.0.0.0/8", "169.254.0.0/16", "172.16.0.0/12",
                     "192.168.0.0/16", "198.18.0.0/15", "224.0.0.0/4", "240.0.0.0/4", "fc00::/7", "fe80::/10", "::1/128"]


@st.composite
def _blocked_ip(draw):  # type: ignore[no-untyped-def]
    network = ipaddress.ip_network(draw(st.sampled_from(_blocked_networks)))
    offset = draw(st.integers(0, min(network.num_addresses - 1, 2**32)))
    return str(network[offset])


@given(address=_blocked_ip(), public=st.sampled_from(["93.184.216.34", "151.101.1.69", "2606:4700::6810:84e5"]),
       mapped=st.booleans())
async def test_internal_addresses_are_refused_even_behind_dns(address: str, public: str, mapped: bool) -> None:
    if mapped and ":" not in address:
        address = f"::ffff:{address}"
    assert ip_blocked(address)
    assert not ip_blocked(public)

    async def resolver(host: str, port: int) -> list[str]:
        return [public, address]  # one bad answer is enough to refuse the host

    guard = UrlGuard(make_settings("postgresql+asyncpg://unused@/x"), resolver=resolver)
    with pytest.raises(UrlBlocked):
        await guard.resolve("https://careers.example.com/jobs")
    literal = f"[{address}]" if ":" in address else address
    with pytest.raises(UrlBlocked):
        await guard.resolve(f"http://{literal}/jobs")


@given(target=_blocked_ip())
async def test_redirects_to_internal_addresses_are_refused(synthetic_web, target: str) -> None:
    literal = f"[{target}]" if ":" in target else target
    site = Site(make_jobs(1), redirects={"/careers": f"http://{literal}/admin"})
    host = synthetic_web.add(next(_names), site)
    fetcher = _fetcher(robots=False)
    with pytest.raises(FetchError) as caught:
        await fetcher.get(synthetic_web.base(host) + "/careers", access=ACCESS, max_bytes=10_000)
    await fetcher.aclose()
    assert caught.value.kind == "blocked"
    assert synthetic_web.requests[host] == 1  # the redirect target was never contacted


@given(padding=st.integers(2_000, 60_000), limit=st.integers(500, 1_500))
async def test_oversized_responses_are_aborted(synthetic_web, padding: int, limit: int) -> None:
    host = synthetic_web.add(next(_names), Site(make_jobs(2), padding_bytes=padding))
    fetcher = _fetcher(robots=False)
    with pytest.raises(FetchError) as caught:
        await fetcher.get(synthetic_web.base(host) + "/api/jobs", access=ACCESS, max_bytes=limit)
    await fetcher.aclose()
    assert caught.value.kind == "too_large"


async def test_slow_responses_time_out(synthetic_web) -> None:
    host = synthetic_web.add(next(_names), Site(make_jobs(1), delay_s=1.0))
    fetcher = _fetcher(robots=False, read_timeout_s=0.2, total_timeout_s=0.3)
    with pytest.raises(FetchError) as caught:
        await fetcher.get(synthetic_web.base(host) + "/api/jobs", access=ACCESS, max_bytes=10_000)
    await fetcher.aclose()
    assert caught.value.kind == "timeout"


@given(jobs=st.integers(1, 40), version_change=st.booleans())
async def test_conditional_requests_reuse_cached_pages(engine, synthetic_web, jobs: int, version_change: bool) -> None:
    from tests import factories as f

    await reset_database(engine)
    async with engine.begin() as conn:
        source = await f.source(conn, await f.company(conn))
    host = synthetic_web.add(next(_names), Site(make_jobs(jobs), validators=True))
    fetcher = _fetcher(robots=False)
    url = synthetic_web.base(host) + f"/jobs/J{1:05d}"
    first = await fetcher.get(url, access=ACCESS, max_bytes=100_000)
    assert first.status == 200 and first.headers.get("etag")
    stats = FetchStats()
    second = await fetcher.get(url, access=ACCESS, max_bytes=100_000, stats=stats, etag=first.headers["etag"])
    assert second.not_modified and stats.not_modified == 1 and second.body == b""
    # Page cache entries are scoped to one configuration version.
    config = _config("page_number")
    scanner = ListingScanner(fetcher, config, synthetic_web.base(host) + "/careers", ACCESS, RuntimeDefaults())
    scanner.new_cache_entries.clear()
    from app.extraction.page_cache import CacheEntry, request_key

    entry = CacheEntry(request_key(scanner.listing_url), "page=1", "hash", '"etag"', None, ["id:1"], {"items": []})
    async with engine.begin() as conn:
        await store_entries(conn, source, 1, [entry], 3600)
    loaded = await load_entries(engine, source, 2 if version_change else 1)
    await fetcher.aclose()
    assert (loaded == {}) is version_change


@given(workers=st.integers(2, 6), processes=st.integers(1, 3), interval_ms=st.sampled_from([50, 80]))
async def test_requests_to_one_domain_are_paced(engine, synthetic_web, workers: int, processes: int,
                                                interval_ms: int) -> None:
    await reset_database(engine)
    host = synthetic_web.add(next(_names), Site(make_jobs(1)))
    async with engine.begin() as conn:
        await conn.execute(text("INSERT INTO host_limits (domain, max_parallel_requests, minimum_request_interval_ms, "
                                "requests_per_minute) VALUES (:d, 10, :i, 100000)"), {"d": host, "i": interval_ms})
    limiters = [HostLimiter(engine, processes=processes, block_size=2) for _ in range(processes)]
    released: list[float] = []  # when each limiter let a request go (one process here, so one clock)

    def recording(limiter: HostLimiter):  # type: ignore[no-untyped-def]
        @contextlib.asynccontextmanager
        async def request(domain: str):  # type: ignore[no-untyped-def]
            async with limiter.request(domain):
                released.append(time.monotonic())
                yield

        return request

    fetchers = [_fetcher(robots=False, limiter=recording(limiter)) for limiter in limiters]
    url = synthetic_web.base(host) + "/api/jobs"
    await asyncio.gather(*(fetchers[i % processes].get(url, access=ACCESS, max_bytes=100_000)
                           for i in range(workers)))
    for fetcher in fetchers:
        await fetcher.aclose()
    interval = interval_ms / 1000
    assert len(released) == workers == len(synthetic_web.times[host])
    # The pacing decision: consecutive requests leave the limiters one interval apart. The tolerance covers
    # event-loop lateness and, with several limiters, the conversion of database time to local time, which is
    # exact only up to the reservation's round-trip time.
    gaps = [b - a for a, b in itertools.pairwise(sorted(released))]
    assert all(gap >= interval * 0.8 for gap in gaps), gaps
    # The effect at the site: arrival times add connection setup and thread scheduling jitter on a loaded
    # machine, so only a coarser bound holds there.
    arrivals = [b - a for a, b in itertools.pairwise(sorted(synthetic_web.times[host]))]
    assert all(gap >= interval * 0.5 for gap in arrivals), arrivals


@given(path=st.sampled_from(["/careers", "/api/jobs", "/jobs/J00001"]))
async def test_robots_disallow_prevents_requests(synthetic_web, path: str) -> None:
    host = synthetic_web.add(next(_names), Site(make_jobs(1), robots_disallow=[path]))
    fetcher = _fetcher(robots=True)
    with pytest.raises(FetchError) as caught:
        await fetcher.get(synthetic_web.base(host) + path, access=ACCESS, max_bytes=100_000)
    await fetcher.aclose()
    assert caught.value.kind == "robots_disallowed"
    assert synthetic_web.paths[host] == ["/robots.txt"]


@given(enabled=st.booleans(), authorized=st.booleans(), passed=st.booleans(), scheduled=st.booleans())
async def test_live_hosts_need_the_flag_and_authorization(enabled: bool, authorized: bool, passed: bool,
                                                          scheduled: bool) -> None:
    async def resolver(host: str, port: int) -> list[str]:
        return ["93.184.216.34"]

    sent: list[str] = []

    class Recorder:
        def stream(self, *args, **kwargs):  # type: ignore[no-untyped-def]
            sent.append(args[1])
            raise AssertionError("no live request may be sent in tests")

        async def aclose(self) -> None:
            return None

    fetcher = HttpFetcher(UrlGuard(make_settings("postgresql+asyncpg://unused@/x"), resolver=resolver),
                          live_access_enabled=enabled, user_agent="JobMonitorBot/test", retries=0, robots=False,
                          client=Recorder())  # type: ignore[arg-type]
    access = AccessContext(authorized=authorized, live_validation_passed=passed, scheduled=scheduled)
    allowed = enabled and authorized and (passed or not scheduled)
    if allowed:
        with pytest.raises(AssertionError):
            await fetcher.get("https://careers.example.com/jobs", access=access, max_bytes=1000)
        assert sent  # reached the client only when every condition holds
    else:
        with pytest.raises(FetchError) as caught:
            await fetcher.get("https://careers.example.com/jobs", access=access, max_bytes=1000)
        assert caught.value.kind == "access_denied" and sent == []


@given(jobs=st.integers(1, 45), page_size=st.sampled_from([5, 10]))
async def test_recorded_network_metrics_match_the_server(synthetic_web, jobs: int, page_size: int) -> None:
    host = synthetic_web.add(next(_names), Site(make_jobs(jobs), page_size=page_size))
    fetcher = _fetcher(robots=True)
    scanner = ListingScanner(fetcher, _config("page_number", page_size=page_size),
                             synthetic_web.base(host) + "/careers", ACCESS, RuntimeDefaults())
    outcome = await scanner.scan()
    await fetcher.aclose()
    assert outcome.coverage == "complete"
    assert scanner.stats.requests == synthetic_web.requests[host]
    assert scanner.stats.bytes == synthetic_web.bytes[host]
