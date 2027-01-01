"""Listing scans: fetch, cache, parse and paginate one Source's listing pages."""

from __future__ import annotations

import asyncio
import json
import uuid
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urljoin

from app.config.models import RuntimeDefaults, SourceConfig
from app.extraction.http import AccessContext, FetchError, FetchStats, HttpFetcher
from app.extraction.page_cache import CacheEntry, request_key
from app.extraction.pagination import ListingPage, PageRef, PaginationOutcome, Paginator, StopRule, page_hash
from app.extraction.parsing import ParsedListing, parse_listing


def in_page_pagination(config: SourceConfig) -> bool:
    """Pagination that exists only inside a rendered page: load more, infinite scroll, or a next button."""
    return config.pagination.type in ("load_more", "infinite_scroll") or bool(
        config.pagination.type == "next_link" and config.browser and config.browser.next_button_selector)


def listing_identity(item: dict[str, Any]) -> str | None:
    for field_name in ("external_job_id", "platform_job_id", "url"):
        if item.get(field_name):
            return f"{field_name}:{item[field_name]}"
    return None


@dataclass
class ListingScanner:
    fetcher: HttpFetcher
    config: SourceConfig
    source_url: str
    access: AccessContext
    defaults: RuntimeDefaults
    cache: dict[str, CacheEntry] = field(default_factory=dict)
    stats: FetchStats = field(default_factory=FetchStats)
    new_cache_entries: list[CacheEntry] = field(default_factory=list)
    source_id: uuid.UUID | None = None
    deadline: float | None = None  # event-loop time after which no further page is requested
    extra_paths: dict[str, str] = field(default_factory=dict)  # response values besides listings (Type 4)
    renderer: Any = None  # a BrowserSession for Type 5 Sources; None fetches with the HTTP fetcher

    def time_left(self) -> bool:
        return self.deadline is None or asyncio.get_running_loop().time() < self.deadline

    @property
    def listing_url(self) -> str:
        return urljoin(self.source_url, self.config.listing.url)

    async def fetch_page(self, ref: PageRef) -> ListingPage:
        if not self.time_left():  # max_task_duration reached: pagination ends as partial
            raise FetchError("time_budget", "max_task_duration reached before this page", url=ref.url)
        if self.renderer is not None:  # Type 5: the browser renders the page; no conditional request exists
            self.renderer.use(self.config)
            body = await self.renderer.render_listing(ref.url)
            listing = parse_listing(self.config.listing, self.config.pagination, body, base_url=ref.url,
                                    extra_paths=self.extra_paths)
            return ListingPage(ref, listing, page_hash(body))
        post = self.config.listing.method == "POST"
        key = request_key(ref.url if not post else f"{ref.url}#{json.dumps(ref.body, sort_keys=True)}")
        cached = None if post else self.cache.get(key)  # a POST search is never answered from the page cache
        result = await self.fetcher.get(ref.url, access=self.access, max_bytes=self.defaults.max_listing_bytes,
                                        stats=self.stats, etag=cached.etag if cached else None,
                                        last_modified=cached.http_last_modified if cached else None,
                                        method=self.config.listing.method, json_body=ref.body if post else None)
        if result.not_modified and cached is not None:
            listing = ParsedListing(cached.listing.get("items", []), cached.listing.get("total"),
                                    cached.listing.get("next_cursor"), cached.listing.get("next_link"),
                                    cached.listing.get("extras", {}))
            return ListingPage(ref, listing, cached.page_hash, not_modified=True)
        listing = parse_listing(self.config.listing, self.config.pagination, result.body, base_url=ref.url,
                                extra_paths=self.extra_paths)
        digest = page_hash(result.body)
        etag, modified = result.headers.get("etag"), result.headers.get("last-modified")
        if (etag or modified) and not post:
            self.new_cache_entries.append(CacheEntry(
                key, f"page={ref.number}", digest, etag, modified,
                [i for i in (listing_identity(item) for item in listing.items) if i],
                {"items": listing.items, "total": listing.total, "next_cursor": listing.next_cursor,
                 "next_link": listing.next_link, "extras": listing.extras}))
        return ListingPage(ref, listing, digest)

    async def scan(self, *, stop: StopRule | None = None, query: dict[str, str] | None = None) -> PaginationOutcome:
        """Read the listing. ``stop`` makes it an incremental walk (Types 1 and 2); ``query`` adds request
        parameters, for example a Type 4 synchronization parameter."""
        if self.renderer is not None:
            self.renderer.use(self.config)
        if self.renderer is not None and in_page_pagination(self.config):
            return await self.renderer.scan_listing(self, stop=stop)
        paginator = Paginator(self.config.pagination, self.listing_url, max_pages=self.defaults.max_pages,
                              tolerance=self.defaults.count_tolerance,
                              allow_duplicate_listings=self.config.allow_duplicate_listings,
                              identity=listing_identity, base_query={**self.config.listing.query, **(query or {})},
                              base_body=self.config.listing.body)
        return await paginator.run(self.fetch_page, stop=stop)
