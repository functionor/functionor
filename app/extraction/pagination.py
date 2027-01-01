"""Pagination with completeness checks (design.md section 8, Requirements 18.1 to 18.7, Property 29).

A scan is ``complete`` only when pagination ended on a valid end condition: an empty or short
last page, no next link, the reported total reached, or a cursor end marker. A repeated page, a
missing page, a runaway sequence, a count shift beyond the tolerance, or (on page-number and
offset pagination) a listing repeated on a later page makes the coverage ``partial``.

An incremental scan (Types 1 and 2) walks the pages in order and asks a ``stop`` rule after each page.
When the rule stops the walk, the coverage is ``incremental`` with ``end_reason = boundary_reached``;
the repeated-page and repeated-listing checks still apply, the count checks do not, because the walk
deliberately did not read every page. A walk that reaches a valid end first is ``complete``.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from app.config.models import CountTolerance, PaginationConfig
from app.extraction.http import FetchError
from app.extraction.parsing import ParsedListing, StructuralError


@dataclass(frozen=True)
class PageRef:
    number: int
    url: str
    body: dict[str, Any] | None = None  # the JSON body of a POST listing request


@dataclass
class ListingPage:
    ref: PageRef
    listing: ParsedListing
    content_hash: str
    not_modified: bool = False


@dataclass
class PaginationOutcome:
    pages: list[ListingPage]
    coverage: str  # complete or partial
    end_reason: str
    expected_total: int | None
    errors: list[dict[str, Any]] = field(default_factory=list)
    duplicate_listings: int = 0
    max_in_flight: int = 0

    @property
    def items(self) -> list[dict[str, Any]]:
        return [item for page in self.pages for item in page.listing.items]


FetchPage = Callable[[PageRef], Awaitable[ListingPage]]
StopRule = Callable[[ListingPage], bool]  # True: the incremental boundary was reached on this page


def with_query(url: str, params: dict[str, Any]) -> str:
    parts = urlsplit(url)
    query = dict(parse_qsl(parts.query, keep_blank_values=True))
    query.update({k: str(v) for k, v in params.items()})
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(sorted(query.items())), ""))


def page_hash(body: bytes) -> str:
    return hashlib.sha256(body).hexdigest()


def _key(ref: PageRef) -> str:
    """A page reference as a comparable string: its URL, and for a POST its body."""
    return ref.url if ref.body is None else ref.url + "#" + json.dumps(ref.body, sort_keys=True, default=str)


class Paginator:
    def __init__(self, config: PaginationConfig, listing_url: str, *, max_pages: int, tolerance: CountTolerance,
                 allow_duplicate_listings: bool, identity: Callable[[dict[str, Any]], str | None],
                 base_query: dict[str, str] | None = None, base_body: dict[str, Any] | None = None):
        self.config = config
        self.listing_url = listing_url
        self.max_pages = max_pages
        self.tolerance = tolerance
        self.allow_duplicate_listings = allow_duplicate_listings
        self.identity = identity
        self.base_query = base_query or {}
        self.base_body = base_body
        self._in_flight = 0
        self._max_in_flight = 0

    # ------------------------------------------------------------------ page references

    def ref(self, number: int, *, cursor: str | None = None, link: str | None = None) -> PageRef:
        c = self.config
        params: dict[str, Any] = dict(self.base_query)
        if link:
            return PageRef(number, link, self.base_body)
        paging: dict[str, Any] = {}
        if c.page_size and c.page_size_param:
            paging[c.page_size_param] = c.page_size
        if c.type == "page_number":
            paging[c.page_param] = c.start_page + number - 1
        elif c.type == "offset_limit":
            paging[c.offset_param] = (number - 1) * (c.page_size or 0)
            paging[c.limit_param] = c.page_size
        elif c.type == "cursor" and cursor is not None:
            paging[c.cursor_param] = cursor
        if c.template:  # paging packed into templated parameters replaces the separate parameters
            values = {"page": c.start_page + number - 1, "offset": (number - 1) * (c.page_size or 0),
                      "limit": c.page_size or 0, "cursor": cursor or ""}
            params.update({name: template.format(**values) for name, template in c.template.items()})
            paging = {}
        body = None
        if c.in_body:  # a POST listing: paging goes into the JSON body
            body = {**(self.base_body or {}), **paging}
        else:
            params.update(paging)
            body = self.base_body
        return PageRef(number, with_query(self.listing_url, params) if params else self.listing_url, body)

    def _size(self) -> int | None:
        return self.config.page_size

    # ------------------------------------------------------------------ running

    async def _fetch(self, fetch: FetchPage, ref: PageRef) -> ListingPage:
        self._in_flight += 1
        self._max_in_flight = max(self._max_in_flight, self._in_flight)
        try:
            return await fetch(ref)
        finally:
            self._in_flight -= 1

    async def run(self, fetch: FetchPage, *, stop: StopRule | None = None) -> PaginationOutcome:
        pages: list[ListingPage] = []
        try:
            if stop is not None:
                outcome = await self._walk(fetch, pages, stop)
            elif self.config.type in ("page_number", "offset_limit"):
                outcome = await self._independent(fetch, pages)
            elif self.config.type in ("cursor", "next_link"):
                outcome = await self._sequential(fetch, pages)
            else:
                pages.append(await self._fetch(fetch, self.ref(1)))
                outcome = PaginationOutcome(pages, "complete", "single_page", pages[0].listing.total)
        except FetchError as exc:
            outcome = PaginationOutcome(sorted(pages, key=lambda p: p.ref.number), "partial", "fetch_error", None,
                                        [{"kind": exc.kind, "status": exc.status, "url": exc.url,
                                          "retry_after": exc.retry_after, "message": str(exc)[:500]}])
        except StructuralError as exc:
            outcome = PaginationOutcome(sorted(pages, key=lambda p: p.ref.number), "partial", "structural_error",
                                        None, [{"kind": "structural", "message": str(exc)[:500]}])
        outcome.max_in_flight = self._max_in_flight
        return self._check(outcome)

    async def _independent(self, fetch: FetchPage, pages: list[ListingPage]) -> PaginationOutcome:
        first = await self._fetch(fetch, self.ref(1))
        pages.append(first)
        size = self._size() or len(first.listing.items)
        total = first.listing.total
        if not first.listing.items:
            return PaginationOutcome(pages, "complete", "empty_last_page", total)
        if total is not None and size:
            last = math.ceil(total / size)
            if last > self.max_pages:
                return PaginationOutcome(pages, "partial", "runaway", total)
            semaphore = asyncio.Semaphore(self.config.concurrency)

            async def one(number: int) -> ListingPage:
                async with semaphore:
                    return await self._fetch(fetch, self.ref(number))

            results = await asyncio.gather(*(one(n) for n in range(2, last + 1)), return_exceptions=True)
            for result in results:
                if isinstance(result, BaseException):
                    raise result
                pages.append(result)
            pages.sort(key=lambda p: p.ref.number)
            return PaginationOutcome(pages, "complete", "total_reached", total)
        # Unknown total: walk sequentially until an empty or short page.
        number = 1
        current = first
        while True:
            if not current.listing.items:
                return PaginationOutcome(pages, "complete", "empty_last_page", total)
            if self._size() and len(current.listing.items) < self._size():  # type: ignore[operator]
                return PaginationOutcome(pages, "complete", "short_last_page", total)
            number += 1
            if number > self.max_pages:
                return PaginationOutcome(pages, "partial", "runaway", total)
            current = await self._fetch(fetch, self.ref(number))
            pages.append(current)
            if current.content_hash == pages[-2].content_hash:
                return PaginationOutcome(pages, "partial", "duplicate_page", total)

    async def _sequential(self, fetch: FetchPage, pages: list[ListingPage]) -> PaginationOutcome:
        ref = self.ref(1)
        seen_refs = {_key(ref)}
        while True:
            page = await self._fetch(fetch, ref)
            pages.append(page)
            listing = page.listing
            token = listing.next_cursor if self.config.type == "cursor" else listing.next_link
            if not token:
                return PaginationOutcome(pages, "complete", "cursor_end" if self.config.type == "cursor"
                                         else "no_next_link", pages[0].listing.total)
            if len(pages) >= self.max_pages:
                return PaginationOutcome(pages, "partial", "runaway", pages[0].listing.total)
            ref = (self.ref(len(pages) + 1, cursor=token) if self.config.type == "cursor"
                   else self.ref(len(pages) + 1, link=token))
            if _key(ref) in seen_refs:
                return PaginationOutcome(pages, "partial", "cursor_loop", pages[0].listing.total)
            seen_refs.add(_key(ref))

    async def _walk(self, fetch: FetchPage, pages: list[ListingPage], stop: StopRule) -> PaginationOutcome:
        """Pages in order, one at a time, so that no page after the incremental boundary is requested."""
        kind = self.config.type
        ref = self.ref(1)
        seen_refs = {_key(ref)}
        number = 1
        while True:
            page = await self._fetch(fetch, ref)
            pages.append(page)
            total = pages[0].listing.total
            if len(pages) > 1 and page.listing.items and page.content_hash == pages[-2].content_hash:
                return PaginationOutcome(pages, "partial", "duplicate_page", total)
            if stop(page):
                return PaginationOutcome(pages, "incremental", "boundary_reached", total)
            if kind in ("page_number", "offset_limit"):
                size = self._size() or len(pages[0].listing.items)
                if not page.listing.items:
                    return PaginationOutcome(pages, "complete", "empty_last_page", total)
                if total is not None and size and number >= math.ceil(total / size):
                    return PaginationOutcome(pages, "complete", "total_reached", total)
                if self._size() and len(page.listing.items) < self._size():  # type: ignore[operator]
                    return PaginationOutcome(pages, "complete", "short_last_page", total)
                number += 1
                if number > self.max_pages:
                    return PaginationOutcome(pages, "partial", "runaway", total)
                ref = self.ref(number)
            elif kind in ("cursor", "next_link"):
                token = page.listing.next_cursor if kind == "cursor" else page.listing.next_link
                if not token:
                    return PaginationOutcome(pages, "complete", "cursor_end" if kind == "cursor" else "no_next_link",
                                             total)
                if len(pages) >= self.max_pages:
                    return PaginationOutcome(pages, "partial", "runaway", total)
                number += 1
                ref = self.ref(number, cursor=token) if kind == "cursor" else self.ref(number, link=token)
                if _key(ref) in seen_refs:
                    return PaginationOutcome(pages, "partial", "cursor_loop", total)
                seen_refs.add(_key(ref))
            else:
                return PaginationOutcome(pages, "complete", "single_page", total)

    # ------------------------------------------------------------------ completeness checks

    def check(self, outcome: PaginationOutcome) -> PaginationOutcome:
        """The completeness checks, for outcomes produced outside ``run`` (the browser's in-page pagination)."""
        return self._check(outcome)

    def _check(self, outcome: PaginationOutcome) -> PaginationOutcome:
        if outcome.coverage not in ("complete", "incremental"):
            return outcome
        incremental = outcome.coverage == "incremental"
        hashes: dict[str, int] = {}
        for page in outcome.pages:
            if page.listing.items and page.content_hash in hashes:
                outcome.coverage, outcome.end_reason = "partial", "duplicate_page"
                return outcome
            hashes[page.content_hash] = page.ref.number
        totals = {p.listing.total for p in outcome.pages if p.listing.total is not None}
        if len(totals) > 1 and not incremental:
            outcome.coverage, outcome.end_reason = "partial", "count_shift"
            return outcome
        seen: set[str] = set()
        duplicates = 0
        for item in outcome.items:
            key = self.identity(item)
            if key is None:
                continue
            if key in seen:
                duplicates += 1
            seen.add(key)
        outcome.duplicate_listings = duplicates
        if duplicates and self.config.type in ("page_number", "offset_limit") and not self.allow_duplicate_listings:
            outcome.coverage, outcome.end_reason = "partial", "duplicate_results"
            return outcome
        expected = outcome.expected_total
        if expected is not None and not incremental:
            observed = len(outcome.items)
            allowed = max(self.tolerance.abs, math.floor(expected * self.tolerance.pct))
            if abs(observed - expected) > allowed:
                outcome.coverage, outcome.end_reason = "partial", "count_shift"
        return outcome
