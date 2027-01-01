"""Capability detection and the strategy recommendation (design.md sections 8 and 11; Requirements 11.1 to 11.4,
12, 13, 18.2 and 20.3). The decisions are pure functions over observed samples, so they are property-tested
(Properties 23 and 30).
"""

from __future__ import annotations

import re
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from app.intelligence.fingerprints import parse_timestamp

# --------------------------------------------------------------------------- page-size discovery (Property 30)

SizeProbe = Callable[[int], Awaitable[tuple[int, int | None] | None]]  # size -> (items returned, reported total)


async def discover_page_size(fetch: SizeProbe, candidates: Sequence[int], permitted_max: int | None) -> int | None:
    """The largest candidate page size that the Source honours, up to ``permitted_max``.

    A size is accepted when the response is valid and returns exactly that many listings, or returns the whole
    list (the reported total) while the list is shorter than the size. The first size that the Source caps, or
    that fails, ends the search: a larger size cannot be safer.
    """
    best: int | None = None
    for size in sorted({c for c in candidates if c > 0 and (permitted_max is None or c <= permitted_max)}):
        result = await fetch(size)
        if result is None:
            break
        count, total = result
        if count == size:
            best = size
            continue
        if total is not None and count == total and count < size:
            best = size  # the whole list fits on one page of this size
        break
    return best


# --------------------------------------------------------------------------- sorting samples (Property 23)


@dataclass(frozen=True)
class Sample:
    """The first listing page as observed once: identities in order and their dates (None when not listed)."""

    identities: tuple[str, ...]
    dates: tuple[datetime | None, ...]


def sample_of(items: Sequence[dict[str, Any]], identity: Callable[[dict[str, Any]], str | None],
              date_field: str = "posted_at") -> Sample:
    ids, dates = [], []
    for item in items:
        key = identity(item)
        if key is None:
            continue
        ids.append(key)
        dates.append(parse_timestamp(item.get(date_field)))
    return Sample(tuple(ids), tuple(dates))


def _descending(dates: Sequence[datetime]) -> bool:
    return all(a >= b for a, b in zip(dates, dates[1:], strict=False))


def _numbers(identity: str) -> int | None:
    found = re.findall(r"\d+", identity.rsplit(":", 1)[-1])
    return int(found[-1]) if found else None


def _stable(samples: Sequence[Sample]) -> bool:
    """The identities present in two samples appear in the same relative order in both."""
    for first, second in zip(samples, samples[1:], strict=False):
        common = [i for i in first.identities if i in set(second.identities)]
        order = {identity: n for n, identity in enumerate(second.identities)}
        positions = [order[i] for i in common]
        if positions != sorted(positions):
            return False
    return True


@dataclass(frozen=True)
class SortingVerdict:
    strategy: int  # 1, 2 or 3
    sorting_mode: str  # newest_first, stable_custom or unsorted
    reason: str


def classify_sorting(samples: Sequence[Sample], *, required: int = 3, date_share: float = 0.95) -> SortingVerdict:
    """Type 1 needs dates on (almost) every listing and descending dates in every sample. Type 2 needs no usable
    dates, a stable relative order in every pair of samples and identities whose numbers fall down the list
    (evidence that new jobs appear at the top). Anything else, or fewer samples than required, is Type 3."""
    usable = [s for s in samples if len(s.identities) >= 2]
    if len(usable) < required:
        return SortingVerdict(3, "unknown", f"{len(usable)} usable samples of {required}")
    dated = all(sum(d is not None for d in s.dates) >= date_share * len(s.dates) for s in usable)
    if dated:
        if all(_descending([d for d in s.dates if d is not None]) for s in usable) and _stable(usable):
            return SortingVerdict(1, "newest_first", "dates descend in every sample")
        return SortingVerdict(3, "unsorted", "listed dates are not in descending order")
    if not _stable(usable):
        return SortingVerdict(3, "unsorted", "the relative order changed between samples")
    numbers = [[_numbers(i) for i in s.identities] for s in usable]
    if all(None not in n and all(a > b for a, b in zip(n, n[1:], strict=False)) for n in numbers):
        return SortingVerdict(2, "stable_custom", "stable order with identities that fall down the list")
    return SortingVerdict(3, "unsorted", "a stable order without evidence that new jobs come first")


# --------------------------------------------------------------------------- recommendation (Property 23)


@dataclass(frozen=True)
class Capabilities:
    method: str  # public_api, http_json, http_html, json_ld or browser
    pagination: str  # page_number, offset_limit, cursor, next_link, load_more, infinite_scroll or none
    sorting: SortingVerdict
    incremental_verified: bool = False  # an updated-since filter, change feed, sync token or closure feed
    requires_browser: bool = False
    notes: tuple[str, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class Recommendation:
    extraction_type: int
    extraction_method: str
    scan_strategy: int  # the strategy a Type 5 Source serves; equals extraction_type otherwise
    sorting_mode: str
    reasons: tuple[str, ...]


def recommend(capabilities: Capabilities) -> Recommendation:
    """The decision tree of design.md section 8. Type 4 only with a verified incremental capability; ordinary
    pagination (page number, offset or a pagination cursor) never qualifies (Requirement 11.4)."""
    reasons = list(capabilities.notes)
    if capabilities.incremental_verified and not capabilities.requires_browser \
            and capabilities.method in ("public_api", "http_json"):
        strategy = 4
        reasons.append("verified incremental synchronization")
    else:
        strategy = capabilities.sorting.strategy
        reasons.append(f"sorting: {capabilities.sorting.reason}")
        if strategy in (1, 2) and capabilities.pagination == "none":
            strategy = 3  # one response holds every listing: an incremental walk could not stop earlier
            reasons.append("a single listing response: nothing to stop early, so Type 3")
    if capabilities.requires_browser:
        reasons.append("listings exist only after JavaScript rendering")
        return Recommendation(5, "browser", strategy if strategy != 4 else 3, capabilities.sorting.sorting_mode,
                              tuple(reasons))
    mode = "unsorted" if strategy == 4 else capabilities.sorting.sorting_mode
    return Recommendation(strategy, capabilities.method, strategy, mode, tuple(reasons))
