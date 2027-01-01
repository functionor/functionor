"""Feature: job-monitoring-framework, Properties 23 and 30.
Property 23 (strategy classification) validates Requirements 11.1 to 11.4.
Property 30 (page-size discovery) validates Requirement 18.2.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from hypothesis import given
from hypothesis import strategies as st

from app.onboarding.capabilities import (
    Capabilities,
    Sample,
    SortingVerdict,
    classify_sorting,
    discover_page_size,
    recommend,
)

BASE = datetime(2026, 1, 5, tzinfo=UTC)
METHODS = ["public_api", "http_json", "http_html", "json_ld"]
PAGINATION = ["page_number", "offset_limit", "cursor", "next_link", "none"]
VERDICTS = [SortingVerdict(1, "newest_first", "dates"), SortingVerdict(2, "stable_custom", "stable"),
            SortingVerdict(3, "unsorted", "none")]


# --------------------------------------------------------------------------- Property 23: recommendation


@given(method=st.sampled_from(METHODS), pagination=st.sampled_from(PAGINATION), verdict=st.sampled_from(VERDICTS),
       verified=st.booleans(), browser=st.booleans())
def test_the_recommendation_follows_the_decision_tree(method: str, pagination: str, verdict: SortingVerdict,
                                                      verified: bool, browser: bool) -> None:
    rec = recommend(Capabilities(method=method, pagination=pagination, sorting=verdict, incremental_verified=verified,
                                 requires_browser=browser))
    if browser:  # Type 5 records the strategy the browser fetcher serves (Requirement 11.6)
        assert rec.extraction_type == 5 and rec.extraction_method == "browser" and rec.scan_strategy in (1, 2, 3)
        return
    assert rec.extraction_method == method and rec.scan_strategy == rec.extraction_type
    if verified and method in ("public_api", "http_json"):
        assert rec.extraction_type == 4  # only a verified incremental capability makes Type 4 (Requirement 11.3)
    else:
        # Ordinary pagination alone never qualifies: Types 1, 2 or 3 by the verified sorting (Requirement 11.4).
        expected = 3 if pagination == "none" else verdict.strategy
        assert rec.extraction_type == expected


def _dated(ids: list[int], days: list[int]) -> Sample:
    return Sample(tuple(f"external_job_id:J{i:04d}" for i in ids), tuple(BASE + timedelta(days=d) for d in days))


def _undated(ids: list[int]) -> Sample:
    return Sample(tuple(f"external_job_id:J{i:04d}" for i in ids), (None,) * len(ids))


@given(days=st.lists(st.integers(-50, 0), min_size=2, max_size=20), count=st.integers(3, 5))
def test_descending_dates_in_every_sample_are_type1(days: list[int], count: int) -> None:
    ordered = sorted(days, reverse=True)
    samples = [_dated(list(range(len(ordered))), ordered)] * count
    assert classify_sorting(samples).strategy == 1


@given(days=st.lists(st.integers(-50, 0), min_size=2, max_size=20, unique=True), swap=st.integers(0, 18))
def test_an_inverted_date_is_not_type1(days: list[int], swap: int) -> None:
    ordered = sorted(days, reverse=True)
    i = swap % (len(ordered) - 1)
    ordered[i], ordered[i + 1] = ordered[i + 1], ordered[i]
    samples = [_dated(list(range(len(ordered))), ordered)] * 3
    assert classify_sorting(samples).strategy == 3


@given(top=st.integers(31, 500), length=st.integers(2, 30), new=st.integers(0, 5))
def test_a_stable_order_with_falling_identities_is_type2(top: int, length: int, new: int) -> None:
    first = list(range(top, top - length, -1))
    later = list(range(top + new, top, -1)) + first[: max(2, length - new)]  # new jobs appear at the top
    assert classify_sorting([_undated(first), _undated(later), _undated(later)]).strategy == 2


@given(ids=st.lists(st.integers(1, 1000), min_size=3, max_size=30, unique=True), seed=st.randoms())
def test_a_changed_relative_order_is_type3(ids: list[int], seed) -> None:  # type: ignore[no-untyped-def]
    reordered = list(ids)
    seed.shuffle(reordered)
    if reordered == ids:
        reordered = ids[1:] + ids[:1]
    if sorted(ids, reverse=True) == ids and sorted(reordered, reverse=True) == reordered:
        return
    verdict = classify_sorting([_undated(ids), _undated(reordered), _undated(ids)])
    assert verdict.strategy == 3


@given(samples=st.integers(0, 2))
def test_too_few_samples_are_never_sorted(samples: int) -> None:
    assert classify_sorting([_dated([1, 2, 3], [0, -1, -2])] * samples).strategy == 3


# --------------------------------------------------------------------------- Property 30: page-size discovery


@given(cap=st.integers(1, 600), size=st.integers(0, 2000), reported=st.booleans(),
       permitted=st.one_of(st.none(), st.integers(1, 600)),
       candidates=st.lists(st.sampled_from([5, 10, 20, 25, 50, 100, 200, 250, 500]), min_size=1, max_size=9))
async def test_discovery_returns_the_largest_size_the_source_honours(cap: int, size: int, reported: bool,
                                                                     permitted: int | None,
                                                                     candidates: list[int]) -> None:
    requested: list[int] = []

    async def server(page_size: int) -> tuple[int, int | None]:  # a Source that caps its page size at ``cap``
        requested.append(page_size)
        return min(page_size, cap, size), size if reported else None

    found = await discover_page_size(server, candidates, permitted)
    usable = sorted({c for c in candidates if permitted is None or c <= permitted})
    expected = None
    for candidate in usable:  # the same rule, stated directly: a full page, or the whole reported list
        count = min(candidate, cap, size)
        if count == candidate:
            expected = candidate
            continue
        if reported and count == size and count < candidate:
            expected = candidate
        break
    assert found == expected
    assert requested == usable[: len(requested)]  # ascending, and it stops at the first capped size
    if found is not None:
        assert permitted is None or found <= permitted
        # The Source honours the chosen size: a page of it is never cut short by the Source's own cap.
        assert min(found, cap) >= min(found, size)
