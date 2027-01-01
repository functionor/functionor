"""Feature: job-monitoring-framework, Properties 24, 25, 26 and 27.
Property 24 (pagination cursors never become checkpoints) validates Requirement 11.5.
Property 25 (Type 1 completeness and early stop) validates Requirements 12.1 to 12.4.
Property 26 (Type 2 completeness and overlap stop) validates Requirements 13.1 to 13.3.
Property 27 (drift fallback) validates Requirement 13.4.

The rules run inside the real Paginator walk over in-memory listing pages, so each example checks which pages
were requested without a network round trip.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st
from pydantic import ValidationError

from app.config.models import CountTolerance, PaginationConfig, SourceConfig, SyncConfig
from app.extraction.listing import listing_identity
from app.extraction.pagination import ListingPage, PageRef, Paginator
from app.extraction.parsing import ParsedListing
from app.scans.strategies import (
    SortedDatedRule,
    SortedUndatedRule,
    dated_checkpoint,
    next_sync_checkpoint,
    undated_checkpoint,
)

BASE = datetime(2025, 12, 25, tzinfo=UTC)
URL = "http://incremental.synthetic.test/api/jobs"


def _item(job_id: str, day: int | None = None) -> dict[str, Any]:
    item: dict[str, Any] = {"external_job_id": job_id, "title": f"Job {job_id}", "url": f"{URL}/{job_id}"}
    if day is not None:
        item["posted_at"] = (BASE + timedelta(days=day)).isoformat()
    return item


async def _walk(items: list[dict[str, Any]], size: int, rule: Any) -> tuple[Any, list[int]]:
    """The Paginator's incremental walk over ``items`` in pages of ``size``; returns the outcome and the page
    numbers requested."""
    requested: list[int] = []
    total = len(items)

    async def fetch(ref: PageRef) -> ListingPage:
        requested.append(ref.number)
        chunk = items[(ref.number - 1) * size: ref.number * size]
        return ListingPage(ref, ParsedListing([dict(i) for i in chunk], total, None, None),
                           json.dumps(chunk, sort_keys=True))

    paginator = Paginator(PaginationConfig(type="page_number", page_size=size, page_size_param="per_page"), URL,
                          max_pages=10_000, tolerance=CountTolerance(), allow_duplicate_listings=False,
                          identity=listing_identity)
    return await paginator.run(fetch, stop=rule), requested


def _ids(items: list[dict[str, Any]]) -> list[str]:
    return [i["external_job_id"] for i in items]


# --------------------------------------------------------------------------- Property 25


@given(old_days=st.lists(st.integers(-40, 0), max_size=60), new_days=st.lists(st.integers(0, 4), max_size=25),
       size=st.integers(1, 12), positions=st.randoms(use_true_random=False))
async def test_type1_finds_every_new_job_and_stops_at_the_first_older_page(old_days: list[int], new_days: list[int],
                                                                            size: int, positions: Any) -> None:
    previous = [_item(f"O{n:03d}", d) for n, d in enumerate(sorted(old_days, reverse=True))]
    checkpoint = dated_checkpoint(previous, "posted_at")
    boundary = max(old_days, default=None)
    new = [_item(f"N{n:03d}", d) for n, d in enumerate(new_days) if boundary is None or d >= boundary]
    # The current listing, newest first. Equal dates have no order among themselves, so a job posted later on
    # the boundary date may appear anywhere in that date's group.
    current = sorted(previous + new, key=lambda i: (i["posted_at"], positions.random()), reverse=True)
    rule = SortedDatedRule(field_name="posted_at", checkpoint=checkpoint)
    outcome, requested = await _walk(current, size, rule)
    observed = set(_ids(outcome.items))
    # 1. Every new job is observed, including those at the boundary date (Requirements 12.2 and 12.3).
    assert set(_ids(new)) <= observed
    assert all(rule.is_new(i) for i in new) and not any(rule.is_new(i) for i in previous)
    # 2. No page after the first one holding an older listing is requested (Requirement 12.4).
    older = [n for n, i in enumerate(current) if boundary is not None and i["posted_at"] < (
        BASE + timedelta(days=boundary)).isoformat()]
    pages = -(-len(current) // size) if current else 1
    expected_last = older[0] // size + 1 if older else pages
    assert requested == list(range(1, expected_last + 1))
    assert outcome.coverage == ("incremental" if older else "complete")
    # 3. The next checkpoint holds the newest date and every identity at it.
    following = rule.next_checkpoint()
    if current:
        newest = max(i["posted_at"] for i in current)
        assert following is not None and following["boundary_ts"] == newest
        assert set(following["boundary_ids"]) >= {f"external_job_id:{i['external_job_id']}" for i in current
                                                  if i["posted_at"] == newest}


# --------------------------------------------------------------------------- Property 26


@given(previous=st.integers(0, 60), new=st.integers(0, 25), removed=st.sets(st.integers(0, 59), max_size=30),
       size=st.integers(1, 12), k_store=st.integers(1, 25), k_stop=st.integers(1, 5))
async def test_type2_finds_every_new_job_and_stops_at_the_overlap(previous: int, new: int, removed: set[int],
                                                                  size: int, k_store: int, k_stop: int) -> None:
    before = [_item(f"P{n:03d}") for n in range(previous)]
    checkpoint = undated_checkpoint(before, k_store)
    stored = checkpoint["ordered_ids"] if checkpoint else []
    current = [_item(f"N{n:03d}") for n in range(new)] + [i for n, i in enumerate(before) if n not in removed]
    rule = SortedUndatedRule(checkpoint=checkpoint, k_store=k_store, k_stop=k_stop)
    outcome, requested = await _walk(current, size, rule)
    # 1. Every new job is observed (Requirement 13.1).
    assert {f"N{n:03d}" for n in range(new)} <= set(_ids(outcome.items))
    # 2. The walk stops on the page where k_stop consecutive stored identities appear in their stored order, and
    #    reads to the end when removals leave no such sequence (Requirements 13.2 and 13.3).
    position = {identity: n for n, identity in enumerate(stored)}
    run, stop_at = 0, None
    for n, item in enumerate(current):
        if position.get(listing_identity(item)) is None:
            run = 0
            continue
        run += 1
        if run >= k_stop:
            stop_at = n
            break
    pages = -(-len(current) // size) if current else 1
    expected_last = stop_at // size + 1 if stop_at is not None else pages
    assert requested == list(range(1, expected_last + 1))
    assert rule.drift is None
    # 3. The next checkpoint starts with the identities of this scan and never exceeds k_store.
    following = rule.next_checkpoint()
    if current:
        assert following is not None and len(following["ordered_ids"]) <= k_store
        assert following["ordered_ids"][0] == listing_identity(current[0])


# --------------------------------------------------------------------------- Property 27


@given(days=st.lists(st.integers(-30, 10), min_size=2, max_size=40), swap=st.tuples(st.integers(0, 39),
                                                                                    st.integers(0, 39)),
       size=st.integers(1, 10))
async def test_type1_drift_falls_back_to_a_complete_read(days: list[int], swap: tuple[int, int], size: int) -> None:
    ordered = [_item(f"D{n:03d}", d) for n, d in enumerate(sorted(days, reverse=True))]
    checkpoint = dated_checkpoint(ordered[len(ordered) // 2:], "posted_at")  # an older state of the Source
    current = list(ordered)
    a, b = swap[0] % len(current), swap[1] % len(current)
    current[a], current[b] = current[b], current[a]
    rule = SortedDatedRule(field_name="posted_at", checkpoint=checkpoint)
    outcome, _ = await _walk(current, size, rule)
    seen = outcome.items
    inverted = any(later["posted_at"] > earlier["posted_at"] for earlier, later in zip(seen, seen[1:], strict=False))
    # Any inversion among the listings the walk read is drift (Requirement 13.4) ...
    assert (rule.drift is not None) == inverted
    if rule.drift:  # ... and a drifting Source is read completely: no job is missed
        assert outcome.coverage == "complete" and _ids(outcome.items) == _ids(current)
        assert rule.next_checkpoint() is None  # no checkpoint from a drifting order


@given(previous=st.integers(3, 40), swap=st.tuples(st.integers(0, 39), st.integers(0, 39)), size=st.integers(1, 10),
       k_stop=st.integers(2, 4))
async def test_type2_drift_falls_back_to_a_complete_read(previous: int, swap: tuple[int, int], size: int,
                                                         k_stop: int) -> None:
    before = [_item(f"P{n:03d}") for n in range(previous)]
    checkpoint = undated_checkpoint(before, previous)
    current = list(before)
    a, b = swap[0] % previous, swap[1] % previous
    current[a], current[b] = current[b], current[a]
    rule = SortedUndatedRule(checkpoint=checkpoint, k_store=previous, k_stop=k_stop)
    outcome, _ = await _walk(current, size, rule)
    if rule.drift:
        assert outcome.coverage == "complete" and _ids(outcome.items) == _ids(current)
        assert rule.next_checkpoint() is None
    else:  # no inversion among the identities read before the stop
        read = [int(i["external_job_id"][1:]) for i in outcome.items]
        assert read == sorted(read)


# --------------------------------------------------------------------------- Property 24


@given(cursors=st.lists(st.text("abcdef0123456789", min_size=1, max_size=8), min_size=1, max_size=6, unique=True),
       token=st.text("abcdef0123456789", min_size=1, max_size=8), kind=st.sampled_from(["sync_token", "updated_since"]))
def test_a_pagination_cursor_never_becomes_a_checkpoint(cursors: list[str], token: str, kind: str) -> None:
    sync = SyncConfig(kind=kind, param="since" if kind == "updated_since" else "sync", cursor_path="sync_token")
    pages = [ListingPage(PageRef(n + 1, f"{URL}?cursor=pc-{c}"),
                         ParsedListing([_item(f"C{n}")], None, f"pc-{c}", None,
                                       {"sync_token": f"st-{token}"} if n == len(cursors) - 1 else {}), "h")
             for n, c in enumerate(cursors)]
    started = datetime(2026, 1, 5, tzinfo=UTC)
    checkpoint = next_sync_checkpoint(sync, pages, started)
    stored = json.dumps(checkpoint)
    # The stored synchronization point is the token of the last page, or the run's start time; it never holds a
    # pagination cursor (Requirement 11.5).
    assert not any(f"pc-{c}" in stored for c in cursors)
    if kind == "sync_token":
        assert checkpoint == {"type": 4, "kind": "sync_token", "sync_cursor": f"st-{token}"}
    else:
        assert checkpoint == {"type": 4, "kind": "updated_since", "since": started.isoformat()}
    for built in (dated_checkpoint([p.listing.items[0] | {"posted_at": started.isoformat()} for p in pages],
                                   "posted_at"), undated_checkpoint([p.listing.items[0] for p in pages], 20)):
        assert not any(f"pc-{c}" in json.dumps(built) for c in cursors)


@pytest.mark.parametrize("sync", [
    {"kind": "sync_token", "param": "sync", "cursor_path": "next_cursor"},  # the pagination cursor's field
    {"kind": "updated_since", "param": "cursor"},  # the pagination cursor's parameter
    {"kind": "updated_since", "param": "page"},
])
def test_the_qualification_check_rejects_pagination_cursors_as_sync_cursors(sync: dict[str, Any]) -> None:
    config = {"listing": {"url": "/api/jobs", "format": "json", "items_path": "jobs",
                          "fields": {"external_job_id": {"path": "id"}, "title": {"path": "title"}}},
              "pagination": {"type": "cursor", "next_cursor_path": "next_cursor"}, "sync": sync}
    with pytest.raises(ValidationError):
        SourceConfig.model_validate(config)
    ok = {**config, "sync": {"kind": "sync_token", "param": "sync", "cursor_path": "sync_token"}}
    assert SourceConfig.model_validate(ok).sync is not None
