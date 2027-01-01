"""Incremental scanning rules of Types 1, 2 and 4 (design.md section 8, Requirements 12, 13 and 15).

The rules are pure: they look at listing pages in order, decide when an incremental walk may stop, detect
sorting drift and build the next incremental checkpoint. Network access, persistence and the fenced commit
stay in the scan handler, so a checkpoint is never written by these classes.

Checkpoint shapes, stored in ``career_sources.previous_checkpoint.incremental``:

* Type 1: ``{"type": 1, "field": "posted_at", "boundary_ts": <ISO>, "boundary_ids": [...]}``
* Type 2: ``{"type": 2, "ordered_ids": [...]}``
* Type 4: ``{"type": 4, "kind": "updated_since", "since": <ISO>}`` or
  ``{"type": 4, "kind": "sync_token", "sync_cursor": <token>}``

A pagination cursor is never part of any of them (Requirement 11.5).
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from app.config.models import SyncConfig
from app.extraction.listing import listing_identity
from app.extraction.pagination import ListingPage
from app.intelligence.fingerprints import parse_timestamp

CONTINUE, STOP = False, True


@dataclass
class SortedDatedRule:
    """Type 1, SortedDatedScan. ``checkpoint`` is the stored Type 1 checkpoint, or None to read every page."""

    field_name: str = "posted_at"
    checkpoint: dict[str, Any] | None = None
    inversion_tolerance: int = 0
    drift: str | None = None
    inversions: int = 0
    boundary_reached: bool = False
    _last_ts: datetime | None = None
    _newest: datetime | None = None
    _newest_ids: set[str] = field(default_factory=set)

    @property
    def boundary_ts(self) -> datetime | None:
        return parse_timestamp(self.checkpoint.get("boundary_ts")) if self.checkpoint else None

    @property
    def boundary_ids(self) -> set[str]:
        return set(self.checkpoint.get("boundary_ids", [])) if self.checkpoint else set()

    def __call__(self, page: ListingPage) -> bool:
        """After each page: True when the walk may stop (an older listing appeared on this page)."""
        return self.observe(page.listing.items)

    def observe(self, items: Iterable[dict[str, Any]]) -> bool:
        older = False
        boundary = self.boundary_ts
        for item in items:
            ts = parse_timestamp(item.get(self.field_name))
            identity = listing_identity(item)
            if ts is None or identity is None:
                self.drift = self.drift or ("missing_date" if ts is None else "missing_identity")
                continue
            if self._last_ts is not None and ts > self._last_ts:
                self.inversions += 1
                if self.inversions > self.inversion_tolerance:
                    self.drift = self.drift or "order_inversion"
            self._last_ts = ts
            if self._newest is None or ts > self._newest:
                self._newest, self._newest_ids = ts, {identity}
            elif ts == self._newest:
                self._newest_ids.add(identity)
            if boundary is not None and ts < boundary:
                older = True
        if self.drift is not None:  # a drifting Source is read completely (Requirement 13.4, design section 8)
            return CONTINUE
        if older:
            self.boundary_reached = True
            return STOP
        return CONTINUE

    def is_new(self, item: dict[str, Any]) -> bool:
        """Whether a listing is newer than the checkpoint: later than the boundary, or at the boundary with an
        identity the checkpoint does not hold (Requirement 12.3)."""
        ts = parse_timestamp(item.get(self.field_name))
        boundary = self.boundary_ts
        if ts is None or boundary is None:
            return True
        return ts > boundary or (ts == boundary and listing_identity(item) not in self.boundary_ids)

    def next_checkpoint(self) -> dict[str, Any] | None:
        """The newest timestamp seen and every identity at it. At the old boundary, the old identities are kept,
        so a later scan still knows them."""
        if self.drift is not None or self._newest is None:
            return None
        boundary = self.boundary_ts
        if boundary is not None and self._newest < boundary:  # nothing newer than before: keep the checkpoint
            return dict(self.checkpoint or {})
        ids = set(self._newest_ids)
        if boundary is not None and self._newest == boundary:
            ids |= self.boundary_ids
        return {"type": 1, "field": self.field_name, "boundary_ts": self._newest.isoformat(),
                "boundary_ids": sorted(ids)}


@dataclass
class SortedUndatedRule:
    """Type 2, SortedUndatedScan: stop after ``k_stop`` consecutive checkpoint identities in their stored
    order (Requirement 13.2); an identity out of the stored order is sorting drift (13.4)."""

    checkpoint: dict[str, Any] | None = None
    k_store: int = 20
    k_stop: int = 3
    drift: str | None = None
    boundary_reached: bool = False
    observed: list[str] = field(default_factory=list)
    _run: int = 0
    _last_index: int | None = None

    @property
    def ordered_ids(self) -> list[str]:
        return list(self.checkpoint.get("ordered_ids", [])) if self.checkpoint else []

    def __post_init__(self) -> None:
        self._position = {identity: index for index, identity in enumerate(self.ordered_ids)}

    def __call__(self, page: ListingPage) -> bool:
        return self.observe(page.listing.items)

    def observe(self, items: Iterable[dict[str, Any]]) -> bool:
        for item in items:
            identity = listing_identity(item)
            if identity is None:
                self.drift = self.drift or "missing_identity"
                continue
            self.observed.append(identity)
            index = self._position.get(identity)
            if index is None:
                self._run = 0  # an unknown identity breaks the consecutive sequence
                continue
            if self._last_index is not None and index <= self._last_index:
                self.drift = self.drift or "order_inversion"
            self._last_index = index
            self._run += 1
            if self._run >= self.k_stop and self._position:
                self.boundary_reached = True
        if self.drift is not None:
            return CONTINUE
        return STOP if self.boundary_reached else CONTINUE

    def next_checkpoint(self) -> dict[str, Any] | None:
        """The first ``k_store`` identities of this scan, continued with the stored identities that follow the
        last one matched, so an early stop still leaves ``k_store`` identities (Requirement 13.5)."""
        if self.drift is not None or not self.observed:
            return None
        ordered: list[str] = []
        for identity in self.observed:
            if identity not in ordered:
                ordered.append(identity)
        if self._last_index is not None:
            for identity in self.ordered_ids[self._last_index + 1:]:
                if identity not in ordered:
                    ordered.append(identity)
        return {"type": 2, "ordered_ids": ordered[: self.k_store]}


# --------------------------------------------------------------------------- Type 4

SYNC_TOKEN, DELETED = "sync_token", "deleted"


def sync_query(sync: SyncConfig, checkpoint: dict[str, Any] | None) -> dict[str, str] | None:
    """The query parameter of an incremental synchronization, or None when no usable checkpoint exists and the
    run must read the complete listing instead."""
    if not checkpoint or checkpoint.get("type") != 4 or checkpoint.get("kind") != sync.kind:
        return None
    if sync.kind == "sync_token":
        token = checkpoint.get("sync_cursor")
        return {sync.param: str(token)} if token else None
    since = parse_timestamp(checkpoint.get("since"))
    if since is None:
        return None
    return {sync.param: (since - timedelta(seconds=sync.overlap_s)).isoformat()}


def extra_paths(sync: SyncConfig | None) -> dict[str, str]:
    if sync is None:
        return {}
    paths = {}
    if sync.cursor_path:
        paths[SYNC_TOKEN] = sync.cursor_path
    if sync.deleted_path:
        paths[DELETED] = sync.deleted_path
    return paths


def deleted_identifiers(pages: Sequence[ListingPage]) -> list[str]:
    """External identifiers the Source reported as deleted or closed, in order, without repeats."""
    out: list[str] = []
    for page in pages:
        values = page.listing.extras.get(DELETED) or []
        for value in values if isinstance(values, list) else [values]:
            text = str(value.get("id") if isinstance(value, dict) else value).strip()
            if text and text not in out:
                out.append(text)
    return out


def next_sync_checkpoint(sync: SyncConfig, pages: Sequence[ListingPage], started_at: datetime
                         ) -> dict[str, Any] | None:
    """The synchronization checkpoint after a validated run: the token returned with the last page, or the run's
    start time for ``updated_since``. Never a pagination cursor."""
    if sync.kind == "sync_token":
        token = pages[-1].listing.extras.get(SYNC_TOKEN) if pages else None
        return {"type": 4, "kind": "sync_token", "sync_cursor": str(token)} if token else None
    return {"type": 4, "kind": "updated_since", "since": started_at.isoformat()}


def dated_checkpoint(items: Iterable[dict[str, Any]], field_name: str) -> dict[str, Any] | None:
    """A Type 1 checkpoint from a complete scan."""
    rule = SortedDatedRule(field_name=field_name, inversion_tolerance=10**9)
    rule.observe(items)
    return rule.next_checkpoint()


def undated_checkpoint(items: Iterable[dict[str, Any]], k_store: int) -> dict[str, Any] | None:
    """A Type 2 checkpoint from a complete scan: its first ``k_store`` identities."""
    ordered: list[str] = []
    for item in items:
        identity = listing_identity(item)
        if identity and identity not in ordered:
            ordered.append(identity)
            if len(ordered) >= k_store:
                break
    return {"type": 2, "ordered_ids": ordered} if ordered else None
