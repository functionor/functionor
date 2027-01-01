"""Change_Detector core decisions (design.md section 9; Requirements 23.1 to 23.5)."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

from app.intelligence.change import classify_described, identity_drift, modification_signal
from app.intelligence.fingerprints import listing_hash, parse_timestamp
from app.intelligence.identity import Membership, Observation

T0 = datetime(2026, 1, 5, tzinfo=UTC)


def _pair(item: dict, *, stored: dict | None = None, updated: datetime | None = T0) -> tuple[Membership, Observation]:
    stored = stored or item
    keys = {"req_id": "R1", "canonical_url": item.get("url", "https://x.example/jobs/1")}
    member = Membership(uuid.uuid4(), uuid.uuid4(), "R1", stored.get("url", "https://x.example/jobs/1"), None, "fp",
                        listing_hash(stored), "d1", "active", T0, "active", T0, T0, updated)
    return member, Observation(item, 1, keys, "fp", listing_hash(item), "req_id:R1", "req_id", member, status="matched")


def test_unchanged_listing_needs_no_description() -> None:
    member, obs = _pair({"title": "Engineer", "updated_at": T0.isoformat()})
    assert modification_signal(member, obs) is None


def test_listing_change_and_newer_timestamp_are_signals() -> None:
    member, obs = _pair({"title": "Senior Engineer"}, stored={"title": "Engineer"})
    assert modification_signal(member, obs) == "listing_hash"
    member, obs = _pair({"title": "Engineer", "updated_at": "2026-02-01T00:00:00Z"})
    assert modification_signal(member, obs) == "source_updated_at"


def test_timestamp_alone_is_unchanged_after_reading_the_description() -> None:
    member, obs = _pair({"title": "Engineer", "updated_at": "2026-02-01T00:00:00Z"})
    assert classify_described(member, obs, "d1") == ("unchanged", [])
    assert classify_described(member, obs, "d2") == ("modified", ["description"])


def test_url_change_is_identity_drift_not_content() -> None:
    member, obs = _pair({"title": "Engineer", "url": "https://x.example/jobs/1-new"},
                        stored={"title": "Engineer", "url": "https://x.example/jobs/1"})
    assert listing_hash(obs.item) == member.listing_hash and modification_signal(member, obs) is None
    assert identity_drift(member, obs)


def test_parse_timestamp_accepts_iso_dates_and_rejects_noise() -> None:
    assert parse_timestamp("2026-01-05") == T0
    assert parse_timestamp("2026-01-05T00:00:00Z") == T0
    assert parse_timestamp("yesterday") is None and parse_timestamp("") is None
