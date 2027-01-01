"""Feature: job-monitoring-framework, Property 40: Change classification.

Property 40 validates Requirements 23.1 and 23.2: for any stored and observed state and any set of available
modification signals, the classification is the one the decision table gives (design.md section 9, Change
classification). The test drives the scan's own pieces (``select_targets``, ``read_descriptions`` with its
conditional requests, and ``build_captures``) against an in-memory server, and compares with an oracle that
restates the table.
"""

from __future__ import annotations

import asyncio
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from hypothesis import given
from hypothesis import strategies as st

from app.config.models import SourceConfig
from app.extraction.http import AccessContext, FetchResult, FetchStats
from app.intelligence.fingerprints import description_hash, listing_hash, normalize_description
from app.intelligence.identity import Membership, Observation
from app.scans.full_set import build_captures, read_descriptions, select_targets
from tests.scan_support import json_parameters, keyless_parameters

T0 = datetime(2026, 3, 1, 9, 0, tzinfo=UTC)
OLD = "<p>Build data pipelines. 3+ years of Python.</p>"
NEW = "<p>Build data pipelines. 5+ years of Python and Spark. Salary INR 2,500,000.</p>"
ETAG = '"v1"'


@dataclass
class State:
    in_listing: bool
    stored_ts: datetime | None
    observed_ts: datetime | None
    listing_changed: bool  # a content-bearing listing field changed (here the location)
    description_changed: bool
    status: str  # the membership's status before the scan
    read_all: bool  # an initial full extraction
    verifying: bool  # rolling verification picks this job when the listing leaves it unchanged
    validators: bool  # the server answers conditional requests


_states = st.builds(State, in_listing=st.booleans(), stored_ts=st.sampled_from([None, T0]),
                    observed_ts=st.sampled_from([None, T0, T0 + timedelta(hours=2), T0 - timedelta(hours=2)]),
                    listing_changed=st.booleans(), description_changed=st.booleans(),
                    status=st.sampled_from(["active", "missing", "expired"]), read_all=st.booleans(),
                    verifying=st.booleans(), validators=st.booleans())


class Server:
    """The job's detail page: 304 to a matching If-None-Match when validators are on."""

    def __init__(self, markup: str, validators: bool) -> None:
        self.markup, self.validators, self.requests = markup, validators, []

    async def get(self, url: str, *, etag: str | None = None, **_: Any) -> FetchResult:
        self.requests.append(etag)
        current = ETAG if self.markup == OLD else '"v2"'
        if self.validators and etag == current:
            return FetchResult(url, 304, {"etag": current}, b"", 1.0)
        body = f'<html><body><div id="description">{self.markup}</div></body></html>'.encode()
        return FetchResult(url, 200, {"etag": current} if self.validators else {}, body, 1.0)


def expected(s: State) -> tuple[str, str | None, bool]:
    """The decision table: (class, deciding signal, whether a description request is sent)."""
    newer = s.stored_ts is not None and s.observed_ts is not None and s.observed_ts > s.stored_ts
    if s.in_listing:  # signal 3: the description is compared every run, without a request
        signal = "listing_description"
    elif newer:  # signal 1
        signal = "source_updated_at"
    elif s.listing_changed:  # signal 4 (the version identifier is one of its fields)
        signal = "listing_hash"
    elif s.status == "expired":
        signal = "reopened"
    elif s.read_all:
        signal = "initial_full"
    elif s.verifying and s.status == "active":  # signal 7, with a conditional request (signals 5 and 6)
        signal = "rolling_verification"
    else:
        return "unchanged", None, False
    changed = s.listing_changed or s.description_changed
    return ("modified" if changed else "unchanged"), signal, not s.in_listing


@given(s=_states)
def test_classification_follows_the_decision_table(s: State) -> None:
    config = SourceConfig.model_validate(keyless_parameters(5) if s.in_listing else json_parameters(5))
    stored_item = {"title": "Data Engineer", "location": "Pune", "url": "https://x.test/jobs/1"}
    item = dict(stored_item, location="Kochi" if s.listing_changed else "Pune")
    markup = NEW if s.description_changed else OLD
    if s.observed_ts is not None:
        item["updated_at"] = s.observed_ts.isoformat()
    if s.in_listing:
        item["description"] = markup
    member = Membership(uuid.uuid4(), uuid.uuid4(), "R1", "https://x.test/jobs/1", None, "fp",
                        listing_hash(stored_item), description_hash(normalize_description(OLD)), s.status, None,
                        s.status, None, None, source_updated_at=s.stored_ts, etag=ETAG if s.validators else None)
    obs = Observation(item, 1, {"req_id": "R1", "canonical_url": "https://x.test/jobs/1"}, "fp", listing_hash(item),
                      "req_id:R1", "req_id", member, status="matched")
    targets, unchanged, adopted = select_targets([obs], config, read_all=s.read_all)
    pool = unchanged + [r.obs for r in adopted]  # the scan's verification pool
    verify = [o for o in pool if s.verifying and o.membership.status == "active"]  # type: ignore[union-attr]
    for o in verify:
        o.evidence["signal"] = "rolling_verification"
    server = Server(markup, s.validators)
    read = targets + verify
    described, errors = asyncio.run(read_descriptions(server, config, read, AccessContext(), FetchStats(),  # type: ignore[arg-type]
                                                      concurrency=1, max_bytes=10_000))
    assert errors == []
    captures, refreshed, still, counts = build_captures(uuid.uuid4(), read, described, [], record_verification=bool(verify))
    kind, signal, requested = expected(s)
    if captures:
        assert kind == "modified" and [c.kind for c in captures] == ["modified"]
        assert captures[0].obs.evidence["signal"] == signal
        assert set(captures[0].changed_fields) == ({"listing"} if s.listing_changed else set()) | (
            {"description"} if s.description_changed else set())
    else:
        assert kind == "unchanged", (s, counts)
        assert counts["modified"] == 0
    assert obs.evidence.get("signal") == signal
    assert bool(server.requests) is requested
    if server.requests:  # a conditional request only when the listing itself is unchanged (D-14, signal 5)
        assert server.requests == [ETAG if (s.validators and not s.listing_changed) else None]
    if kind == "unchanged" and requested and s.validators and not s.listing_changed and not s.description_changed:
        assert [r.obs for r in refreshed] == [obs]  # a 304 only moves the stored signals forward
