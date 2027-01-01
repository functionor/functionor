"""Change_Detector core (design.md section 9, Requirements 23.1 to 23.5).

A matched listing is compared only with its own membership's stored values (D-14):
* before any request, the listing hash and the modification timestamp decide whether the job is
  detectably modified, so that its description is fetched (Requirement 14.3);
* after the description is read, the listing hash and the description hash decide between
  ``modified`` and ``unchanged``. A timestamp that moved without any content change is
  ``unchanged``: no event, no raw snapshot and no enrichment task (Requirements 23.5 and 30.3).

Signals are consulted in the order of the decision table (Requirement 23.2): a reliable modification
timestamp, the source version identifier (one of the listing hash fields, so a new version changes the
listing hash), the full description in the listing response, the listing hash, then ETag and Last-Modified
on conditional requests and rolling verification. The signal that caused the description to be read is
recorded on the observation and stored with the MODIFIED event and the raw snapshot (the membership's
modification detection method, Requirement 26.2).
"""

from __future__ import annotations

from datetime import datetime

from app.intelligence.fingerprints import parse_timestamp
from app.intelligence.identity import Membership, Observation


def observed_updated_at(obs: Observation) -> datetime | None:
    return parse_timestamp(obs.item.get("updated_at"))


def timestamp_newer(member: Membership, obs: Observation) -> bool:
    observed = observed_updated_at(obs)
    return observed is not None and member.source_updated_at is not None and observed > member.source_updated_at


# The decision table's signals in priority order. The version identifier is a listing hash field, so a new
# version is detected, and recorded, as a listing_hash change.
SIGNALS = ("source_updated_at", "version", "listing_description", "listing_hash", "etag", "last_modified",
           "rolling_verification")


def modification_signal(member: Membership, obs: Observation) -> str | None:
    """The highest-priority listing signal that makes a matched listing detectably modified, or None.

    A newer reliable timestamp comes first. A changed listing hash (which covers the version identifier) is always
    a change of listing content, even when the timestamp did not move (Requirement 23.4)."""
    if timestamp_newer(member, obs):
        return "source_updated_at"
    if member.listing_hash != obs.listing_hash:
        return "listing_hash"
    return None


def read_reason(member: Membership, obs: Observation, *, in_listing: bool = False, read_all: bool = False) -> str | None:
    """Why a matched listing's description is read in this run, or None when the listing alone proves it unchanged.

    Besides the listing signals: the listing carries the full description (signal 3, compared every run), an
    initial full extraction reads every description, and an expired job that reappears is read once, so that it
    keeps its version only when its description is unchanged (Requirement 23.6)."""
    if in_listing:
        return "listing_description"
    signal = modification_signal(member, obs)
    if signal is not None:
        return signal
    if member.status == "expired":
        return "reopened"
    if read_all:
        return "initial_full"
    return None


def identity_drift(member: Membership, obs: Observation) -> bool:
    """The listing shows a different canonical or application URL than the membership stores. The URL is
    an identity key, not content: the membership is updated and a key is added, with no event."""
    for namespace, stored in (("canonical_url", member.canonical_job_url), ("apply_url", member.application_url)):
        value = obs.keys.get(namespace)
        if value is not None and value != stored:
            return True
    return False


def classify_described(member: Membership, obs: Observation, description_digest: str) -> tuple[str, list[str]]:
    """Classify a matched listing whose description was read. Returns the class and the changed fields."""
    changed: list[str] = []
    if member.listing_hash != obs.listing_hash:
        changed.append("listing")
    if member.description_hash != description_digest:
        changed.append("description")
    return ("modified" if changed else "unchanged"), changed
