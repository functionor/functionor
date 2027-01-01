"""Identity matching against stored memberships, in memory (design.md section 9, Requirement 22).

The Source's memberships and the company's matching identifiers are loaded with two bulk queries
(Requirement 34.2); no query is issued per listing. Keys are tried in priority order. Listings
whose identifiers point to different jobs are never merged: they go to review (Requirement 22.5).
Identical-looking listings without distinguishing keys stay separate jobs, mapped to stored jobs by
their order within the fingerprint group (Requirement 22.6).
"""

from __future__ import annotations

import uuid
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from app.intelligence.fingerprints import identity_fingerprint, listing_hash
from app.utilities.urls import InvalidUrl, normalize_url

KEY_ORDER = ("req_id", "platform_id", "canonical_url", "apply_url")
FINGERPRINT_METHODS = ("fingerprint", "fingerprint_occurrence")
# Review records get ids derived from the conflict, so a conflict seen by every scan is stored once, and a resolved
# conflict is recognized again by the same ids (design.md section 9).
REVIEW_NAMESPACE = uuid.UUID("6f1c2a52-8e0b-4c7e-9a43-1f0d4b8e2c11")


@dataclass
class Membership:
    id: uuid.UUID
    job_id: uuid.UUID
    external_job_id: str | None
    canonical_job_url: str | None
    application_url: str | None
    identity_fingerprint: str | None
    listing_hash: str | None
    description_hash: str | None
    status: str
    first_seen_at: Any
    job_status: str
    job_last_seen_at: Any
    last_seen_at: Any
    source_updated_at: Any = None
    etag: str | None = None
    http_last_modified: str | None = None
    next_verification_at: Any = None
    last_verified_at: Any = None
    consecutive_missing_count: int = 0
    last_absence_run_id: int | None = None
    matching_method: str | None = None
    merged_into_job_id: uuid.UUID | None = None  # the job of this membership was merged into another job


@dataclass(frozen=True)
class SimilarCandidate:
    """A recent missing or expired job of the company, for similarity review (design.md section 9)."""

    job_id: uuid.UUID
    title: str
    location: str | None
    department: str | None


@dataclass
class GroupReview:
    """A fingerprint group that shrank: it cannot be known which opening closed (Requirement 22.6)."""

    fingerprint: str
    members: list[Membership]
    observed: int


@dataclass
class Observation:
    """One observed listing after matching."""

    item: dict[str, Any]
    page_number: int
    keys: dict[str, str]  # namespace -> value (the job_keys rows this listing provides)
    fingerprint: str
    listing_hash: str
    occurrence_key: str
    matching_method: str
    membership: Membership | None = None
    linked_job_id: uuid.UUID | None = None  # existing job of another Source of the company
    status: str = "new"  # new, matched, linked, review, duplicate_in_scan
    evidence: dict[str, Any] = field(default_factory=dict)


@dataclass
class MatchResult:
    observations: list[Observation]
    duplicates: int
    unmatched_memberships: list[Membership]
    group_reviews: list[GroupReview] = field(default_factory=list)


def listing_keys(item: dict[str, Any], *, url_allowlist: list[str], denylist: list[str],
                 platform: str | None) -> dict[str, str]:
    keys: dict[str, str] = {}
    if item.get("external_job_id"):
        keys["req_id"] = str(item["external_job_id"]).strip()
    if item.get("platform_job_id"):
        keys[f"platform:{platform or 'unknown'}"] = str(item["platform_job_id"]).strip()
    for name, namespace in (("url", "canonical_url"), ("apply_url", "apply_url")):
        if item.get(name):
            try:
                keys[namespace] = normalize_url(item[name], keep_params=url_allowlist, denylist=denylist)
            except InvalidUrl:
                pass
    return keys


async def load_memberships(conn: AsyncConnection, source_id: uuid.UUID) -> list[Membership]:
    rows = await conn.execute(text("""
        SELECT m.id, m.job_id, m.external_job_id, m.canonical_job_url, m.application_url, m.identity_fingerprint,
               m.listing_hash, m.description_hash, m.status, m.first_seen_at, m.last_seen_at, m.source_updated_at,
               m.etag, m.http_last_modified, m.next_verification_at, m.last_verified_at,
               m.consecutive_missing_count, m.last_absence_run_id, m.matching_method,
               j.status AS job_status, j.last_seen_at AS job_last_seen_at, j.merged_into_job_id
          FROM source_jobs m JOIN jobs j ON j.id = m.job_id
         WHERE m.source_id = :s
         ORDER BY m.first_seen_at, m.id"""), {"s": source_id})
    return [Membership(r.id, r.job_id, r.external_job_id, r.canonical_job_url, r.application_url,
                       r.identity_fingerprint, r.listing_hash, r.description_hash, r.status, r.first_seen_at,
                       r.job_status, r.job_last_seen_at, r.last_seen_at, r.source_updated_at, r.etag,
                       r.http_last_modified, r.next_verification_at, r.last_verified_at,
                       int(r.consecutive_missing_count or 0), r.last_absence_run_id, r.matching_method,
                       r.merged_into_job_id) for r in rows]


async def load_similar_candidates(conn: AsyncConnection, company_id: uuid.UUID, *, days: int = 90,
                                  limit: int = 5000) -> list[SimilarCandidate]:
    """Recent missing or expired jobs of the company with their latest title, location and department, in one
    query (Requirement 34.2)."""
    rows = await conn.execute(text("""
        SELECT j.id, r.raw_title, r.source_metadata -> 'listing' ->> 'location' AS location,
               r.source_metadata -> 'listing' ->> 'department' AS department
          FROM jobs j
          JOIN LATERAL (SELECT raw_title, source_metadata FROM raw_jobs
                         WHERE job_id = j.id ORDER BY captured_at DESC, id DESC LIMIT 1) r ON true
         WHERE j.company_id = :c AND j.status IN ('missing', 'expired') AND j.merged_into_job_id IS NULL
           AND j.last_seen_at > clock_timestamp() - make_interval(days => :d)
         ORDER BY j.last_seen_at DESC LIMIT :n"""), {"c": company_id, "d": days, "n": limit})
    return [SimilarCandidate(r[0], r[1] or "", r[2], r[3]) for r in rows if r[1]]


async def load_company_keys(conn: AsyncConnection, company_id: uuid.UUID,
                            pairs: list[tuple[str, str]]) -> dict[tuple[str, str], uuid.UUID]:
    if not pairs:
        return {}
    rows = await conn.execute(text("""
        SELECT k.identifier_namespace, k.identifier_value, k.job_id
          FROM job_keys k
          JOIN unnest(CAST(:ns AS text[]), CAST(:vs AS text[])) AS x(ns, v)
            ON k.identifier_namespace = x.ns AND k.identifier_value = x.v
         WHERE k.company_id = :c"""), {"c": company_id, "ns": [p[0] for p in pairs], "vs": [p[1] for p in pairs]})
    return {(r[0], r[1]): r[2] for r in rows}


def strong_keys(keys: dict[str, str]) -> list[tuple[str, str]]:
    """Reliable identifiers of a listing in priority order (Requirement 22.2)."""
    platform = sorted(k for k in keys if k.startswith("platform:"))
    return [(ns, keys[ns]) for ns in ("req_id", *platform, "canonical_url", "apply_url") if ns in keys]


SIMILARITY_THRESHOLD = 92  # RapidFuzz token_set_ratio, 0 to 100 (design.md section 9)


def _norm(value: Any) -> str:
    return " ".join(str(value or "").lower().split())


def similar_jobs(item: dict[str, Any], candidates: list[SimilarCandidate]) -> list[tuple[uuid.UUID, float]]:
    """Recent missing or expired jobs that look like this listing: a title token_set_ratio of at least 92 and no
    contradicting location or department. Evidence for review only; never a reason to merge (Requirement 22.5)."""
    from rapidfuzz import fuzz

    title = _norm(item.get("title"))
    if not title:
        return []
    found = []
    for candidate in candidates:
        score = fuzz.token_set_ratio(title, _norm(candidate.title))
        if score < SIMILARITY_THRESHOLD:
            continue
        if any(item.get(name) and value and _norm(item[name]) != _norm(value)
               for name, value in (("location", candidate.location), ("department", candidate.department))):
            continue
        found.append((candidate.job_id, round(score, 1)))
    return sorted(found, key=lambda pair: -pair[1])[:5]


def review_ids(source_id: uuid.UUID, obs: Observation) -> tuple[uuid.UUID, uuid.UUID]:
    """The job and membership ids of the review record for ``obs``: UUIDv5 of the Source, the occurrence key and
    the conflicting job ids."""
    conflict = ",".join(obs.evidence.get("conflicting_jobs", []))
    seed = f"{source_id}|{obs.occurrence_key}|{conflict}"
    return uuid.uuid5(REVIEW_NAMESPACE, f"job|{seed}"), uuid.uuid5(REVIEW_NAMESPACE, f"membership|{seed}")


def _in_fingerprint_groups(m: Membership) -> bool:
    """Memberships that listings without reliable keys can match by fingerprint order: no stored key, a job that was
    not merged away, and not a review record of a keyed listing. Members of a group in review stay in their group,
    so the group's listings keep mapping to them and create no duplicate jobs."""
    return bool(m.identity_fingerprint and not m.external_job_id and not m.canonical_job_url
                and m.merged_into_job_id is None
                and (m.status != "review" or m.matching_method in FINGERPRINT_METHODS))


def match(items: list[tuple[int, dict[str, Any]]], memberships: list[Membership],
          company_keys: dict[tuple[str, str], uuid.UUID], *, company_id: uuid.UUID, fingerprint_fields: list[str],
          url_allowlist: list[str], denylist: list[str], platform: str | None,
          similar: list[SimilarCandidate] | None = None, source_id: uuid.UUID | None = None,
          content_digest: Callable[[dict[str, Any]], str] | None = None) -> MatchResult:
    """Match observed listings against stored memberships and company keys, in memory.

    * All reliable keys of a listing must point to one job; keys that point to different jobs, or to a
      job already matched by another listing of this scan, put the listing in review (no merge).
    * A membership whose requisition ID differs from the listing's requisition ID is never a candidate,
      even when a weaker key such as the URL is shared.
    * A listing whose primary key already appeared in this scan is a duplicate and is counted once.
    * Listings without reliable keys match by identity fingerprint within their group: first to a member with the
      same content (listing hash, and description hash through ``content_digest`` when the listing carries the
      description), then the rest in listing order, so identical-looking openings keep their own jobs.
    * With ``source_id``, a listing that would go to review again matches the review record an administrator
      already resolved: its own membership (``confirm_separate``), or the membership of the job it was linked to.
    """
    live = [m for m in memberships if m.status != "review"]
    by_ext = {m.external_job_id: m for m in live if m.external_job_id}
    by_url = {m.canonical_job_url: m for m in live if m.canonical_job_url}
    by_apply = {m.application_url: m for m in live if m.application_url}
    by_job = {m.job_id: m for m in memberships}
    by_id = {m.id: m for m in memberships}
    by_fp: dict[str, list[Membership]] = defaultdict(list)
    for m in memberships:
        if _in_fingerprint_groups(m):
            by_fp[m.identity_fingerprint].append(m)  # type: ignore[index]
    for group_members in by_fp.values():  # open members map first; an expired one only when more are listed
        group_members.sort(key=lambda m: m.status == "expired")
    seen_keys: set[tuple[str, str]] = set()
    used_members: set[uuid.UUID] = set()
    used_jobs: set[uuid.UUID] = set()
    fp_counts: dict[str, int] = defaultdict(int)
    pending: dict[str, list[Observation]] = defaultdict(list)
    observations: list[Observation] = []
    duplicates = 0

    def take(obs: Observation, member: Membership) -> None:
        obs.status, obs.membership = "matched", member
        used_members.add(member.id)
        used_jobs.add(member.job_id)

    def finish(obs: Observation) -> None:
        """Similarity review for a listing that is still new, and recognition of resolved review records."""
        if obs.status == "new" and similar:
            lookalikes = similar_jobs(obs.item, similar)
            if lookalikes:  # only similarity links it to an earlier job: a review record, never a merge
                obs.status = "review"
                obs.evidence.update(similar_jobs=[{"job_id": str(j), "score": score} for j, score in lookalikes],
                                    reason="similar_to_recent_job", conflicting_jobs=[str(j) for j, _ in lookalikes])
        if obs.status == "review" and source_id is not None:
            resolved = _resolved_review(source_id, obs, by_id, by_job)
            if resolved is not None and resolved.id not in used_members:
                obs.evidence = {"resolved_review": str(review_ids(source_id, obs)[1])}
                take(obs, resolved)
    for page_number, item in items:
        keys = listing_keys(item, url_allowlist=url_allowlist, denylist=denylist, platform=platform)
        fingerprint = identity_fingerprint(company_id, item, fingerprint_fields)
        strong = strong_keys(keys)
        if strong and strong[0] in seen_keys:
            duplicates += 1
            continue
        if strong:
            seen_keys.add(strong[0])
        requisition = keys.get("req_id")
        candidates: dict[uuid.UUID, Membership | None] = {}
        excluded: list[str] = []
        for namespace, index in (("req_id", by_ext), ("canonical_url", by_url), ("apply_url", by_apply)):
            value = keys.get(namespace)
            if value is None or value not in index:
                continue
            member = index[value]
            if requisition is not None and member.external_job_id not in (None, requisition):
                excluded.append(str(member.job_id))
                continue
            candidates[member.job_id] = member
        for namespace, value in keys.items():
            job_id = company_keys.get((namespace, value))
            if job_id is not None and str(job_id) not in excluded:
                candidates.setdefault(job_id, by_job.get(job_id))
        if strong:
            occurrence = f"{strong[0][0]}:{strong[0][1]}"
        else:
            fp_counts[fingerprint] += 1
            occurrence = f"fp:{fingerprint}#{fp_counts[fingerprint]}"
        obs = Observation(item, page_number, keys, fingerprint, listing_hash(item), occurrence, _method(keys))
        if excluded:
            obs.evidence["excluded_candidates"] = sorted(set(excluded))
        if len(candidates) > 1:
            obs.status = "review"
            obs.evidence.update(conflicting_jobs=sorted(str(j) for j in candidates), keys=keys)
        elif len(candidates) == 1:
            job_id, member = next(iter(candidates.items()))
            if job_id in used_jobs:
                obs.status = "review"
                obs.evidence.update(conflicting_jobs=[str(job_id)], keys=keys, reason="job_matched_twice_in_scan")
            elif member is not None:
                obs.status, obs.membership = "matched", member
                used_members.add(member.id)
            else:
                obs.status, obs.linked_job_id = "linked", job_id
            used_jobs.add(job_id)
        elif not strong:
            obs.matching_method = "fingerprint_occurrence" if fp_counts[fingerprint] > 1 else "fingerprint"
            pending[fingerprint].append(obs)  # assigned after every keyed listing has taken its membership
            observations.append(obs)
            continue
        finish(obs)
        observations.append(obs)
    for fingerprint, group_obs in pending.items():
        free = [m for m in by_fp.get(fingerprint, []) if m.id not in used_members]
        for obs in group_obs:  # pass 1: the member with the same content
            digest = content_digest(obs.item) if content_digest is not None else None
            same = next((m for m in free if m.listing_hash == obs.listing_hash
                         and (digest is None or m.description_hash == digest)), None)
            if same is not None:
                take(obs, same)
                free.remove(same)
        for obs in group_obs:  # pass 2: the remaining members in listing order
            if obs.membership is None and free:
                take(obs, free.pop(0))
        for obs in group_obs:
            if obs.membership is None:
                finish(obs)
    # A fingerprint group that shrank while some members are still listed cannot tell which opening closed: the
    # whole group goes to review and no absence is counted for it (design.md section 9).
    reviews = []
    for fp, members in by_fp.items():
        open_members = [m for m in members if m.status != "expired"]
        if len(open_members) >= 2 and 0 < fp_counts.get(fp, 0) < len(open_members):
            reviews.append(GroupReview(fp, open_members, fp_counts.get(fp, 0)))
    reviewed = {m.id for group in reviews for m in group.members}
    unmatched = [m for m in memberships if m.id not in used_members and m.id not in reviewed]
    return MatchResult(observations, duplicates, unmatched, reviews)


def _resolved_review(source_id: uuid.UUID, obs: Observation, by_id: dict[uuid.UUID, Membership],
                     by_job: dict[uuid.UUID, Membership]) -> Membership | None:
    """The membership a resolved review record of ``obs`` stands for, or None while the record is unresolved."""
    record = by_id.get(review_ids(source_id, obs)[1])
    if record is None or record.status == "review":
        return None
    if record.merged_into_job_id is not None:  # linked to a job that already had a membership on this Source
        target = by_job.get(record.merged_into_job_id)
        return target if target is not None and target.status != "review" else None
    return record


def _method(keys: dict[str, str]) -> str:
    if "req_id" in keys:
        return "req_id"
    if any(k.startswith("platform:") for k in keys):
        return "platform_id"
    if "canonical_url" in keys:
        return "canonical_url"
    if "apply_url" in keys:
        return "apply_url"
    return "fingerprint"
