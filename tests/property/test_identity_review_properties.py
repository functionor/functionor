"""Feature: job-monitoring-framework, Property 38: No unsafe merges.

Property 38 validates Requirements 22.5 and 22.6: a listing whose identifiers point to different jobs, or that
matches only by similarity, is never merged and becomes a review record with evidence; n identical-looking
listings without distinguishing identifiers are stored as n separate jobs.
"""

from __future__ import annotations

import string
import uuid
from typing import Any

from hypothesis import given
from hypothesis import strategies as st
from rapidfuzz import fuzz

from app.intelligence.fingerprints import identity_fingerprint, listing_hash
from app.intelligence.identity import Membership, SimilarCandidate, match
from tests.conftest import reset_database
from tests.fixtures.synthetic_site import Site, SyntheticJob, make_jobs
from tests.scan_support import create_source, keyless_parameters, rows, scalar, scan

COMPANY = uuid.UUID("00000000-0000-4000-8000-000000000038")
SOURCE = uuid.UUID("00000000-0000-4000-8000-000000000380")
FIELDS = ["title", "location", "department"]
NAMESPACES = ("req_id", "canonical_url", "apply_url")


def _match(items: list[dict[str, Any]], memberships: list[Membership], keys: dict[tuple[str, str], uuid.UUID],
           **extra: Any) -> Any:
    return match([(1, item) for item in items], memberships, keys, company_id=COMPANY, fingerprint_fields=FIELDS,
                 url_allowlist=[], denylist=["utm_*"], platform=None, source_id=SOURCE, **extra)


def _member(job_id: uuid.UUID, *, url: str | None = None, apply: str | None = None, fingerprint: str | None = None,
            status: str = "active", method: str = "canonical_url") -> Membership:
    return Membership(uuid.uuid4(), job_id, None, url, apply, fingerprint, None, None, status, None, status, None,
                      None, matching_method=method)


def _key(namespace: str, n: int) -> str:
    return {"req_id": f"R-{n}", "canonical_url": f"https://careers.example/jobs/{n}",
            "apply_url": f"https://apply.example/{n}"}[namespace]


@given(jobs=st.integers(1, 5), data=st.data())
def test_identifiers_pointing_to_different_jobs_go_to_review_without_a_merge(jobs: int, data: Any) -> None:
    """Each job is known by its keys through this Source's memberships (URLs only, so no requisition rule applies)
    or through other Sources of the company (``job_keys``). The listing takes each identifier from any job."""
    job_ids = [uuid.UUID(int=n + 1) for n in range(jobs)]
    memberships: list[Membership] = []
    company: dict[tuple[str, str], uuid.UUID] = {}
    for n, job_id in enumerate(job_ids):
        company[("req_id", _key("req_id", n))] = job_id
        if data.draw(st.booleans(), label=f"job {n} listed here"):
            memberships.append(_member(job_id, url=_key("canonical_url", n), apply=_key("apply_url", n)))
        else:
            company[("canonical_url", _key("canonical_url", n))] = job_id
            company[("apply_url", _key("apply_url", n))] = job_id
    chosen = data.draw(st.dictionaries(st.sampled_from(NAMESPACES), st.integers(0, jobs - 1), min_size=1),
                       label="identifier -> job")
    item: dict[str, Any] = {"title": "Platform Engineer", "location": "Pune", "department": "Platform"}
    for namespace, n in chosen.items():
        item[{"req_id": "external_job_id", "canonical_url": "url", "apply_url": "apply_url"}[namespace]] = \
            _key(namespace, n)
    result = _match([item], memberships, company)
    obs = result.observations[0]
    pointed = {job_ids[n] for n in chosen.values()}
    if len(pointed) > 1:
        assert obs.status == "review"
        assert obs.membership is None and obs.linked_job_id is None  # nothing is merged or linked
        assert obs.evidence["conflicting_jobs"] == sorted(str(j) for j in pointed)
        assert obs.evidence["keys"]  # the identifiers are kept as evidence
        assert {m.id for m in result.unmatched_memberships} == {m.id for m in memberships}
    else:
        (only,) = pointed
        listed_here = any(m.job_id == only for m in memberships)
        assert obs.status == ("matched" if listed_here else "linked")
        assert (obs.membership.job_id if obs.membership else obs.linked_job_id) == only


_title = st.lists(st.text(alphabet=string.ascii_lowercase, min_size=2, max_size=9), min_size=1, max_size=4).map(" ".join)


@given(title=_title, suffix=st.sampled_from(["", " ii", " remote", " senior lead", " x"]),
       place=st.sampled_from(["same", "other_location", "other_department", "unknown"]), keyed=st.booleans())
def test_similarity_alone_is_evidence_for_review_never_a_merge(title: str, suffix: str, place: str,
                                                              keyed: bool) -> None:
    recent = SimilarCandidate(uuid.uuid4(), title, "Pune", "Data")
    item: dict[str, Any] = {"title": title + suffix,
                            "location": "Kochi" if place == "other_location" else "Pune",
                            "department": "Sales" if place == "other_department" else "Data"}
    if place == "unknown":
        del item["location"]  # a field the listing does not provide cannot contradict
    if keyed:
        item["external_job_id"] = "R-new"
    obs = _match([item], [], {}, similar=[recent]).observations[0]
    score = fuzz.token_set_ratio(" ".join((title + suffix).split()), " ".join(title.split()))
    if score >= 92 and place in ("same", "unknown"):
        assert obs.status == "review" and obs.membership is None and obs.linked_job_id is None
        assert obs.evidence["reason"] == "similar_to_recent_job"
        assert [s["job_id"] for s in obs.evidence["similar_jobs"]] == [str(recent.job_id)]
    else:
        assert obs.status == "new" and "similar_jobs" not in obs.evidence


@given(listed=st.integers(0, 6), stored=st.integers(0, 6), others=st.integers(0, 3), in_review=st.booleans())
def test_identical_looking_listings_stay_separate_jobs(listed: int, stored: int, others: int,
                                                       in_review: bool) -> None:
    """``listed`` identical listings without keys against ``stored`` memberships of the same fingerprint."""
    twin = {"title": "Barista", "location": "Pune", "department": "Cafe"}
    fingerprint = identity_fingerprint(COMPANY, twin, FIELDS)
    status = "review" if in_review and stored >= 2 else "active"
    group = [_member(uuid.UUID(int=100 + n), fingerprint=fingerprint, status=status, method="fingerprint")
             for n in range(stored)]
    distinct = [{"title": f"Cook {n}", "location": "Pune", "department": "Kitchen"} for n in range(others)]
    items = [dict(twin) for _ in range(listed)] + distinct
    result = _match(items, group, {})
    twins = [o for o in result.observations if o.fingerprint == fingerprint]
    assert len(twins) == listed  # every opening is its own observation (none is dropped as a duplicate)
    assert len({o.occurrence_key for o in twins}) == listed
    matched = [o.membership.id for o in twins if o.membership is not None]
    assert len(matched) == len(set(matched)) == min(listed, stored)  # one membership per opening, in order
    assert [o.membership.id for o in twins[:stored] if o.membership] == [m.id for m in group[:listed]]
    assert sum(1 for o in twins if o.status == "new") == max(0, listed - stored)
    if stored >= 2 and 0 < listed < stored:  # a smaller group: review for all of them, no absence
        assert [g.fingerprint for g in result.group_reviews] == [fingerprint]
        assert {m.id for m in result.group_reviews[0].members} == {m.id for m in group}
        assert not {m.id for m in group} & {m.id for m in result.unmatched_memberships}
    else:
        assert result.group_reviews == []
    assert all(o.listing_hash == listing_hash(twin) for o in twins)


def _keyless_site(openings: int, distinct: int) -> Site:
    twins = [SyntheticJob(id=f"T{n}", title="Store Associate", location="Pune, Maharashtra, IN", department="Retail",
                          description=f"<p>Opening {n}: shelves, tills and customers.</p>") for n in range(openings)]
    others = make_jobs(distinct)
    return Site(twins + others, page_size=5, include_ids=False, listing_descriptions=True)


@given(openings=st.integers(1, 4), removed=st.integers(0, 4))
async def test_a_scan_stores_identical_openings_as_separate_jobs_and_never_merges(db, scan_services, synthetic_web,
                                                                                 openings: int, removed: int) -> None:
    await reset_database(db)
    site = _keyless_site(openings, 10)  # 10 other jobs keep any removal below the mass-drop threshold
    source = await create_source(db, synthetic_web, site, parameters=keyless_parameters(5))
    first = await scan(db, scan_services, source)
    assert first["validated_complete"], first["error_details"]
    total = openings + 10
    assert await scalar(db, "SELECT count(*) FROM jobs") == total
    fingerprints = await rows(db, "SELECT identity_fingerprint, count(*) FROM source_jobs GROUP BY 1 HAVING count(*) > 1")
    assert [n for _, n in fingerprints] == ([openings] if openings > 1 else [])
    again = await scan(db, scan_services, source, "complete_reconciliation")
    assert again["unchanged_jobs_count"] == total and again["new_jobs_count"] == 0
    gone = min(removed, openings)
    for _ in range(gone):
        site.jobs.pop(0)
    third = await scan(db, scan_services, source, "complete_reconciliation")
    assert third["validated_complete"], third["error_details"]
    events = sorted(t for (t,) in await rows(db, "SELECT event_type FROM job_events WHERE run_id = :r", r=third["id"]))
    twin = identity_fingerprint(source.company_id, {"title": "Store Associate", "location": "Pune, Maharashtra, IN",
                                                    "department": "Retail"}, FIELDS)
    statuses = sorted(s for (s,) in await rows(db, "SELECT status FROM source_jobs WHERE identity_fingerprint = :f",
                                               f=twin))
    if openings >= 2 and 0 < gone < openings:  # which opening closed is unknown: the group goes to review
        assert events == ["review"] * openings and statuses == ["review"] * openings
    elif gone:  # every identical opening is gone (or there was only one): the normal absence rule
        assert events == ["missing"] * gone
    else:
        assert events == []
    # never merged, never deleted, no membership moved to another job
    assert await scalar(db, "SELECT count(*) FROM jobs") == total
    assert await scalar(db, "SELECT count(*) FROM jobs WHERE merged_into_job_id IS NOT NULL") == 0
    assert await scalar(db, "SELECT count(DISTINCT job_id) FROM source_jobs") == total
    fourth = await scan(db, scan_services, source, "complete_reconciliation")  # a group in review stays matched
    assert fourth["new_jobs_count"] == 0 and await scalar(db, "SELECT count(*) FROM jobs") == total
