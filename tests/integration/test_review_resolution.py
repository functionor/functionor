"""Review records and their resolution through ``POST /jobs/{id}/review-resolution`` (Requirements 22.5, 22.7, 39.4).

Each scenario creates a real review record with scans of a synthetic Source, resolves it through the API, and
scans again to show that the resolved record is matched from then on: no second review, no duplicate job and no
false absence.
"""

from __future__ import annotations

from typing import Any

from tests.conftest import auth
from tests.fixtures.synthetic_site import Site, SyntheticJob, make_jobs
from tests.scan_support import ScanSource, create_source, json_parameters, rows, scalar, scan

API = "/api/v1/jobs"


async def _job_of(db: Any, source: ScanSource, external_id: str) -> str:
    return str(await scalar(db, "SELECT job_id FROM source_jobs WHERE source_id = :s AND external_job_id = :e",
                            s=source.source_id, e=external_id))


async def _similar_review(db: Any, services: Any, web: Any) -> tuple[ScanSource, str, str]:
    """J00001 disappears and a new requisition with the same title, location and department appears: the only
    link to the old job is similarity, so the new listing becomes a review record."""
    site = Site(make_jobs(8), page_size=5)
    source = await create_source(db, web, site, parameters=json_parameters(5))
    await scan(db, services, source)
    old_job = await _job_of(db, source, "J00001")
    gone = site.jobs.pop(0)
    missing = await scan(db, services, source, "complete_reconciliation")
    assert missing["missing_jobs_count"] == 1
    site.jobs.append(SyntheticJob(id="N00001", title=gone.title, location=gone.location, department=gone.department,
                                  posted_at=gone.posted_at))
    run = await scan(db, services, source, "complete_reconciliation")
    assert run["new_jobs_count"] == 0 and run["performance_metrics"]["review"] == 1
    (review_job, status, evidence), = await rows(db, """
        SELECT j.id::text, j.status, e.event_evidence FROM jobs j JOIN job_events e ON e.job_id = j.id
         WHERE e.event_type = 'review'""")
    assert status == "review" and evidence["reason"] == "similar_to_recent_job"
    assert [s["job_id"] for s in evidence["similar_jobs"]] == [old_job]
    stored = await rows(db, "SELECT status, external_job_id, canonical_job_url FROM source_jobs WHERE job_id = :j",
                        j=review_job)
    assert stored == [("review", None, None)]  # a review record stores no reliable keys
    return source, review_job, old_job


async def test_only_an_administrator_resolves_and_requests_are_validated(db, scan_services, synthetic_web,
                                                                         api_client) -> None:
    source, review_job, old_job = await _similar_review(db, scan_services, synthetic_web)
    body = {"action": "confirm_separate"}
    for role in ("operator", "read_only"):
        response = await api_client.post(f"{API}/{review_job}/review-resolution", headers=auth(role), json=body)
        assert response.status_code == 403, response.text
    response = await api_client.post(f"{API}/{review_job}/review-resolution", json=body)
    assert response.status_code == 401
    for bad in ({"action": "link_to"}, {"action": "confirm_separate", "target_job_id": old_job}, {"action": "merge"},
                {"action": "confirm_separate", "extra": 1}):
        response = await api_client.post(f"{API}/{review_job}/review-resolution", headers=auth(), json=bad)
        assert response.status_code == 422, (bad, response.text)
        assert response.json()["errors"][0]["code"] == "validation_error"
    response = await api_client.post(f"{API}/{old_job}/review-resolution", headers=auth(), json=body)
    assert response.status_code == 409  # that job is not in review
    other = await create_source(db, synthetic_web, Site(make_jobs(1, prefix="Q"), page_size=5))
    await scan(db, scan_services, other)
    foreign = str(await scalar(db, "SELECT job_id FROM source_jobs WHERE source_id = :s", s=other.source_id))
    response = await api_client.post(f"{API}/{review_job}/review-resolution", headers=auth(),
                                     json={"action": "link_to", "target_job_id": foreign})
    assert response.status_code == 422  # another company's job
    assert await scalar(db, "SELECT status FROM jobs WHERE id = :j", j=review_job) == "review"  # nothing changed


async def test_confirm_separate_makes_a_job_that_later_scans_match(db, scan_services, synthetic_web,
                                                                   api_client) -> None:
    source, review_job, old_job = await _similar_review(db, scan_services, synthetic_web)
    response = await api_client.post(f"{API}/{review_job}/review-resolution", headers=auth(),
                                     json={"action": "confirm_separate", "note": "a new requisition"})
    assert response.status_code == 200, response.text
    result = response.json()["data"]
    assert result["status"] == "active" and result["keys_adopted"] == 2 and result["enrichment_task_id"]
    member = await rows(db, "SELECT status, external_job_id, matching_method FROM source_jobs WHERE job_id = :j",
                        j=review_job)
    assert member == [("active", "N00001", "manual")]
    keys = await rows(db, "SELECT identifier_namespace FROM job_keys WHERE job_id = :j ORDER BY 1", j=review_job)
    assert [k for (k,) in keys] == ["canonical_url", "req_id"]
    events = await rows(db, "SELECT event_type, new_status, event_evidence ->> 'resolved_by' FROM job_events "
                            "WHERE job_id = :j ORDER BY id", j=review_job)
    assert events == [("review", "review", None), ("review_resolved", "active", "test-admin")]
    again = await scan(db, scan_services, source, "complete_reconciliation")
    assert again["new_jobs_count"] == 0 and again["performance_metrics"]["review"] == 0
    assert await scalar(db, "SELECT count(*) FROM jobs") == 9  # 8 original jobs and the confirmed one
    assert await scalar(db, "SELECT status FROM jobs WHERE id = :j", j=review_job) == "active"
    assert await scalar(db, "SELECT status FROM jobs WHERE id = :j", j=old_job) == "expired"  # second absence
    response = await api_client.post(f"{API}/{review_job}/review-resolution", headers=auth(),
                                     json={"action": "confirm_separate"})
    assert response.status_code == 409


async def test_link_to_merges_into_the_old_job_which_takes_over_the_listing(db, scan_services, synthetic_web,
                                                                            api_client) -> None:
    source, review_job, old_job = await _similar_review(db, scan_services, synthetic_web)
    response = await api_client.post(f"{API}/{review_job}/review-resolution", headers=auth(),
                                     json={"action": "link_to", "target_job_id": old_job})
    assert response.status_code == 200, response.text
    assert response.json()["data"]["merged_into_job_id"] == old_job
    assert response.json()["data"]["target_status"] == "active"
    merged = await rows(db, "SELECT merged_into_job_id::text, status FROM jobs WHERE id = :j", j=review_job)
    assert merged == [(old_job, "expired")]
    # The old job's membership on this Source now follows the re-posted requisition and is active again.
    member = await rows(db, "SELECT status, external_job_id, consecutive_missing_count FROM source_jobs "
                            "WHERE job_id = :j", j=old_job)
    assert member == [("active", "N00001", 0)]
    linked = await rows(db, "SELECT event_evidence ->> 'merged_job_id' FROM job_events WHERE job_id = :j "
                            "AND event_type = 'linked'", j=old_job)
    assert linked == [(review_job,)]
    again = await scan(db, scan_services, source, "complete_reconciliation")
    assert again["new_jobs_count"] == 0 and again["performance_metrics"]["review"] == 0
    assert await scalar(db, "SELECT status FROM jobs WHERE id = :j", j=old_job) == "active"
    assert await scalar(db, "SELECT count(*) FROM jobs WHERE merged_into_job_id IS NULL") == 8


async def test_a_resolved_key_conflict_is_recognized_by_its_record_ids(db, scan_services, synthetic_web,
                                                                       api_client) -> None:
    """A listing whose requisition ID belongs to a job of another Source while its URL belongs to a job of this
    Source: both keys are owned elsewhere, so the confirmed record keeps no key and is found by its derived ids."""
    keyed = await create_source(db, synthetic_web, Site([SyntheticJob(id="X1", title="Data Engineer")], page_size=5))
    await scan(db, scan_services, keyed)
    site = Site(make_jobs(6), page_size=5, include_ids=False)
    source = await create_source(db, synthetic_web, site, parameters=json_parameters(5),
                                 company_id=keyed.company_id)
    await scan(db, scan_services, source)
    y_job = str(await scalar(db, "SELECT job_id FROM source_jobs WHERE source_id = :s AND canonical_job_url LIKE "
                                 "'%/jobs/J00001'", s=source.source_id))
    site.include_ids = True
    site.jobs[0] = SyntheticJob(id="X1", title="Data Engineer", url="/jobs/J00001")  # reused URL, foreign req ID
    run = await scan(db, scan_services, source, "complete_reconciliation")
    (review_job, evidence), = await rows(db, "SELECT job_id::text, event_evidence FROM job_events "
                                             "WHERE event_type = 'review' AND source_id = :s", s=source.source_id)
    x_job = str(await scalar(db, "SELECT job_id FROM source_jobs WHERE source_id = :s", s=keyed.source_id))
    assert sorted(evidence["conflicting_jobs"]) == sorted([x_job, y_job]) and run["performance_metrics"]["review"] == 1
    response = await api_client.post(f"{API}/{review_job}/review-resolution", headers=auth(),
                                     json={"action": "confirm_separate"})
    assert response.status_code == 200 and response.json()["data"]["keys_adopted"] == 0
    again = await scan(db, scan_services, source, "complete_reconciliation")
    assert again["performance_metrics"]["review"] == 0 and again["new_jobs_count"] == 0
    observed = await rows(db, "SELECT matching_status FROM scan_items WHERE run_id = :r AND external_job_id = 'X1'",
                          r=again["id"])
    assert observed == [("matched",)]
    assert await scalar(db, "SELECT status FROM jobs WHERE id = :j", j=review_job) == "active"
    assert await scalar(db, "SELECT count(*) FROM job_events WHERE event_type = 'review'") == 1
