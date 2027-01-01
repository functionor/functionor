"""Company and Source API tests (tasks.md, task 4.3)."""

from __future__ import annotations

import pytest
from sqlalchemy import text

from tests.conftest import auth

pytestmark = pytest.mark.usefixtures("db")

API = "/api/v1"

JSON_SOURCE = {
    "extraction_type": 3, "extraction_method": "http_json", "pagination_type": "page_number",
    "sorting_mode": "unsorted",
    "extraction_parameters": {
        "listing": {"url": "/api/jobs", "items_path": "jobs", "total_path": "total",
                    "fields": {"external_job_id": {"path": "id"}, "title": {"path": "title"},
                               "url": {"path": "url"}, "location": {"path": "location"}}},
        "pagination": {"page_size_param": "per_page", "page_size": 10},
        "description": {"source": "page", "format": "html", "selector": "#description"},
    },
}


async def _company(client, name: str = "Acme") -> str:  # type: ignore[no-untyped-def]
    response = await client.post(f"{API}/companies", json={"company_name": name, "company_website": "https://acme.example"},
                                 headers=auth())
    assert response.status_code == 201, response.text
    return response.json()["data"]["id"]


async def test_health_needs_no_key(api_client) -> None:
    body = (await api_client.get(f"{API}/health")).json()
    assert body["data"]["status"] == "ok" and body["errors"] == []


async def test_register_company_and_source_creates_learning_task(api_client, engine) -> None:
    company_id = await _company(api_client)
    response = await api_client.post(f"{API}/sources", headers=auth(), json={
        "company_id": company_id, "career_url": "HTTP://Acme.Synthetic.Test:8080/careers/?utm_source=x&team=eng#top"})
    assert response.status_code == 201, response.text
    source = response.json()["data"]
    assert source["normalized_url"] == "http://acme.synthetic.test:8080/careers/?team=eng"
    assert source["domain"] == "acme.synthetic.test" and source["configuration_status"] == "pending_onboarding"
    async with engine.connect() as conn:
        task = (await conn.execute(text("SELECT task_type, task_status, execution_payload FROM agent_tasks "
                                        "WHERE source_id = :s"), {"s": source["id"]})).mappings().one()
        limits = (await conn.execute(text("SELECT count(*) FROM host_limits WHERE domain = 'acme.synthetic.test'"))
                  ).scalar_one()
    assert task["task_type"] == "website_learning" and task["task_status"] == "queued"
    assert task["execution_payload"]["operations"] == ["learn"] and limits == 1


async def test_duplicate_source_returns_conflict_with_existing_id(api_client) -> None:
    company_id = await _company(api_client)
    body = {"company_id": company_id, "career_url": "http://dup.synthetic.test/careers"}
    first = (await api_client.post(f"{API}/sources", json=body, headers=auth())).json()["data"]
    again = await api_client.post(f"{API}/sources", json={**body, "career_url": "http://DUP.synthetic.test/careers?utm_medium=a"},
                                  headers=auth())
    assert again.status_code == 409
    assert again.json()["errors"][0]["details"]["source_id"] == first["id"]


@pytest.mark.parametrize("url", ["http://127.0.0.1/careers", "http://169.254.169.254/latest/meta-data",
                                 "http://localhost/careers", "http://[::1]/x", "ftp://acme.example/jobs",
                                 "http://user:pw@acme.example/jobs", "http://10.1.2.3/jobs",
                                 "https://acme.example:8443/jobs"])
async def test_internal_or_unsafe_urls_are_rejected(api_client, url: str) -> None:
    company_id = await _company(api_client)
    response = await api_client.post(f"{API}/sources", json={"company_id": company_id, "career_url": url}, headers=auth())
    assert response.status_code == 400, response.text
    assert response.json()["errors"][0]["code"] == "bad_request"


async def test_read_only_and_operator_keys_cannot_write(api_client) -> None:
    for role in ("read_only", "operator"):
        response = await api_client.post(f"{API}/companies", json={"company_name": "X"}, headers=auth(role))
        assert response.status_code == 403
        assert response.json()["errors"][0]["code"] == "forbidden"
    assert (await api_client.get(f"{API}/companies", headers=auth("read_only"))).status_code == 200
    assert (await api_client.get(f"{API}/companies")).status_code == 401
    assert (await api_client.get(f"{API}/companies", headers={"X-API-Key": "wrong"})).status_code == 401


async def test_assigning_extraction_activates_and_queues_initial_extraction(api_client, engine) -> None:
    company_id = await _company(api_client)
    source = (await api_client.post(f"{API}/sources", headers=auth(), json={
        "company_id": company_id, "career_url": "http://acme.synthetic.test/careers"})).json()["data"]
    response = await api_client.put(f"{API}/sources/{source['id']}/extraction", json=JSON_SOURCE, headers=auth())
    assert response.status_code == 200, response.text
    data = response.json()["data"]
    assert data["configuration_status"] == "active" and data["configuration_version"] == 1
    assert data["extraction_type"] == 3
    async with engine.connect() as conn:
        tasks = (await conn.execute(text("SELECT task_type, task_status, error_message FROM agent_tasks "
                                         "WHERE source_id = :s ORDER BY id"), {"s": source["id"]})).all()
    assert [(t[0], t[1]) for t in tasks] == [("website_learning", "cancelled"), ("initial_full_extraction", "queued")]
    assert tasks[0][2] == "superseded_by_manual_configuration"


async def test_invalid_or_unsupported_configuration_is_rejected(api_client) -> None:
    company_id = await _company(api_client)
    source = (await api_client.post(f"{API}/sources", headers=auth(), json={
        "company_id": company_id, "career_url": "http://bad.synthetic.test/careers"})).json()["data"]
    broken = {**JSON_SOURCE, "extraction_parameters": {"listing": {"url": "/api", "fields": {}}}}
    response = await api_client.put(f"{API}/sources/{source['id']}/extraction", json=broken, headers=auth())
    assert response.status_code == 422 and response.json()["errors"][0]["code"] == "invalid_configuration"
    # Per-type rules (design.md section 8): Type 4 needs a verified synchronization capability, Type 5 needs the
    # browser method and a scan strategy, and the browser method is Type 5 only.
    for body, message in (({**JSON_SOURCE, "extraction_type": 4}, "incremental capability"),
                          ({**JSON_SOURCE, "extraction_type": 5}, "browser method"),
                          ({**JSON_SOURCE, "extraction_method": "browser"}, "extraction type 5")):
        response = await api_client.put(f"{API}/sources/{source['id']}/extraction", json=body, headers=auth())
        assert response.status_code == 422, (body, response.text)
        assert message in response.json()["errors"][0]["message"]


async def test_parameter_update_creates_new_version_and_clears_old_cache(api_client, engine) -> None:
    company_id = await _company(api_client)
    source = (await api_client.post(f"{API}/sources", headers=auth(), json={
        "company_id": company_id, "career_url": "http://v.synthetic.test/careers"})).json()["data"]
    await api_client.put(f"{API}/sources/{source['id']}/extraction", json=JSON_SOURCE, headers=auth())
    async with engine.begin() as conn:
        await conn.execute(text("INSERT INTO page_cache (source_id, configuration_version, request_key, page_identifier, "
                                "page_hash, expires_at) VALUES (:s, 1, 'k', 'page=1', 'h', now() + interval '1 day')"),
                           {"s": source["id"]})
    response = await api_client.patch(f"{API}/sources/{source['id']}/parameters", headers=auth(),
                                      json={"extraction_parameters": {"pagination": {"page_size": 50}}})
    assert response.status_code == 200, response.text
    assert response.json()["data"]["configuration_version"] == 2
    assert response.json()["data"]["extraction_parameters"]["pagination"]["page_size"] == 50
    async with engine.connect() as conn:
        assert (await conn.execute(text("SELECT count(*) FROM page_cache"))).scalar_one() == 0


async def test_csv_import_reports_each_row(api_client) -> None:
    csv_body = ("company_name,company_website,career_url\n"
                "Globex,https://globex.example,http://globex.synthetic.test/jobs\n"
                ",https://nameless.example,http://nameless.synthetic.test/jobs\n"
                "Initech,https://initech.example,http://127.0.0.1/jobs\n"
                "Globex,https://globex.example,http://globex.synthetic.test/jobs?utm_campaign=z\n"
                "Hooli,,http://hooli.synthetic.test/careers\n")
    response = await api_client.post(f"{API}/sources:import-csv", content=csv_body,
                                     headers={**auth(), "Content-Type": "text/csv"})
    assert response.status_code == 200, response.text
    rows = response.json()["data"]
    assert [(r["line"], r["status"]) for r in rows] == [(2, "created"), (3, "invalid"), (4, "invalid"),
                                                        (5, "already_registered"), (6, "created")]
    assert rows[3]["source_id"] == rows[0]["source_id"]
    assert response.json()["meta"]["counts"] == {"created": 2, "invalid": 2, "already_registered": 1}


async def test_manual_extraction_is_idempotent_per_request_id(api_client, engine) -> None:
    company_id = await _company(api_client)
    source = (await api_client.post(f"{API}/sources", headers=auth(), json={
        "company_id": company_id, "career_url": "http://m.synthetic.test/careers"})).json()["data"]
    await api_client.put(f"{API}/sources/{source['id']}/extraction", json=JSON_SOURCE, headers=auth())
    first = await api_client.post(f"{API}/sources/{source['id']}:extract", json={"request_id": "r1"},
                                  headers=auth("operator"))
    again = await api_client.post(f"{API}/sources/{source['id']}:extract", json={"request_id": "r1"},
                                  headers=auth("operator"))
    assert first.status_code == 202 and again.status_code == 202
    async with engine.connect() as conn:
        payload = (await conn.execute(text("SELECT execution_payload FROM agent_tasks WHERE source_id = :s "
                                           "AND task_status = 'queued'"), {"s": source["id"]})).scalar_one()
    assert payload["operations"] == ["initial_full", "discover"] and payload["manual_request_ids"] == ["r1"]


async def test_disable_cancels_waiting_work_and_access_authorization_is_recorded(api_client, engine) -> None:
    company_id = await _company(api_client)
    source = (await api_client.post(f"{API}/sources", headers=auth(), json={
        "company_id": company_id, "career_url": "http://d.synthetic.test/careers"})).json()["data"]
    response = await api_client.put(f"{API}/sources/{source['id']}/access-authorization", headers=auth(), json={
        "scope": "public job listings", "robots_reviewed": True, "terms_reviewed": True})
    policy = response.json()["data"]["access_policy"]
    assert policy["authorized_by"] == "test-admin" and policy["live_validation"]["status"] == "pending"
    disabled = await api_client.post(f"{API}/sources/{source['id']}:disable", headers=auth())
    assert disabled.json()["data"]["is_active"] is False
    async with engine.connect() as conn:
        statuses = (await conn.execute(text("SELECT task_status FROM agent_tasks WHERE source_id = :s"),
                                       {"s": source["id"]})).scalars().all()
    assert statuses == ["cancelled"]
