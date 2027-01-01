"""Feature: job-monitoring-framework, Properties 36 and 66.

Property 36 (URL normalization) validates Requirement 22.3.
Property 66 (API errors and authorization) validates Requirements 40.2, 40.4 and 41.2.
"""

from __future__ import annotations

import uuid
from urllib.parse import parse_qsl, urlsplit

from hypothesis import given
from hypothesis import strategies as st

from app.utilities.urls import DEFAULT_TRACKING_DENYLIST, is_tracking_param, normalize_url
from tests.conftest import API_KEYS, reset_database

_label = st.text("abcdefghijklmnopqrstuvwxyz0123456789", min_size=1, max_size=10)
_host = st.builds(lambda labels: ".".join(labels), st.lists(_label, min_size=2, max_size=4))
_seg = st.text(st.characters(min_codepoint=33, max_codepoint=0x24F, exclude_characters="/?#%"), max_size=12)
_param_name = st.one_of(st.sampled_from(["utm_source", "utm_campaign", "gclid", "fbclid", "mc_eid", "ref", "source",
                                         "gh_jid", "jobId", "team", "page", "lang"]),
                        st.text("abcdefghijklmnopqrstuvwxyz_", min_size=1, max_size=8))
_param_value = st.text(st.characters(min_codepoint=32, max_codepoint=0x24F, exclude_characters="&=#"), max_size=10)


@st.composite
def _urls(draw):  # type: ignore[no-untyped-def]
    scheme = draw(st.sampled_from(["http", "https", "HTTP", "HttPs"]))
    host = draw(_host)
    host = "".join(c.upper() if draw(st.booleans()) else c for c in host)
    port = draw(st.sampled_from(["", ":80", ":443", ":8080"]))
    path = "/" + "/".join(draw(st.lists(_seg, max_size=4)))
    params = draw(st.lists(st.tuples(_param_name, _param_value), max_size=6))
    query = "&".join(f"{k}={v}" for k, v in params)
    fragment = draw(st.sampled_from(["", "#apply", "#x=1"]))
    return f"{scheme}://{host}{port}{path}" + (f"?{query}" if query else "") + fragment, params


@given(case=_urls(), keep=st.lists(st.sampled_from(["gh_jid", "jobId", "ref", "source"]), max_size=2, unique=True))
def test_normalization_is_idempotent_and_removes_tracking(case, keep: list[str]) -> None:  # type: ignore[no-untyped-def]
    url, params = case
    once = normalize_url(url, keep_params=keep)
    assert normalize_url(once, keep_params=keep) == once
    parts = urlsplit(once)
    assert parts.scheme in ("http", "https") and parts.fragment == "" and parts.netloc == parts.netloc.lower()
    assert not (parts.scheme == "http" and parts.port == 80) and not (parts.scheme == "https" and parts.port == 443)
    keep_lower = {k.lower() for k in keep}
    original = parse_qsl(urlsplit(url).query, keep_blank_values=True)
    expected = sorted((k, v) for k, v in original
                      if k.lower() in keep_lower or not is_tracking_param(k, DEFAULT_TRACKING_DENYLIST))
    assert sorted(parse_qsl(parts.query, keep_blank_values=True)) == expected
    assert parse_qsl(parts.query, keep_blank_values=True) == expected  # stored in sorted order


# Role matrix: which roles may call each endpoint (design.md section 13).
_ENDPOINTS = [
    ("POST", "/api/v1/companies", {"company_name": "Matrix Co"}, {"admin"}),
    ("GET", "/api/v1/companies", None, {"admin", "operator", "read_only"}),
    ("GET", "/api/v1/sources", None, {"admin", "operator", "read_only"}),
    ("PATCH", "/api/v1/companies/{company}", {"industry": "Retail"}, {"admin"}),
    ("POST", "/api/v1/companies/{company}:disable", None, {"admin"}),
    ("POST", "/api/v1/sources", {"company_id": "{company}", "career_url": "http://rm.synthetic.test/c"}, {"admin"}),
    ("POST", "/api/v1/sources/{source}:extract", {"request_id": "rm"}, {"admin", "operator"}),
    ("GET", "/api/v1/sources/{source}", None, {"admin", "operator", "read_only"}),
]


async def _fixture_ids(engine) -> dict[str, str]:  # type: ignore[no-untyped-def]
    from tests import factories as f

    async with engine.begin() as conn:
        company = await f.company(conn)
        source = await f.source(conn, company)
    return {"company": str(company), "source": str(source)}


def _fill(value, ids):  # type: ignore[no-untyped-def]
    if isinstance(value, str):
        return value.format(**ids)
    if isinstance(value, dict):
        return {k: _fill(v, ids) for k, v in value.items()}
    return value


@given(index=st.integers(0, len(_ENDPOINTS) - 1), role=st.sampled_from(["admin", "operator", "read_only", None, "bad"]))
async def test_access_follows_the_role_matrix(engine, api_client, index: int, role) -> None:  # type: ignore[no-untyped-def]
    await reset_database(engine)
    ids = await _fixture_ids(engine)
    method, path, body, allowed = _ENDPOINTS[index]
    headers = {} if role is None else {"X-API-Key": API_KEYS.get(role, "not-a-key")}
    response = await api_client.request(method, _fill(path, ids), json=_fill(body, ids), headers=headers)
    payload = response.json()
    if role is None or role == "bad":
        assert response.status_code == 401 and payload["errors"][0]["code"] == "unauthorized"
    elif role in allowed:
        assert response.status_code < 400 or response.status_code == 409, response.text
    else:
        assert response.status_code == 403 and payload["errors"][0]["code"] == "forbidden"
    assert set(payload) == {"data", "meta", "errors"}


_bad_bodies = st.one_of(
    st.just({}),
    st.fixed_dictionaries({"company_name": st.one_of(st.just(""), st.integers(), st.none())}),
    st.fixed_dictionaries({"company_name": st.text(min_size=1, max_size=5), "unexpected": st.integers()}),
    st.fixed_dictionaries({"company_name": st.just("X"), "country": st.text(min_size=3, max_size=6)}),
    st.lists(st.integers(), max_size=3),
)


@given(body=_bad_bodies)
async def test_invalid_bodies_get_the_error_envelope(api_client, body) -> None:  # type: ignore[no-untyped-def]
    response = await api_client.post("/api/v1/companies", json=body, headers={"X-API-Key": API_KEYS["admin"]})
    assert response.status_code == 422
    payload = response.json()
    assert payload["data"] is None and payload["errors"][0]["code"] == "validation_error"


@given(source_id=st.uuids(), extraction_type=st.integers(-3, 9))
async def test_invalid_source_requests_are_rejected(api_client, source_id: uuid.UUID, extraction_type: int) -> None:
    response = await api_client.put(f"/api/v1/sources/{source_id}/extraction", headers={"X-API-Key": API_KEYS["admin"]},
                                    json={"extraction_type": extraction_type, "extraction_method": "http_json",
                                          "extraction_parameters": {}})
    if 1 <= extraction_type <= 5:
        assert response.status_code == 404
    else:
        assert response.status_code == 422
    assert response.json()["data"] is None
