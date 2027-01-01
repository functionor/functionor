"""Feature: job-monitoring-framework, Properties 39 and 59.

NUL characters are excluded from generated values: PostgreSQL TEXT and JSONB cannot store them, so
normalization (task 8) and output validation (task 9) remove them before storage.

Property 39 (scoped identifier uniqueness) validates Requirement 22.8.
Property 59 (structured data round trip) validates Requirements 33.2 and 33.8.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from decimal import Decimal

from hypothesis import given
from hypothesis import strategies as st
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from app.database.catalogue import JOB_FIELDS
from tests import factories as f
from tests.conftest import reset_database

_namespace = st.sampled_from(["req_id", "platform:greenhouse", "canonical_url", "apply_url", "ext:ats"])
_value = st.text(st.characters(min_codepoint=33, max_codepoint=126), min_size=1, max_size=40)


@given(namespace=_namespace, value=_value)
async def test_identifier_uniqueness_is_scoped_by_company(engine, namespace: str, value: str) -> None:
    await reset_database(engine)
    insert = text("INSERT INTO job_keys (company_id, job_id, identifier_namespace, identifier_value) "
                  "VALUES (:c, :j, :n, :v)")
    async with engine.begin() as conn:
        a, b = await f.company(conn), await f.company(conn)
        ja, jb, ja2 = await f.job(conn, a), await f.job(conn, b), await f.job(conn, a)
        await conn.execute(insert, {"c": a, "j": ja, "n": namespace, "v": value})
        await conn.execute(insert, {"c": b, "j": jb, "n": namespace, "v": value})  # other company: allowed
    rejected = False
    try:
        async with engine.begin() as conn:
            await conn.execute(insert, {"c": a, "j": ja2, "n": namespace, "v": value})
    except IntegrityError:
        rejected = True
    assert rejected
    async with engine.begin() as conn:
        # Fingerprints are never unique: two memberships may share one.
        s = await f.source(conn, a)
        for job_id in (ja, ja2):
            await conn.execute(text(
                "INSERT INTO source_jobs (source_id, company_id, job_id, identity_fingerprint, matching_method, "
                "first_seen_at, last_seen_at) VALUES (:s, :c, :j, 'fp', 'fingerprint', now(), now())"),
                {"s": s, "c": a, "j": job_id})


_text = st.one_of(st.none(), st.text(st.characters(min_codepoint=32, max_codepoint=0x2FFF, exclude_categories=["Cs"]),
                                     max_size=60))
_text_list = st.one_of(st.none(), st.lists(st.text(st.characters(min_codepoint=32, max_codepoint=126), max_size=20),
                                           max_size=4))
_num = st.one_of(st.none(), st.decimals(min_value=0, max_value=10**6, places=2, allow_nan=False))
_ts = st.one_of(st.none(), st.datetimes(min_value=datetime(2000, 1, 1), max_value=datetime(2100, 1, 1),
                                        timezones=st.just(UTC)))
_json = st.one_of(st.none(), st.dictionaries(st.text(st.characters(min_codepoint=97, max_codepoint=122), min_size=1,
                                                     max_size=8), st.text(st.characters(exclude_characters="\x00", exclude_categories=["Cs"]), max_size=10),
                                    max_size=3))
_STRATEGY = {"text": _text, "bool": st.one_of(st.none(), st.booleans()), "numeric": _num, "text[]": _text_list,
             "int[]": st.one_of(st.none(), st.lists(st.integers(1950, 2100), max_size=4)), "jsonb": _json,
             "timestamptz": _ts}


@st.composite
def _records(draw):  # type: ignore[no-untyped-def]
    record = {name: draw(_STRATEGY[kind]) for name, kind in JOB_FIELDS}
    for low, high in (("salary_min", "salary_max"), ("experience_min_years", "experience_max_years")):
        if record[low] is not None and record[high] is not None and record[low] > record[high]:
            record[low], record[high] = record[high], record[low]
    return record


@given(record=_records())
async def test_structured_record_round_trips_through_current_jobs(engine, record: dict) -> None:
    await reset_database(engine)
    names = [name for name, _ in JOB_FIELDS]
    kinds = dict(JOB_FIELDS)
    params = {name: (json.dumps(value) if kinds[name] == "jsonb" and value is not None else value)
              for name, value in record.items()}
    values = ", ".join(f"CAST(:{n} AS jsonb)" if kinds[n] == "jsonb" else f":{n}" for n in names)
    async with engine.begin() as conn:
        g = await f.job_graph(conn)
        version_id = (await conn.execute(text(
            f"INSERT INTO job_versions (job_id, raw_job_id, version_number, schema_version, model_name, "
            f"processing_pipeline_version, generated_at, {', '.join(names)}) "
            f"VALUES (:job, :raw, 1, 's1', 'mock', 'p1', now(), {values}) RETURNING id"),
            {"job": g["job_id"], "raw": g["raw_job_id"], **params})).scalar_one()
        await conn.execute(text("UPDATE jobs SET current_version_id = :v WHERE id = :j"),
                           {"v": version_id, "j": g["job_id"]})
    async with engine.connect() as conn:
        row = (await conn.execute(text("SELECT * FROM current_jobs WHERE job_id = :j"),
                                  {"j": g["job_id"]})).mappings().one()
    assert row["version_id"] == version_id and row["company_id"] == g["company_id"]
    for name, value in record.items():
        stored = row[name]
        if isinstance(value, Decimal):
            assert Decimal(stored) == value, name
        else:
            assert stored == value, name
