"""Review resolution (design.md section 9; Requirements 22.5, 22.7 and 39.4).

A listing that could not be matched safely is stored as a review record: a job and membership in ``review``
status whose ids are derived from the conflict and which store no reliable keys. An administrator resolves it:

* ``confirm_separate``: the record becomes a job of its own. Its memberships become active and receive the
  listing's reliable keys that no other job or membership owns, so later scans match it by key; a conflict whose
  keys all belong to other jobs is recognized again by its derived ids (``identity.match`` with ``source_id``).
  The job gets an enrichment task for its latest snapshot when it has no version yet.
* ``link_to``: the record is the same opening as an existing job of the company. ``merged_into_job_id`` is set
  and the record is closed. A membership moves to the target when the target has none on that Source; otherwise
  the target's membership on that Source takes over the listing's free keys and becomes active again.

Nothing is merged without this explicit decision. Locks follow decision D-13: the ``jobs`` rows by id first, then
the memberships.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from app.config.merge import SourceConfigError, effective_source_config
from app.intelligence.fingerprints import sha256
from app.intelligence.identity import listing_keys
from app.intelligence.lifecycle import derive_job_status
from app.services.sources import Conflict, NotFound, Unprocessable
from app.version import PIPELINE_VERSION

MEMBERSHIP_COLUMNS = {"req_id": "external_job_id", "canonical_url": "canonical_job_url", "apply_url": "application_url"}


async def _listing(conn: AsyncConnection, membership_id: Any) -> dict[str, Any]:
    """The listing fields of the membership's latest snapshot (the review capture stores them)."""
    row = (await conn.execute(text(
        "SELECT source_metadata -> 'listing' FROM raw_jobs WHERE source_job_id = :m "
        "ORDER BY captured_at DESC, id DESC LIMIT 1"), {"m": membership_id})).first()
    return dict(row[0] or {}) if row else {}


async def _keys_for(conn: AsyncConnection, shared: Any, membership: dict[str, Any]) -> dict[str, str]:
    """The reliable keys of the membership's listing, normalized with its Source's identity settings."""
    source = (await conn.execute(text(
        "SELECT extraction_method, pagination_type, extraction_parameters FROM career_sources WHERE id = :s"),
        {"s": membership["source_id"]})).mappings().one()
    website = shared.current.website
    try:
        config = effective_source_config(website, source["extraction_method"], source["pagination_type"],
                                         source["extraction_parameters"] or {})
        identity = config.identity
        allowlist, platform = identity.url_param_allowlist, identity.platform
    except SourceConfigError:
        allowlist, platform = [], None
    return listing_keys(await _listing(conn, membership["id"]), url_allowlist=allowlist,
                        denylist=website.url_normalization["tracking_param_denylist"], platform=platform)


async def _free_keys(conn: AsyncConnection, keys: dict[str, str], *, company_id: Any, job_id: Any,
                     membership: dict[str, Any]) -> dict[str, str]:
    """The keys no other job of the company owns (``job_keys``) and no other membership of the Source stores."""
    free: dict[str, str] = {}
    for namespace, value in keys.items():
        owner = (await conn.execute(text(
            "SELECT job_id FROM job_keys WHERE company_id = :c AND identifier_namespace = :n AND identifier_value = :v"),
            {"c": company_id, "n": namespace, "v": value})).scalar_one_or_none()
        if owner is not None and owner != job_id:
            continue
        column = MEMBERSHIP_COLUMNS.get(namespace)
        if column is not None and (await conn.execute(text(
                f"SELECT 1 FROM source_jobs WHERE source_id = :s AND id <> :m AND {column} = :v LIMIT 1"),
                {"s": membership["source_id"], "m": membership["id"], "v": value})).first() is not None:
            continue
        free[namespace] = value
    return free


async def _adopt_keys(conn: AsyncConnection, *, company_id: Any, job_id: Any, membership_id: Any,
                      keys: dict[str, str], now: datetime) -> None:
    """Store ``keys`` on the membership and in ``job_keys`` for ``job_id`` (keys are never deleted)."""
    columns = {MEMBERSHIP_COLUMNS[n]: v for n, v in keys.items() if n in MEMBERSHIP_COLUMNS}
    if columns:
        assignments = ", ".join(f"{column} = :{column}" for column in columns)
        await conn.execute(text(f"UPDATE source_jobs SET {assignments}, updated_at = :now WHERE id = :m"),
                           {**columns, "now": now, "m": membership_id})
    if keys:
        await conn.execute(text("""
            INSERT INTO job_keys (company_id, job_id, identifier_namespace, identifier_value)
            SELECT :c, :j, x.ns, x.v FROM jsonb_to_recordset(CAST(:rows AS jsonb)) AS x(ns text, v text)
            ON CONFLICT (company_id, identifier_namespace, identifier_value) DO NOTHING"""),
                           {"c": company_id, "j": job_id,
                            "rows": json.dumps([{"ns": n, "v": v} for n, v in sorted(keys.items())])})


async def _enrich_latest(conn: AsyncConnection, job_id: Any, source_id: Any) -> int | None:
    """An enrichment task for the job's latest snapshot when the job has no version yet (a confirmed review record
    was never enriched). ``ux_tasks_enrichment_open`` keeps one open task per snapshot."""
    row = (await conn.execute(text("""
        SELECT r.id, r.run_id, s.priority FROM raw_jobs r JOIN jobs j ON j.id = r.job_id
          JOIN career_sources s ON s.id = r.source_id
         WHERE r.job_id = :j AND j.current_version_id IS NULL
         ORDER BY r.captured_at DESC, r.id DESC LIMIT 1"""), {"j": job_id})).mappings().first()
    if row is None:
        return None
    await conn.execute(text("UPDATE raw_jobs SET processing_status = 'pending' WHERE id = :r "
                            "AND processing_status NOT IN ('pending', 'processing')"), {"r": row["id"]})
    task = (await conn.execute(text("""
        INSERT INTO agent_tasks (source_id, raw_job_id, task_type, task_priority, execution_payload, pipeline_version,
                                 idempotency_key)
        VALUES (:s, :r, 'llm_enrichment', :p, CAST(:payload AS jsonb), :pv, :k)
        ON CONFLICT DO NOTHING RETURNING id"""), {
        "s": source_id, "r": row["id"], "p": int(row["priority"]), "pv": PIPELINE_VERSION,
        "k": f"enrich:{row['id']}:{PIPELINE_VERSION}:review-{job_id}",
        "payload": json.dumps({"origin_run_id": row["run_id"], "capture": "review_resolved", "job_id": str(job_id)}),
    })).scalar_one_or_none()
    if task is not None:
        await conn.execute(text("SELECT pg_notify('jm_tasks', 'enrichment')"))
    return task


async def _event(conn: AsyncConnection, job_id: Any, members: list[dict[str, Any]], kind: str, status: str,
                 evidence: dict[str, Any]) -> None:
    resolution = evidence.get("resolution_id", "")
    rows = [{"job_id": str(job_id), "source_job_id": str(m["id"]) if m else None,
             "source_id": str(m["source_id"]) if m else None,
             "evidence": {**evidence, "dedupe_key": sha256(f"{kind}|{job_id}|{m['id'] if m else ''}|{resolution}")}}
            for m in (members or [None])]
    await conn.execute(text("""
        INSERT INTO job_events (job_id, source_job_id, source_id, event_type, new_status, event_evidence)
        SELECT x.job_id, x.source_job_id, x.source_id, :k, :st, x.evidence
          FROM jsonb_to_recordset(CAST(:rows AS jsonb)) AS x(job_id uuid, source_job_id uuid, source_id uuid,
               evidence jsonb)
        ON CONFLICT ((event_evidence ->> 'dedupe_key')) DO NOTHING"""),
                       {"k": kind, "st": status, "rows": json.dumps(rows, default=str)})


async def resolve_review(conn: AsyncConnection, shared: Any, *, job_id: uuid.UUID, action: str,
                         target_job_id: uuid.UUID | None, actor: str, note: str | None = None) -> dict[str, Any]:
    """Apply one administrator decision in the caller's transaction (see the module docstring)."""
    now = (await conn.execute(text("SELECT clock_timestamp()"))).scalar_one()
    ids = sorted({str(job_id), *([str(target_job_id)] if target_job_id else [])})
    jobs = {str(r["id"]): dict(r) for r in (await conn.execute(text(
        "SELECT * FROM jobs WHERE id = ANY(CAST(:ids AS uuid[])) ORDER BY id FOR UPDATE"), {"ids": ids})).mappings()}
    job = jobs.get(str(job_id))
    if job is None:
        raise NotFound("job not found", {"job_id": str(job_id)})
    members = [dict(r) for r in (await conn.execute(text(
        "SELECT * FROM source_jobs WHERE job_id = :j ORDER BY id FOR UPDATE"), {"j": job_id})).mappings()]
    in_review = [m for m in members if m["status"] == "review"]
    if job["merged_into_job_id"] is not None or not (job["status"] == "review" or in_review):
        raise Conflict("only a job in review can be resolved", {"status": job["status"]})
    evidence = {"action": action, "resolved_by": actor, "note": note, "resolution_id": str(uuid.uuid4())}
    if action == "confirm_separate":
        adopted = 0
        for member in in_review:
            keys = await _free_keys(conn, await _keys_for(conn, shared, member), company_id=job["company_id"],
                                    job_id=job_id, membership=member)
            await _adopt_keys(conn, company_id=job["company_id"], job_id=job_id, membership_id=member["id"],
                              keys=keys, now=now)
            adopted += len(keys)
        await conn.execute(text("UPDATE source_jobs SET status = 'active', consecutive_missing_count = 0, "
                                "matching_method = 'manual', updated_at = :now WHERE job_id = :j AND status = 'review'"),
                           {"now": now, "j": job_id})
        await conn.execute(text("UPDATE jobs SET status = 'active', updated_at = :now WHERE id = :j"),
                           {"now": now, "j": job_id})
        await derive_job_status(conn, [str(job_id)], now)
        task = await _enrich_latest(conn, job_id, (in_review or members or [{"source_id": None}])[0]["source_id"])
        await _event(conn, job_id, in_review or members, "review_resolved", "active", evidence)
        return {"job_id": str(job_id), "status": "active", "keys_adopted": adopted, "enrichment_task_id": task}
    target = jobs.get(str(target_job_id))
    if target is None:
        raise NotFound("target job not found", {"target_job_id": str(target_job_id)})
    if target["company_id"] != job["company_id"] or target["id"] == job["id"] or target["merged_into_job_id"]:
        raise Unprocessable("the target must be another unmerged job of the same company")
    target_members = {r["source_id"]: dict(r) for r in (await conn.execute(text(
        "SELECT * FROM source_jobs WHERE job_id = :t ORDER BY id FOR UPDATE"), {"t": target["id"]})).mappings()}
    moved, took_over = [], []
    for member in members:
        keys = await _keys_for(conn, shared, member) if member["status"] == "review" else {}
        existing = target_members.get(member["source_id"])
        if existing is None:  # the target gets this Source's membership, with the listing's free keys
            await conn.execute(text("UPDATE source_jobs SET job_id = :t, status = 'active', consecutive_missing_count = 0, "
                                    "expiration_at = NULL, matching_method = 'manual', updated_at = :now WHERE id = :m"),
                               {"t": target["id"], "now": now, "m": member["id"]})
            free = await _free_keys(conn, keys, company_id=job["company_id"], job_id=target["id"], membership=member)
            await _adopt_keys(conn, company_id=job["company_id"], job_id=target["id"], membership_id=member["id"],
                              keys=free, now=now)
            moved.append(member)
        else:  # the target already represents this Source: it takes over the listing, the duplicate closes
            await conn.execute(text("UPDATE source_jobs SET status = 'expired', expiration_at = :now, updated_at = :now "
                                    "WHERE id = :m"), {"now": now, "m": member["id"]})
            free = await _free_keys(conn, keys, company_id=job["company_id"], job_id=target["id"], membership=existing)
            await _adopt_keys(conn, company_id=job["company_id"], job_id=target["id"], membership_id=existing["id"],
                              keys=free, now=now)
            if member["status"] == "review":  # the listing was observed: the target's membership is open again
                await conn.execute(text(
                    "UPDATE source_jobs SET status = 'active', consecutive_missing_count = 0, expiration_at = NULL, "
                    "updated_at = :now WHERE id = :m AND status IN ('missing', 'expired')"),
                    {"now": now, "m": existing["id"]})
            took_over.append(existing)
    await conn.execute(text("UPDATE jobs SET merged_into_job_id = :t, status = 'expired', "
                            "closed_at = coalesce(closed_at, :now), updated_at = :now WHERE id = :j"),
                       {"t": target["id"], "now": now, "j": job_id})
    await _event(conn, job_id, members, "review_resolved", "expired", {**evidence, "target_job_id": str(target["id"])})
    changed = await derive_job_status(conn, [str(target["id"])], now)
    status = changed.get(str(target["id"]), target["status"])
    await _event(conn, target["id"], moved + took_over, "linked", status, {**evidence, "merged_job_id": str(job_id)})
    return {"job_id": str(job_id), "merged_into_job_id": str(target["id"]), "moved_memberships": len(moved),
            "target_status": status}
