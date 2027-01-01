"""Fenced bulk persistence of a scan (design.md sections 7 and 9, Requirements 24.4, 34.2, 34.3, 35.5).

Rows are written with one statement per table per chunk. Large results are written in several
fenced chunks; the checkpoint, Occurrence outcomes and task completion are written only in the
final chunk. Every write is idempotent, so a retried attempt creates no duplicates.

Row locks follow design decision D-13: the task rows, then the ``career_sources`` row (final chunk),
then every ``jobs`` row the chunk changes, by id, and only then the other business rows.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from app.extraction.page_cache import CacheEntry, store_entries
from app.intelligence.fingerprints import parse_timestamp, sha256
from app.intelligence.identity import Observation
from app.intelligence.lifecycle import expire_explicitly, reconcile
from app.queue.lease import Lease, complete_task, fail_in, fenced
from app.queue.occurrences import resolve_occurrences
from app.queue.tasks import upsert_waiting_task
from app.version import PIPELINE_VERSION

ENRICHED_KINDS = ("new", "modified", "linked")


@dataclass
class Capture:
    """A listing whose content is stored as a raw snapshot in this run."""

    obs: Observation
    kind: str  # new, modified, linked or review
    job_id: uuid.UUID
    membership_id: uuid.UUID
    description_text: str
    description_markup: str | None
    description_hash: str
    content_hash: str
    etag: str | None = None
    last_modified: str | None = None
    changed_fields: list[str] = field(default_factory=list)


@dataclass
class Refresh:
    """A matched listing whose description was read and found unchanged; only its stored signals move."""

    obs: Observation
    description_hash: str
    etag: str | None = None
    last_modified: str | None = None
    verified: bool = True  # False: the description was not read; only the timestamp is recorded


@dataclass
class Chunk:
    captures: list[Capture] = field(default_factory=list)
    unchanged: list[Observation] = field(default_factory=list)
    refreshed: list[Refresh] = field(default_factory=list)

    def __len__(self) -> int:
        return len(self.captures) + len(self.unchanged) + len(self.refreshed)


@dataclass
class ScanPlan:
    source: dict[str, Any]
    company_id: uuid.UUID
    run_id: int
    observed_at: datetime
    captures: list[Capture]
    unchanged: list[Observation]
    coverage: str
    validated_complete: bool
    performed: set[str]
    run_fields: dict[str, Any]
    refreshed: list[Refresh] = field(default_factory=list)
    cache_entries: list[CacheEntry] = field(default_factory=list)
    checkpoint: dict[str, Any] = field(default_factory=dict)
    # Type 4 explicit closures: (membership id, job id) of this Source's memberships the Source reported as
    # deleted or closed. Applied only by a successful final chunk (Requirement 15.3).
    closures: list[tuple[uuid.UUID, uuid.UUID]] = field(default_factory=list)
    sorting_drift: dict[str, Any] | None = None  # set: the Source loses sorting_verified (Requirement 13.4)
    reconcile: Any = None  # a ReconcilePlan of a validated run, applied in the final chunk (design.md section 9)
    suspect: bool = False  # a count drop beyond the mass-drop threshold: no absence (Requirement 25.6)
    queue_expiration_verification: bool = False  # a suspect run that was not itself the verification
    statistics: dict[str, Any] = field(default_factory=dict)  # merged into career_sources.scan_statistics
    verification_interval_s: float = 7 * 86400  # next_verification_at = now + interval for verified descriptions
    last_seen_granularity_s: int = 21600
    chunk_rows: int = 2000
    max_raw_content_chars: int = 200_000
    page_cache_ttl_s: int = 604800


@dataclass
class Failure:
    """Why a run stored only part of its results.

    ``retry`` returns the task to the queue with a counted retry (Requirement 24.5). ``carry_over`` (the run
    reached ``max_task_duration``) completes the task with run status ``partial`` and moves its operations
    and Occurrences to the Source's waiting task (Requirement 28.4). Neither advances a checkpoint.
    """

    message: str
    retryable: bool = True
    run_status: str = "partial"
    mode: str = "retry"


def _iso(value: Any) -> str | None:
    parsed = parse_timestamp(value)
    return parsed.isoformat() if parsed else None


def _event(capture: Capture, run_id: int, source_id: uuid.UUID) -> dict[str, Any]:
    kind = capture.kind
    new_status = "review" if kind == "review" else "active"
    # An unresolved conflict is seen again by every scan; its REVIEW event is recorded once, so the
    # dedupe key of review events leaves out the run id (design.md section 9, Event idempotency).
    run_part = "" if kind == "review" else str(run_id)
    dedupe = sha256(f"{kind}|{capture.membership_id}|{run_part}|{new_status}")
    evidence = {"dedupe_key": dedupe, "matching_method": capture.obs.matching_method, **capture.obs.evidence}
    return {"job_id": str(capture.job_id), "source_job_id": str(capture.membership_id), "source_id": str(source_id),
            "run_id": run_id, "event_type": kind, "new_status": new_status, "evidence": evidence,
            "changed_fields": capture.changed_fields}


def _scan_item(obs: Observation, membership_id: uuid.UUID | None, status: str) -> dict[str, Any]:
    return {"sj": str(membership_id) if membership_id else None, "key": obs.occurrence_key,
            "ext": obs.keys.get("req_id"), "title": obs.item.get("title"), "url": obs.keys.get("canonical_url"),
            "lh": obs.listing_hash, "meta": obs.item, "page": obs.page_number, "status": status}


def _rows(value: Any) -> str:
    return json.dumps(value, default=str)


async def _lock_task_rows(conn: AsyncConnection, chunk: Chunk, source_id: uuid.UUID, *, final: bool) -> list[int]:
    """Lock order step 1: task rows. Returns the snapshots whose queued enrichment tasks were superseded."""
    if final:  # the Source's waiting task may receive carried-over Occurrences or a retried attempt
        await conn.execute(text(
            "SELECT id FROM agent_tasks WHERE source_id = :s AND task_status IN ('queued', 'retry_waiting') "
            "AND task_type <> 'llm_enrichment' ORDER BY id FOR UPDATE"), {"s": source_id})
    # A modified or linked capture makes its snapshot the job's latest one: queued enrichment tasks of the job's
    # other snapshots can only produce superseded results, so they are cancelled (Requirement 31.11).
    modified = [c for c in chunk.captures if c.kind in ("modified", "linked")]
    if not modified:
        return []
    rows = await conn.execute(text("""
        WITH doomed AS (
            SELECT t.id
              FROM agent_tasks t
              JOIN raw_jobs r ON r.id = t.raw_job_id
              JOIN unnest(CAST(:jobs AS uuid[]), CAST(:hashes AS text[])) AS x(job_id, content_hash)
                ON r.job_id = x.job_id AND r.content_hash <> x.content_hash
             WHERE t.task_type = 'llm_enrichment' AND t.task_status IN ('queued', 'retry_waiting')
             ORDER BY t.id
               FOR UPDATE OF t)
        UPDATE agent_tasks t
           SET task_status = 'cancelled', error_message = 'superseded_by_newer_snapshot',
               completed_at = clock_timestamp(), updated_at = clock_timestamp()
          FROM doomed
         WHERE t.id = doomed.id
     RETURNING t.raw_job_id"""), {"jobs": [str(c.job_id) for c in modified],
                                   "hashes": [c.content_hash for c in modified]})
    return [int(r[0]) for r in rows]


async def _write_chunk(conn: AsyncConnection, plan: ScanPlan, chunk: Chunk, *, final: bool) -> int:
    """Write one chunk inside a fenced transaction. Returns the number of enrichment tasks created."""
    source_id = plan.source["id"]
    now = plan.observed_at
    cutoff = now - timedelta(seconds=plan.last_seen_granularity_s)
    captures = chunk.captures
    superseded = await _lock_task_rows(conn, chunk, source_id, final=final)
    if final:  # lock order step 2: the Source row, updated at the end of the final chunk
        await conn.execute(text("SELECT id FROM career_sources WHERE id = :s FOR UPDATE"), {"s": source_id})
    # Lock order step 3: every jobs row this chunk changes, by id (design decision D-13).
    observed = [*chunk.unchanged, *(r.obs for r in chunk.refreshed)]
    stale_jobs = {str(o.membership.job_id) for o in observed if o.membership is not None
                  and (o.membership.job_last_seen_at is None or o.membership.job_last_seen_at < cutoff)}
    touched = {str(c.job_id) for c in captures if c.kind in ("modified", "linked")}
    if final and plan.closures:  # explicit closures change these jobs in _finish; they are locked here, by id
        touched |= {str(job_id) for _, job_id in plan.closures}
    if final and plan.reconcile is not None:  # so do the Reconciler's transitions
        touched |= plan.reconcile.job_ids()
    if stale_jobs | touched:
        await conn.execute(text("SELECT id FROM jobs WHERE id = ANY(CAST(:ids AS uuid[])) ORDER BY id FOR UPDATE"),
                           {"ids": sorted(stale_jobs | touched)})
    # Step 4: the other business rows, one statement per table.
    new_jobs = [{"id": str(c.job_id), "company_id": str(plan.company_id),
                 "status": "review" if c.kind == "review" else "active"}
                for c in captures if c.kind in ("new", "review")]
    if new_jobs:
        await conn.execute(text("""
            INSERT INTO jobs (id, company_id, status, first_seen_at, last_seen_at)
            SELECT x.id, x.company_id, x.status, :now, :now
              FROM jsonb_to_recordset(CAST(:rows AS jsonb)) AS x(id uuid, company_id uuid, status text)
            ON CONFLICT (id) DO NOTHING"""), {"now": now, "rows": _rows(new_jobs)})
    keys = [{"job_id": str(c.job_id), "ns": ns, "v": value} for c in captures if c.kind in ENRICHED_KINDS
            for ns, value in c.obs.keys.items()]
    keys += [{"job_id": str(r.obs.membership.job_id), "ns": ns, "v": value} for r in chunk.refreshed
             if r.obs.membership is not None for ns, value in r.obs.keys.items() if ns in ("canonical_url", "apply_url")]
    if keys:  # keys are never deleted; a changed URL adds a key and the old one stays (design.md section 9)
        await conn.execute(text("""
            INSERT INTO job_keys (company_id, job_id, identifier_namespace, identifier_value)
            SELECT :c, x.job_id, x.ns, x.v
              FROM jsonb_to_recordset(CAST(:rows AS jsonb)) AS x(job_id uuid, ns text, v text)
            ON CONFLICT (company_id, identifier_namespace, identifier_value) DO NOTHING"""),
                           {"c": plan.company_id, "rows": _rows(keys)})
    memberships = []
    for c in captures:
        if c.kind not in ("new", "linked", "review"):
            continue
        review = c.kind == "review"  # a review record carries no reliable keys, so it can never collide
        memberships.append({
            "id": str(c.membership_id), "job_id": str(c.job_id), "ext": None if review else c.obs.keys.get("req_id"),
            "url": None if review else c.obs.keys.get("canonical_url"),
            "apply": None if review else c.obs.keys.get("apply_url"), "fp": c.obs.fingerprint,
            "method": c.obs.matching_method, "lh": c.obs.listing_hash, "dh": c.description_hash,
            "updated": _iso(c.obs.item.get("updated_at")), "etag": c.etag, "lm": c.last_modified,
            "status": "review" if review else "active"})
    if memberships:
        await conn.execute(text("""
            INSERT INTO source_jobs (id, source_id, company_id, job_id, external_job_id, canonical_job_url,
                                     application_url, identity_fingerprint, matching_method, listing_hash,
                                     description_hash, source_updated_at, first_seen_at, last_seen_at,
                                     last_verified_at, etag, http_last_modified, status)
            SELECT x.id, :s, :c, x.job_id, x.ext, x.url, x.apply, x.fp, x.method, x.lh, x.dh, x.updated,
                   :now, :now, :now, x.etag, x.lm, x.status
              FROM jsonb_to_recordset(CAST(:rows AS jsonb)) AS x(id uuid, job_id uuid, ext text, url text, apply text,
                   fp text, method text, lh text, dh text, updated timestamptz, etag text, lm text, status text)
            ON CONFLICT DO NOTHING"""), {"s": source_id, "c": plan.company_id, "now": now, "rows": _rows(memberships)})
        await _next_verification(conn, [m["id"] for m in memberships], now, plan.verification_interval_s)
    modified = [{"id": str(c.membership_id), "lh": c.obs.listing_hash, "dh": c.description_hash, "etag": c.etag,
                 "lm": c.last_modified, "updated": _iso(c.obs.item.get("updated_at")),
                 "url": c.obs.keys.get("canonical_url"), "apply": c.obs.keys.get("apply_url")}
                for c in captures if c.kind == "modified"]
    if modified:
        await conn.execute(text("""
            UPDATE source_jobs m
               SET listing_hash = x.lh, description_hash = x.dh, etag = x.etag, http_last_modified = x.lm,
                   source_updated_at = coalesce(x.updated, m.source_updated_at),
                   canonical_job_url = coalesce(x.url, m.canonical_job_url),
                   application_url = coalesce(x.apply, m.application_url),
                   last_seen_at = :now, last_verified_at = :now, updated_at = :now
              FROM jsonb_to_recordset(CAST(:rows AS jsonb)) AS x(id uuid, lh text, dh text, etag text, lm text,
                   updated timestamptz, url text, apply text)
             WHERE m.id = x.id"""), {"now": now, "rows": _rows(modified)})
        await _next_verification(conn, [m["id"] for m in modified], now, plan.verification_interval_s)
    refreshed = [{"id": str(r.obs.membership.id), "dh": r.description_hash or None, "etag": r.etag,
                  "lm": r.last_modified, "updated": _iso(r.obs.item.get("updated_at")), "verified": r.verified,
                  "url": r.obs.keys.get("canonical_url"), "apply": r.obs.keys.get("apply_url")}
                 for r in chunk.refreshed if r.obs.membership]
    if refreshed:
        await conn.execute(text("""
            UPDATE source_jobs m
               SET source_updated_at = coalesce(x.updated, m.source_updated_at),
                   description_hash = coalesce(x.dh, m.description_hash),
                   etag = coalesce(x.etag, m.etag), http_last_modified = coalesce(x.lm, m.http_last_modified),
                   canonical_job_url = coalesce(x.url, m.canonical_job_url),
                   application_url = coalesce(x.apply, m.application_url),
                   last_verified_at = CASE WHEN x.verified THEN :now ELSE m.last_verified_at END,
                   last_seen_at = :now, updated_at = :now
              FROM jsonb_to_recordset(CAST(:rows AS jsonb)) AS x(id uuid, dh text, etag text, lm text,
                   updated timestamptz, verified boolean, url text, apply text)
             WHERE m.id = x.id"""), {"now": now, "rows": _rows(refreshed)})
        await _next_verification(conn, [r["id"] for r in refreshed if r["verified"]], now,
                                 plan.verification_interval_s)
    raw_ids = await _write_snapshots(conn, plan, captures)
    if superseded:
        await conn.execute(text("UPDATE raw_jobs SET processing_status = 'superseded' "
                                "WHERE id = ANY(CAST(:ids AS bigint[])) AND processing_status = 'pending'"),
                           {"ids": superseded})
    events = [_event(c, plan.run_id, source_id) for c in captures]
    if events:
        await conn.execute(text("""
            INSERT INTO job_events (job_id, source_job_id, source_id, run_id, event_type, new_status, changed_fields,
                                    event_evidence)
            SELECT x.job_id, x.source_job_id, x.source_id, x.run_id, x.event_type, x.new_status, x.changed_fields,
                   x.evidence
              FROM jsonb_to_recordset(CAST(:rows AS jsonb)) AS x(job_id uuid, source_job_id uuid, source_id uuid,
                   run_id bigint, event_type text, new_status text, changed_fields jsonb, evidence jsonb)
            ON CONFLICT ((event_evidence ->> 'dedupe_key')) DO NOTHING"""), {"rows": _rows(events)})
    created = await _create_enrichment_tasks(conn, plan, captures, raw_ids)
    if stale_jobs | touched:
        await conn.execute(text("""
            UPDATE jobs SET last_seen_at = :now,
                   updated_at = CASE WHEN id = ANY(CAST(:touched AS uuid[])) THEN :now ELSE updated_at END
             WHERE id = ANY(CAST(:ids AS uuid[]))
               AND (id = ANY(CAST(:touched AS uuid[])) OR last_seen_at < :cutoff)"""),
                           {"now": now, "cutoff": cutoff, "ids": sorted(stale_jobs | touched),
                            "touched": sorted(touched)})
    still = [str(o.membership.id) for o in chunk.unchanged if o.membership is not None
             and (o.membership.last_seen_at is None or o.membership.last_seen_at < cutoff)]
    if still:  # last_seen_at granularity (Requirement 34.8); expiration never reads it (Requirement 25.11)
        await conn.execute(text("UPDATE source_jobs SET last_seen_at = :now "
                                "WHERE id = ANY(CAST(:ids AS uuid[])) AND last_seen_at < :cutoff"),
                           {"now": now, "cutoff": cutoff, "ids": still})
    if plan.coverage == "complete":
        await _write_scan_items(conn, plan, chunk)
    return created


async def _next_verification(conn: AsyncConnection, ids: list[str], now: datetime, interval_s: float) -> None:
    """A description just read or verified is due again one verification interval later (Requirement 26.1)."""
    if ids:
        await conn.execute(text("UPDATE source_jobs SET next_verification_at = :at WHERE id = ANY(CAST(:ids AS uuid[]))"),
                           {"at": now + timedelta(seconds=interval_s), "ids": ids})


async def _write_snapshots(conn: AsyncConnection, plan: ScanPlan, captures: list[Capture]) -> dict[str, int]:
    """Insert raw snapshots, or reuse a job's earlier snapshot of the same content (design.md section 9,
    Snapshot rules). Returns raw_jobs ids by job id."""
    if not captures:
        return {}
    rows = [{"job_id": str(c.job_id), "sj": str(c.membership_id), "title": c.obs.item.get("title"),
             "body": c.description_text,
             "content": (c.description_markup or "")[: plan.max_raw_content_chars] or None,
             "meta": {"listing": c.obs.item, "page": c.obs.page_number, "etag": c.etag,
                      "last_modified": c.last_modified, "capture": c.kind, "signal": c.obs.evidence.get("signal")},
             "hash": c.content_hash} for c in captures]
    # A snapshot captured again by a later run becomes the latest one and returns to pending; the same
    # run writing it twice (a retried chunk) leaves it unchanged.
    result = await conn.execute(text("""
        INSERT INTO raw_jobs (company_id, source_id, source_job_id, job_id, run_id, raw_title, raw_description,
                              raw_content, source_metadata, content_hash, processing_status, captured_at)
        SELECT :c, :s, x.sj, x.job_id, :run, x.title, x.body, x.content, x.meta, x.hash, 'pending', :now
          FROM jsonb_to_recordset(CAST(:rows AS jsonb)) AS x(job_id uuid, sj uuid, title text, body text,
               content text, meta jsonb, hash text)
        ON CONFLICT (job_id, content_hash) DO UPDATE
           SET captured_at = GREATEST(raw_jobs.captured_at, EXCLUDED.captured_at), run_id = EXCLUDED.run_id,
               processing_status = CASE
                   WHEN raw_jobs.run_id = EXCLUDED.run_id OR raw_jobs.processing_status IN ('pending', 'processing')
                   THEN raw_jobs.processing_status ELSE 'pending' END
     RETURNING id, job_id"""), {"c": plan.company_id, "s": plan.source["id"], "run": plan.run_id,
                                "now": plan.observed_at, "rows": _rows(rows)})
    return {str(r.job_id): int(r.id) for r in result}


async def _create_enrichment_tasks(conn: AsyncConnection, plan: ScanPlan, captures: list[Capture],
                                   raw_ids: dict[str, int]) -> int:
    """One enrichment task per new or modified snapshot (Requirement 30.1), keyed
    ``enrich:<raw_job_id>:<pipeline_version>:<origin_run_id>``. ``ux_tasks_enrichment_open`` keeps at most one
    open task per snapshot (Requirement 30.11)."""
    rows = [{"raw": raw_ids[str(c.job_id)], "key": f"enrich:{raw_ids[str(c.job_id)]}:{PIPELINE_VERSION}:{plan.run_id}",
             "payload": {"origin_run_id": plan.run_id, "capture": c.kind, "job_id": str(c.job_id)}}
            for c in captures if c.kind in ENRICHED_KINDS and str(c.job_id) in raw_ids]
    if not rows:
        return 0
    result = await conn.execute(text("""
        INSERT INTO agent_tasks (source_id, raw_job_id, task_type, task_priority, execution_payload,
                                 pipeline_version, idempotency_key)
        SELECT :s, x.raw, 'llm_enrichment', :p, x.payload, :pv, x.key
          FROM jsonb_to_recordset(CAST(:rows AS jsonb)) AS x(raw bigint, key text, payload jsonb)
        ON CONFLICT DO NOTHING
     RETURNING id"""), {"s": plan.source["id"], "p": int(plan.source["priority"]), "pv": PIPELINE_VERSION,
                        "rows": _rows(rows)})
    created = len(result.all())
    if created:  # enrichment workers wake at commit
        await conn.execute(text("SELECT pg_notify('jm_tasks', 'enrichment')"))
    return created


async def _write_scan_items(conn: AsyncConnection, plan: ScanPlan, chunk: Chunk) -> None:
    status = {"new": "new", "linked": "linked", "review": "review", "modified": "matched"}
    items = [_scan_item(c.obs, c.membership_id, status[c.kind]) for c in chunk.captures]
    items += [_scan_item(o, o.membership.id if o.membership else None, "matched") for o in chunk.unchanged]
    items += [_scan_item(r.obs, r.obs.membership.id if r.obs.membership else None, "matched")
              for r in chunk.refreshed]
    if not items:
        return
    await conn.execute(text("""
        INSERT INTO scan_items (run_id, source_id, source_job_id, occurrence_key, external_job_id, listing_title,
                                listing_url, listing_hash, listing_metadata, page_number, observed_at,
                                matching_status)
        SELECT :run, :s, x.sj, x.key, x.ext, x.title, x.url, x.lh, x.meta, x.page, :now, x.status
          FROM jsonb_to_recordset(CAST(:rows AS jsonb)) AS x(sj uuid, key text, ext text, title text, url text,
               lh text, meta jsonb, page int, status text)
        ON CONFLICT (run_id, occurrence_key) DO NOTHING"""),
                       {"run": plan.run_id, "s": plan.source["id"], "now": plan.observed_at, "rows": _rows(items)})


def chunks_of(plan: ScanPlan) -> list[Chunk]:
    """Split the plan into chunks of at most ``chunk_rows`` listings. There is always at least one chunk."""
    size = max(1, plan.chunk_rows)
    rows: list[tuple[str, Any]] = ([("c", c) for c in plan.captures] + [("r", r) for r in plan.refreshed]
                                   + [("u", u) for u in plan.unchanged])
    chunks: list[Chunk] = []
    for start in range(0, len(rows), size):
        chunk = Chunk()
        for kind, row in rows[start:start + size]:
            {"c": chunk.captures, "r": chunk.refreshed, "u": chunk.unchanged}[kind].append(row)
        chunks.append(chunk)
    return chunks or [Chunk()]


async def _finish(conn: AsyncConnection, lease: Lease, plan: ScanPlan, payload: dict[str, Any], created: int,
                  failure: Failure | None) -> dict[str, Any]:
    metrics = dict(plan.run_fields.get("performance_metrics") or {})
    metrics["enrichment_tasks_created"] = created
    if failure is not None and failure.mode == "carry_over":
        outcomes = await resolve_occurrences(conn, task_id=lease.task_id, source_id=plan.source["id"],
                                             payload=payload, performed=set(), priority=int(plan.source["priority"]))
        metrics["occurrences"] = outcomes
        fields = {**plan.run_fields, "performance_metrics": metrics,
                  "error_details": {"reason": failure.message, "follow_up_task_id": outcomes["follow_up_task_id"]}}
        await complete_task(conn, lease, run_status=failure.run_status, run_fields=fields)
        return {"enrichment_tasks": created, "occurrences": outcomes, "run_status": failure.run_status,
                "task_status": "completed"}
    if failure is not None:
        fields = {**plan.run_fields, "performance_metrics": metrics}
        task_status = await fail_in(conn, lease, failure.message, retryable=failure.retryable, run_fields=fields,
                                    run_status=failure.run_status)
        return {"enrichment_tasks": created, "run_status": failure.run_status, "task_status": task_status}
    source = plan.source
    last_run = {"run_id": plan.run_id, "observed": plan.run_fields.get("observed_job_count"),
                "new": plan.run_fields.get("new_jobs_count"), "modified": plan.run_fields.get("modified_jobs_count"),
                "unchanged": plan.run_fields.get("unchanged_jobs_count"), "coverage": plan.coverage}
    await conn.execute(text("""
        UPDATE career_sources
           SET last_success_at = :now,
               last_full_scan_at = CASE WHEN CAST(:complete AS boolean) THEN :now ELSE last_full_scan_at END,
               previous_checkpoint = coalesce(previous_checkpoint, '{}'::jsonb) || CAST(:cp AS jsonb),
               scan_statistics = coalesce(scan_statistics, '{}'::jsonb) || CAST(:st AS jsonb),
               updated_at = clock_timestamp()
         WHERE id = :s"""), {"now": plan.observed_at, "complete": plan.validated_complete, "s": source["id"],
                             "cp": _rows(plan.checkpoint),
                             "st": _rows({"last_run": last_run, "consecutive_failures": 0, "backoff_until_epoch": None,
                                          **plan.statistics})})
    if plan.sorting_drift is not None:  # the Source is read completely until its sorting is verified again
        await conn.execute(text("""
            UPDATE career_sources
               SET sorting_verified = false,
                   scan_statistics = coalesce(scan_statistics, '{}'::jsonb) || jsonb_build_object('sorting_drift',
                                     CAST(:d AS jsonb))
             WHERE id = :s"""), {"d": _rows(plan.sorting_drift), "s": source["id"]})
    expired_total = 0
    if plan.closures:
        expired = await expire_explicitly(conn, source_id=source["id"], run_id=plan.run_id, now=plan.observed_at,
                                          memberships=[m for m, _ in plan.closures],
                                          evidence={"signal": "source_reported_deletion"})
        metrics["explicit_closures"] = len(expired)
        expired_total += len(expired)
    if plan.reconcile is not None:  # lifecycle transitions of the validated run (Requirements 25.2 to 25.10)
        lifecycle = await reconcile(conn, plan.reconcile, source_id=source["id"], run_id=plan.run_id,
                                    now=plan.observed_at)
        metrics["lifecycle"] = lifecycle
        expired_total += lifecycle["expired"]
        plan.run_fields.update(missing_jobs_count=lifecycle["missing"], reopened_jobs_count=lifecycle["reopened"])
    if expired_total:
        plan.run_fields["expired_jobs_count"] = expired_total
    if plan.queue_expiration_verification:  # Requirement 25.6: no absence; an expiration verification follows
        await upsert_waiting_task(conn, source_id=source["id"], operations=["verify_expiration"], origin="system",
                                  priority=int(source["priority"]), idempotency_key=f"verify-expiration:{plan.run_id}")
    await store_entries(conn, source["id"], int(source["configuration_version"]), plan.cache_entries,
                        plan.page_cache_ttl_s)
    outcomes = await resolve_occurrences(conn, task_id=lease.task_id, source_id=source["id"], payload=payload,
                                         performed=plan.performed, priority=int(source["priority"]))
    metrics["occurrences"] = outcomes
    status = "extracted_pending_enrichment" if created else "fully_processed"
    await complete_task(conn, lease, run_status=status, run_fields={**plan.run_fields, "performance_metrics": metrics})
    return {"enrichment_tasks": created, "occurrences": outcomes, "run_status": status, "task_status": "completed"}


async def persist_scan(engine: AsyncEngine, lease: Lease, plan: ScanPlan, *, payload: dict[str, Any],
                       failure: Failure | None = None,
                       committing: Callable[[bool], None] | None = None) -> dict[str, Any]:
    """Write the scan in fenced chunks.

    Without ``failure`` the final chunk also writes the checkpoint, the Occurrence outcomes and the task
    completion. With ``failure`` (a partial scan) the final chunk records the outcome and returns the task to
    the queue instead, so nothing advances (Requirement 24.5). ``committing`` is told when a fenced
    transaction is open, so that the heartbeat skips the task only while its row is locked.
    """
    chunks = chunks_of(plan)
    created = 0
    result: dict[str, Any] = {}
    for index, chunk in enumerate(chunks):
        final = index == len(chunks) - 1
        if committing is not None:
            committing(True)
        try:
            async with fenced(engine, lease) as conn:
                created += await _write_chunk(conn, plan, chunk, final=final)
                if final:
                    result = await _finish(conn, lease, plan, payload, created, failure)
        finally:
            if committing is not None:
                committing(False)
    return result
