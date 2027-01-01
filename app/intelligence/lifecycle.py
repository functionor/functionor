"""Membership and job lifecycle writes that need proof (design.md section 9, Reconciler; Requirement 25).

This module holds the explicit-closure path that Type 4 synchronization needs (Requirement 15.3): a Source
that reports a job as deleted or closed expires that Source's membership directly, with event evidence
``{"closure": "explicit", ...}``. The job's global status is then derived from all of its memberships
(Requirement 25.7). Absence counting from validated complete scans is added by the Reconciler (task 17).

Callers run inside a fenced transaction and have already locked the affected ``jobs`` rows by id
(design decision D-13).
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from app.intelligence.fingerprints import sha256

# The job's global status from its memberships: active if any membership is active, else missing if any is
# missing, else expired. A job in review, or one merged into another job, is left alone.
DERIVE_JOB_STATUS = """
    UPDATE jobs j
       SET status = d.status,
           closed_at = CASE WHEN d.status = 'expired' THEN coalesce(j.closed_at, :now) ELSE NULL END,
           updated_at = :now
      FROM (SELECT m.job_id,
                   CASE WHEN bool_or(m.status = 'active') THEN 'active'
                        WHEN bool_or(m.status = 'missing') THEN 'missing'
                        ELSE 'expired' END AS status
              FROM source_jobs m
             WHERE m.job_id = ANY(CAST(:jobs AS uuid[])) AND m.status <> 'review'
             GROUP BY m.job_id) AS d
     WHERE j.id = d.job_id AND j.status <> 'review' AND j.merged_into_job_id IS NULL AND j.status <> d.status
 RETURNING j.id, d.status"""


async def derive_job_status(conn: AsyncConnection, job_ids: list[str], now: datetime) -> dict[str, str]:
    """Recompute the global status of ``job_ids``; returns the jobs whose status changed."""
    if not job_ids:
        return {}
    rows = await conn.execute(text(DERIVE_JOB_STATUS), {"jobs": sorted(set(job_ids)), "now": now})
    return {str(r[0]): r[1] for r in rows}


async def expire_explicitly(conn: AsyncConnection, *, source_id: uuid.UUID, run_id: int, now: datetime,
                            memberships: list[uuid.UUID], evidence: dict[str, Any]) -> list[dict[str, Any]]:
    """Expire the given memberships of ``source_id`` on explicit closure information. Memberships that are
    already expired, or in review, are not changed. Returns the expired memberships with their old status."""
    if not memberships:
        return []
    rows = (await conn.execute(text("""
        WITH target AS (
            SELECT id, job_id, status FROM source_jobs
             WHERE id = ANY(CAST(:ids AS uuid[])) AND source_id = :s AND status IN ('active', 'missing')
             ORDER BY id FOR UPDATE)
        UPDATE source_jobs m
           SET status = 'expired', expiration_at = :now, updated_at = :now
          FROM target t
         WHERE m.id = t.id
     RETURNING m.id, m.job_id, t.status AS previous_status"""),
        {"ids": [str(m) for m in memberships], "s": source_id, "now": now})).mappings().all()
    if not rows:
        return []
    events = [{"job_id": str(r["job_id"]), "source_job_id": str(r["id"]), "previous": r["previous_status"],
               "evidence": {**evidence, "closure": "explicit",
                            "dedupe_key": sha256(f"expired|{r['id']}|{run_id}|expired")}} for r in rows]
    await conn.execute(text("""
        INSERT INTO job_events (job_id, source_job_id, source_id, run_id, event_type, previous_status, new_status,
                                event_evidence)
        SELECT x.job_id, x.source_job_id, :s, :run, 'expired', x.previous, 'expired', x.evidence
          FROM jsonb_to_recordset(CAST(:rows AS jsonb)) AS x(job_id uuid, source_job_id uuid, previous text,
               evidence jsonb)
        ON CONFLICT ((event_evidence ->> 'dedupe_key')) DO NOTHING"""),
        {"s": source_id, "run": run_id, "rows": json.dumps(events)})
    await derive_job_status(conn, [str(r["job_id"]) for r in rows], now)
    return [dict(r) for r in rows]


# --------------------------------------------------------------------------- the Reconciler (task 17.2)


@dataclass
class ReconcilePlan:
    """What a validated run proves about this Source's memberships (design.md section 9, Reconciler).

    ``observed``: memberships seen in the run; a missing one is restored and an expired one reopened (any
    validated run proves presence). ``absent``: memberships not seen in a validated complete run; each counts
    one absence, at most once per run (Requirement 25.4). ``group_reviews``: fingerprint groups that shrank; they
    go to review and count no absence.
    """

    observed: list[Any] = field(default_factory=list)
    absent: list[Any] = field(default_factory=list)
    group_reviews: list[Any] = field(default_factory=list)
    missing_threshold: int = 2
    apply_absence: bool = False

    def job_ids(self) -> set[str]:
        """The jobs this plan can change, locked by id before any other business row (decision D-13)."""
        changed = [m for m in self.observed if m.status in ("missing", "expired")]
        if self.apply_absence:
            changed += [m for m in self.absent if m.status in ("active", "missing")]
        changed += [m for g in self.group_reviews for m in g.members]
        return {str(m.job_id) for m in changed}


def _events(rows: list[Any], kind: str, run_id: int) -> list[dict[str, Any]]:
    return [{"job_id": str(r["job_id"]), "source_job_id": str(r["id"]), "previous": r["previous_status"],
             "new": r["new_status"], "evidence": {"dedupe_key": sha256(f"{kind}|{r['id']}|{run_id}|{r['new_status']}"),
                                                  "run_id": run_id, **(r.get("evidence") or {})}, "type": kind}
            for r in rows]


async def _insert_events(conn: AsyncConnection, source_id: uuid.UUID, run_id: int,
                         events: list[dict[str, Any]]) -> None:
    if not events:
        return
    await conn.execute(text("""
        INSERT INTO job_events (job_id, source_job_id, source_id, run_id, event_type, previous_status, new_status,
                                event_evidence)
        SELECT x.job_id, x.source_job_id, :s, :run, x.type, x.previous, x.new, x.evidence
          FROM jsonb_to_recordset(CAST(:rows AS jsonb)) AS x(job_id uuid, source_job_id uuid, type text, previous text,
               new text, evidence jsonb)
        ON CONFLICT ((event_evidence ->> 'dedupe_key')) DO NOTHING"""),
        {"s": source_id, "run": run_id, "rows": json.dumps(events, default=str)})


async def reconcile(conn: AsyncConnection, plan: ReconcilePlan, *, source_id: uuid.UUID, run_id: int,
                    now: datetime) -> dict[str, int]:
    """Apply the lifecycle transitions of a validated run in the caller's fenced transaction. Absence is decided
    only from the run's observed identities, never from ``last_seen_at`` (Requirement 25.11)."""
    counts = {"restored": 0, "reopened": 0, "missing": 0, "expired": 0, "review": 0}
    touched: set[str] = set()
    back = [str(m.id) for m in plan.observed if m.status in ("missing", "expired")]
    if back:
        rows = (await conn.execute(text("""
            WITH target AS (SELECT id, status FROM source_jobs WHERE id = ANY(CAST(:ids AS uuid[]))
                              AND status IN ('missing', 'expired') ORDER BY id FOR UPDATE)
            UPDATE source_jobs m SET status = 'active', consecutive_missing_count = 0, expiration_at = NULL,
                   last_seen_at = :now, updated_at = :now
              FROM target t WHERE m.id = t.id
         RETURNING m.id, m.job_id, t.status AS previous_status, 'active' AS new_status"""),
            {"ids": back, "now": now})).mappings().all()
        restored = [dict(r) for r in rows if r["previous_status"] == "missing"]
        reopened = [dict(r) for r in rows if r["previous_status"] == "expired"]
        await _insert_events(conn, source_id, run_id, _events(restored, "restored", run_id)
                             + _events(reopened, "reopened", run_id))
        if reopened:
            await conn.execute(text("UPDATE jobs SET reopened_at = :now, last_seen_at = :now, updated_at = :now "
                                    "WHERE id = ANY(CAST(:ids AS uuid[]))"),
                               {"now": now, "ids": sorted({str(r["job_id"]) for r in reopened})})
        counts.update(restored=len(restored), reopened=len(reopened))
        touched |= {str(r["job_id"]) for r in rows}
    absent = [str(m.id) for m in plan.absent if m.status in ("active", "missing")] if plan.apply_absence else []
    if absent:
        rows = (await conn.execute(text("""
            WITH target AS (SELECT id, status FROM source_jobs WHERE id = ANY(CAST(:ids AS uuid[]))
                              AND status IN ('active', 'missing')
                              AND last_absence_run_id IS DISTINCT FROM :run ORDER BY id FOR UPDATE)
            UPDATE source_jobs m
               SET consecutive_missing_count = m.consecutive_missing_count + 1, last_absence_run_id = :run,
                   status = CASE WHEN m.consecutive_missing_count + 1 >= :threshold THEN 'expired' ELSE 'missing' END,
                   expiration_at = CASE WHEN m.consecutive_missing_count + 1 >= :threshold THEN :now
                                        ELSE m.expiration_at END,
                   updated_at = :now
              FROM target t WHERE m.id = t.id
         RETURNING m.id, m.job_id, t.status AS previous_status, m.status AS new_status,
                   m.consecutive_missing_count AS absences"""),
            {"ids": absent, "run": run_id, "threshold": max(1, plan.missing_threshold), "now": now})
        ).mappings().all()
        missing = [dict(r, evidence={"absences": r["absences"]}) for r in rows if r["new_status"] == "missing"
                   and r["previous_status"] != "missing"]
        expired = [dict(r, evidence={"absences": r["absences"], "closure": "absence"}) for r in rows
                   if r["new_status"] == "expired"]
        await _insert_events(conn, source_id, run_id, _events(missing, "missing", run_id)
                             + _events(expired, "expired", run_id))
        counts.update(missing=len(missing), expired=len(expired))
        touched |= {str(r["job_id"]) for r in rows}
    if plan.group_reviews:
        counts["review"] = await put_in_review(conn, plan.group_reviews, source_id=source_id, run_id=run_id, now=now)
        touched |= {str(m.job_id) for g in plan.group_reviews for m in g.members}
    await derive_job_status(conn, sorted(touched), now)
    return counts


async def put_in_review(conn: AsyncConnection, groups: list[Any], *, source_id: uuid.UUID, run_id: int,
                        now: datetime) -> int:
    """Memberships of a shrunken fingerprint group go to review, with their jobs, and a REVIEW event each."""
    rows: list[dict[str, Any]] = []
    for group in groups:
        found = (await conn.execute(text("""
            WITH target AS (SELECT id, status FROM source_jobs WHERE id = ANY(CAST(:ids AS uuid[]))
                              AND status IN ('active', 'missing') ORDER BY id FOR UPDATE)
            UPDATE source_jobs m SET status = 'review', updated_at = :now FROM target t WHERE m.id = t.id
         RETURNING m.id, m.job_id, t.status AS previous_status, 'review' AS new_status"""),
            {"ids": [str(m.id) for m in group.members], "now": now})).mappings().all()
        rows += [dict(r, evidence={"reason": "fingerprint_group_decreased", "fingerprint": group.fingerprint,
                                   "stored": len(group.members), "observed": group.observed}) for r in found]
    if rows:
        # The review key leaves the run out, so a group that stays ambiguous records one event.
        events = [{**e, "evidence": {**e["evidence"], "dedupe_key": sha256(f"review|{e['source_job_id']}|group")}}
                  for e in _events(rows, "review", run_id)]
        await _insert_events(conn, source_id, run_id, events)
        await conn.execute(text("""
            UPDATE jobs j SET status = 'review', updated_at = :now
             WHERE j.id = ANY(CAST(:ids AS uuid[])) AND j.merged_into_job_id IS NULL
               AND NOT EXISTS (SELECT 1 FROM source_jobs m WHERE m.job_id = j.id AND m.status IN ('active', 'missing'))"""),
            {"now": now, "ids": sorted({str(r["job_id"]) for r in rows})})
    return len(rows)
