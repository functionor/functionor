# Design Document

## Overview

This document describes how the job monitoring framework in `requirements.md` will be built. It covers the process model, the component design, all 19 database tables, the correctness properties that the tests must prove, the risks and their mitigations, the research findings, and the decisions that still need the user's approval.

The framework is one Python 3.12 codebase with four entry points: `api`, `manager`, `worker` and `reporting`. All of them share one PostgreSQL 16 database, which acts as the system of record, the task queue, the coordination layer (advisory locks, leases, `LISTEN/NOTIFY`) and the budget ledger. No other infrastructure is used.

The design rests on six rules. Each rule is stated here once and referenced by later sections.

1. **PostgreSQL is the only coordination point.** Every limit that must hold across processes or servers (worker count, browser sessions, LLM budget, domain rate) is enforced by a database transaction, not by process memory.
2. **No network I/O inside a transaction.** Workers do all HTTP, browser and LLM work first and then write the results in one short, fenced transaction.
3. **Leases are the only proof of task ownership.** In-memory worker state is advisory. A worker whose lease is not valid at commit time, checked with `clock_timestamp()`, writes nothing.
4. **Every write is idempotent.** Unique constraints and deterministic keys make retries, duplicate deliveries and brief overlaps of two manager leaders harmless.
5. **Expiration needs proof.** Only a validated complete reconciliation or explicit closure information can change a job's absence state.
6. **Pull-based allocation with central limits.** Workers take work from the queue through the Allocator. The Manager_Agent controls what becomes due and how much may run, and recovers what fails.

Labels used in this document:
- **[Documented]** marks behaviour confirmed from official documentation (sources are in Research Findings).
- **[Site-specific]** marks behaviour observed on some websites that is not guaranteed.
- Decisions that were pending are recorded with their outcomes in the Decisions section. All were approved in the final approval.

## Architecture

### Process model and entry points

| Entry point | Role | Instances | Main loops |
|---|---|---|---|
| `api` | FastAPI REST service | 1 or more, stateless | HTTP request handling |
| `manager` | Manager_Agent leader or standby | 1 active, 0 or more standby | leader election, scheduler tick (5 s), recovery sweep (15 s), progress snapshot (60 s), config watch |
| `worker` | Worker_Runtime hosting monitoring Worker_Agents and Enrichment_Workers | 1 or more per server | allocator tick, heartbeat batch (30 s), resource sampling (5 s) |
| `reporting` | CEO_Agent | 1 | report scheduler (hourly check), on-demand reports |

All four entry points can run on one EC2 instance, either as Docker Compose services or as processes started by the `app` CLI (`app api`, `app manager`, `app worker`, `app reporting`). A worker process runs monitoring workers, Enrichment_Workers or both, selected with `--pools monitoring,enrichment`.

On the 4 vCPU target, the starting point is two `worker` processes. HTML and JSON parsing runs in a small thread pool, because lxml releases the GIL while parsing, so CPU work does not block the event loop. Phase 21 measures and tunes this layout.

### Component overview

```mermaid
flowchart TB
  subgraph API[api process]
    REST[REST routers] --> SVC[Application services]
  end
  subgraph MGR[manager process]
    LE[Leader election] --> SCH[Scheduler]
    LE --> REC[Recovery sweeper]
    LE --> PRG[Progress snapshot writer]
    LE --> BRS[Budget reservation sweeper]
    CFGW[Config watcher]
  end
  subgraph WRK[worker process]
    ALC[Allocator] --> POOL[Worker pool]
    ASC[Autoscaler] --> POOL
    RES[Resource sampler] --> ASC
    POOL --> WA[Worker_Agent x N]
    WA --> EXT[Extraction_Engine]
    EXT --> ADP[Platform_Adapters]
    EXT --> HL[Host_Limiter]
    EXT --> UG[URL_Guard]
    WA --> IDM[Identity_Matcher]
    WA --> CHD[Change_Detector]
    WA --> RCN[Reconciler]
    WA --> PER[Persistence: fenced commit]
    EPOOL[Enrichment pool] --> ENR[Enrichment_Service]
    ENR --> BG[Budget_Guard]
    ENR --> PROV[LLM_Provider: mock or OpenAI]
  end
  subgraph REP[reporting process]
    CEO[CEO_Agent report builder]
  end
  DB[(PostgreSQL 16)]
  SVC --> DB
  SCH --> DB
  REC --> DB
  PRG --> DB
  ALC --> DB
  PER --> DB
  ENR --> DB
  CEO --> DB
  CFG[[website_extraction_config.json<br/>llm_output_config.json]] --> WA
  CFG --> ENR
```

### CEO, manager and worker interaction

The workers report to the manager through the queue. A finished task changes its `agent_tasks` row and its `runs` row. The manager aggregates these rows into progress snapshots, which are stored as `management_reports` rows of type `manager_progress`. The CEO reads those snapshots and the base tables, then writes its periodic reports. The CEO has no write access to `agent_tasks` (enforced by its database role, see Security Architecture).

```mermaid
sequenceDiagram
  participant API as API (admin)
  participant M as Manager_Agent (leader)
  participant DB as PostgreSQL
  participant A as Allocator (in Worker_Runtime)
  participant W as Worker_Agent
  participant E as Enrichment_Worker
  participant C as CEO_Agent
  API->>DB: register company, Source, reminder
  M->>DB: scheduler tick: due reminders -> waiting task (one txn)
  M-->>A: NOTIFY jm_tasks
  A->>A: pick Available worker or create one (within limits)
  A->>DB: claim batch (advisory xact lock, SKIP LOCKED, new lease + run rows)
  A->>W: hand task + lease
  W->>W: fetch listings, match, diff, fetch descriptions (no txn)
  W->>DB: heartbeat every 30 s (lease renew)
  W->>DB: fenced commit: raw_jobs, jobs, events, enrichment tasks, checkpoint, task done
  W->>W: reset state, back to Available
  E->>DB: claim enrichment batch, reserve budget
  E->>E: call LLM_Provider (no txn)
  E->>DB: store validated versions per item, release or settle budget
  M->>DB: recovery sweep: expired leases -> lost runs, requeue
  M->>DB: progress snapshot (management_reports: manager_progress)
  C->>DB: read snapshots and tables, write daily/weekly/monthly reports
```

### Key design decisions

| ID | Decision | Reason | Requirement |
|---|---|---|---|
| D-1 | Allocation is pull-based. The Allocator in each Worker_Runtime claims tasks for its own Available workers, inside a transaction that enforces the global limits. The leader Manager_Agent decides what is due, sends wake-up signals and recovers failures. | Without a worker registry, a central process cannot address workers in other processes. Pull-based claims keep the global limit exact and need no extra table. | 4, 5, 7 |
| D-2 | Global limits are checked in the claim transaction, under a transaction-level advisory lock per capacity pool (monitoring, browser, enrichment). | It is exact across servers, the lock is held for milliseconds and is released automatically. | 7.1, 9 |
| D-3 | One running and one waiting source-level task per Source, enforced by two partial unique indexes. The waiting task carries a list of Occurrences and operations. | Gives "at most one follow-up" and lossless consolidation. | 4.4, 28 |
| D-4 | Lease fencing in every write transaction (owner, token, attempt, running status, `clock_timestamp()` expiry). | A stale worker cannot commit, even before the task is reclaimed. | 35 |
| D-5 | Manager leadership uses a session-level advisory lock, and all manager writes are idempotent. | A failover gap or brief overlap cannot corrupt state. | 3 |
| D-6 | Budget reservation rows in `llm_calls` (`reserved` status), checked under an advisory lock. | Overspending is prevented across all processes. | 32 |
| D-7 | Results of large scans are written in fenced chunks. The checkpoint, absence updates and task completion are written only in the final chunk. | Keeps each transaction short and makes retries safe through idempotent upserts. | 24.4, 34.4 |
| D-8 | The provider API host (for example `api.openai.com`) has its own `host_limits` row. | 429 backoff state for the provider is shared by all processes with no new table. | 17.6, 31 |
| D-9 | Progress from manager to CEO travels as `management_reports` rows of type `manager_progress`. | Uses an existing table and keeps the CEO read-only toward operations. | 2, 4.8 |
| D-10 | Enumerations are `TEXT` columns with `CHECK` constraints instead of PostgreSQL enum types. | Easier migrations. | 33.6 |
| D-11 | A job that returns to content it had before reuses its earlier `raw_jobs` row, which becomes the latest snapshot again. The version already produced for that snapshot is reused without a new LLM call. | One snapshot per content hash (Requirement 34.6), the current version follows the current content, and no budget is spent on a description that was already processed. | 30.3, 31.11, 33.9, 34.6 |
| D-12 | Every monitoring task in `running` status counts against `max_agents`, including one whose lease has expired but has not been recovered yet. | The limit holds even while a stalled worker is still executing. Capacity comes back within one recovery sweep (15 s). | 7.1 |
| D-13 | Every transaction takes row locks in one order: tasks, then the Source, then jobs by id, then other business rows. | Prevents deadlocks between monitoring commits, enrichment commits and jobs listed by several Sources. | 34.4, 35.5 |
| D-14 | A listing is compared only with its own Source membership's stored hashes. | A job listed by two Sources with slightly different text does not create events on every scan. | 22.7, 23.1 |

### Deployment architecture

```mermaid
flowchart LR
  subgraph EC2[EC2 c6a.xlarge target: 4 vCPU, 8 GiB]
    direction TB
    A1[api :8000]
    M1[manager leader]
    M2[manager standby, optional]
    W1[worker #1: monitoring + enrichment]
    W2[worker #2: monitoring]
    R1[reporting]
    PW[Playwright Chromium, max 2 contexts]
    W1 --- PW
  end
  RDS[(PostgreSQL 16, hosted separately)]
  EXT[(Career websites, only when authorized)]
  LLM[(OpenAI API, only when enabled)]
  SCHED[External scheduler, for example EventBridge Scheduler] -->|start/stop instance| EC2
  A1 & M1 & M2 & W1 & W2 & R1 --> RDS
  W1 & W2 --> EXT
  W1 --> LLM
```

Operating modes:

| Mode | Behaviour |
|---|---|
| Continuous | All services run all the time. |
| Scheduled window | An external scheduler starts the instance (for example at 02:00 UTC). On boot, Compose starts all services. The manager runs catch-up for missed reminders. When the configured window ends, the `worker` processes stop claiming and switch to Draining, and after the queue is empty or the drain timeout passes, the instance runs `app shutdown`, which releases leases and stops the instance or signals the scheduler. The window is set in `runtime_settings.operating_window` (`start_local_time`, `duration` default 2 hours, `timezone`, `drain_timeout` default 10 minutes) (Requirement 42.6). Work that is still queued or released at the end of the window resumes when the next window starts. |
| Manual | An operator starts the services and triggers extraction through the API. |
| Drain after work | `app worker --exit-when-idle` exits once no claimable work remains for the idle timeout. |

A stopped server cannot run reminders. All state is in PostgreSQL, so the next start resumes from it: reminders whose time has passed run once as catch-up (see Scheduling and Reminders), released or expired tasks are claimed again, and checkpoints are unchanged because incomplete runs never move them.

Several servers can each run `worker` processes against the same database. They share the queue and every global limit. Only one `manager` leader is active at any time.

## Components and Interfaces

### 1. Manager_Agent leadership

- The `manager` process opens one dedicated connection outside the pool and calls `pg_try_advisory_lock(hashtext('jm:manager_leader'))`. If it returns true, the process becomes leader and keeps that connection open. If it returns false, the process stays standby and retries every `leader_retry_interval` (default 5 s).
- At the start of each tick, the leader checks that the lock connection is still alive by running `SELECT 1` on it. If the check fails, the leader stops all loops, discards its in-memory state and goes back to standby.
- PostgreSQL releases a session-level advisory lock when the session ends [Documented]. When a leader process dies, its session closes and a standby takes over within one retry interval. A half-open TCP connection could keep the lock alive longer, so the deployment guide sets server-side TCP keepalives (`tcp_keepalives_idle`, `tcp_keepalives_interval`, `tcp_keepalives_count`).
- Leadership is an efficiency measure only. Every manager write uses `FOR UPDATE SKIP LOCKED`, compare-and-set or a unique key, so two leaders overlapping for a moment cannot create duplicate tasks, events or reports (Requirement 3.4).

### 2. Task model

`agent_tasks.task_type` values:

| Task type | Class | Operation | Created by |
|---|---|---|---|
| `website_learning` | maintenance | learn | Source registration, API |
| `website_repair` | maintenance | repair | Repair_Service |
| `initial_full_extraction` | scan | initial_full | Onboarding activation |
| `complete_reconciliation` | scan | reconcile | reminder, API |
| `incremental_discovery` | scan | discover | reminder, API |
| `expiration_verification` | scan | verify_expiration | reminder, Reconciler (mass-drop check) |
| `description_verification` | scan | verify_descriptions | reminder |
| `llm_enrichment` | enrichment | enrich | Worker commit |

Every type except `llm_enrichment` is a **source-level task**. A Source has at most one running and at most one waiting (queued or retry_waiting) source-level task, enforced by two partial unique indexes (see Data Models). Enrichment tasks are keyed by `raw_job_id` and are independent of each other.

```mermaid
stateDiagram-v2
  [*] --> queued
  queued --> running: claim (new lease, new run)
  retry_waiting --> running: claim after available_at
  running --> completed: fenced commit
  running --> retry_waiting: retryable failure (backoff + jitter)
  running --> queued: graceful release (no retry counted)
  running --> retry_waiting: lease expired, run marked lost
  running --> failed_permanent: retries exhausted or non-retryable
  queued --> cancelled: Source disabled, merged or superseded
  retry_waiting --> cancelled: merged or superseded
  completed --> [*]
  failed_permanent --> [*]
  cancelled --> [*]
```

If a task must go back to waiting but the Source already has a waiting task, it is **merged** instead. Its Occurrences and operations are added to the waiting task with a union, it is marked `cancelled` with `error_message = 'merged_into:<id>'`, and the waiting task's `retry_count` becomes the larger of the two values.

`execution_payload` structure:

```json
{
  "operations": ["reconcile", "verify_descriptions"],
  "occurrences": [
    {"key": "occ:<reminder_id>:<epoch>", "reminder_id": "…", "operation": "reconcile",
     "occurrence_at": "2026-01-05T02:00:00Z", "missed_count": 0}
  ],
  "origin": "reminder | manual | system",
  "manual_request_id": null,
  "retry_mode": "batch | split | single",
  "merged_from": [123],
  "carry_over_from": 120
}
```

Enrichment tasks carry a smaller payload: `{"origin_run_id": 812, "capture": "new | modified | reopened | reverted"}`. `origin_run_id` is the run whose commit created the task, and the "fully processed" rule uses it (section 10).

**Long runs.** A run that reaches `max_task_duration` (default 2 hours) starts no new work, commits what it has finished through the normal chunked commit and ends with coverage `partial`. Its unsatisfied Occurrences go to a follow-up task (section 3). Descriptions fetched before the stop are already stored with their hashes, so the follow-up run does not fetch them again. A large initial extraction can therefore span several runs without losing work.

### 3. Scheduling and reminders

Reminder states: `scheduled` (waiting for `next_execution_at`), `dispatched` (its Occurrence is attached to a task and not yet resolved) and `paused`.

**Scheduler tick** (leader only, every 5 s, at most 500 reminders per tick). Steps 1 to 4 run in one transaction:

1. `SELECT … FROM reminders WHERE is_active AND status = 'scheduled' AND next_execution_at <= clock_timestamp() ORDER BY next_execution_at FOR UPDATE SKIP LOCKED LIMIT 500`.
2. For each reminder, build the Occurrence: `occurrence_at` is the stored `next_execution_at` (the grid slot, not the current time), `key = occ:<reminder_id>:<epoch(occurrence_at)>`, and `missed_count` is the number of grid slots between `occurrence_at` and now.
3. Group the Occurrences by Source and upsert the Source's waiting task:
   `INSERT INTO agent_tasks (…) VALUES (…) ON CONFLICT (source_id) WHERE task_status IN ('queued','retry_waiting') AND task_type <> 'llm_enrichment' DO UPDATE SET execution_payload = merge(…), task_type = stronger(…), task_priority = GREATEST(…), scheduled_at = LEAST(…)`.
   The merge adds Occurrences and operations as a set union and skips any Occurrence whose `key` is already present. The inserted row carries `idempotency_key = <first occurrence key>`. If that key already exists, the insert raises a unique violation, the tick's transaction rolls back and the next tick retries. This can only happen if the row lock and the status check have both failed.
4. Update each reminder: `status = 'dispatched'`, `last_execution_at = occurrence_at`, `next_execution_at = next_grid_slot_after(now)`.
5. After commit, send `NOTIFY jm_tasks`.

The result is that each Occurrence belongs to exactly one task (Requirement 27.6). The reminder row lock with SKIP LOCKED, the `scheduled` to `dispatched` compare-and-set, the payload key de-duplication and the unique `idempotency_key` each guard against duplicates independently.

**Grid calculation (no drift)**
- Interval schedule: `next = occurrence_at + k × interval`, where `k` is the smallest integer that puts `next` strictly after now. `missed_count = k − 1`.
- Fixed-time schedule: the next instant after now at which the local wall-clock time in the reminder's IANA zone equals `scheduled_local_time` (computed with `zoneinfo`).
  - A local time that does not exist because of a daylight saving gap maps to the first valid instant after the gap.
  - A local time that occurs twice maps to its first occurrence (`fold = 0`).
- Several daily times are stored as several reminder rows. The API can create them in one request.

**Operation compatibility.** One run executes the compatible operations of its task in this order:

| Order | Operation | Satisfied when | Compatible with |
|---|---|---|---|
| 1 | `learn`, `repair` | configuration validated and activated, or rejected and recorded | none (runs alone; other operations carry over) |
| 2 | `initial_full` | complete validated scan and all descriptions fetched | satisfies `discover`, `reconcile`, `verify_descriptions` and `verify_expiration` |
| 3 | `reconcile` | the run has `validated_complete = true` | satisfies `discover` |
| 4 | `discover` | a validated incremental or complete scan | none |
| 5 | `verify_expiration` | every targeted missing job was checked | others |
| 6 | `verify_descriptions` | the scheduled batch of descriptions was fetched and compared | others; never satisfied by a listing scan alone |

Steps 5 and 6 run only if the run still has time left, measured against `max_task_duration` (runtime setting). Anything not performed is carried over.

An `initial_full` operation reads the description of every observed listing, including listings that are unchanged, so it is satisfiable on a Source that already has data (after a configuration change) and its coverage of `verify_descriptions` is real. An unchanged description read this way only moves the membership's `last_verified_at`.

`verify_expiration` and `verify_descriptions` read the complete listing, like `reconcile`, and the worker pools claim their task types (`expiration_verification`, `description_verification`) like the other scan types. `verify_expiration` is performed by a complete run: as a reconciliation when the count is normal, and as the sampled check of section 9 (Reconciler) after a suspect run. `verify_descriptions` is performed when its batch had no error (section 9, Rolling description verification).

**Completion handling of Occurrences** (inside the fenced commit):
- Satisfied Occurrence: set `last_success_at = occurrence_at` and, if the reminder is still `dispatched`, `status = 'scheduled'`. A reminder that was paused meanwhile stays paused.
- Unsatisfied Occurrence: carry it into the Source's waiting task through the same upsert as the scheduler (`carry_over_from = <task id>`). The reminder stays `dispatched`. A newly inserted carry-over task uses `idempotency_key = carry:<task id>`, because the Occurrence's own key already belongs to the task that first held it.
- Permanent failure: record each Occurrence as `failed` in the final payload, set the reminder back to `scheduled` and add a critical issue for the CEO report.
- Cancellation (Source disabled): record each Occurrence as `cancelled` and set the reminder back to `scheduled`. A paused reminder stays paused.

A reminder that is `dispatched` while its task waits or runs does not create more Occurrences. When it returns to `scheduled` and its `next_execution_at` has passed, the next tick fires one catch-up Occurrence with a `missed_count`. Later slots therefore collapse into one counted catch-up instead of piling up. Every Occurrence is still recorded with an outcome: satisfied, carried over, failed or cancelled (Requirement 28.8).

An orphan sweep runs every 5 minutes. It finds `dispatched` reminders that no active task references, sets them back to `scheduled` and logs a warning. This guards against bugs.

**Outcome records.** Each task records the outcome of every Occurrence it held in `execution_payload.occurrence_outcomes` (`{key: outcome}`), in the same transaction that decides it: `satisfied` and `carried_over` at completion, `failed` at permanent failure, `cancelled` when the Source is disabled, and `carried_over` when the recovery sweep merges a task into the Source's waiting task. `carried_to` names the task that holds the carried Occurrences. An Occurrence is therefore always either held by exactly one open task or has exactly one final outcome (`satisfied`, `failed` or `cancelled`).

**Pause and resume** (Requirements 27.7 and 27.8):
- Pause sets `status = 'paused'`. The tick selects only `scheduled` reminders, so a paused reminder is never dispatched. If one of its Occurrences is already attached to a task, that Occurrence still runs and gets its outcome, but the reminder stays `paused` afterwards.
- Resume sets `next_execution_at` to the first grid slot strictly after the resume time, so the slots inside the paused period create no catch-up Occurrence. The status becomes `scheduled`, or `dispatched` if an open task still holds one of its Occurrences.
- Resuming a reminder that is not paused returns 409.
- Updating a schedule (`PATCH /reminders/{id}`) recomputes `next_execution_at`: a changed interval keeps the pending slot as the anchor of the new grid, and a changed local time or time zone takes the next slot of the new grid. A change that would duplicate another schedule of the Source returns 409.

```mermaid
flowchart TD
  T[Scheduler tick] --> Q{Due reminders, status scheduled?}
  Q -- no --> Z[Sleep 5 s]
  Q -- yes --> B[Build Occurrence: grid slot, key, missed_count]
  B --> G[Group by Source]
  G --> U{Waiting task exists for Source?}
  U -- yes --> MG[Merge Occurrences and operations, de-duplicate by key]
  U -- no --> NW[Insert waiting task, idempotency_key = Occurrence key]
  MG --> R[Reminder: dispatched, next = next grid slot after now]
  NW --> R
  R --> C[Commit, NOTIFY jm_tasks]
  C --> Z
  subgraph Completion[Fenced commit of a finished task]
    S1{Operation performed and validated?}
    S1 -- yes --> SAT[Reminder: scheduled, last_success_at]
    S1 -- no --> CO[Carry Occurrence into waiting task]
  end
```

### 4. Allocator and claim protocol

The Allocator runs inside each Worker_Runtime. It wakes on `NOTIFY jm_tasks`, when a worker becomes Available, or on a poll timer (2 s, with backoff up to 10 s while the queue is empty). It claims only as many tasks as it has Available workers, plus the number of workers it may create under the Autoscaler's local limit.

**Monitoring claim transaction** (one transaction, typically 2 to 5 ms; never contains network I/O):

```sql
BEGIN;
SELECT pg_advisory_xact_lock(hashtext('jm:cap:monitoring'));
-- 1. Read limits fresh every time (hot reload is automatic)
SELECT max_agents, max_browser_workers,
       coalesce((runtime_settings->>'allocation_paused')::boolean, false) AS paused
  FROM system_config WHERE id = 1;
-- 2. Running counts. Every row in status 'running' counts, including a lease that has
--    expired but is not recovered yet, so running rows never exceed max_agents (D-12).
SELECT count(*) AS running,
       count(*) FILTER (WHERE s.requires_browser) AS running_browser
  FROM agent_tasks t JOIN career_sources s ON s.id = t.source_id
 WHERE t.task_status = 'running' AND t.task_type <> 'llm_enrichment';
-- In the application: capacity = LEAST(:want, max_agents - running),
-- browser_cap = max_browser_workers - running_browser. If paused or capacity <= 0, COMMIT and stop.
-- 3. Lock up to :capacity candidate rows
SELECT t.id, s.requires_browser
  FROM agent_tasks t
  JOIN career_sources s ON s.id = t.source_id AND s.is_active
  LEFT JOIN host_limits h ON h.domain = s.domain
 WHERE t.task_status IN ('queued','retry_waiting')
   AND t.task_type <> 'llm_enrichment'
   AND t.available_at <= clock_timestamp()
   AND (h.blocked_until IS NULL OR h.blocked_until <= clock_timestamp())
   AND (:browser_cap > 0 OR NOT s.requires_browser)
   AND NOT EXISTS (SELECT 1 FROM agent_tasks r
                    WHERE r.source_id = t.source_id AND r.task_status = 'running'
                      AND r.task_type <> 'llm_enrichment')
 ORDER BY t.task_priority DESC, t.available_at, t.id
 LIMIT :capacity
 FOR UPDATE OF t SKIP LOCKED;
-- 4. In the application: keep at most browser_cap browser rows and give each kept row a worker.
--    Rows that are not kept are unlocked again at COMMIT.
UPDATE agent_tasks t SET task_status = 'running', worker_id = x.worker_id,
       lease_token = gen_random_uuid(), started_at = clock_timestamp(),
       lease_expires_at = clock_timestamp() + (SELECT lease_duration FROM system_config WHERE id = 1),
       last_heartbeat_at = clock_timestamp(), updated_at = clock_timestamp()
  FROM unnest(:ids, :worker_ids) AS x(id, worker_id) WHERE t.id = x.id
RETURNING t.id, t.lease_token, t.lease_expires_at;
INSERT INTO runs (task_id, source_id, worker_id, configuration_version, execution_type,
                  started_at, execution_status) SELECT … RETURNING id;   -- one run per claimed task
COMMIT;
```

Notes on the claim transaction:
- The candidate query also filters `t.task_type = ANY(:supported_types)`, the task types for which the Worker_Runtime has handlers. A deployment that does not yet run a handler, for example `website_learning` before onboarding is implemented, leaves those tasks queued instead of failing them.
- `requires_browser` is a generated column on `career_sources`, so the query does not parse JSONB.
- A task whose lease has expired keeps its `running` row until the recovery sweep processes it, normally within 15 s. Until then it still counts against `max_agents` and its Source's waiting follow-up is not claimable. A stalled worker that is still executing therefore never pushes the number of executing tasks above the limit, and each Source keeps at most one active task.
- Without the `runtime_settings` column (Requested Approvals, item 2), `paused` is always false and pausing uses the fallback described there.
- Browser tasks need a browser slot and a monitoring slot. Both are counted in the same transaction under the single monitoring lock, so no second lock and no lock-ordering problem arises.
- Step 3 runs as two queries, one for HTTP candidates and one for browser candidates (only while `browser_cap > 0`), each with `LIMIT :capacity`. The application merges them in queue order. A single query could fill its LIMIT with browser tasks at the head of the queue and then drop them, leaving HTTP tasks unclaimed while browser slots are full (Requirement 8.2, Property 3).
- Step 3 also skips Sources in failure backoff: `scan_statistics.backoff_until_epoch` in the future (section 5, Failing Source). No column is added.
- A batch claim of k tasks costs one lock acquisition. This is the batch-allocation optimization required by Requirement 9.2. A Worker_Runtime offers at most `runtime_settings.claim_batch_size` workers (default 10) per claim transaction and claims again at once after a successful claim.
- `drain()` waits for a claim that is in flight to hand its tasks over before it collects the tasks it lets finish, so no task claimed during shutdown is left behind.

**Enrichment claim** follows the same pattern under `hashtext('jm:cap:enrichment')`, limited by `max_enrichment_workers`. It claims up to the batch size of `llm_enrichment` tasks ordered by `task_priority DESC, created_at`, and all tasks in a batch get the same lease token. The budget is reserved separately (section 10).

**Contention controls**
- A process that finds no capacity backs off: it waits for `NOTIFY jm_capacity`, which is sent after every completion, failure and release, or for its poll timer. It does not retry the lock in a tight loop.
- Each worker process keeps a capacity estimate and skips the claim transaction while the estimate says the system is full. The estimate comes from the claim transaction (`max_agents - running` after the claim), grows by one when a task of this process ends, and is discarded after each `jm_capacity` or `jm_config` notification and on the poll timer. This is the "lease-count caching with revalidation" option.
- NOTIFY channels: `jm_tasks` (a task was created, merged or returned to the queue), `jm_capacity` (a slot was freed) and `jm_config` (`system_config` changed; the payload is the new `configuration_version`). A Worker_Runtime listens on all three with one connection and falls back to polling if that connection is lost.

**Alternatives if the Phase 21 benchmark shows contention.** Each preserves the global limit and duplicate prevention:

| Option | How it works | Trade-off |
|---|---|---|
| A. Larger batches | Claim up to 10 tasks per lock acquisition. | Free; slightly less fair between processes. |
| B. Lock partitions by priority | Split the monitoring limit into fixed per-priority shares, each with its own advisory key. | Fixed shares can leave capacity unused. |
| C. Slot rows | N slot rows claimed with `SKIP LOCKED`, no advisory lock. Needs a new table or slot rows in an existing table. | Needs approval; resizing slots when `max_agents` changes adds complexity. |
| D. SERIALIZABLE claim without advisory lock | Rely on serializable conflict detection and retry. | More retries under load. |
| E. Capacity grants | The leader grants each process a share of capacity. Needs `agent_workers` (or Option B in Risk 3). | Most scalable; most complex. |

### 5. Autoscaler and workload isolation

Each Worker_Runtime computes, every tick:

```
local_limit = min(WORKER_MAX_LOCAL, max_agents)     # WORKER_MAX_LOCAL: environment, default = max_agents
want        = busy + min(claimable_hint, global_free_hint)
gates_open  = cpu_smoothed < cpu_threshold and memory < memory_threshold   # with hysteresis
              and db_pool_wait_p95 < 50 ms and http_permit_wait_p95 < 1 s
desired     = min(want, local_limit) if gates_open else min(existing, local_limit)
```

- `claimable_hint` and `global_free_hint` come from the last claim transaction or capacity notification. They only decide how many workers to keep. The claim transaction alone decides how many tasks run.
- HTTP limits cap requests, not workers. Each worker holds a semaphore of `max_http_requests_per_worker` permits (default 5). Each process holds `http_share = floor(max_global_http_requests / WORKER_PROCESSES)` permits, shared by all of its workers. `WORKER_PROCESSES` is a deployment setting, read from the registry instead if `agent_workers` is approved.
  - With the defaults (100 global permits, 2 processes), 50 workers share 100 permits.
  - Workers spend much of their time parsing, waiting for domain pacing or writing, so they seldom need all 5 permits at once.
  - When permits run short, requests queue and the permit-wait gate stops further growth.
- Workers hold a database connection only during their short transactions, so many workers share a small pool. The pool-wait gate stops growth when the pool is saturated.
- **Scale up:** if claimable work exists, no worker is Available, the gates are open and `existing < desired`, the Autoscaler creates up to `scale_up_step` (default 10) workers. Then it waits `scale_up_cooldown` (default 2 s).
- **Scale down:** a worker that stays Available longer than `worker_idle_timeout` (60 s) is terminated. The Autoscaler never goes below the process's share of `min_agents`, terminates at most `scale_down_step` (default 5) workers per tick and waits `scale_down_cooldown` (default 30 s) between steps.
- **Hysteresis:** after the CPU or memory gate closes, it reopens only when CPU is below `cpu_threshold − 10` and memory is below `memory_threshold − 5` for 10 s.
- **Backpressure:** a closed gate stops claims only. Busy workers continue. Browser tasks need an extra memory margin (`browser_memory_reserve_mb`, default 1,200 MB) and a free browser slot.
- **Lower `max_agents`:** claims fail until fewer tasks are running than the new limit. Busy workers finish. Available workers then time out. No running task is interrupted.

**Resource sampler** (implementation, `app/agents/resources.py`). Once per second each Worker_Runtime samples psutil CPU (exponentially smoothed, factor 0.3) and memory, and whether its database pool is saturated (no idle connection and no overflow left, so the next checkout would wait).
- The CPU and memory gate stops claims while it is closed. A threshold of 100 switches that part of the gate off.
- The database pool gate closes when more than 5 percent of the last 60 samples were saturated. This approximates the "pool wait p95 above 50 ms" rule without timing every checkout.
- The HTTP permit gate closes when the 95th percentile of the last 200 permit waits is above 1 s.
- Both growth gates stop only the creation of workers; Available workers still take work.
- Thresholds, scaling steps and cooldowns are read from `system_config` on every allocation (hot reload).
- The per-process HTTP share is `floor(max_global_http_requests / P)`, and the Host_Limiter's parallel share is `ceil(max_parallel_requests / P)`. P is the number of Worker_Runtime instances with a live heartbeat in `agent_workers`, refreshed with every heartbeat, or `WORKER_PROCESSES` when the registry cannot be read.

**Failing Source** (Requirements 8.5 and 36.6). Every failed or partial attempt of a Source's task calls `record_source_failure` inside its fenced transaction. That function increments `career_sources.scan_statistics.consecutive_failures` and sets `scan_statistics.backoff_until_epoch` to now plus the backoff for that count (`backoff_base_s · 2^(n−1)`, capped at `backoff_max_s`, with jitter). The claim skips the Source until then, so its waiting task, including a follow-up from a reminder, also waits. Other Sources are not affected. A successful run resets both values, and `POST /tasks/{id}:retry` clears them. The CEO report lists each Source whose count reaches `runtime_settings.source_failure_alert_threshold` (default 3) as a `repeated_source_failures` issue. Throttling (HTTP 429 or 503, or a blocked domain) is handled by the domain block (section 8) and does not count as a Source failure.

Isolation of each limited resource:

| Resource | Limit | Enforced by | Effect when exhausted |
|---|---|---|---|
| Monitoring workers | `max_agents` | claim transaction | waiting monitoring tasks wait |
| Browser sessions | `max_browser_workers` | claim transaction plus a process semaphore | browser tasks wait; HTTP tasks continue |
| HTTP requests | `max_http_requests_per_worker`, `max_global_http_requests` | worker and process semaphores (process share); they limit requests, not the number of workers | requests in that process queue; the permit-wait gate stops scale-up |
| Domain | `host_limits` | Host_Limiter (rate pacing) and claim filter (`blocked_until`) | only that domain's tasks wait |
| LLM requests | `max_enrichment_workers`, daily budgets | enrichment claim plus Budget_Guard | enrichment waits; extraction continues |
| Database connections | pool size per process | SQLAlchemy pool; the Autoscaler stops growing when pool wait time exceeds 50 ms | that process stops scaling up |
| CPU and memory | thresholds | Resource sampler gate (psutil) | that server stops claiming |
| Failing Source | retry backoff and Source backoff | `available_at` on that Source's task; `scan_statistics.backoff_until_epoch` in the claim filter | only that Source waits |

### 6. Worker_Agent lifecycle

```mermaid
stateDiagram-v2
  [*] --> Starting
  Starting --> Available: HTTP client ready
  Starting --> Failed: init error
  Available --> Busy: task handed over (lease held)
  Busy --> Available: commit, failure or release; state reset
  Busy --> Draining: shutdown or window end while busy
  Available --> Terminated: idle timeout or scale-down
  Draining --> Terminated: current task finished or released
  Busy --> Failed: unhandled error
  Failed --> Terminated: supervisor cleanup (release lease if possible)
  Terminated --> [*]
```

Per-assignment flow of a Worker_Agent:

1. Receive the task, lease token and run ID from the Allocator.
2. Load the Source row, the shared strategy for its extraction type and the source parameters (the effective configuration is the shared defaults overlaid with source overrides).
3. Run the operations in compatibility order (section 3).
4. Heartbeat: a process-level task renews every Busy lease in one statement every `heartbeat_interval`. A lease that fails renewal cancels that worker's task (`asyncio` cancellation) and its unsaved results are discarded. Tasks whose fenced commit is in progress are left out of that statement, because the commit holds their row lock and renews the lease itself.
5. Perform the fenced commit (section 7).
6. Reset state: close the browser context, clear the cookie jar and session headers, drop the extraction context and parser caches. The HTTP connection pool is kept when it holds no company-specific state. The process-wide HTTP client stores no cookies at all (its cookie policy accepts none), so a session cookie cannot outlive an assignment; state that an assignment needs lives in the worker's context, which `finish()` clears.
   A run that reaches `runtime_settings.max_task_duration_s` (default 7,200 s) stops before the next listing page or description request, commits the work it finished, ends with run status `partial` and completes its task. Its operations and Occurrences move to the Source's waiting task in the same transaction (idempotency key `carry:<task id>`), and no checkpoint advances (Requirements 24.5 and 28.4).
7. Report Available to the Allocator.

The Worker_Runtime exposes `existing`, `available`, `busy`, `draining` and `failed` counts in its structured log every 30 s and on a local health endpoint. The API reports the global values (running tasks, configured maximum, global capacity) from the database. Every worker also has a row in `agent_workers` (Table 19), written in batches with the heartbeat and inside the claim and commit transactions. The API reads it for existing, available, busy and draining counts per server and for the whole System. The registry is informational: task ownership is decided only by leases.

### 7. Lease, heartbeat and fenced commit

**Heartbeat** (one statement per process per interval):

```sql
UPDATE agent_tasks t
   SET last_heartbeat_at = clock_timestamp(),
       lease_expires_at = clock_timestamp() + (SELECT lease_duration FROM system_config WHERE id = 1)
  FROM unnest(:ids, :tokens, :workers) AS x(id, token, worker)
 WHERE t.id = x.id AND t.lease_token = x.token AND t.worker_id = x.worker
   AND t.task_status = 'running' AND t.lease_expires_at > clock_timestamp()
RETURNING t.id, t.lease_expires_at;
```

Tasks missing from the result have lost their lease and are cancelled locally. The defaults (30 s heartbeat, 120 s lease) tolerate three missed heartbeats. The statement leaves out tasks whose fenced commit is running, so one commit's row lock never delays the heartbeats of the process's other tasks.

**Fenced commit** (every write transaction of a monitoring task, including intermediate chunks):

```sql
BEGIN;
-- 1. Lock and verify ownership
SELECT 1 FROM agent_tasks
 WHERE id = :task_id AND worker_id = :worker_id AND lease_token = :lease_token
   AND task_status = 'running' AND lease_expires_at > clock_timestamp()
 FOR UPDATE;                                   -- 0 rows -> ROLLBACK, StaleLeaseError
-- 2. Verify the attempt is the current one
SELECT 1 FROM runs
 WHERE id = :run_id AND task_id = :task_id AND execution_status = 'running'
   AND NOT EXISTS (SELECT 1 FROM runs r2 WHERE r2.task_id = :task_id AND r2.id > :run_id);
-- 3. Bulk business writes (jobs, job_keys, source_jobs, raw_jobs, job_events,
--    enrichment tasks, scan_items, career_sources checkpoint and statistics, reminders)
-- 4. Final guard and completion (final chunk only)
UPDATE agent_tasks SET task_status = 'completed', completed_at = clock_timestamp(),
       lease_token = NULL, lease_expires_at = NULL
 WHERE id = :task_id AND lease_token = :lease_token AND lease_expires_at > clock_timestamp();
-- 0 rows -> ROLLBACK
UPDATE runs SET execution_status = :status, ended_at = clock_timestamp(), … WHERE id = :run_id;
COMMIT;
```

- `clock_timestamp()` returns the current wall-clock time, while `now()` returns the transaction start time [Documented, PostgreSQL date/time functions]. The final guard therefore rejects a lease that expired during the transaction (Requirement 35.3 and AC-39).
- Holding the task row with `FOR UPDATE` blocks the recovery sweep, which uses `SKIP LOCKED`, so the sweep cannot reclaim the task while the commit is in progress.
- Before starting the commit, the worker renews its lease if less than 30 s remain, to avoid false rejections.
- Chunked persistence (D-7): when a run has more than `persist_chunk_rows` (default 2,000) rows to write, the intermediate chunks use steps 1 to 3 only. The checkpoint, absence updates, reminder outcomes and task completion are written only in the final chunk. Each chunk is idempotent, so a retried run that re-writes the same chunks creates no duplicates.

**Lock ordering** (D-13). Every write transaction takes row locks in the same order:
1. `agent_tasks` rows, by id. The final chunk of a scan also locks the Source's waiting task here, because carried-over Occurrences and a retried attempt update it, and the queued enrichment tasks that the chunk supersedes.
2. The `career_sources` row (checkpoint and statistics).
3. `jobs` rows, by id. The transaction runs `SELECT id FROM jobs WHERE id = ANY(:ids) ORDER BY id FOR UPDATE` before it changes any of them.
4. Other business rows, through upserts.

Enrichment transactions follow the same order: their task rows, then every affected `jobs` row. Two Sources that list the same job can therefore commit at the same time without deadlocking. The scheduler is the one exception: it locks `scheduled` reminders before the waiting task. It never touches `dispatched` reminders, which are the only reminders a commit updates, so the two orders cannot form a cycle. A deadlock that still occurs is retried (Error Handling).

**Recovery sweep** (leader, every 15 s):

```sql
SELECT id FROM agent_tasks
 WHERE task_status = 'running' AND lease_expires_at < clock_timestamp()
 ORDER BY lease_expires_at FOR UPDATE SKIP LOCKED LIMIT 100;
```

For each expired task, in one transaction:
1. Mark its current run `lost` with `error_details = {"reason": "lease_expired"}`.
2. If `retry_count < max_retries`, set `retry_waiting` with `available_at = now + backoff(retry_count)` and increment `retry_count`. If the Source already has a waiting task, merge instead (section 2).
3. Otherwise set `failed_permanent` and record the Occurrence outcomes.
4. Clear `worker_id`, `lease_token` and `lease_expires_at`.
5. After commit, send `NOTIFY jm_capacity`.

Backoff: `delay = min(base × 2^retry_count, max_delay) × uniform(0.5, 1.5)`, with `base` 30 s and `max_delay` 1 h by default (runtime settings).

Graceful release (shutdown) runs the same transaction with run status `released` and task status `queued`, without incrementing `retry_count`.

### 8. Extraction_Engine: methods and scanning strategies

The engine combines one **fetcher** (the Extraction_Method) with one **scan strategy** (the Scanning_Strategy). Platform_Adapters supply request templates and field mappings for known platforms.

| Layer | Implementations | Interface |
|---|---|---|
| Fetcher | `PublicApiFetcher`, `HttpJsonFetcher`, `HttpHtmlFetcher`, `JsonLdFetcher`, `BrowserFetcher` | `fetch_listing_page(page_ref) -> ListingPage`, `fetch_description(job_ref) -> DescriptionDoc` |
| Scan strategy | `SortedDatedScan` (Type 1), `SortedUndatedScan` (Type 2), `FullSetScan` (Type 3), `IncrementalSyncScan` (Type 4) | `scan(fetcher, checkpoint, mode) -> ScanResult` |
| Type 5 | `BrowserFetcher` combined with the Type 1, 2, 3 or 4 strategy named in `extraction_parameters.scan_strategy` | same interfaces |
| Pagination | `PageNumber`, `OffsetLimit`, `Cursor`, `NextLink`, `LoadMore`, `InfiniteScroll` | `pages() -> AsyncIterator[PageRef]`, `is_valid_end(page) -> bool` |

`ScanResult` holds the observations, `coverage` (incremental, complete or partial), `end_reason`, page hashes, network counters, `drift_detected` and `new_checkpoint` (applied only by the fenced commit).

**Strategy decision tree** (onboarding recommendation; an administrator can override it):

```mermaid
flowchart TD
  S[New or re-learned Source] --> F{Authorized change feed or official API available?}
  F -- yes --> I{Verified incremental capability?<br/>updated-since, change feed, sync token, closure feed}
  I -- yes --> T4[Type 4: IncrementalSyncScan<br/>method public_api or http_json]
  I -- no --> P[Ordinary pagination only]
  F -- no --> J{Listings available as JSON, JSON-LD or static HTML?}
  J -- yes --> M[Method http_json, json_ld or http_html]
  J -- no --> BR[Method browser<br/>Type 5 = BrowserFetcher + strategy below]
  P --> SO
  M --> SO
  BR --> SO
  SO{Sorting verified on 3 or more samples?}
  SO -- "newest first, reliable dates" --> T1[Type 1: SortedDatedScan]
  SO -- "stable order, no dates" --> T2[Type 2: SortedUndatedScan]
  SO -- "unsorted or not verified" --> T3[Type 3: FullSetScan]
  T1 -. drift detected .-> T3
  T2 -. drift detected .-> T3
```

A pagination cursor (for example SmartRecruiters `offset` or Lever `skip`) is a page reference. It is held only inside the `Pagination` object during one run and is never written to the checkpoint (Requirement 11.5). The Type 4 synchronization cursor is a separate field, `previous_checkpoint.incremental.sync_cursor`.

**Type 1, SortedDatedScan.** The checkpoint holds `boundary_ts` (the newest posting or modification time seen) and `boundary_ids` (all identities at exactly `boundary_ts`).
1. Fetch pages in order.
2. For each listing:
   - `ts > boundary_ts`: new or modified candidate.
   - `ts == boundary_ts` and identity not in `boundary_ids`: new. This catches jobs posted later on the same date.
   - `ts < boundary_ts`: stop after finishing the current page.
3. If a listing has no parseable date, or dates are not in descending order (more than `tolerance` inversions), set `drift_detected` and fall back to a complete scan.
4. New checkpoint: `boundary_ts = max(ts seen)` and `boundary_ids = all identities at that timestamp`. If the site sorts by creation date only, `change_detection_strategy.older_modifications = 'reconcile'`, so older edits are found by reconciliation and rolling verification.

**Type 2, SortedUndatedScan.** The checkpoint holds `ordered_ids`, the top `K_store` identities (default 20) from the last successful scan.
1. Fetch pages in order, collecting identities.
2. Stop when `K_stop` consecutive identities (default 3) are found in `ordered_ids` in the same relative order.
3. If fewer than `K_stop` checkpoint identities remain anywhere in the scan (they were removed), keep paginating until `max_pages` and then fall back to a complete scan (AC-24).
4. An identity from `ordered_ids` that appears out of order (an inversion) sets `drift_detected`. The run completes as a complete scan and the Source gets `sorting_verified = false` for re-verification (AC-23).
5. New checkpoint: the first `K_store` identities of the current scan.

**Incremental walk and mode selection** (implementation, `app/scans/strategies.py` and `app/scans/full_set.py`).
- A run is incremental only when its operations are `discover` alone, the Source's strategy is 1, 2 or 4 (for Type 5, `extraction_parameters.scan_strategy`), the sorting is verified (Types 1 and 2) and a checkpoint of the same shape exists. Otherwise it reads the complete listing: an initial full extraction, a reconciliation, a Source without a checkpoint, or a Source whose sorting lost its verification.
- Types 1 and 2 walk the pages one at a time (the Paginator's `stop` rule), so no page after the boundary is requested. A rule that reports drift stops asking to stop, and the same walk continues to a valid end: the fallback complete scan costs no page twice. A complete read of a Type 1 or 2 Source also runs the rule over every page in order, to detect drift and to build the next checkpoint.
- An incremental outcome skips the count checks (the walk did not read every page) but keeps the repeated-page and repeated-listing checks.
- Activating a Type 1 or 2 configuration sets `sorting_verified = true`: onboarding verified the order, or the administrator who assigned the strategy asserts it. Drift clears it and records `scan_statistics.sorting_drift`; until the Source is verified again, its discovery runs read the complete listing.
- A Type 1 Source sorts by `extraction_parameters.sort_field` (`posted_at`, the default, or `updated_at`), also stored in `career_sources.sorting_field`. Sorting by `posted_at` sets `change_detection_strategy.older_modifications = 'reconcile'` at activation.
- Checkpoint shapes in `previous_checkpoint.incremental`, each with the `run_id` and `completed_at` of the run that wrote it: Type 1 `{type: 1, field, boundary_ts, boundary_ids}`; Type 2 `{type: 2, ordered_ids}`; Type 4 `{type: 4, kind: updated_since, since}` or `{type: 4, kind: sync_token, sync_cursor}`. An early-stopped Type 2 scan continues its new `ordered_ids` with the stored identities after the last one matched, so the checkpoint keeps `K_store` identities.

**Type 3, FullSetScan.** Fetch every page, with bounded concurrency for independent page references (default 3, capped by `host_limits.max_parallel_requests`) and in sequence for cursors and next links. Collect `{identity keys, listing fields, listing_hash}` per listing and hand the full set to the Identity_Matcher.

**Type 4, IncrementalSyncScan.** Request changes since `sync_cursor` (or `updated_since = last_success_at − overlap`, with a default overlap of 10 minutes to tolerate clock skew), following pagination to the end.
- Explicit deletions or closures become closure evidence for the Reconciler.
- Coverage is `incremental`.
- The new `sync_cursor` is the value the API returns after the last page, saved only in the final fenced commit.
- A separate `complete_reconciliation` reminder is created unless `change_detection_strategy.closure_feed = true`.
- Configuration: `extraction_parameters.sync = {kind: updated_since | sync_token, param, cursor_path, overlap_s, deleted_path, closure_feed, verified_at}`. Activation as Type 4 requires it and returns 422 otherwise, so an API with only page, offset or cursor pagination cannot be Type 4 (Requirement 11.3). The qualification check rejects a `param` that is a pagination parameter and a `cursor_path` that is the pagination cursor or next-link path (Requirement 11.5, AC-41).
- `updated_since` stores the database time taken before the first listing request, so a change made during the run is read again by the next run. `sync_token` stores the token read at `cursor_path` on the last page; a run without a stored token reads the complete listing.
- Every listing of a synchronization is a modification candidate, because the API lists only what changed, so its description is read.
- Deleted identifiers read at `deleted_path` expire this Source's matching memberships directly in the final chunk, with a `expired` event whose evidence is `{"closure": "explicit", "signal": "source_reported_deletion"}`; the job's global status is then derived from all its memberships (`app/intelligence/lifecycle.py`, section 9).

**Pagination safety** (applies to every strategy):
- Repeated page: a page whose content hash equals an earlier page in the same run ends pagination with `end_reason = 'duplicate_page'` and coverage `partial`.
- Gap: a missing page number, an HTTP error after retries, or a cursor that stops early sets coverage `partial`.
- Runaway: more than `max_pages` (default 2,000) ends with coverage `partial`.
- Count shift: if `expected_total` (when the Source reports one) differs from the observed count by more than `count_tolerance` (default max(2, 0.5 percent)), coverage is `partial`.
- Duplicate results: on page-number or offset pagination, a listing that already appeared on an earlier page of the same run shows that the list shifted during the scan. The same shift can push another listing out of view, so the run's coverage becomes `partial`. The exception is a Source that lists some jobs twice by design and has `extraction_parameters.allow_duplicate_listings = true`. Duplicates are counted in `runs.duplicate_jobs_count` either way (Requirement 25.5).
- Valid end conditions: an empty last page, no next link, reaching `expected_total`, or a cursor end marker. Only these allow `complete`.

**Page-size discovery** (onboarding): try the page sizes listed in the adapter or configuration (for example 10, 20, 50, 100, 250, 500) up to `max_permitted_page_size`. Accept the largest size whose response is valid and returns at least as many items as a smaller size. Store it in `extraction_parameters.pagination.page_size`.

**Conditional requests and page cache.** For each listing page, `page_cache` stores the request key, ETag, Last-Modified, the page hash and the parsed identities.
- The next request sends `If-None-Match` and `If-Modified-Since`. On a `304 Not Modified` response, the cached identities are reused.
- A changed `configuration_version` makes cached rows incompatible; they are ignored and then deleted.
- A `304` response counts as a valid page for completeness, because it proves the page is unchanged.

**Browser fetcher (Type 5).**
- One shared Chromium process per Worker_Runtime, with one new `BrowserContext` per assignment, closed afterwards.
- `context.route("**/*", …)` aborts requests whose `resource_type` is in `image`, `media`, `font` or `stylesheet` (stylesheets only when not needed), and aborts requests to configured ad or analytics hosts [Documented, Playwright network routing].
- Service workers are blocked (`service_workers="block"`) so routing sees every request [Documented].
- Supported actions are declarative: `goto`, `wait_for_selector`, `click`, `scroll_until`, `select_option`, `extract`. Each action has a timeout and an iteration cap. No script text from configuration or an LLM is evaluated.
- Concurrency is limited by the claim transaction (globally) and by a process semaphore equal to the process's browser share.
- Implementation (`app/extraction/browser.py`, `app/extraction/browser_proxy.py`):
  - `extraction_parameters.browser` sets `allowed_resource_types` (default `document`, `script`, `xhr`, `fetch`; `document` cannot be removed), `blocked_hosts`, `actions`, `ready_selector`, `next_button_selector`, `load_more_selector`, `end_selector`, `max_iterations` (default 200), `settle_ms`, `render_descriptions` and `navigation_timeout_ms`.
  - Each session starts its own local validating proxy on 127.0.0.1, and its context uses it with loopback bypass switched off (`<-loopback>`). For every request the proxy checks the URL_Guard, refuses hosts that are not fixtures while live access is off before any DNS lookup, applies the live-access gate of the assignment's Source, paces the domain through the Host_Limiter and connects to the validated address only. `CONNECT` is a validated tunnel.
  - Chromium itself is launched with a proxy that refuses everything, so browser-level background traffic cannot leave the machine. In tests, Chromium's own background requests to public hosts are refused and counted in the run's metrics.
  - The route handler also checks robots.txt for document requests.
  - Pagination: page-number, offset, cursor and next-link pagination render each page URL in the context. In-page pagination runs inside the rendered page: a next button, a load-more button, or infinite scrolling with `mouse.wheel`. Each step becomes one listing page holding the listings that step added, and the usual completeness checks apply. A missing next or load-more button is a valid end. Infinite scrolling is complete only when `end_selector` appears; a scroll that adds nothing without it is `partial`.
  - Descriptions are read with the HTTP fetcher unless `render_descriptions` is set; then each one is rendered in its own page of the assignment's context.
  - `runs.performance_metrics.browser` records allowed and blocked requests per resource type, navigations, actions and the proxy's forwarded and refused counts.
  - The browser executable is Playwright's own Chromium when installed, else a system Chromium (`JM_BROWSER_EXECUTABLE` overrides). `JM_BROWSER_SLOTS` sets the process's browser share: unset, it is 2 when Playwright and a Chromium are available and 0 otherwise. A process with 0 slots claims no browser task. `JM_BROWSER_NO_SANDBOX` is only for containers that cannot run the Chromium sandbox.

**Host_Limiter (domain pacing across processes).** For each domain, a worker reserves a block of request slots with one statement and paces locally:

```sql
UPDATE host_limits
   SET next_allowed_request_at = GREATEST(coalesce(next_allowed_request_at, clock_timestamp()), clock_timestamp())
                                 + make_interval(secs => :n * :interval_s),
       updated_at = clock_timestamp()
 WHERE domain = :domain AND (blocked_until IS NULL OR blocked_until <= clock_timestamp())
RETURNING next_allowed_request_at - make_interval(secs => :n * :interval_s) AS slot_start;
```

- The interval is `max(minimum_request_interval_ms, 60000 / requests_per_minute)`. The block size `n` defaults to 5, so the database sees one statement per five requests.
- Unused slots expire. That is slightly conservative but never exceeds the rate.
- `max_parallel_requests` is enforced per process. With P worker processes, each process gets `ceil(limit / P)`, so the global parallel count stays at or below the limit when P is set correctly. P is the number of worker instances with a live heartbeat in `agent_workers` (at least 1), with the `WORKER_PROCESSES` setting as the fallback when the registry cannot be read.
- On HTTP 429 or 503, `blocked_until` is set from `Retry-After`, or from backoff on `consecutive_failures`. The block is an upsert, so a domain without a row gets one and the block is always recorded. The claim query skips that domain's tasks until then (AC-37). The throttled task returns to `retry_waiting` with a counted retry but without a retry delay of its own and without a Source failure: the domain block alone defers it, and throttling is not a failure of the Source (Requirement 8.5).
- The process's HTTP permits (section 5) are taken inside the Host_Limiter slot, so a request never holds a permit while it waits for domain pacing.
- Registering a Source always creates its domain's `host_limits` row. A domain without a row is paced by each process alone with the default limits, without a database round trip per request.

**Platform_Adapters** (`app/onboarding/adapters.py`, task 15). An adapter turns the options in `extraction_parameters.adapter` (`name`, plus `board`, `site`, `company` or `tenant`, `api_base` and `page_size`) into a parameter template, which lies between the method defaults and the Source's own parameters in the effective configuration. So company-specific behaviour comes from the Source (Requirement 19.2). Templates: Greenhouse `GET /v1/boards/{board}/jobs?content=true` with the content in the listing; Lever `GET /v0/postings/{site}?mode=json` with `skip` and `limit` and epoch-millisecond dates; SmartRecruiters `GET /v1/companies/{company}/postings` with `offset` and `limit` and a details endpoint; Workday `POST /wday/cxs/{tenant}/{site}/jobs` with paging in the JSON body (undocumented); Oracle `recruitingCEJobRequisitions` with paging inside the `finder` parameter and a details endpoint (internal-only). The engine features that these need are declarative: `listing.method = POST` with `listing.body` and `pagination.in_body`, `pagination.template` for packed paging parameters, `description.url_template` with `{field}` and `{url_path}` placeholders, field `transform` (`html_unescape`, `epoch_ms`, `epoch_s`), and the `json_ld` listing format. A POST listing follows no redirect and is never answered from the page cache. `docs/compatibility-matrix.md` lists the fixture results.

**robots.txt and access policy.** The fetcher reads and caches `robots.txt` per host (24 h) and refuses disallowed paths for the configured user agent. Requests carry an identifying `User-Agent` with a contact address from configuration. Requests to hosts that are not test fixtures need `LIVE_ACCESS_ENABLED=true` and a recorded `career_sources.access_policy.authorized_at`. Tasks created by reminders, which is scheduled monitoring, also need `access_policy.live_validation.status = 'passed'`. A task counts as scheduled when its origin is a reminder or when it carries a reminder's Occurrence, so a manual request that is carried over stays manual. Until then, only tasks that an administrator starts by hand for the dry run can reach the Source (Requirement 19.9, Risk 2).

### 9. Identity_Matcher, Change_Detector and Reconciler

**Bulk load (one or two queries per run):**
1. `SELECT … FROM source_jobs WHERE source_id = :sid`, returning every membership with its keys and hashes.
2. `SELECT identifier_namespace, identifier_value, job_id FROM job_keys WHERE company_id = :cid AND (identifier_namespace, identifier_value) IN (SELECT * FROM unnest(:ns, :vals))`, which finds memberships of other Sources of the same company.

Matching then happens in memory with dictionaries. No per-listing SQL is issued (Requirement 34.2).

**Identity keys per listing**, in priority order: `req_id`, `platform:<platform>[:<tenant>]`, `canonical_url`, `apply_url`, `ext:<name>`, then the composite fingerprint.

- URL normalization: lowercase the scheme and host, remove the default port and the fragment, decode and re-encode the path, remove tracking parameters (a denylist that includes `utm_*`, `gclid`, `fbclid`, `mc_*`, `ref` and `source`), keep the parameters in `identity_strategy.url_param_allowlist` (for example `gh_jid` or `jobId`), and sort the remaining parameters. The function is idempotent.
- Identity fingerprint: `sha256(company_id | normalized title | normalized location | department | business_unit | employment_type | posted_date)`. Only the fields that the Source provides are used, and the field list is stored in `identity_strategy.fingerprint_fields`.

```mermaid
flowchart TD
  L[Observed listing] --> K{Reliable keys present?}
  K -- yes --> X[Look up keys in this Source's memberships and company job_keys]
  X --> C{All keys point to one job?}
  C -- yes, one job --> MATCH[Matched: method = highest key namespace, confidence 1.0]
  C -- different jobs --> REV[Review: conflict evidence stored; no merge]
  C -- no hit --> FP
  K -- no --> FP[Compute identity fingerprint]
  FP --> F{Unmatched memberships with same fingerprint?}
  F -- exactly 1 and not already matched this run --> MATCHF[Matched: method fingerprint, confidence 0.9]
  F -- several, or duplicates in this scan --> GRP[Fingerprint group: map by occurrence order;<br/>a count decrease puts the group in review]
  F -- none --> SIM{Similar recent missing or expired job?<br/>title token_set_ratio >= 92, same location and department}
  SIM -- yes --> REV2[New job in review status, candidate stored as evidence]
  SIM -- no --> NEW[New canonical job and membership, keys inserted]
  MATCH --> LINK{Membership for this Source exists?}
  LINK -- no --> LNK[Create membership for the existing job, linked event]
```

Rules:
- Two or more listings with the same fingerprint in one scan and no distinguishing key form a **fingerprint group**. Each listing gets its own job, with `occurrence_key = <fingerprint>#<n>` in listing order (Requirement 22.6). On later scans, the group maps by occurrence order while its size is unchanged. A larger group creates new jobs. A smaller group puts the group in `review` and counts no absence for its members, because it cannot be known which opening closed.
- A similarity match never merges records on its own (Requirement 22.5). An administrator resolves review records through `POST /jobs/{id}/review-resolution` with `link_to` or `confirm_separate`.
- `job_keys` rows are never deleted when a URL changes. Old keys stay as historical identifiers, so an old URL still resolves to its job.
- A membership whose requisition ID differs from the listing's requisition ID is never a candidate through a weaker key such as a shared URL, so a reused URL cannot merge two requisitions.
- A listing whose keys point to a job that another listing of the same scan already matched goes to review instead of being dropped.
- A review record gets a job and membership ID derived from the conflict (UUIDv5 of the Source, the occurrence key and the conflicting job IDs) and stores no reliable keys, so a conflict that every scan sees again is stored once and cannot collide with the keys of the jobs it points to. Its evidence holds the keys and the conflicting jobs, or, for similarity, `similar_jobs` with their scores and `reason = similar_to_recent_job`.
- Fingerprint groups (task 16): listings without keys are assigned after every keyed listing of the scan has taken its membership. Within a group, a listing first takes a member with the same content (the same listing hash and, when the listing carries the description, the same description hash), then the remaining members in listing order, so identical-looking openings keep their own jobs when the Source reorders them. Members in review stay in their group, so the group's listings keep mapping to them and create no duplicate jobs. An expired member is matched only after the open ones, and the group size that decides a decrease counts only open members (active, missing or review). Members of a merged job leave the group.
- Similarity candidates are the company's jobs that are missing or expired and were seen in the last 90 days, loaded with their latest title, location and department in one query, and only when the scan has new listings. A listing whose title has a RapidFuzz `token_set_ratio` of at least 92 and no contradicting location or department becomes a review record.
- An unresolved identity changes no absence state (Requirement 25.5): a job that a review record of the run points to counts no absence in that run.
- Review resolution (`POST /jobs/{id}/review-resolution`, admin): `confirm_separate` makes the record an active job of its own; its memberships take the listing's reliable keys (from the snapshot's `source_metadata.listing`) that no other job of the company and no other membership of the Source owns, so later scans match it by key, and the job gets an enrichment task for its latest snapshot if it has no version. `link_to` sets `merged_into_job_id`, closes the record and records a `LINKED` event on the target: a membership moves to the target when the target has none on that Source; otherwise the target's membership on that Source takes over the listing's free keys and becomes active again, and the record's membership is closed. A later scan that sees the same conflict again (a resolved conflict whose keys all belong to other jobs) recognizes the record by its derived IDs and matches its membership, or, after `link_to`, the target's membership. For a shrunken fingerprint group, an administrator links the surplus member into one that stays and confirms the others.

**Change classification** for each matched membership, with the first applicable signal deciding:

| Signal (priority) | Unchanged when | Modified when |
|---|---|---|
| 1. `source_updated_at` (reliable timestamp) | equal | listing value is newer |
| 2. Source version identifier | equal | different |
| 3. Full description in the listing response | normalized hash equal | hash differs |
| 4. `listing_hash` | equal (go on to signal 5 if the Source has no stronger signal) | differs, so fetch the description and compare its hash |
| 5. and 6. ETag, Last-Modified | `304` on a conditional GET | `200` with a different description hash |
| 7. Rolling verification | hash equal at the scheduled check | hash differs |

The `listing_hash` covers the content-bearing listing fields: title, location, department, business unit, employment type, posted date, version and deadline. Two kinds of field are left out on purpose:
- the modification timestamp, which is compared with `source_jobs.source_updated_at` (signal 1);
- the canonical and application URLs, which are identity keys compared with the membership's stored URLs.

A matched listing whose description is read because of a signal, but whose listing hash and description hash are both unchanged, is UNCHANGED: the membership's stored signals (`source_updated_at`, validators, `last_verified_at`) move forward and nothing else is written. A changed URL updates the membership and adds a `job_keys` row without an event. A membership that has no stored timestamp records the listing's timestamp the first time it appears, without a request. The raw snapshot's `content_hash` is SHA-256 of the description hash and the listing hash, so neither a moved timestamp nor a changed URL creates a snapshot or an LLM call (Requirements 30.3 and 34.6).

Description normalization: HTML to text that keeps list items and headings as line markers, Unicode NFKC, collapsed whitespace, removal of `extraction_parameters.boilerplate` patterns (selectors or regular expressions), and removal of volatile fragments such as relative dates ("posted 3 days ago"). The hash is SHA-256 of the normalized text. A change to salary, experience, skills or other content changes the hash, while formatting-only changes do not (Requirement 23.3 and 23.4). Whitespace inside HTML text nodes, including line breaks in the source, counts as one space, so reflowed markup gives the same text; only block elements start new lines. Comments, scripts, styles and navigation are removed. Boilerplate patterns are removed before volatile fragments, and a volatile fragment never spans two lines.

**Writes per classification** (in the fenced commit):

| Class | Writes |
|---|---|
| NEW | `jobs` row (status active), membership, `job_keys`, `raw_jobs` snapshot, `NEW` event, enrichment task |
| UNCHANGED | `last_seen_at` on the membership and on `jobs` (and `last_verified_at` when the listing carries the full description), in bulk and only where the stored value is older than `runtime_defaults.last_seen_granularity_s` (default 21,600 s, which is 6 hours), so frequent scans of large Sources do not rewrite every row. Expiration never reads `last_seen_at`: the Reconciler decides absence from the identities observed in the validated run (Requirement 25.11), and any status change always writes `last_seen_at`. No event; counted in `runs.unchanged_jobs_count` |
| MODIFIED | `raw_jobs` snapshot for the new content (inserted, or reused if the job had this content before; see Snapshot rules), `MODIFIED` event with listing-level `changed_fields`, enrichment task; queued enrichment tasks for other snapshots of the job are cancelled (also for a LINKED capture, whose snapshot becomes the job's latest) and their snapshots become `superseded`; a running one finishes and its result is superseded (section 10) |
| REOPENED | membership and job back to active, `reopened_at`, `REOPENED` event; enrichment task only if the description hash differs from the current version's snapshot |
| RESTORED | membership back to active from missing, `consecutive_missing_count = 0`, `RESTORED` event |
| LINKED | new membership for an existing job, `LINKED` event |
| REVIEW | job or membership with status review, `REVIEW` event with evidence |

A scan whose coverage is partial (a pagination anomaly or a description that could not be read) still writes what it observed, in the same idempotent fenced chunks. Its final chunk advances no checkpoint and satisfies no Occurrence: in the same transaction it ends the run with status `partial` and returns the task to the queue with a counted retry (Requirements 24.1 and 24.5).

After the version is created, the enrichment step fills `new_version_id` and the structured field differences into the `NEW` or `MODIFIED` event. This is the only update ever made to an event row, and it is idempotent.

**Snapshot rules** (D-11, D-14):
- Each listing is compared only with its own membership's stored hashes (`source_jobs.listing_hash` and `description_hash`). A job listed by two Sources with slightly different text therefore creates no events while neither copy changes. When one copy changes, its new content becomes the job's latest snapshot.
- `raw_jobs` holds one row per job and content hash. New content inserts a row. Content the job had before (A, then B, then A again) reuses the existing row:
  - `captured_at` moves to the new capture time, which makes the row the latest snapshot again.
  - `processing_status` returns to `pending`.
  - `created_at` keeps the first capture time.
- The job's latest snapshot is its row with the greatest `(captured_at, id)`. Stale-result protection (section 10) compares against it.
- Enrichment task keys are `enrich:<raw_job_id>:<pipeline_version>:<origin_run_id>`. A snapshot captured again by a later run can therefore get a new task, while `ux_tasks_enrichment_open` still allows only one open task per snapshot (Requirement 30.11).
- For a reused snapshot, the enrichment task normally finds the version it already produced and completes without an LLM call (section 10, Reuse before calling).

**Event idempotency.** Every event has `dedupe_key = sha256(event_type | source_job_id | run_id | new_status)` stored in `event_evidence.dedupe_key`, with a unique expression index. A retried run inserts with `ON CONFLICT DO NOTHING` (AC-40). `REVIEW` events leave the run ID out of the key, so an unresolved conflict that every scan sees again records one event.

**Reconciler** (runs only in the final chunk of a run whose `validated_complete = true`, or on explicit closure evidence; an incremental, partial, invalid or suspect run changes no membership's absence count or status, restorations included):

```
validate(run):
  coverage == complete                            # pagination ended on a valid end condition
  no fetch errors after retries, no duplicate pages, no gaps
  structure check passed (selectors found, required fields present for >= 95% of listings)
  |observed - expected_total| <= count_tolerance  (when the Source reports a total)
  observed >= previous_reconciliation_count * (1 - mass_drop_threshold)    # default 0.30
  -> valid, suspect (count drop) or invalid

for each active or missing membership not observed (and not in a review candidate set):
  if last_absence_run_id == run.id: skip                  # idempotent (AC-49)
  consecutive_missing_count += 1; last_absence_run_id = run.id
  status = expired if consecutive_missing_count >= missing_threshold else missing
for each observed membership with status missing  -> active, count = 0, RESTORED
for each observed membership with status expired  -> active, REOPENED
global status per affected job = active if any membership active,
                                 else missing if any missing, else expired   (review jobs are not changed)
```

- If the result is `suspect`, the Reconciler applies no absences, sets `runs.validation_status = 'suspect'` and adds a `verify_expiration` operation to the Source's waiting task (idempotency key `verify-expiration:<run id>`). That operation re-runs the complete listing scan and, when the count is still below the threshold, reads the detail pages of up to 20 absent jobs. The drop is confirmed when at least 80 percent of the pages that answered are gone (404 or 410) and at most a fifth of the sample failed otherwise; the run then applies the absences as a validated complete run. An unconfirmed drop applies no absence; the verification itself satisfies the `verify_expiration` and `reconcile` operations and does not queue another verification, so a broken listing is checked once per scheduled reconciliation instead of in a loop. `scan_statistics.suspect` holds the latest suspect run (`run_id`, `observed`, `previous`, `verified`, `confirmation`) until the next validated complete run clears it; the CEO report raises `suspect_reconciliation` for it (section 14).
- A validated complete run of any operation (a description or expiration verification included, which read the complete listing) applies the Reconciler. The structure check requires a title and one of the identity fields the Source's field map provides; a feed without identity fields needs the title only.
- Explicit closure evidence (a Type 4 deletion, a closure feed, or an official complete active-ID export) expires the membership directly with event evidence `{"closure": "explicit", …}`. The Type 4 path is implemented with task 14 (`expire_explicitly` in `app/intelligence/lifecycle.py`, applied in the final chunk after the affected jobs rows are locked by id); `derive_job_status` there computes the global status below.
- A detail page returning 404 or 410 counts as explicit only when `change_detection_strategy.detail_404_is_closure = true` was verified during onboarding [Site-specific].

**Job lifecycle (global status):**

```mermaid
stateDiagram-v2
  [*] --> active: NEW
  [*] --> review: ambiguous identity
  review --> active: resolved as separate
  review --> [*]: linked into another job (merged)
  active --> missing: 1st validated absence on every active Source
  missing --> active: seen again (RESTORED)
  missing --> expired: next consecutive validated absence, or explicit closure
  active --> expired: explicit closure on every Source
  expired --> active: seen again (REOPENED)
```

Each Source membership (`source_jobs.status`) follows the same diagram on its own, and the job's global status is derived from all of its memberships (Requirement 25.7).

**Rolling description verification.**
- Each run's `verify_descriptions` operation selects `batch = ceil(active_memberships / runs_per_interval)`, ordered by `next_verification_at` (oldest first), and capped by the run time budget and the host limits.
- `runs_per_interval` is estimated from what actually ran, using the number of the Source's runs completed in the last 7 days scaled to the verification interval. It is not taken from the configured schedule, which may never run if the server is off (Requirement 26.5).
- Every check sends a conditional GET. An unchanged hash updates `last_verified_at` and moves `next_verification_at` forward by the interval. A changed hash follows the MODIFIED path.
- `scan_statistics.verification = {target_interval, achievable_interval, backlog}` is written per run. The CEO report flags any Source whose `achievable_interval` is longer than `target_interval`.
- Implementation (task 17): `runs_per_interval = max(1, floor(runs_7d × interval / 7 days))`, where `runs_7d` counts the Source's completed runs of the last 7 days that executed verification (`performance_metrics.verification`) plus the current one. The batch is taken from the run's observed, unchanged active listings, oldest `next_verification_at` first (never verified first), so a `verify_descriptions` operation reads the complete listing. `achievable_interval = active / (verified × runs_7d / 7)` days, or unbounded when nothing could be verified; `scan_statistics.verification` also holds `active`, `verified`, `runs_7d`, `gap`, `run_id` and `at`. An operation whose batch had no error is performed, including an empty batch and a Source whose listing carries the descriptions (every run compares them); a batch with errors carries the operation over.
- The signal that caused a description read (`source_updated_at`, `listing_hash`, `listing_description`, `reopened`, `initial_full` or `rolling_verification`) is stored in the MODIFIED event's `event_evidence.signal` and in the snapshot's `source_metadata.signal`; this is the membership's modification detection method of Requirement 26.2. The version identifier is one of the listing hash fields, so a new version is detected and recorded as a `listing_hash` change. An expired job that is listed again has its description read once, with a conditional request, so it keeps its version only when the description is unchanged (Requirement 23.6).

### 10. Enrichment_Service: LLM batching and budget

**Provider interface:**

```python
class LLMProvider(Protocol):
    name: str
    async def complete_structured(self, request: StructuredRequest) -> ProviderResult: ...
    def estimate_tokens(self, text: str, model: str) -> int: ...

@dataclass
class ProviderResult:
    status: Literal["ok", "truncated", "context_limit", "rate_limited", "error", "uncertain"]
    output_json: dict | None
    usage: Usage | None          # input, output, cached_input tokens as reported by the provider
    provider_request_id: str | None
    retry_after_s: float | None
```

- `MockProvider` is the default. It produces deterministic records from fixtures and can be scripted to return missing, invalid, duplicate, truncated or late records, or to time out.
- `OpenAIProvider` is disabled unless `llm_settings.enabled = true` and `OPENAI_API_KEY` is set. It calls the Responses API with `text.format = {type: "json_schema", strict: true, schema: …}` [Documented].
- Token estimation uses the provider tokenizer when available (the optional `tiktoken` package for OpenAI) and otherwise a conservative estimate of characters divided by 3, plus 10 percent.

**Request format.** System instructions and the job schema come from `llm_output_config.json`. Each job is sent as untrusted data:

```json
{"jobs": [{"correlation_id": "c-<llm_call_item_id>",
           "source_fields": {"title": "…", "location": "…", "posted_at": "…"},
           "description_text": "<<<UNTRUSTED_CONTENT>>> … <<<END_UNTRUSTED_CONTENT>>>"}]}
```

The expected output is `{"records": [{"correlation_id": "…", "extraction_status": "ok" | "insufficient_content", "job": {…all catalogue fields…}}]}`. Every catalogue field is listed in `required` with a nullable type, and `additionalProperties` is false everywhere, as strict mode requires [Documented]. The schema size (about 60 fields at three levels of nesting) is far below the documented strict-mode limits: 5,000 object properties and 10 levels of nesting [Documented].

**Batch sizing**, recalculated for every batch:

```
fixed    = tokens(system instructions + schema + extraction instructions)
in_i     = tokens(job i), for the claimed jobs in queue order
out      = p90 of output tokens per job over the last 200 jobs (1,500 until data exists)
n_ctx    = largest n with fixed + in_1 + … + in_n + n × out ≤ 0.85 × context_window
n_out    = floor(0.85 × max_output_tokens / out)
n_budget = largest n whose estimated tokens and cost fit the remaining daily token and cost budgets
n        = min(llm_batch_size, n_ctx, n_out, n_budget)
```

No batch is formed when the daily request budget is used up or `n_budget` is 0.

`context_window`, `max_output_tokens`, prices and rate limits per model come from `llm_settings.models[model]`. No model value is written in source code. A description that is too long to fit even alone is classified `unresolved` with the reason `input_too_large`, and the CEO report lists it.

**Budget reservation** (one transaction under `pg_advisory_xact_lock(hashtext('jm:llm_budget'))`):

```sql
SELECT count(*) FILTER (WHERE request_status IN ('reserved','sent','succeeded','failed','uncertain')) AS requests,
       coalesce(sum(input_tokens + output_tokens) FILTER (WHERE request_status <> 'released'), 0)   AS tokens,
       coalesce(sum(estimated_cost)             FILTER (WHERE request_status <> 'released'), 0)    AS cost,
       count(*) FILTER (WHERE request_status IN ('reserved','sent'))                                AS in_flight
  FROM llm_calls
 WHERE requested_at >= :budget_day_start AND requested_at < :budget_day_end;
-- accept only if requests + 1 <= daily_llm_request_budget
--             and tokens + est_tokens <= daily_llm_token_budget
--             and cost + est_cost <= daily_llm_cost_budget
--             and in_flight < max_enrichment_workers
--             and month_cost + est_cost <= monthly_llm_cost_budget
--   where month_cost is the same cost sum over the calendar month of the budget day
INSERT INTO llm_calls (provider, model, purpose, batch_size, schema_version, input_tokens, output_tokens,
                       estimated_cost, currency, request_status, requested_at)
VALUES (…, :est_in, :est_out, :est_cost, :currency, 'reserved', clock_timestamp()) RETURNING id;
INSERT INTO llm_call_items (…) SELECT …;  -- one row per job, processing_status 'pending'
```

- While a call is `reserved` or `sent`, its token and cost columns hold the reserved upper-bound estimate. After the response, they are replaced with the provider's reported usage. If the provider reports nothing, the estimate is kept.
- The budget day is calendar-based in `llm_settings.budget_timezone` (default UTC). Daily usage comes from `llm_calls`, indexed on `requested_at`, so no counter row is ever contended.
- A failed reservation leaves the enrichment tasks queued (`available_at = next check`, default 5 minutes, or the start of the next budget day). Extraction is unaffected (Requirement 8.4).
- Estimated cost is `(input_tokens − cached_input_tokens) × price_input + cached_input_tokens × price_cached_input + output_tokens × price_output`, with prices per million tokens from `llm_settings.models[model]` (Property 22). A reservation uses the same formula with estimated tokens and no cached tokens.

**Call life cycle:**

```mermaid
stateDiagram-v2
  [*] --> reserved: budget reserved (atomic)
  reserved --> sent: compare-and-set before network send
  reserved --> released: TTL expired before send (sweeper) or caller aborts
  sent --> succeeded: response parsed (per-item outcomes recorded)
  sent --> failed: provider error response (request counted, usage if reported)
  sent --> uncertain: timeout or connection lost after send (estimate stays counted)
  succeeded --> [*]
  failed --> [*]
  uncertain --> [*]
  released --> [*]
```

- The worker changes the call from `reserved` to `sent` with `UPDATE … WHERE id = :id AND request_status = 'reserved'` in its own small transaction immediately before sending. If no row is updated, the sweeper has released the reservation, and the worker must reserve again instead of sending (AC-42).
- The manager's budget sweeper releases `reserved` rows older than `reservation_ttl_s` (default 120 s). It marks `sent` rows older than `request_timeout + uncertain_grace_s` (default 300 s) as `uncertain`, which covers a worker that died after sending (AC-43).
- An uncertain call stays counted. Its items go back to `retry_waiting`. A late response cannot arrive afterwards, because the HTTP connection is closed. A retry is a new call with a new reservation. Provider-side charges for the lost response cannot be prevented, and the conservative accounting keeps that loss inside the budget.

**Response handling** (one fenced transaction per batch; enrichment tasks use the same fencing as monitoring tasks):

```mermaid
flowchart TD
  R[Provider result] --> W{Status}
  W -- error or rate_limited --> WF[Whole-request failure: every item retry_waiting with backoff;<br/>429 sets blocked_until on the provider host_limits row]
  W -- truncated or context_limit --> SP{Batch size > 1?}
  SP -- yes --> SPL[Split in halves, retry_mode split]
  SP -- no --> UNR[Single item: retry once with reduced output, then unresolved]
  W -- uncertain --> UNC[Items retry_waiting; call stays counted]
  W -- ok --> P[Parse records by correlation_id]
  P --> D{Per expected item}
  D -- valid record --> SAVE[Store version if snapshot is latest, else superseded]
  D -- invalid record --> RI[retry_mode single]
  D -- missing record --> RM[retry_mode single]
  P --> DUP[Duplicate correlation_id: identical copies are accepted once, conflicting copies make the item invalid]
  P --> UX[Unknown correlation_id: ignored and counted in error_details]
```

**Per-item validation** with the Pydantic model generated from `llm_output_config.json`:
- Types and enumeration values must match.
- `salary_min <= salary_max`, `experience_min_years <= experience_max_years`, and graduation years between 1950 and the current year plus 10.
- Each `locations[]` entry has a city, state and country consistent with the `countries`, `states` and `cities` arrays.
- Any field that the backend controls (IDs, timestamps, `job_url` and `application_url` when the Source supplied them) is overwritten with the backend value, never taken from the LLM (Requirement 30.7).
- A URL that the backend did not supply must appear in the job's input (the description or its source fields). An invented URL is a value not supported by the input, so the record is invalid (Requirement 30.6).
- A record with `extraction_status = insufficient_content` must leave every job field null. It is stored as a version with `validation_status = 'valid_with_warnings'`, so the job counts as processed and is never sent again for the same snapshot.
- The record schema is the `records.items` schema of `llm_output_config.json`, checked with JSON Schema (Draft 2020-12). The Pydantic model that converts the values (dates, decimals) is generated from the same schema, so no field list is written twice.

**Storing a version** (in the batch transaction):
1. Lock every affected `jobs` row in id order (`… WHERE id = ANY(:ids) ORDER BY id FOR UPDATE`), following the lock order in section 7. This serializes version writes per job.
2. For each valid item: if `raw_job_id` is not the job's latest snapshot (`max(captured_at, id)` for the job), set `llm_call_items.processing_status = 'superseded'`, store no version, and complete the task (AC-26).
3. Otherwise run `INSERT INTO job_versions … ON CONFLICT (raw_job_id, schema_version, processing_pipeline_version) DO NOTHING`, with `version_number = max + 1` for the job. If the insert does nothing, the existing version with that key is used.
4. Set `jobs.current_version_id`, `raw_jobs.processing_status = 'processed'` and `llm_call_items.resulting_job_version_id`.
5. Fill `new_version_id`, `previous_version_id` and the structured `changed_fields` into the pending `NEW`, `MODIFIED` or `LINKED` event of the snapshot's capturing run. The structured differences are appended to `changed_fields` as one element, `{"structured": [field names]}`, after the listing-level entries.

**Reuse before calling** (D-11). Before it reserves budget, the Enrichment_Service checks each claimed task's snapshot for a version with the current `schema_version` and `processing_pipeline_version`. Such a version exists after a crash between storing and completing, or when a job returned to earlier content. The task completes without a provider call. If the snapshot is still the latest, `current_version_id` points to that version, and `raw_jobs.processing_status` becomes `reused`. Versions stay insert-only (Requirement 33.9), and no budget is spent on a description that was already processed.

**Fully processed** (Requirement 30.9). The manager's progress tick (every 60 s) sets `execution_status = 'fully_processed'` on each run in `extracted_pending_enrichment` once no open enrichment task carries its `origin_run_id` (index `ix_tasks_enrich_origin`). A run that created no enrichment task becomes `fully_processed` in its own final commit. Deciding this in one place avoids a race between two enrichment transactions that finish a run's last tasks at the same moment.

**Core build (task 9) and the parts added by task 18.**
- One enrichment claim is one batch: the claim locks up to `llm_batch_size` claimable tasks with `SKIP LOCKED` and gives them one lease token. Busy enrichment workers are the distinct `worker_id` values of running enrichment tasks, compared with `max_enrichment_workers`. A task whose payload has `retry_mode = 'single'` (an invalid, missing or conflicting record, or a truncated response) is claimed alone.
- The item rows take their ids from the identity sequence first, so each correlation ID is `c-<id>` from the start.
- A batch that does not fit the model limits releases the jobs that do not fit to the queue without counting a retry. A job that cannot fit even alone fails permanently with `input_too_large` and its snapshot becomes `unresolved`.
- A failed reservation releases the batch to the queue without a retry, until the next check or the end of the budget period, whichever comes first (`min(period end, now + 5 minutes)`, or 5 s for the in-flight limit), with the error `LLM budget unavailable: <limit>`. A configured provider that this build does not have, or a paid provider with `llm_settings.enabled = false`, releases the batch for 5 minutes, also without a retry. `PATCH /system-config` that raises a budget limit or changes the provider makes those waiting tasks available at once (Requirement 32.8).

**Budget_Guard and failure handling as built (task 18).**
- `reserve_call` checks, under the budget lock and in this order, the daily requests, tokens and estimated cost, the calendar month's estimated cost (in `budget_timezone`) and the calls in flight (any day), and raises `BudgetExhausted` with the limit's name. `release_call` gives an unsent reservation back. The manager loop `budget` (every 15 s) runs `sweep_budget`: `reserved` calls older than `reservation_ttl_s` become `released` (items `request_failed`), `sent` calls older than `request_timeout + uncertain_grace_s` become `uncertain` (items `uncertain`, still counted).
- Each call's final status and reported usage are written right after its response, so the halves of a split batch do not keep the finished calls in flight; the batch commit writes them again unchanged.
- Batch sizing is `plan_batch`: jobs in queue order are packed while the request's input plus `n × out` fits 85 percent of the context window, `n × out` fits 85 percent of the output limit, the request fits the model's `tpm`, and its tokens and cost fit the remaining budget; `out` is the 90th percentile of output tokens per job over the last 200 jobs of succeeded calls (1,500 until such calls exist). A job that cannot fit even alone (including `tpm`) is unresolved with `input_too_large`; when only the budget keeps every job out, no batch is formed and the jobs wait as for a failed reservation.
- A truncated or context-limit response of several jobs is split in halves inside the same claim, depth first; each half is a new request with its own reservation. A single job is retried once alone with reduced output (task payload `reduced_output = true`, an extra instruction in the request), then unresolved (`output_too_large` or `input_too_large`). A budget stop in the middle releases the remaining halves.
- A 429 blocks the provider's `host_limits` row (the endpoint's host, or `<provider>.llm` without an endpoint) with its `Retry-After`; while the block lasts, a claimed batch is released until `blocked_until` without a retry.
- The OpenAI adapter (`app/llm/openai.py`) sends `POST {endpoint}/responses` with `instructions`, one user message holding the job payload, `max_output_tokens`, `store: false` and `text.format = {type: json_schema, name, schema, strict: true}`; it maps `status = incomplete` with `max_output_tokens` to `truncated`, HTTP 429 to `rate_limited`, HTTP 400 `context_length_exceeded` to `context_limit`, other error responses, refusals and non-JSON text to `error`, and a timeout or lost connection after the request was written to `uncertain`. It records `usage.input_tokens`, `usage.input_tokens_details.cached_tokens`, `usage.output_tokens` and the `x-request-id` header (or the response id). Token estimates use tiktoken's `o200k_base` when its encoding file is available locally, and the conservative estimate otherwise. The adapter is built only when `OPENAI_API_KEY` is set, and used only when `llm_settings.provider = "openai"` and `enabled = true`; the endpoint comes from `llm_settings.endpoint`.
- The CEO report raises `llm_budget_exhausted` once per limit that holds enrichment tasks back, naming the limit, the waiting tasks, their next check and the open enrichment backlog (Requirement 32.7).
- A timeout or a lost connection after sending marks the call `uncertain` (still counted) and retries its jobs with backoff.

**Retry limits.** An item has at most `max_retries` attempts after its first, counted on its enrichment task. After that, the task is `failed_permanent`, `raw_jobs.processing_status` becomes `unresolved` and the item counts as terminal for the "fully processed" rule.

### 11. Onboarding_Service and Repair_Service

**Onboarding (`website_learning` task):**
1. **Probe** (lightweight HTTP only, under the host limits): fetch the career URL. Detect the platform from URL patterns, response headers and markup signatures (Platform_Adapter `detect()`). Look for JSON-LD `JobPosting` blocks, embedded JSON, API endpoints used by the page and `robots.txt` rules.
2. **Collect capabilities:** available methods, the pagination style, page sizes (by discovery), date fields, identity fields, description URL pattern, modification indicators (`updated_at`, version fields, ETag and Last-Modified support) and expiration signals (deadline fields, closure feed).
3. **Verify sorting:** take three samples at least `sorting_sample_gap` apart (default 10 minutes, or immediately for fixtures). Type 1 needs descending dates in every sample. Type 2 needs a stable relative order of overlapping identities. Otherwise the Source is Type 3. Type 4 needs an incremental capability exercised and verified: a request with `updated_since` returns only changed records, or the sync token round-trips.
4. **Recommend** a type and method using the decision tree in section 8. An administrator can override it with `PUT /sources/{id}/extraction`. A manual assignment validates the parameters against `definitions.source_config`, runs the activation transaction of step 7 and cancels the Source's open `website_learning` task.
5. **AI-assisted discovery** runs only if steps 1 to 3 cannot produce a valid configuration and `llm_settings.learning_enabled = true` (default false). The LLM receives the page structure (a shortened DOM outline plus samples) and must return a document that matches `website_extraction_config.json#/definitions/source_config`: selectors, field mappings, pagination descriptors and declarative browser actions only. Strings are checked against allowlists. JavaScript, code, URLs outside the Source's domain and SQL-like text are rejected. The learning call goes through the same Budget_Guard.
6. **Validate** on representative pages: at least 3 listing pages (or all pages if fewer), at least 5 descriptions, unique and stable identities across two fetches, a valid pagination end condition, at least 95 percent of required fields present, and sorting as claimed. Then run a **no-LLM extraction test**, which is a full scan with the candidate configuration and no LLM involvement.
7. **Activate:** in one transaction, increment `configuration_version`, append to `configuration_history` with status `active`, set `configuration_status = 'active'`, store `structure_fingerprint`, delete incompatible `page_cache` rows and queue `initial_full_extraction`.

**Browser use during learning.** The probe in step 1 uses HTTP only. If it finds that the Source needs a browser, the learning task sets `extraction_parameters.requires_browser = true`, which updates the generated `requires_browser` column. It then releases itself to the queue without counting a retry. Its next claim counts against `max_browser_workers` like any browser task (Requirement 16.4).

**Implementation notes** (`app/onboarding/`):
- Candidate order (Requirement 11.2): a Platform_Adapter detected from the page's signatures (embed scripts, links, URL patterns), the Source's own JSON endpoint (the page is JSON, or advertises `<link rel="alternate" type="application/json">` or `data-jobs-api`), JSON-LD `JobPosting` blocks, then the largest group of repeated elements with links (generic HTML). A page with scripts, almost no links and none of these is a browser candidate.
- Adapters detected on a page that a platform host serves use the platform's official API host. A page served by a fixture host (tests and local development only) uses that host, because the fixtures serve platform-shaped responses themselves.
- Generic JSON inference maps fields from common key names, finds the total, cursor, next-link or page-number pagination by trying the second page, and finds the page-size parameter by asking for 3 items.
- Page-size discovery (Property 30): candidates in ascending order up to `max_permitted_page_size`. A size is accepted when the response holds exactly that many listings, or the whole reported list while the list is shorter. The first capped or failed size ends the search.
- Sorting verification (Property 23): `runtime_defaults.onboarding.sorting_samples` (default 3) samples of the first page, `sorting_sample_gap_s` (default 600 s, none for fixture hosts) apart. Between samples the task releases itself without a retry and keeps its samples in `execution_payload.learning`. Type 1 needs dates on at least 95 percent of listings, descending in every sample. Type 2 needs no usable dates, a stable relative order across samples, and identities whose numbers fall down the list. A stable order alone does not show that new jobs appear at the top, so without that evidence the Source is Type 3. A listing that arrives in one response (`pagination.type = none`) is Type 3, because an incremental walk could not stop earlier.
- Type 4 verification: a synchronization token in the response that round-trips, or an updated-since parameter (`updated_since`, `updatedSince`, `modified_since`, `since`) that returns fewer listings than the full list, all newer than the time sent. A `deleted` list becomes `deleted_path`; a closure feed is never assumed, so a reconciliation schedule is created.
- The browser phase renders the page with `wait_for_network_idle`, infers the listing from the rendered DOM and picks the visible load-more or next button (by its id) or an end marker.
- Validation (`validate_candidate`) reads the complete listing with no page cache (the no-LLM extraction test), fetches the first 3 pages again to compare identities, reads 5 descriptions, checks the 95 percent field rule and unique identities, and confirms the claimed sorting with the samples plus the page just read. The report is stored in the history entry and in `scan_statistics.onboarding`, with the recommendation and its reasons.
- Outcome: a passing candidate goes through the activation transaction of step 7 with `reason = onboarding`. A failing one is appended to `configuration_history` with status `rejected` and its report. A Source that is not active yet then gets `configuration_status = 'failed'`, which the CEO report lists. A 4xx probe is recorded the same way, while a temporary network error is retried with backoff.
- Operations merged into a learning task (for example an initial extraction) are carried to a follow-up task at completion; learning itself runs alone.
- An adapter that relies on an undocumented endpoint is neither activated nor used for a Source until `access_policy.undocumented_adapters` lists it (Requirement 19.5). Both activation and each run check this.
- AI-assisted learning sends a page outline (tags, ids, classes, link targets and short text, at most 12,000 characters) inside the untrusted-content delimiters, with `definitions.source_config` as the schema. It reserves an `llm_calls` row with `purpose = website_learning` through the Budget_Guard. The answer must pass `check_declarative`: the schema, the allowed browser actions, URLs on the Source's host or its adapter's API host, and no javascript URLs, script elements, code calls, arrow functions, event handlers, SQL-like or shell-like text. A rejected proposal is recorded with its problems.
- `POST /sources/{id}:learn` queues learning. `POST /sources/{id}:validate` records a candidate as `pending_validation` in the history and queues the learning task, which validates it and activates it only with `activate = true`. `GET /sources/{id}/configuration-history` returns the history.

**Structure fingerprint:** `sha256` of a structural signature. For HTML this is the tag path of each configured selector plus the classes of the listing container. For JSON it is the sorted key paths of a listing item. Text content is excluded, so job changes do not change the fingerprint.

**Failure classification and repair** (`website_repair`):

| Failure | Class | Action |
|---|---|---|
| DNS error, connect timeout, 5xx, 429 | temporary | retry with backoff; Host_Limiter block; no repair |
| Selector missing, required fields missing, parse error, JSON key paths missing | structural | after 2 consecutive structural failures, queue repair |
| Zero results where previous count > 0 and no "no jobs" marker | suspect structural | verify with a second fetch, then structural if repeated |
| Duplicate pages or broken pagination | structural | repair |
| Sorting drift | sorting | complete scan now; re-verify sorting at the next learning run |
| Count change above threshold | suspect | Reconciler `suspect` path (section 9) |
| Different platform detected | migration | full re-learning |

Repair steps: compare structure fingerprints, then try the Source's earlier active configurations and the platform adapter defaults, then (if enabled) AI-assisted candidate generation. Each candidate goes through the onboarding validation. A candidate that fails is stored in `configuration_history` with status `rejected` and its validation report, and the active version is unchanged (AC-29). If `repair_max_attempts` (default 3) fail, `configuration_status` becomes `failed` and the CEO report lists the Source as needing manual intervention. Throughout, failing runs are not validated, so no job is expired (AC-13, AC-45).

**Manual rollback** (Requirements 21.8 and 21.9): `POST /sources/{id}:rollback` with `{"version": n}` (admin only). The requested entry must exist in `configuration_history` with a passing validation report, which means status `active` or `superseded`; any other status returns 409 and leaves the active configuration unchanged. An accepted rollback runs the normal activation transaction:
1. `configuration_version` is incremented and the old snapshot is copied into the new version.
2. The replaced entry is recorded as `rolled_back`.
3. Incompatible `page_cache` rows are deleted.
4. A queued or waiting run of the Source picks up the new version at its next claim.

Because the version number always increases, cache and run records never confuse the restored configuration with the original one.

### 12. Config_Service and the shared files

**`configurations/website_extraction_config.json`** (one file for all Sources):

```json
{
  "config_version": "1.0.0",
  "schema_version": 1,
  "runtime_defaults": {"max_pages": 2000, "count_tolerance": {"abs": 2, "pct": 0.005},
                       "mass_drop_threshold": 0.30, "type2": {"k_store": 20, "k_stop": 3},
                       "persist_chunk_rows": 2000, "last_seen_granularity_s": 21600},
  "methods": {"http_html": {…}, "http_json": {…}, "json_ld": {…}, "public_api": {…}, "browser": {…}},
  "strategies": {"type1": {…}, "type2": {…}, "type3": {…}, "type4": {…}},
  "pagination": {"page_number": {…}, "offset_limit": {…}, "cursor": {…}, "next_link": {…},
                 "load_more": {…}, "infinite_scroll": {…}},
  "platforms": {"greenhouse": {"documented": true, …}, "lever": {"documented": true, …},
                "smartrecruiters": {"documented": true, …}, "workday": {"documented": false, …},
                "oracle_recruiting": {"documented": false, …}, "generic_html": {…}, "generic_json": {…}},
  "url_normalization": {"tracking_param_denylist": ["utm_*", "gclid", "fbclid", "mc_*"]},
  "browser_actions_allowed": ["goto", "wait_for_selector", "click", "scroll_until", "select_option", "extract"],
  "definitions": {"source_config": {…JSON Schema for career_sources JSONB values…}}
}
```

**`configurations/llm_output_config.json`:** `config_version`, `schema_version`, system instructions (including the prompt-injection rule), extraction instructions, the bulk-request and correlation-ID rules, missing-information rules (use null, never guess), field definitions with types, nullability and enumerations (for example `work_mode` is one of `onsite`, `remote`, `hybrid` or null), normalization rules (ISO 3166 country codes, ISO 4217 currency codes, salary period enumeration) and validation rules.

Loading and reloading:
- Both files are validated at load with Pydantic models plus JSON Schema. Each process checks the file hash every 30 s and on `SIGHUP`.
- An invalid new file is rejected. The last valid version stays in use and an error is logged (Requirement 10.3).
- `system_config` is read fresh inside every claim transaction. Processes also poll `configuration_version` every 10 s and listen on `jm_config`, which the API sends after each update.
- Effective Source configuration is the shared method, strategy and platform defaults, overlaid with `career_sources.extraction_parameters` overrides, then validated against `definitions.source_config`.

### 13. API

FastAPI routers under `/api/v1`. Every response uses `{"data": …, "meta": {…}, "errors": []}`. Errors are `{"code": "…", "message": "…", "details": {…}}` with matching HTTP status codes (400, 401, 403, 404, 409, 422 and 429). Lists use cursor pagination with `limit` (at most 200) and `cursor`.

| Area | Endpoints (examples) | Roles |
|---|---|---|
| Companies | `POST/GET /companies`, `GET/PATCH /companies/{id}`, `POST /companies/{id}:enable/disable` | admin (write), all (read) |
| Sources | `POST /sources`, `POST /sources:import-csv`, `PATCH /sources/{id}`, `PUT /sources/{id}/extraction`, `PATCH /sources/{id}/parameters`, `POST /sources/{id}:learn`, `POST /sources/{id}:validate`, `GET /sources/{id}/configuration-history`, `POST /sources/{id}:extract`, `POST /sources/{id}:enable/disable`, `PUT /sources/{id}/access-authorization` (including `undocumented_adapters`), `POST /sources/{id}:rollback`. A duplicate normalized URL and monitoring scope returns 409 with the existing Source ID; in a CSV import it is reported per row as `already_registered` | admin; operator can trigger learn, validate and extract |
| Reminders | `POST /sources/{id}/reminders` (one or several fixed times), `PATCH /reminders/{id}`, `GET /reminders/upcoming`, `POST /reminders/{id}:pause/resume` | admin, operator |
| Workers | `GET /workers/active`, `GET /workers/capacity`, `GET /tasks/{id}`, `GET /runs`, `PATCH /system-config` (including `max_agents`), `POST /allocation:pause/resume`, `POST /tasks/{id}:retry` | admin (config), operator |
| Jobs | `GET /jobs` (filters), `GET /jobs/{id}`, `GET /jobs/{id}/history`, `GET /jobs/{id}/versions`, `GET /jobs/{id}/events`, `GET /jobs/new`, `/modified`, `/expired` and `/reopened` (with a `since` parameter), `POST /jobs/{id}/review-resolution` | all (read), admin (review) |
| Reports | `GET /reports/ceo`, `GET /reports/manager-progress`, `GET /reports/llm-usage`, `GET /reports/costs`, `GET /reports/companies/{id}`, `GET /reports/failures`, `GET /reports/resources`, `GET /health` (no authentication) | all |

**Build gate.** `PUT /sources/{id}/extraction` and `PATCH /sources/{id}/parameters` accept extraction types 1 to 5 with every extraction method (`SUPPORTED_EXTRACTION_TYPES` and `SUPPORTED_EXTRACTION_METHODS` in `app/services/sources.py`). Per-type rules return 422: Type 5 needs the browser method and `scan_strategy`, the browser method is Type 5 only, and Type 4 needs `extraction_parameters.sync` (section 8). An undocumented adapter without a recorded authorization returns 409.

**Worker endpoints** (task 13):
- `GET /workers/capacity` returns separate values (Requirement 5.6): for monitoring, the configured maximum, running tasks, available capacity, the pause flag and `min_agents`; the browser maximum, running browser tasks and their free slots; busy enrichment workers; the HTTP limits and the live process count; and existing, available, busy and draining workers per server and in total, from `agent_workers`.
- `GET /workers/active` lists the running leases, which are authoritative, and the live registry rows. Lease tokens are never returned, by this endpoint or by `GET /tasks/{id}`.
- `GET /runs` is the execution history, newest first, filtered by Source, status or type, with cursor pagination.
- `PATCH /system-config` (admin) validates the merged row before writing and returns 422 with the validation errors otherwise. It increments `configuration_version` and sends `NOTIFY jm_config`. `POST /allocation:pause` and `:resume` (admin) set `runtime_settings.allocation_paused` the same way.
- `POST /tasks/{id}:retry` (admin, operator) accepts only a `failed_permanent` task; other statuses return 409. A monitoring task's operations go to the Source's waiting task, with the idempotency key `retry:<task id>:<completion time>`, so a repeated request returns the same task. The Source's failure count and backoff are cleared. An enrichment task returns to the queue with `retry_count = 0`, and its snapshot returns from `unresolved` to `pending`.

**Review resolution** (task 16): `POST /jobs/{id}/review-resolution` with `{"action": "confirm_separate"}` or `{"action": "link_to", "target_job_id": …}` and an optional `note`; admin only. A job that is not in review, or that was merged, returns 409; a target of another company, the job itself or a merged target returns 422; a missing or superfluous `target_job_id` returns 422. The effects are described in section 9 (Rules). Each decision writes a `review_resolved` event on the record with `resolved_by`, the action and the note.

**Search filters on `GET /jobs`** (all combinable, applied to `current_jobs`):
- `company_id`, `country`, `state`, `city` and `skills` match array columns with `&&` or `@>` (GIN indexes).
- `qualification` matches `minimum_qualification` or `eligible_degrees`. `graduation_year` matches `eligible_graduation_years @> ARRAY[y]`.
- `experience_min`, `experience_max`, `salary_min`, `salary_max` and `salary_currency` are range filters.
- `employment_type`, `work_mode`, `fresher_eligible`, `job_category`, `posted_from`, `posted_to`, `deadline_from`, `deadline_to` and `status` (default `active`) are equality or range filters.
- Sorting is by `posted_at`, `application_deadline`, `salary_max` or `last_seen_at`, with `id` added for stable order.
- As built (task 20, `app/services/job_search.py`): `country`, `state`, `city` and `skills` are repeatable parameters. A location filter matches any given value; every given skill must be a required or preferred skill. `qualification` matches `minimum_qualification` or one of `eligible_degrees`. Salary and experience filters match jobs whose range overlaps the requested range: `coalesce(max, min) >= requested min` and `coalesce(min, max) <= requested max`, so a job that states one bound still matches and a job without the value does not. Date bounds are inclusive. `status` defaults to `active`; `any` returns every status. Merged jobs never appear (the view excludes them).
- NULL sort values come last in both directions. The cursor is a keyset `(sort, order, value, job_id)`, so pages stay stable while rows change, and a cursor is rejected (400) for another sort order.
- A filter on a version field adds `version_id IS NOT NULL`, which lets PostgreSQL plan the view's outer join as an inner join and start from the version indexes. Migration 0002 adds `ix_jobs_current_version` and expression indexes for the four range-overlap expressions (`ix_job_versions_salary_upper` and `_lower`, `ix_job_versions_experience_upper` and `_lower`). Property 65's plan test checks that the country, skill, graduation-year, salary, employment-type and posting-date filters read their indexes on 20,000 seeded jobs.
- `GET /jobs/{id}` returns the job (also a merged or inactive one) with its current version and Source memberships; `/versions` and `/events` are newest first with an integer cursor (the last version number or event id); `/history` returns the job, memberships, a summary of every version and every event, oldest first. `GET /jobs/new`, `/modified`, `/expired` and `/reopened` list one row per event since `since` (default: the last 24 hours), newest first.

**Authentication:** `X-API-Key` header. Keys come from the `API_KEYS` environment variable as JSON (`[{"key_sha256": "…", "role": "admin", "name": "ops-1"}]`), and only key hashes are stored in the environment. Keys are compared in constant time. Each route declares its allowed roles.

### 14. CEO_Agent reporting

**Manager progress snapshot** (Milestone 1). The leader's progress loop checks every 5 s and writes a `manager_progress` row once `runtime_settings.progress_snapshot_interval_s` (default 60 s) has passed since the previous snapshot. The same transaction applies the fully processed rule (section 10). The period runs from the previous snapshot to now. `resource_metrics` holds the queue per pool, the tasks finished and runs ended in the period, the runs still waiting for enrichment, live workers by status, capacity (`max_agents`, running monitoring tasks, free slots, `max_enrichment_workers`, busy enrichment workers), the enrichment backlog with its oldest waiting task, the period's events by type, LLM calls, tokens and cost, and the runs that became fully processed in this tick.

**Current-status report** (Milestone 1). `GET /reports/ceo?type=current` and the `app reporting` process (every `JM_REPORT_INTERVAL_S`, default 300 s, until task 21.1 adds the periodic reports) build the report in one transaction that runs `SET LOCAL ROLE jm_reporting` and a 60 s `statement_timeout`. The period is the current day in `REPORT_TIMEZONE` up to now. Counts of companies, Sources, active reminders (`scheduled_tasks`), open tasks (`pending_tasks`) and live workers describe the current state; completed and failed tasks, events and LLM usage cover the period. `resource_metrics.extraction` reports runs whose extraction finished separately from fully processed runs, next to the enrichment backlog (Requirement 2.5). `critical_issues` uses the codes `llm_budget_exhausted`, `tasks_failed_permanently`, `llm_calls_uncertain`, `review_backlog`, `sources_need_attention`, `repeated_source_failures`, `verification_gap` (one per active Source whose `scan_statistics.verification.gap` is true, Requirement 26.6) and `suspect_reconciliation` (one per active Source with a `scan_statistics.suspect` entry; `critical` once the expiration verification ran and did not confirm the drop, `warning` while it is queued). Other report types return 422 until task 21.1.


- The `reporting` process checks every hour. For each closed period (day, ISO week, month in `REPORT_TIMEZONE`) that has no report, it builds one. A unique index on `(report_type, reporting_period_start, reporting_period_end)` makes generation idempotent (Requirement 2.4). The current-status report is built on request and stored with type `current`.
- Report contents come from aggregate SQL over `runs`, `agent_tasks`, `job_events`, `llm_calls`, `source_jobs` and `career_sources`, plus the latest `manager_progress` snapshot. Large-period reports aggregate the daily reports instead of raw rows, so earlier periods are not recalculated.
- `critical_issues` lists: budget exhausted (with time and backlog), Sources in `failed` or `repairing` status for more than 24 h, a verification gap, repeated failures above the threshold, uncertain LLM calls, a review backlog and `failed_permanent` tasks.
- The optional LLM summary runs only if `llm_settings.report_summary_enabled = true` (default false) and goes through the Budget_Guard.
- Database role `jm_reporting` has SELECT on all tables and INSERT on `management_reports` only. Report transactions switch to it with `SET LOCAL ROLE`, so the login role of the `reporting` and `api` processes must be a member (`GRANT jm_reporting TO <login role>`); `JM_REPORTING_ROLE` names the role and can be emptied where roles are managed differently.
- Report queries are plain SELECT statements, without `FOR UPDATE` or `FOR SHARE`. PostgreSQL reads take no row locks and do not block writers, so report generation cannot delay claims or commits. Each report query runs with a `statement_timeout` (default 60 s) (Requirement 2.8).

## Data Models

### Conventions

- Business identities use `UUID DEFAULT gen_random_uuid()`. High-volume history uses `BIGINT GENERATED ALWAYS AS IDENTITY`.
- All timestamps are `TIMESTAMPTZ`. `created_at` and `updated_at` default to `now()`, and `updated_at` is set by the application on every update.
- Enumerations are `TEXT` with a `CHECK (col IN (…))` constraint (D-10).
- Foreign keys are named `fk_<table>_<column>` and indexes `ix_` or `ux_`. Each foreign key's delete rule is stated in its table.
- JSONB columns default to `'{}'` or `'[]'`, never NULL, unless stated otherwise.
- Columns added beyond the user's required lists are marked **(added)**. All of them were approved in the final approval.

### Entity relationship diagram

```mermaid
erDiagram
  companies ||--o{ career_sources : "has"
  companies ||--o{ jobs : "owns"
  companies ||--o{ job_keys : "scopes"
  companies ||--o{ source_jobs : "scopes"
  companies ||--o{ raw_jobs : "scopes"
  career_sources ||--o{ reminders : "scheduled by"
  career_sources ||--o{ agent_tasks : "worked by"
  career_sources ||--o{ runs : "scanned in"
  career_sources ||--o{ scan_items : "observed in"
  career_sources ||--o{ page_cache : "caches"
  career_sources ||--o{ source_jobs : "lists"
  career_sources ||--o{ raw_jobs : "captured from"
  career_sources ||--o{ job_events : "context"
  host_limits ||--o{ career_sources : "limits by domain"
  reminders ||--o{ agent_tasks : "creates"
  agent_tasks ||--o{ runs : "attempts"
  agent_tasks ||--o{ llm_call_items : "enrichment items"
  raw_jobs ||--o{ agent_tasks : "enriched by"
  runs ||--o{ scan_items : "contains"
  runs ||--o{ raw_jobs : "produced"
  runs ||--o{ job_events : "produced"
  jobs ||--o{ job_keys : "identified by"
  jobs ||--o{ source_jobs : "membership"
  jobs ||--o{ raw_jobs : "snapshots"
  jobs ||--o{ job_versions : "versions"
  jobs ||--o{ job_events : "history"
  jobs |o--o| job_versions : "current_version"
  source_jobs ||--o{ scan_items : "matched"
  source_jobs ||--o{ raw_jobs : "captured as"
  source_jobs ||--o{ job_events : "context"
  raw_jobs ||--o{ job_versions : "structured into"
  raw_jobs ||--o{ llm_call_items : "submitted as"
  llm_calls ||--o{ llm_call_items : "contains"
  job_versions ||--o{ llm_call_items : "result of"

  system_config { smallint id PK "always 1" int max_agents jsonb llm_settings jsonb runtime_settings bigint configuration_version }
  companies { uuid id PK text company_name boolean is_active }
  career_sources { uuid id PK uuid company_id FK text normalized_url text monitoring_scope smallint extraction_type text extraction_method jsonb extraction_parameters jsonb previous_checkpoint int configuration_version }
  reminders { uuid id PK uuid source_id FK text reminder_type text schedule_type timestamptz next_execution_at text status }
  host_limits { bigint id PK text domain UK timestamptz blocked_until timestamptz next_allowed_request_at }
  agent_tasks { bigint id PK uuid source_id FK bigint raw_job_id FK uuid reminder_id FK text task_type text task_status uuid lease_token timestamptz lease_expires_at text idempotency_key UK }
  runs { bigint id PK bigint task_id FK uuid source_id FK text execution_status text scan_coverage boolean validated_complete }
  scan_items { bigint id PK bigint run_id FK uuid source_id FK uuid source_job_id FK text occurrence_key }
  page_cache { bigint id PK uuid source_id FK int configuration_version text request_key text etag }
  jobs { uuid id PK uuid company_id FK uuid current_version_id FK text status }
  job_keys { bigint id PK uuid company_id FK uuid job_id FK text identifier_namespace text identifier_value }
  source_jobs { uuid id PK uuid source_id FK uuid job_id FK text identity_fingerprint text status int consecutive_missing_count }
  raw_jobs { bigint id PK uuid job_id FK uuid source_job_id FK bigint run_id FK text content_hash text processing_status }
  job_versions { uuid id PK uuid job_id FK bigint raw_job_id FK int version_number text schema_version }
  job_events { bigint id PK uuid job_id FK text event_type jsonb event_evidence }
  llm_calls { bigint id PK text provider text model text request_status timestamptz requested_at }
  llm_call_items { bigint id PK bigint llm_call_id FK bigint raw_job_id FK text correlation_id text processing_status }
  management_reports { bigint id PK text report_type timestamptz reporting_period_start timestamptz reporting_period_end }
  agent_tasks |o--o{ agent_workers : "current task"
  agent_workers { text worker_id PK text instance_id text worker_status bigint current_task_id FK timestamptz last_heartbeat_at }
```

`host_limits` is linked to `career_sources` by the `domain` value only, not by a foreign key, because provider hosts such as `api.openai.com` also have rows.

### Table 1: system_config

One row only (`CHECK (id = 1)`).

| Column | Type | Null | Default | Constraint or note |
|---|---|---|---|---|
| id | SMALLINT | no | 1 | PK, `CHECK (id = 1)` |
| max_agents | INTEGER | no | 50 | `>= 0` |
| min_agents | INTEGER | no | 0 | `>= 0`, `<= max_agents` |
| max_enrichment_workers | INTEGER | no | 10 | `>= 0`; also the simultaneous LLM request limit |
| max_global_http_requests | INTEGER | no | 100 | `> 0` |
| max_http_requests_per_worker | INTEGER | no | 5 | `> 0` |
| max_browser_workers | INTEGER | no | 2 | `>= 0` |
| cpu_threshold | NUMERIC(5,2) | no | 75 | `0 < x <= 100` |
| memory_threshold | NUMERIC(5,2) | no | 80 | `0 < x <= 100` |
| worker_idle_timeout | INTERVAL | no | '60 seconds' | `> 0` |
| request_timeout | INTERVAL | no | '30 seconds' | `> 0` |
| heartbeat_interval | INTERVAL | no | '30 seconds' | `> 0` |
| lease_duration | INTERVAL | no | '120 seconds' | `>= 2 × heartbeat_interval` |
| max_retries | SMALLINT | no | 3 | `0..10` |
| llm_batch_size | SMALLINT | no | 10 | `1..100` |
| daily_llm_request_budget | INTEGER | no | 500 | `>= 0` |
| daily_llm_token_budget | BIGINT | no | 3,000,000 | `>= 0` (approved default) |
| daily_llm_cost_budget | NUMERIC(12,4) | no | 2.0000 | `>= 0`, currency in `llm_settings.currency` (approved default) |
| monthly_llm_cost_budget | NUMERIC(12,4) | no | 60.0000 | **(added, approved)** `>= 0`; calendar month in `llm_settings.budget_timezone` |
| default_verification_interval | INTERVAL | no | '24 hours' | `> 0` |
| default_reconciliation_interval | INTERVAL | no | '24 hours' | `> 0` |
| default_missing_threshold | SMALLINT | no | 2 | `>= 1` |
| configuration_version | BIGINT | no | 1 | incremented by the application on every update |
| updated_at | TIMESTAMPTZ | no | now() | |
| llm_settings | JSONB | no | '{}' | **Approved addition.** Provider, `enabled` (false), model, endpoint, `models.{name}.{context_window, max_output_tokens, price_input_per_mtok, price_cached_input_per_mtok, price_output_per_mtok, rpm, tpm}`, `currency`, `budget_timezone`, `reservation_ttl_s`, `uncertain_grace_s`, `learning_enabled`, `report_summary_enabled`. Validated by a Pydantic model. |
| runtime_settings | JSONB | no | '{}' | **(added, approved).** `allocation_paused`, scaler steps and cooldowns, claim batch size, backoff base and maximum, `max_task_duration`, retention days, progress snapshot interval, `leader_retry_interval`, `operating_window`. |

The budget token and cost defaults are placeholders sized for 500 requests of 10 jobs each. They are listed in Requested Approvals.

### Table 2: companies

| Column | Type | Null | Default | Constraint or note |
|---|---|---|---|---|
| id | UUID | no | gen_random_uuid() | PK |
| company_name | TEXT | no | | `length(trim(company_name)) > 0` |
| company_website | TEXT | yes | | absolute http(s) URL, validated by the API |
| company_logo | TEXT | yes | | URL |
| industry | TEXT | yes | | |
| headquarters | TEXT | yes | | |
| country | TEXT | yes | | ISO 3166-1 alpha-2 when known |
| metadata | JSONB | no | '{}' | |
| is_active | BOOLEAN | no | true | |
| created_at, updated_at | TIMESTAMPTZ | no | now() | |

Indexes: `ux_companies_name_website (lower(company_name), lower(coalesce(company_website,'')))` (CSV import is idempotent on it) and `ix_companies_active (is_active)`.

### Table 3: career_sources

| Column | Type | Null | Default | Constraint or note |
|---|---|---|---|---|
| id | UUID | no | gen_random_uuid() | PK |
| company_id | UUID | no | | FK companies, ON DELETE RESTRICT |
| career_url | TEXT | no | | as registered |
| normalized_url | TEXT | no | | URL normalization (section 9) |
| domain | TEXT | no | | lowercase punycode host |
| monitoring_scope | TEXT | no | 'all' | for example `all` or `dept=engineering` |
| extraction_type | SMALLINT | yes | | `1..5`; NULL until onboarding |
| extraction_method | TEXT | yes | | `public_api`, `http_json`, `http_html`, `json_ld`, `browser` |
| recruitment_platform | TEXT | yes | | `workday`, `greenhouse`, `lever`, `oracle_recruiting`, `smartrecruiters`, `generic_html`, `generic_json`, `other` |
| sorting_mode | TEXT | yes | | `newest_first`, `oldest_first`, `stable_custom`, `unsorted`, `unknown` |
| sorting_field | TEXT | yes | | for example `posted_at`, `updated_at` |
| sorting_verified | BOOLEAN | no | false | true after a Type 1 or 2 activation; cleared by sorting drift (section 8) |
| date_available | BOOLEAN | no | false | |
| pagination_type | TEXT | yes | | `page_number`, `offset_limit`, `cursor`, `next_link`, `load_more`, `infinite_scroll`, `none` |
| extraction_parameters | JSONB | no | '{}' | endpoint, request templates, page size, selectors, field mappings, overrides, `scan_strategy` (Type 5), `requires_browser`, boilerplate rules |
| identity_strategy | JSONB | no | '{}' | key namespace order, `url_param_allowlist`, `fingerprint_fields` |
| change_detection_strategy | JSONB | no | '{}' | `has_updated_at`, `has_version`, `listing_full_description`, `etag`, `last_modified`, `incremental: {kind, param, verified_at}`, `closure_feed`, `detail_404_is_closure`, `older_modifications` |
| configuration_version | INTEGER | no | 0 | 0 means not configured |
| configuration_status | TEXT | no | 'pending_onboarding' | `pending_onboarding`, `learning`, `validating`, `active`, `degraded`, `repairing`, `failed`, `disabled` |
| configuration_history | JSONB | no | '[]' | last 20 entries `{version, status: active, superseded, rejected or rolled_back, snapshot, validation_report, reason, at}` |
| structure_fingerprint | TEXT | yes | | SHA-256 hex |
| previous_checkpoint | JSONB | no | '{}' | `{incremental: {type, …per-type fields (section 8), run_id, completed_at}, reconciliation: {run_id, completed_at, observed_count}}` |
| scan_statistics | JSONB | no | '{}' | last counts, durations, `consecutive_failures`, `backoff_until_epoch`, `sorting_drift`, `max_page_size`, `verification: {target_interval, achievable_interval, backlog}` |
| priority | SMALLINT | no | 100 | `0..1000`, higher runs first |
| missing_threshold | SMALLINT | yes | | NULL means the system default |
| verification_interval | INTERVAL | yes | | NULL means the system default |
| reconciliation_interval | INTERVAL | yes | | NULL means the system default |
| last_attempt_at, last_success_at, last_full_scan_at, next_verification_at | TIMESTAMPTZ | yes | | `last_success_at` is the last validated scan of any kind; `last_full_scan_at` is the last validated complete reconciliation |
| is_active | BOOLEAN | no | true | |
| created_at, updated_at | TIMESTAMPTZ | no | now() | |
| requires_browser | BOOLEAN | no | generated | **(added)** `GENERATED ALWAYS AS (extraction_method = 'browser' OR coalesce((extraction_parameters->>'requires_browser')::boolean, false)) STORED`; used by the claim query |
| access_policy | JSONB | no | '{}' | **(added, approved).** `{authorized_at, authorized_by, scope, robots_reviewed, terms_reviewed, notes, live_validation: {status, report_ref, reviewed_by, reviewed_at}}`, where `status` is `pending`, `passed` or `failed`. Written only by the access-authorization endpoint (Risk 2). |

Constraints: `ux_sources_url_scope UNIQUE (normalized_url, monitoring_scope)`, and `CHECK (extraction_type IS NULL OR extraction_type <> 5 OR extraction_parameters ? 'scan_strategy')`.
Indexes: `ix_sources_company (company_id)`, `ix_sources_active_status (is_active, configuration_status)`, `ix_sources_domain (domain)`, `ix_sources_next_verification (next_verification_at) WHERE is_active`.

### Table 4: reminders

| Column | Type | Null | Default | Constraint or note |
|---|---|---|---|---|
| id | UUID | no | gen_random_uuid() | PK |
| source_id | UUID | no | | FK career_sources, ON DELETE CASCADE |
| reminder_type | TEXT | no | | `incremental_discovery`, `complete_reconciliation`, `description_verification`, `expiration_verification` |
| schedule_type | TEXT | no | | `interval`, `fixed_time` |
| interval_seconds | INTEGER | yes | | `>= 60`; required when `interval` |
| scheduled_local_time | TIME | yes | | required when `fixed_time` |
| timezone | TEXT | no | 'UTC' | IANA name, validated by the application |
| next_execution_at | TIMESTAMPTZ | no | | grid slot |
| last_execution_at | TIMESTAMPTZ | yes | | last dispatched Occurrence time |
| last_success_at | TIMESTAMPTZ | yes | | last satisfied Occurrence time |
| priority | SMALLINT | no | 100 | `0..1000` |
| status | TEXT | no | 'scheduled' | `scheduled`, `dispatched`, `paused` |
| is_active | BOOLEAN | no | true | |
| created_at, updated_at | TIMESTAMPTZ | no | now() | |

Constraints: `CHECK ((schedule_type = 'interval' AND interval_seconds IS NOT NULL AND scheduled_local_time IS NULL) OR (schedule_type = 'fixed_time' AND scheduled_local_time IS NOT NULL AND interval_seconds IS NULL))`, and `ux_reminders_schedule UNIQUE (source_id, reminder_type, schedule_type, coalesce(interval_seconds, 0), coalesce(scheduled_local_time, '00:00'::time), timezone)` (as an expression index).
Indexes: `ix_reminders_due (next_execution_at) WHERE is_active AND status = 'scheduled'`, `ix_reminders_source (source_id)`.

### Table 5: host_limits

| Column | Type | Null | Default | Constraint or note |
|---|---|---|---|---|
| id | BIGINT identity | no | | PK |
| domain | TEXT | no | | `UNIQUE` |
| max_parallel_requests | SMALLINT | no | 2 | `>= 1` |
| minimum_request_interval_ms | INTEGER | no | 1000 | `>= 0` |
| requests_per_minute | INTEGER | no | 30 | `>= 1` |
| blocked_until | TIMESTAMPTZ | yes | | |
| next_allowed_request_at | TIMESTAMPTZ | yes | | pacing cursor |
| consecutive_failures | INTEGER | no | 0 | `>= 0` |
| last_response_status | SMALLINT | yes | | |
| updated_at | TIMESTAMPTZ | no | now() | |

A row is created with `INSERT … ON CONFLICT DO NOTHING` when the first Source on a domain is registered, and for the LLM provider host. The defaults are deliberately conservative.

### Table 6: agent_tasks

| Column | Type | Null | Default | Constraint or note |
|---|---|---|---|---|
| id | BIGINT identity | no | | PK |
| reminder_id | UUID | yes | | FK reminders, ON DELETE SET NULL (the creating reminder; further Occurrences are in the payload) |
| source_id | UUID | yes | | FK career_sources, ON DELETE CASCADE; required for source-level tasks, also set on enrichment tasks for reporting |
| raw_job_id | BIGINT | yes | | FK raw_jobs, ON DELETE CASCADE; required exactly for `llm_enrichment` |
| task_type | TEXT | no | | the 8 types in section 2 |
| task_priority | SMALLINT | no | 100 | `0..1000` |
| task_status | TEXT | no | 'queued' | `queued`, `running`, `retry_waiting`, `completed`, `failed_permanent`, `cancelled` |
| worker_id | TEXT | yes | | `<instance>/<pid>/<n>` |
| execution_payload | JSONB | no | '{}' | section 2 |
| scheduled_at | TIMESTAMPTZ | no | | earliest Occurrence or request time |
| available_at | TIMESTAMPTZ | no | now() | claimable from |
| started_at, completed_at | TIMESTAMPTZ | yes | | |
| lease_token | UUID | yes | | new for every claim |
| lease_expires_at | TIMESTAMPTZ | yes | | database clock |
| last_heartbeat_at | TIMESTAMPTZ | yes | | |
| retry_count | SMALLINT | no | 0 | `>= 0` |
| pipeline_version | TEXT | no | | code pipeline version at creation |
| idempotency_key | TEXT | yes | | `UNIQUE`; `occ:<reminder_id>:<epoch>` (scheduler), `carry:<task id>` (carry-over), `manual:<request id>` (API), `enrich:<raw_job_id>:<pipeline_version>:<origin_run_id>` (enrichment) |
| error_message | TEXT | yes | | |
| created_at, updated_at | TIMESTAMPTZ | no | now() | |

Check constraints:
- `(task_type = 'llm_enrichment') = (raw_job_id IS NOT NULL)`
- `task_type = 'llm_enrichment' OR source_id IS NOT NULL`
- `(task_status = 'running') = (lease_token IS NOT NULL AND worker_id IS NOT NULL AND lease_expires_at IS NOT NULL)`

Partial unique indexes:
- `ux_tasks_source_running (source_id) WHERE task_status = 'running' AND task_type <> 'llm_enrichment'`
- `ux_tasks_source_waiting (source_id) WHERE task_status IN ('queued','retry_waiting') AND task_type <> 'llm_enrichment'`
- `ux_tasks_enrichment_open (raw_job_id) WHERE task_type = 'llm_enrichment' AND task_status IN ('queued','running','retry_waiting')`

Indexes:
- `ix_tasks_claim_monitoring (task_priority DESC, available_at, id) WHERE task_status IN ('queued','retry_waiting') AND task_type <> 'llm_enrichment'`
- `ix_tasks_claim_enrichment (task_priority DESC, created_at, id) WHERE task_status IN ('queued','retry_waiting') AND task_type = 'llm_enrichment'`
- `ix_tasks_lease (lease_expires_at) WHERE task_status = 'running'`
- `ix_tasks_worker (worker_id) WHERE task_status = 'running'`
- `ix_tasks_source_created (source_id, created_at DESC)`
- `ix_tasks_raw_job (raw_job_id)`
- `ix_tasks_finished (completed_at) WHERE task_status IN ('completed','failed_permanent','cancelled')`
- `ix_tasks_enrich_origin ((execution_payload->>'origin_run_id')) WHERE task_type = 'llm_enrichment' AND task_status IN ('queued','running','retry_waiting')` (fully processed check)

### Table 7: runs

| Column | Type | Null | Default | Constraint or note |
|---|---|---|---|---|
| id | BIGINT identity | no | | PK; this is the execution attempt ID |
| task_id | BIGINT | yes | | FK agent_tasks, ON DELETE SET NULL |
| source_id | UUID | yes | | FK career_sources, ON DELETE CASCADE |
| worker_id | TEXT | no | | |
| configuration_version | INTEGER | no | | Source configuration version; shared file versions are in `performance_metrics.config_versions` |
| execution_type | TEXT | no | | main operation performed, for example `incremental_discovery`, `complete_reconciliation`, `drift_fallback_complete`, `initial_full_extraction`, `description_verification`, `website_learning` |
| started_at | TIMESTAMPTZ | no | | |
| ended_at | TIMESTAMPTZ | yes | | |
| execution_duration_ms | INTEGER | yes | | `>= 0` |
| execution_status | TEXT | no | 'running' | `running`, `extracted_pending_enrichment`, `fully_processed`, `partial`, `failed`, `lost`, `released` |
| scan_coverage | TEXT | no | 'none' | `none`, `incremental`, `complete`, `partial` |
| expected_job_count, observed_job_count | INTEGER | yes | | |
| pages_processed, http_requests | INTEGER | no | 0 | |
| bytes_downloaded | BIGINT | no | 0 | |
| new_jobs_count, modified_jobs_count, unchanged_jobs_count, missing_jobs_count, expired_jobs_count, reopened_jobs_count, duplicate_jobs_count | INTEGER | no | 0 | |
| validation_status | TEXT | no | 'not_validated' | `not_validated`, `valid`, `invalid`, `suspect` |
| validated_complete | BOOLEAN | no | false | `CHECK (NOT validated_complete OR (scan_coverage = 'complete' AND validation_status = 'valid'))` |
| performance_metrics | JSONB | no | '{}' | phase durations, cache and 304 counts, `config_versions`, operation outcomes, Occurrence outcomes, `missed_occurrences`, enrichment counters |
| error_details | JSONB | yes | | classification, messages, failing selectors |

Run outcomes map onto Requirement 24.1 as follows:

| Outcome | Stored as |
|---|---|
| Successful incremental scan | `scan_coverage = incremental`, `validation_status = valid` |
| Successful complete reconciliation | `validated_complete = true` |
| Partial scan | `execution_status = partial` |
| Failed scan | `execution_status = failed` |
| Successful extraction with pending enrichment | `execution_status = extracted_pending_enrichment` |

Indexes: `ix_runs_source_started (source_id, started_at DESC)`, `ix_runs_task (task_id, id)` (current-attempt check), `ix_runs_open (execution_status) WHERE execution_status IN ('running','extracted_pending_enrichment')`, `ix_runs_started (started_at)`, `ix_runs_reconciliation (source_id, started_at DESC) WHERE validated_complete`.

### Table 8: scan_items

| Column | Type | Null | Default | Constraint or note |
|---|---|---|---|---|
| id | BIGINT identity | no | | PK |
| run_id | BIGINT | no | | FK runs, ON DELETE CASCADE |
| source_id | UUID | no | | FK career_sources, ON DELETE CASCADE |
| source_job_id | UUID | yes | | FK source_jobs, ON DELETE SET NULL; matched membership |
| occurrence_key | TEXT | no | | identity key used in this scan, with `#n` for fingerprint groups |
| external_job_id | TEXT | yes | | |
| listing_title | TEXT | yes | | |
| listing_url | TEXT | yes | | normalized |
| listing_hash | TEXT | yes | | SHA-256 hex |
| listing_metadata | JSONB | no | '{}' | raw listing fields |
| page_number | INTEGER | yes | | |
| observed_at | TIMESTAMPTZ | no | now() | |
| matching_status | TEXT | no | | `matched`, `new`, `review`, `duplicate_in_scan`, `linked` |

Constraints: `ux_scan_items_run_occurrence UNIQUE (run_id, occurrence_key)` (a duplicate listing in one scan is stored once and counted in `runs.duplicate_jobs_count`).
Indexes: `ix_scan_items_source_run (source_id, run_id)`, `ix_scan_items_source_job (source_job_id)`, `ix_scan_items_observed (observed_at)` (retention).
Written with `COPY` or a multi-row insert in the fenced commit of complete scans and review cases. Incremental scans write only new and review items.

### Table 9: page_cache

| Column | Type | Null | Default | Constraint or note |
|---|---|---|---|---|
| id | BIGINT identity | no | | PK |
| source_id | UUID | no | | FK career_sources, ON DELETE CASCADE |
| configuration_version | INTEGER | no | | entries for other versions are ignored and then purged |
| request_key | TEXT | no | | SHA-256 of method, URL and normalized parameters |
| page_identifier | TEXT | no | | for example `page=3` or a cursor fingerprint |
| page_hash | TEXT | no | | |
| etag | TEXT | yes | | |
| http_last_modified | TEXT | yes | | stored exactly as received |
| cached_job_identifiers | TEXT[] | no | '{}' | |
| cached_listing_metadata | JSONB | no | '[]' | per listing: identity keys and listing_hash |
| next_page_information | JSONB | no | '{}' | |
| last_checked_at | TIMESTAMPTZ | no | now() | |
| expires_at | TIMESTAMPTZ | no | | |

Constraints: `ux_page_cache_key UNIQUE (source_id, configuration_version, request_key)`. Index: `ix_page_cache_expires (expires_at)`.

### Table 10: jobs

| Column | Type | Null | Default | Constraint or note |
|---|---|---|---|---|
| id | UUID | no | gen_random_uuid() | PK; permanent identity |
| company_id | UUID | no | | FK companies, ON DELETE RESTRICT |
| current_version_id | UUID | yes | | FK job_versions, ON DELETE SET NULL, `DEFERRABLE INITIALLY DEFERRED` |
| status | TEXT | no | 'active' | `active`, `missing`, `expired`, `review` |
| first_seen_at, last_seen_at | TIMESTAMPTZ | no | | |
| closed_at | TIMESTAMPTZ | yes | | set when the job becomes expired |
| reopened_at | TIMESTAMPTZ | yes | | |
| created_at, updated_at | TIMESTAMPTZ | no | now() | |
| merged_into_job_id | UUID | yes | | **(added)** FK jobs; set when an administrator links a review job into another; such rows are hidden from `current_jobs` |

Indexes: `ix_jobs_company_status (company_id, status)`, `ix_jobs_status_last_seen (status, last_seen_at DESC)`.

### Table 11: job_keys

| Column | Type | Null | Default | Constraint or note |
|---|---|---|---|---|
| id | BIGINT identity | no | | PK |
| company_id | UUID | no | | FK companies, ON DELETE CASCADE |
| job_id | UUID | no | | FK jobs, ON DELETE CASCADE |
| identifier_namespace | TEXT | no | | `req_id`, `platform:<name>[:<tenant>]`, `canonical_url`, `apply_url`, `ext:<name>` |
| identifier_value | TEXT | no | | normalized |
| created_at | TIMESTAMPTZ | no | now() | |

Constraints: `ux_job_keys_scope UNIQUE (company_id, identifier_namespace, identifier_value)`. Composite fingerprints are never stored here (Requirement 22.8). Index: `ix_job_keys_job (job_id)`.

### Table 12: source_jobs

| Column | Type | Null | Default | Constraint or note |
|---|---|---|---|---|
| id | UUID | no | gen_random_uuid() | PK |
| source_id | UUID | no | | FK career_sources, ON DELETE CASCADE |
| company_id | UUID | no | | FK companies |
| job_id | UUID | no | | FK jobs, ON DELETE CASCADE |
| external_job_id | TEXT | yes | | |
| canonical_job_url | TEXT | yes | | normalized |
| application_url | TEXT | yes | | normalized |
| identity_fingerprint | TEXT | yes | | not unique |
| matching_method | TEXT | no | | `req_id`, `platform_id`, `canonical_url`, `apply_url`, `ext_id`, `fingerprint`, `fingerprint_occurrence`, `manual` |
| matching_confidence | NUMERIC(4,3) | no | 1.0 | `0..1` |
| listing_hash, description_hash | TEXT | yes | | |
| source_updated_at | TIMESTAMPTZ | yes | | |
| first_seen_at, last_seen_at | TIMESTAMPTZ | no | | |
| last_verified_at, next_verification_at | TIMESTAMPTZ | yes | | |
| expiration_at | TIMESTAMPTZ | yes | | |
| etag, http_last_modified | TEXT | yes | | |
| consecutive_missing_count | SMALLINT | no | 0 | `>= 0` |
| last_absence_run_id | BIGINT | yes | | FK runs, ON DELETE SET NULL; makes absence counting idempotent |
| status | TEXT | no | 'active' | `active`, `missing`, `expired`, `review` |
| created_at, updated_at | TIMESTAMPTZ | no | now() | |

Constraints: `ux_source_jobs_source_job UNIQUE (source_id, job_id)`.
Indexes:
- `ux_source_jobs_external UNIQUE (source_id, external_job_id) WHERE external_job_id IS NOT NULL`
- `ix_source_jobs_url (source_id, canonical_job_url)`
- `ix_source_jobs_fingerprint (source_id, identity_fingerprint)`
- `ix_source_jobs_job (job_id)`
- `ix_source_jobs_status (source_id, status)`
- `ix_source_jobs_verification (source_id, next_verification_at) WHERE status = 'active'`

### Table 13: raw_jobs

| Column | Type | Null | Default | Constraint or note |
|---|---|---|---|---|
| id | BIGINT identity | no | | PK |
| company_id | UUID | no | | FK companies |
| source_id | UUID | no | | FK career_sources, ON DELETE CASCADE |
| source_job_id | UUID | no | | FK source_jobs, ON DELETE CASCADE |
| job_id | UUID | no | | FK jobs, ON DELETE CASCADE |
| run_id | BIGINT | yes | | FK runs, ON DELETE SET NULL |
| raw_title | TEXT | yes | | |
| raw_description | TEXT | yes | | normalized text that is sent to the LLM |
| raw_content | TEXT | yes | | original HTML or JSON, compressed by TOAST, size-limited |
| source_metadata | JSONB | no | '{}' | listing fields, URLs, dates, HTTP validators |
| content_hash | TEXT | no | | SHA-256 of the normalized description and key listing fields |
| processing_status | TEXT | no | 'pending' | `pending`, `processing`, `processed`, `reused`, `superseded`, `unresolved` |
| captured_at | TIMESTAMPTZ | no | | most recent capture of this content; moves forward when the job returns to it (section 9, Snapshot rules) |
| created_at | TIMESTAMPTZ | no | now() | |

Constraints: `ux_raw_jobs_job_hash UNIQUE (job_id, content_hash)`. An unchanged description never creates a second snapshot (Requirement 34.6). Content the job had before reuses its existing row, whose `captured_at` moves forward so that it becomes the latest snapshot again (section 9, Snapshot rules). Change detection compares with the membership's stored hashes, not with every snapshot.
Indexes: `ix_raw_jobs_job_captured (job_id, captured_at DESC, id DESC)` (latest-snapshot check), `ix_raw_jobs_run (run_id)`, `ix_raw_jobs_status (processing_status) WHERE processing_status IN ('pending','processing')`.

### Table 14: job_versions

| Column | Type | Null | Default | Constraint or note |
|---|---|---|---|---|
| id | UUID | no | gen_random_uuid() | PK |
| job_id | UUID | no | | FK jobs, ON DELETE CASCADE |
| raw_job_id | BIGINT | no | | FK raw_jobs, ON DELETE RESTRICT |
| version_number | INTEGER | no | | `>= 1` |
| schema_version | TEXT | no | | from `llm_output_config.json` |
| model_name | TEXT | no | | |
| processing_pipeline_version | TEXT | no | | |
| *all catalogue fields* | as in the Structured Job Field Catalogue | yes | | for example `countries TEXT[]`, `locations JSONB`, `salary_min NUMERIC` |
| validation_status | TEXT | no | 'valid' | `valid`, `valid_with_warnings` |
| generated_at | TIMESTAMPTZ | no | | LLM response time |
| created_at | TIMESTAMPTZ | no | now() | |

Constraints:
- `ux_job_versions_number UNIQUE (job_id, version_number)`
- `ux_job_versions_idem UNIQUE (raw_job_id, schema_version, processing_pipeline_version)`
- `CHECK (salary_min IS NULL OR salary_max IS NULL OR salary_min <= salary_max)`
- `CHECK (experience_min_years IS NULL OR experience_max_years IS NULL OR experience_min_years <= experience_max_years)`

Indexes:
- `ix_job_versions_job (job_id, version_number DESC)`
- GIN on `countries`, `states`, `cities`, `required_skills`, `preferred_skills`, `eligible_degrees` and `eligible_graduation_years`
- B-tree on `(employment_type)`, `(work_mode)`, `(job_category)`, `(posted_at)`, `(application_deadline)`, `(salary_min, salary_max)` and `(experience_min_years, experience_max_years)`

Search filters join through `jobs.current_version_id`, so these indexes serve `current_jobs` queries.

### Table 15: job_events

| Column | Type | Null | Default | Constraint or note |
|---|---|---|---|---|
| id | BIGINT identity | no | | PK |
| job_id | UUID | no | | FK jobs, ON DELETE CASCADE |
| source_job_id | UUID | yes | | FK source_jobs, ON DELETE SET NULL |
| source_id | UUID | yes | | FK career_sources, ON DELETE SET NULL |
| run_id | BIGINT | yes | | FK runs, ON DELETE SET NULL |
| event_type | TEXT | no | | `new`, `modified`, `missing`, `expired`, `reopened`, `restored`, `linked`, `review`, `review_resolved` |
| previous_status, new_status | TEXT | yes | | |
| previous_version_id, new_version_id | UUID | yes | | FK job_versions, ON DELETE SET NULL |
| changed_fields | JSONB | no | '[]' | listing-level fields at detection; structured differences added after enrichment |
| event_evidence | JSONB | no | '{}' | must contain `dedupe_key`; plus signals, matching evidence and closure source |
| event_timestamp | TIMESTAMPTZ | no | clock_timestamp() | |

Constraints: `CHECK (event_evidence ? 'dedupe_key')` and `ux_job_events_dedupe UNIQUE ((event_evidence->>'dedupe_key'))`. No `unchanged` event type exists (Requirement 23.5).
Indexes: `ix_job_events_job_time (job_id, event_timestamp DESC)`, `ix_job_events_type_time (event_type, event_timestamp DESC)` (serves the new, modified, expired and reopened lists), `ix_job_events_run (run_id)`.

### Table 16: llm_calls

| Column | Type | Null | Default | Constraint or note |
|---|---|---|---|---|
| id | BIGINT identity | no | | PK |
| provider | TEXT | no | | `mock`, `openai`, … |
| model | TEXT | no | | |
| provider_request_id | TEXT | yes | | |
| purpose | TEXT | no | | `job_enrichment`, `website_learning`, `report_summary` |
| batch_size | SMALLINT | no | | `>= 1` |
| schema_version | TEXT | no | | |
| input_tokens, output_tokens, cached_input_tokens | INTEGER | no | 0 | estimates while `reserved` or `sent`, actual values afterwards |
| estimated_cost | NUMERIC(12,6) | no | 0 | from `llm_settings` pricing |
| currency | TEXT | no | 'USD' | ISO 4217 |
| request_status | TEXT | no | 'reserved' | **approved addition `reserved`**; also `sent`, `succeeded`, `failed`, `uncertain`, `released` |
| requested_at | TIMESTAMPTZ | no | clock_timestamp() | reservation time; defines the budget day |
| completed_at | TIMESTAMPTZ | yes | | |
| duration_ms | INTEGER | yes | | |
| retry_count | SMALLINT | no | 0 | how many attempts its items had used before this call |
| error_details | JSONB | yes | | failure class, HTTP status, finish reason, unknown correlation IDs |

Indexes: `ix_llm_calls_requested (requested_at)`, `ix_llm_calls_open (request_status, requested_at) WHERE request_status IN ('reserved','sent')` (sweeper), `ix_llm_calls_provider_request (provider, provider_request_id)`.

### Table 17: llm_call_items

| Column | Type | Null | Default | Constraint or note |
|---|---|---|---|---|
| id | BIGINT identity | no | | PK |
| llm_call_id | BIGINT | no | | FK llm_calls, ON DELETE CASCADE |
| raw_job_id | BIGINT | no | | FK raw_jobs, ON DELETE CASCADE |
| job_id | UUID | no | | FK jobs, ON DELETE CASCADE |
| enrichment_task_id | BIGINT | yes | | FK agent_tasks, ON DELETE SET NULL |
| correlation_id | TEXT | no | | `c-<id>` |
| batch_position | SMALLINT | no | | informational only, never used for matching |
| processing_status | TEXT | no | 'pending' | `pending`, `succeeded`, `invalid`, `missing`, `duplicate_conflict`, `truncated`, `context_limit`, `request_failed`, `uncertain`, `superseded`, `unresolved` |
| validation_status | TEXT | yes | | `valid`, `invalid` |
| validation_errors | JSONB | no | '[]' | |
| resulting_job_version_id | UUID | yes | | FK job_versions, ON DELETE SET NULL |
| created_at | TIMESTAMPTZ | no | now() | |
| completed_at | TIMESTAMPTZ | yes | | |

Constraints: `ux_llm_call_items_corr UNIQUE (llm_call_id, correlation_id)` and `ux_llm_call_items_raw UNIQUE (llm_call_id, raw_job_id)`.
Indexes: `ix_llm_call_items_raw (raw_job_id)`, `ix_llm_call_items_task (enrichment_task_id)`, `ix_llm_call_items_created (created_at)`.

### Table 18: management_reports

| Column | Type | Null | Default | Constraint or note |
|---|---|---|---|---|
| id | BIGINT identity | no | | PK |
| report_type | TEXT | no | | `current`, `daily`, `weekly`, `monthly`, `custom`, `manager_progress` |
| reporting_period_start, reporting_period_end | TIMESTAMPTZ | no | | `CHECK (reporting_period_end >= reporting_period_start)` |
| total_companies, total_sources, scheduled_tasks, completed_tasks, failed_tasks, pending_tasks, active_workers, new_jobs, modified_jobs, expired_jobs, reopened_jobs, llm_calls_count | INTEGER | no | 0 | |
| total_tokens | BIGINT | no | 0 | |
| total_estimated_cost | NUMERIC(14,6) | no | 0 | |
| resource_metrics | JSONB | no | '{}' | CPU, memory, connection and capacity figures; enrichment backlog; extraction-complete and fully-processed counts |
| report_summary | TEXT | yes | | deterministic text; LLM summary only if enabled |
| critical_issues | JSONB | no | '[]' | `[{code, severity, source_id, message, since}]` |
| generated_at | TIMESTAMPTZ | no | now() | |

Constraints: `ux_reports_period UNIQUE (report_type, reporting_period_start, reporting_period_end) WHERE report_type IN ('daily','weekly','monthly')`.
Index: `ix_reports_type_generated (report_type, generated_at DESC)`.

### Table 19: agent_workers

Approved in the final approval. One row per worker. Only the batched heartbeat and the claim and commit transactions write it. Task ownership is never read from this table.

| Column | Type | Null | Default | Constraint or note |
|---|---|---|---|---|
| worker_id | TEXT | no | | PK, `<instance_id>/<n>` |
| instance_id | TEXT | no | | `<host>/<pid>`, one Worker_Runtime process |
| worker_status | TEXT | no | 'starting' | `starting`, `available`, `busy`, `draining`, `failed`, `terminated` |
| current_task_id | BIGINT | yes | | FK agent_tasks, ON DELETE SET NULL; informational only |
| last_heartbeat_at | TIMESTAMPTZ | no | now() | |
| created_at | TIMESTAMPTZ | no | now() | |
| last_active_at | TIMESTAMPTZ | yes | | end of the last task |
| worker_metadata | JSONB | no | '{}' | pools, browser capability, software version |

Storage: `fillfactor = 50`, so frequent updates stay heap-only. Index: `ix_agent_workers_instance (instance_id)`. The leader's registry sweep (every 30 s) marks workers without a heartbeat for 3 intervals as `failed`. Terminated and failed rows are deleted after 7 days. `GET /workers/capacity` and `GET /workers/active` count only rows with a live status and a heartbeat within 3 intervals, per `instance_id` and in total.

### View: current_jobs

```sql
CREATE VIEW current_jobs AS
SELECT j.id AS job_id, j.company_id, c.company_name, j.status, j.first_seen_at, j.last_seen_at,
       j.closed_at, j.reopened_at, v.id AS version_id, v.version_number, v.schema_version,
       v.generated_at, v.external_job_id, v.job_title, v.job_category, … /* every catalogue field */
  FROM jobs j
  JOIN companies c ON c.id = j.company_id
  LEFT JOIN job_versions v ON v.id = j.current_version_id
 WHERE j.merged_into_job_id IS NULL;
```

A job that has not been enriched yet appears with NULL structured fields. API search uses `status = 'active' AND version_id IS NOT NULL` by default.

### Retention

High-volume tables are cleaned by a manager maintenance task every night. The task deletes in batches of 5,000 rows, and every period is a `runtime_settings` value.

| Table | Default retention | Rule |
|---|---|---|
| scan_items | 14 days | Rows of the 2 most recent validated reconciliation runs per Source are always kept, because review investigations use them. |
| page_cache | until `expires_at` (default 7 days) | Rows from an older configuration version are deleted on activation. |
| agent_tasks | 30 days after completion | Only `completed`, `failed_permanent` and `cancelled` rows are deleted. |
| runs | 180 days | Daily reports already contain the aggregates. `last_absence_run_id` and checkpoint run IDs are SET NULL. |
| llm_call_items | 180 days | |
| llm_calls | 400 days | Kept for cost audit. |
| raw_jobs | Latest snapshot per job and every snapshot referenced by a version are kept. Other snapshots: 180 days. | `raw_content` (the original HTML or JSON) is cleared after 30 days; `raw_description` is kept. |
| job_events | Kept permanently | This is the lifecycle history. Reviewed for partitioning in Phase 21 if volume needs it. |
| job_versions | Kept permanently | Never updated or deleted by the application. `jm_app` has only SELECT and INSERT on this table (Requirement 33.9). |
| management_reports | `manager_progress` 30 days; all others permanent | |

### Columns added beyond the required lists

| Table.column | Reason | Status |
|---|---|---|
| system_config.llm_settings | Configurable pricing and model limits | Approved |
| llm_calls.request_status = `reserved` | Atomic budget reservation | Approved |
| system_config.runtime_settings | Operational tunables, the allocation pause flag and the operating window | Approved |
| system_config.monthly_llm_cost_budget | Monthly estimated cost limit (final approval) | Approved |
| career_sources.access_policy | Live-access authorization record (Risk 2) | Approved |
| career_sources.requires_browser | Generated column used by the claim query | Design detail (derived) |
| jobs.merged_into_job_id | Review resolution by linking two jobs without deleting history | Approved |

The only table beyond the 18 core tables is `agent_workers` (Table 19), approved in the final approval.

## Correctness Properties

*A property is a characteristic or behavior that should hold true across all valid executions of a system: a formal statement about what the system should do. Properties connect human-readable specifications to machine-verifiable correctness guarantees.*

Each property is implemented as a property-based test with Hypothesis (at least 100 generated examples, more for concurrency interleavings) and tagged `Feature: job-monitoring-framework, Property <n>`. Criteria that the testability analysis marked as examples or edge cases are covered by example tests (see Testing Strategy).

**Group A: allocation, capacity and workers**

### Property 1: Global monitoring limit
*For any* fixed `max_agents` value, any number of Worker_Runtime processes and any interleaving of batch claims, lease expiries and recovery sweeps, the number of monitoring tasks in `running` status never exceeds `max_agents`, and with `d` claimable tasks and no other limit, exactly `min(d, max_agents)` run.
**Validates: Requirements 7.1, 7.2, 9.3, 42.3**

### Property 2: One active task per Source
*For any* interleaving of scheduler ticks, claims, completions, releases and recoveries, every Source has at most one running and at most one waiting source-level task, and no batch claim returns two tasks for one Source.
**Validates: Requirements 4.4, 9.3, 28.5**

### Property 3: Browser limit with HTTP isolation
*For any* queue mix of browser and HTTP tasks, running browser tasks never exceed `max_browser_workers`, and while browser capacity is full, claimable HTTP tasks are still claimed up to the monitoring limit.
**Validates: Requirements 16.4, 8.2**

### Property 4: Domain block isolation
*For any* set of Sources over several domains where some domains have `blocked_until` in the future, claims return no task of a blocked domain and return claimable tasks of other domains.
**Validates: Requirements 8.3, 17.6**

### Property 5: Lowered limit blocks new claims only
*For any* running count `r` and new limit `m < r`, every claim returns no task until the running count drops below `m`, and no running task is cancelled by the change.
**Validates: Requirements 7.6**

### Property 6: Capacity arithmetic and worker reuse
*For any* pool state, limit vector (global capacity, local limit, browser slots) and gate state (CPU, memory, database pool wait, HTTP permit wait), the reported available capacity equals the minimum of the applicable limits, the desired worker count never exceeds the local limit and never grows while a gate is closed, and no new worker is created while an Available worker exists.
**Validates: Requirements 5.6, 5.7, 7.3**

### Property 7: Scaling cooldown and resource hysteresis
*For any* load and resource trace, consecutive scale-up actions are at least `scale_up_cooldown` apart, consecutive scale-down actions at least `scale_down_cooldown` apart, and a closed CPU or memory gate opens only after readings stay below the threshold minus the hysteresis margin.
**Validates: Requirements 7.4, 8.6**

### Property 8: Worker state machine
*For any* sequence of runtime events, worker state transitions follow the lifecycle diagram, a worker never holds two leases, and the extraction context, cookies and browser context at the start of an assignment are empty.
**Validates: Requirements 5.1, 5.2, 5.4**

**Group B: leases, persistence and recovery**

### Property 9: Lease fencing
*For any* completion attempt where the worker ID, lease token, attempt ID, running status or `clock_timestamp()` expiry does not match, including a lease that expires during the transaction, the transaction commits nothing.
**Validates: Requirements 35.1, 35.3, 35.4**

### Property 10: Atomic persistence
*For any* failure injected at any statement of a fenced commit, after rollback either all of the run's business rows, its checkpoint change and its task completion exist, or none of them do (intermediate chunks excepted, which are idempotent).
**Validates: Requirements 35.5, 24.4, 15.2**

### Property 11: At-least-once idempotency
*For any* task executed `k >= 1` times, including two manager leaders processing the same reminders, the final set of jobs, keys, memberships, raw snapshots, versions, events and tasks equals the result of one execution.
**Validates: Requirements 35.7, 3.4, 31.12, 34.6**

### Property 12: Lease recovery
*For any* running task whose lease has expired, one recovery sweep marks its current run `lost` and leaves the task either claimable (`retry_waiting` with a backoff) or merged into the Source's waiting task with no Occurrence lost.
**Validates: Requirements 4.6, 35.6**

### Property 13: Backoff and permanent failure
*For any* retry count, the retry delay lies within `[0.5, 1.5] × min(base × 2^n, max_delay)`, and a task that keeps failing reaches `failed_permanent` after exactly `max_retries` retries.
**Validates: Requirements 36.1, 36.2**

### Property 14: No transaction during network calls
*For any* scan or enrichment run against the synthetic servers, no database transaction is open on the worker's connections while an HTTP, browser or LLM request handler is executing.
**Validates: Requirements 34.4, 9.1**

### Property 15: Bulk database access
*For any* Source size, the number of SQL statements a run issues for identity comparison is constant and the number of write statements grows with the number of chunks, not with the number of listings.
**Validates: Requirements 34.2, 34.3, 14.2**

**Group C: scheduling**

### Property 16: Grid-based schedule calculation
*For any* interval anchor, interval length and processing time, and any fixed local time, time zone and processing time, the computed next execution lies on the schedule grid, is strictly after the processing time, and the missed count equals the number of skipped grid slots; and *for any* pause and resume times, a resumed schedule's next execution is the first grid slot after the resume time and no catch-up Occurrence is created for the paused period.
**Validates: Requirements 27.4, 27.8, 28.7, 4.7**

### Property 17: One task per Occurrence
*For any* set of due reminders and any number of concurrent scheduler ticks, each Occurrence key appears in exactly one task payload, and a Source's waiting task lists every Occurrence due for it.
**Validates: Requirements 27.6, 4.2, 28.1**

### Property 18: Occurrence outcomes
*For any* task outcome (set of performed and validated operations, or failure), the satisfied Occurrences are exactly those whose operation was performed and validated, a description verification Occurrence is satisfied only if descriptions were checked, every unsatisfied Occurrence of a completed task appears in the Source's follow-up task, and every Occurrence ends with exactly one outcome.
**Validates: Requirements 28.2, 28.3, 28.4, 28.8**

### Property 19: Only active data schedules work
*For any* mix of active and inactive companies, Sources and reminders, the Scheduler creates tasks only for active reminders of active Sources of active companies.
**Validates: Requirements 4.1**

**Group D: configuration**

### Property 20: Effective configuration merge
*For any* shared strategy defaults and Source overrides, the effective configuration equals the defaults overlaid with the overrides, and it validates against `definitions.source_config`.
**Validates: Requirements 10.5**

### Property 21: Invalid configuration is never activated
*For any* invalid `system_config` update or shared configuration file, the update is rejected, the previous values stay in effect, and every accepted update strictly increases `configuration_version`.
**Validates: Requirements 6.5, 6.6, 10.3**

### Property 22: Configured pricing
*For any* pricing values in `llm_settings` and any reported usage, the stored estimated cost equals the tokens multiplied by the configured prices.
**Validates: Requirements 6.4, 32.6**

**Group E: extraction**

### Property 23: Strategy classification
*For any* Source capability profile, the recommended method is the highest-priority available method, Type 4 is chosen if and only if a verified incremental capability exists, and otherwise the type follows the verified sorting behaviour.
**Validates: Requirements 11.1, 11.2, 11.3, 11.4**

### Property 24: Pagination cursors never become checkpoints
*For any* scan that uses pagination cursors, offsets or page numbers, the stored checkpoint contains no pagination reference.
**Validates: Requirements 11.5**

### Property 25: Type 1 completeness and early stop
*For any* newest-first dataset and checkpoint (boundary timestamp and boundary IDs), the scan returns every job newer than the boundary and every job at the boundary timestamp that is not in the boundary IDs, and requests no page after the first page that ends with a job older than the boundary.
**Validates: Requirements 12.1, 12.2, 12.3, 12.4**

### Property 26: Type 2 completeness and overlap stop
*For any* stable-order dataset with a prefix of new identities and any subset of checkpoint identities removed, the scan returns every new identity, stops after `K_stop` consecutive known identities when enough remain, and otherwise falls back to a complete scan.
**Validates: Requirements 13.1, 13.2, 13.3**

### Property 27: Drift fallback
*For any* observed order that contradicts the stored order or the date order beyond the tolerance, the run sets `drift_detected`, completes as a complete scan and never applies absences from the aborted incremental part.
**Validates: Requirements 13.4**

### Property 28: Type 3 set comparison and minimal description fetches
*For any* stored membership set and observed listing set, the classification equals the set differences (new, matched, absent), every listing page is requested exactly once, and description requests are made only for new, modified, reopened and verification-scheduled jobs.
**Validates: Requirements 14.1, 14.2, 14.3**

### Property 29: Pagination safety
*For any* page sequence containing a repeated page, a missing page, an early cursor end, a runaway sequence, a count shift beyond the tolerance, or (on page-number or offset pagination, without `allow_duplicate_listings`) a listing repeated on a later page, the scan coverage is `partial`; coverage is `complete` only for sequences ending on a valid end condition; in-flight page requests never exceed the concurrency bound; and cursor pages are fetched in sequence.
**Validates: Requirements 18.3, 18.4, 18.5, 18.6, 18.7, 25.5**

### Property 30: Page-size discovery
*For any* server maximum page size and configured permitted maximum, discovery returns the largest candidate size that is accepted and not above the permitted maximum.
**Validates: Requirements 18.2**

### Property 31: Safe HTTP fetching
*For any* URL or redirect chain that resolves to a private, loopback, link-local, multicast or reserved address (including DNS answers that change between validation and connection), the request is refused; and *for any* response larger than the size limit or slower than the timeout, the fetch is aborted.
**Validates: Requirements 17.1, 17.2, 41.4, 41.5**

### Property 32: Conditional request reuse
*For any* cached page with validators, the next request carries `If-None-Match` or `If-Modified-Since`, and a `304` response returns the cached identities and counts as a valid page; and *for any* configuration version change, no cache entry recorded under an earlier version is used.
**Validates: Requirements 17.3, 17.8, 26.3**

### Property 33: Domain pacing across workers
*For any* number of workers and processes requesting one domain, consecutive request start times are at least the domain's effective interval apart.
**Validates: Requirements 17.5**

### Property 34: Access rules respected
*For any* path disallowed by robots.txt, any non-test host without the deployment flag and a recorded authorization, and any resource type outside the browser allowlist, no request is sent.
**Validates: Requirements 17.7, 19.6, 16.3**

### Property 35: Network metrics accuracy
*For any* scan against the synthetic server, the recorded request count and byte count equal the server's own counters.
**Validates: Requirements 17.4**

**Group F: identity, change detection and lifecycle**

### Property 36: URL normalization
*For any* URL, normalization is idempotent, removes every denylisted tracking parameter and keeps every allowlisted job parameter.
**Validates: Requirements 22.3**

### Property 37: Stable identity and key priority
*For any* sequence of scans of the same job with stable identifiers, the job keeps one UUID, the match uses the highest-priority identifier available, and description changes do not change the identity fingerprint.
**Validates: Requirements 22.1, 22.2, 22.4**

### Property 38: No unsafe merges
*For any* listing whose identifiers point to different jobs, or that matches only by similarity, no merge occurs and a review record with evidence exists; and *for any* scan with `n` identical-looking listings without distinguishing identifiers, `n` separate jobs exist.
**Validates: Requirements 22.5, 22.6**

### Property 39: Scoped identifier uniqueness
*For any* two companies, the same namespace and value can be stored for both, while a second identical key within one company is rejected; fingerprints are never constrained as unique.
**Validates: Requirements 22.8**

### Property 40: Change classification
*For any* pair of stored and observed states and any set of available modification signals, the classification is the one given by the decision table using the highest-priority available signal.
**Validates: Requirements 23.1, 23.2**

### Property 41: Normalization invariance
*For any* description, whitespace changes, formatting-only HTML changes and configured boilerplate changes leave the description hash unchanged, while any change to the normalized text of content fields changes it.
**Validates: Requirements 23.3, 23.4**

### Property 42: No unchanged events
*For any* scan, the number of `job_events` rows written equals the number of non-unchanged classifications, and `runs.unchanged_jobs_count` equals the number of unchanged classifications.
**Validates: Requirements 23.5**

### Property 43: Run outcome and checkpoint rules
*For any* combination of coverage, validation result and enrichment state, the stored run status follows the outcome table; an incremental run never changes `last_full_scan_at`; and a partial, failed, lost or released run changes no checkpoint.
**Validates: Requirements 24.1, 24.3, 24.5**

### Property 44: Expiration safety
*For any* run that is incremental, partial, invalid, suspect or affected by an injected failure from the list in Requirement 25.5, no membership's absence count or status changes.
**Validates: Requirements 25.2, 25.5, 25.6**

### Property 45: Two-absence lifecycle
*For any* sequence of validated complete scans (including repeated processing of the same run), a membership becomes missing after the first absence, expired after `missing_threshold` consecutive absences, restored or reopened when observed again, and is counted at most once per run.
**Validates: Requirements 25.3, 25.4, 25.8, 25.9, 25.10**

### Property 46: Global status derivation
*For any* set of memberships of one job, the job's global status is active if any membership is active, otherwise missing if any is missing, otherwise expired.
**Validates: Requirements 25.7**

### Property 47: Rolling verification scheduling
*For any* set of memberships and run history, each verification batch takes the oldest `next_verification_at` first, the batches cover every active membership within the achievable interval, an unchanged verified hash creates no enrichment task, and the achievable interval reported equals the formula over executed runs.
**Validates: Requirements 26.1, 26.4, 26.5, 26.6**

**Group G: LLM processing and budget**

### Property 48: Enrichment coverage
*For any* scan classification, the enrichment tasks created equal the new descriptions plus the meaningfully modified descriptions, no version is created without an LLM call item, and a repeated scan of unchanged content creates no enrichment task.
**Validates: Requirements 30.1, 30.2, 30.3**

### Property 49: Raw data first
*For any* enrichment task, its `raw_jobs` row was committed before any `llm_call_items` row that references it.
**Validates: Requirements 30.4**

### Property 50: Output validation and backend-controlled fields
*For any* returned record, a version is stored only if the record validates against the output schema and the cross-field rules; backend-controlled fields always hold backend values; and extra keys or embedded instructions never cause writes outside the job fields.
**Validates: Requirements 30.5, 30.6, 30.7, 41.6**

### Property 51: Fully processed definition
*For any* set of enrichment outcomes for a run, the run is `fully_processed` if and only if every enrichment task of the run is completed or failed permanently (unresolved).
**Validates: Requirements 30.9**

### Property 52: Batch fits limits
*For any* item token sizes and model limits, the chosen batch's estimated input plus expected output tokens fits within 85 percent of the context window and the output limit, and the batch size never exceeds `llm_batch_size`.
**Validates: Requirements 31.2**

### Property 53: Correlation-based mapping
*For any* permutation of returned records, including missing, duplicate and unknown correlation IDs, each result is assigned only to the job with its correlation ID, and each anomaly is classified as missing, duplicate or unexpected.
**Validates: Requirements 31.3, 31.5**

### Property 54: Call accounting
*For any* batch of `n` jobs, exactly one `llm_calls` row and `n` `llm_call_items` rows exist, and the stored usage equals the provider-reported usage.
**Validates: Requirements 31.4, 31.10**

### Property 55: Failure handling and selective retry
*For any* provider outcome, the failure class is identified correctly; truncation and context-limit failures split the batch in halves down to single items; invalid and missing items are retried individually; and successfully stored items are never sent again.
**Validates: Requirements 31.6, 31.7, 31.8, 31.9**

### Property 56: Stale results never replace newer versions
*For any* interleaving of snapshot creation, snapshot reuse (a return to earlier content) and result arrival for one job, `current_version_id` always refers to the version of the latest snapshot that has a result, results for older snapshots are marked superseded, and a reused snapshot that already has a version gets no new LLM call.
**Validates: Requirements 31.11, 30.3**

### Property 57: Budget is never exceeded
*For any* set of concurrent reservations from any number of processes, the accepted reservations plus recorded usage never exceed the daily request, token or cost limit or the in-flight limit, and a rejected reservation sends no request.
**Validates: Requirements 32.1, 32.2, 32.3**

### Property 58: Reservation recovery
*For any* reservation left in `reserved` past its time-to-live, the sweep releases it and its budget becomes available; *for any* call left in `sent` past the uncertain grace period, it becomes `uncertain`, stays counted, and its items return to the queue.
**Validates: Requirements 32.4, 32.5**

**Group H: data, API and reporting**

### Property 59: Structured data round trip
*For any* valid structured record, storing it in `job_versions` and reading it through `current_jobs` returns every catalogue field unchanged, joined with its canonical job.
**Validates: Requirements 33.2, 33.8**

### Property 60: Retention
*For any* set of rows with timestamps, the retention job deletes exactly the rows older than the configured period that are not protected by a keep rule.
**Validates: Requirements 34.5**

### Property 61: Report accuracy and reuse
*For any* seeded set of tasks, events and LLM calls, every count and sum in a generated report equals the same aggregate computed directly, and generating a closed period twice inserts nothing new.
**Validates: Requirements 2.1, 2.2, 2.4**

### Property 62: Onboarding and repair activation invariant
*For any* candidate configuration (learned, AI-generated or repaired), it becomes active only if it matches the declarative schema, uses only allowed actions and passes both validations; a rejected candidate leaves the active version unchanged and is recorded in the history; an administrator rollback activates a version only if it passed validation; and every registered URL has exactly one learning task.
**Validates: Requirements 20.1, 20.4, 20.5, 20.6, 21.5, 21.6, 21.8, 21.9**

### Property 63: Failure classification
*For any* error, network errors, timeouts and rate-limit responses are classified as temporary and never start AI-assisted repair, while selector, schema and pagination errors are classified as structural.
**Validates: Requirements 21.1, 21.2**

### Property 64: CSV import
*For any* CSV mixing valid and invalid rows, exactly the valid rows are imported (idempotently on re-import) and each invalid row is reported with its line number and reason.
**Validates: Requirements 37.4**

### Property 65: Search correctness
*For any* combination of filters and sort order over seeded jobs, the API returns the same set as an in-memory filter of the same data, and concatenating all pages returns every result exactly once in sort order.
**Validates: Requirements 39.2, 39.3**

### Property 66: API errors and authorization
*For any* invalid request body, the response uses the error envelope with status 422; and *for any* endpoint and role, access is allowed exactly as the role matrix states.
**Validates: Requirements 40.2, 40.4, 41.2**

### Property 67: Secret redaction
*For any* log record containing an API key, a database password, an LLM key or another configured secret pattern, the emitted log line contains the redacted form only.
**Validates: Requirements 41.1, 41.7**

### Property 68: Append-only version history
*For any* sequence of enrichment results, retries, reopenings and stale responses for a job, every stored job version keeps its original content, no version is deleted, and the job's version numbers run from 1 upward without gaps.
**Validates: Requirements 33.9**

### Property 69: No LLM calls during extraction
*For any* monitoring task type (initial full extraction, incremental discovery, complete reconciliation, description verification or expiration verification) on any synthetic Source, the run makes no LLM provider call.
**Validates: Requirements 11.7**

## Error Handling

| Error | Detected by | Handling | Effect on jobs |
|---|---|---|---|
| DNS, connect or read timeout, 5xx | fetcher | retry 2 times per request with backoff; then the run fails with `temporary` | none |
| 429 or 503 with or without `Retry-After` | fetcher | domain `blocked_until`; task back to `retry_waiting` with a counted retry; the claim filter holds it until `blocked_until`; no Source failure is counted | none |
| robots.txt disallow or missing live authorization | fetcher | run fails with `access_denied`; Source `configuration_status = 'degraded'`; CEO critical issue | none |
| Response too large, invalid redirect, blocked address | URL_Guard or fetcher | request refused; run partial or failed | none |
| Selector or field mapping missing, parse error | adapter | run `invalid`; structural failure count; repair after 2 | none |
| Duplicate page, gap, runaway, count shift | pagination | coverage `partial` | none |
| Count drop above threshold | Reconciler | run `suspect`; expiration verification queued | none until verified |
| Lease lost during the run | heartbeat | local cancel; results discarded | none |
| Stale commit (fencing failed) | fenced commit | rollback; `StaleLeaseError` logged with task and run IDs | none |
| Unique violation on an idempotent insert | persistence | `ON CONFLICT DO NOTHING` or merge; counted as a duplicate | none |
| Deadlock or serialization failure | database | transaction retried up to 3 times with jitter | none |
| LLM error, truncation, context limit, uncertain | Enrichment_Service | classes in section 10 | job stays without a new version until success or `unresolved` |
| Budget exhausted | Budget_Guard | enrichment waits; CEO critical issue | none |
| Invalid shared config file | Config_Service | keep the last valid version; error log; CEO critical issue | none |
| Unhandled exception in a worker | supervisor | worker becomes Failed then Terminated; task released (or its lease expires); replacement created on demand | none |
| Database unavailable | all processes | exponential reconnect; workers stop claiming; leases expire safely | none |

Errors are reported in structured JSON logs with `task_id`, `run_id`, `source_id`, `worker_id` and a classification, and summarized in `runs.error_details` and the CEO reports. Secrets are redacted by a logging filter.

## Testing Strategy

**Tools:**
- pytest with pytest-asyncio for unit and integration tests.
- Hypothesis for property-based tests (at least 100 examples each, a deadline suited to database tests).
- A real PostgreSQL server for anything that touches SQL. Where Docker exists, the harness can use a PostgreSQL 16 container. The development machine has no Docker (task 1.1), so the harness creates a private, disposable PostgreSQL 18 cluster with `initdb` under the project's `.pgtest/` directory, listening only on a Unix socket, and deletes it after the session. `JM_TEST_DATABASE_URL` points the tests at any other server instead.
- A synthetic career-site server (a local ASGI app) for HTTP fixtures.
- Playwright against the same server for Type 5.
- `MockProvider` for every LLM test.

The OpenAI adapter is tested only against an HTTP mock that replays the documented response formats.

**Synthetic site server.** One configurable app serves every fixture through parameters:
- job count, page size, the pagination style (all six), sorting mode, date presence, identifier presence (requisition ID, platform ID, URL only, none)
- ETag and Last-Modified support, response delays, error injection (5xx, 429 with `Retry-After`, timeouts), duplicate or missing pages, structural changes (renamed selectors or JSON keys)
- JavaScript-only rendering for Type 5, and platform-shaped JSON responses (Greenhouse-like, Lever-like, SmartRecruiters-like, Workday-like, Oracle-like)

Each platform has at least three variants, which feed the compatibility matrix (AC-44). The server counts requests and bytes, so tests can check network metrics (Property 35).

**Test layout:**

| Folder | Contents |
|---|---|
| `tests/unit/` | pure functions: normalization, fingerprints, grid calculation, classifiers, batch sizing, validation models, capacity arithmetic |
| `tests/property/` | the 69 Hypothesis properties above, tagged with their property number |
| `tests/integration/` | database-backed flows: claim, commit, scan pipelines Types 1 to 5, reconciliation, enrichment, API |
| `tests/concurrency/` | several processes and many coroutines: limits (Properties 1 to 5), fencing races, budget races, manager failover |
| `tests/acceptance/` | AC-1 to AC-50, one test module per scenario, named `test_ac_<n>_*.py` |
| `tests/performance/` | the allocation benchmark (50, 100, 500 simulated workers) and the 50-worker benchmark (AC-16, AC-31) |
| `tests/fixtures/` | site variants, LLM response scripts, CSV files |

**Rules:**
- Tests never reach a live host. The test configuration allowlists only the synthetic server's address and sets `LIVE_ACCESS_ENABLED=false`. A test fixture fails the run if any other outbound connection is attempted (AC-46).
- Every task in `tasks.md` is built test-first: the failing test for the task's criteria is written before the implementation.
- Concurrency tests use real separate processes (`multiprocessing` spawn) against the same container, because coroutines in one process cannot prove cross-process limits.
- Time-dependent behaviour (leases, schedules, TTLs) uses an injectable clock in unit tests and short real durations (for example a 2 s lease) in integration tests.

**Benchmark plan (Phase 21):**

| Benchmark | Setup | Metrics |
|---|---|---|
| Allocation | 50, 100 and 500 simulated workers in 1, 2 and 4 processes; 10,000 short tasks; batch sizes 1, 5 and 10 | claim latency p50, p95 and p99, advisory-lock wait (`pg_locks` and `pg_stat_activity` sampling), claims per second, database CPU and connections, limit violations (must be 0) |
| End to end, 50 workers | 200 synthetic Sources (mixed Types 1 to 4, 2 browser Sources), synthetic latency of 50 to 300 ms, mock LLM with realistic delay | peak CPU and RSS per process, HTTP concurrency, database connections, average Source extraction time, Sources per hour, pages per second, identifiers per second, bandwidth, queue latency, error rate, LLM batching efficiency (jobs per call, tokens per job), estimated cost per day using the configured pricing |

The report records the machine used and labels development-machine results as not representative of EC2. The 4 vCPU and 8 GiB conclusion is stated only from measured numbers (Requirement 43). An optional run on a c6a.xlarge happens only with the user's authorization.

## Security Architecture

| Threat | Control |
|---|---|
| Stolen API key | Only SHA-256 hashes in the environment; constant-time compare; roles (admin, operator, read-only); key rotation by environment change and restart; rate limit per key in the API process |
| SSRF through a registered URL or redirect | The URL_Guard accepts only `http`/`https` on ports 80, 443 and configured ports. It resolves DNS and rejects private (RFC 1918), loopback, link-local (169.254.0.0/16, which includes cloud metadata at 169.254.169.254), CGNAT, multicast, reserved, IPv6 ULA and IPv4-mapped forms. The HTTP transport connects only to the validated IP while sending the original Host header and SNI, which closes the DNS-rebinding gap. Every redirect is validated again, with at most 5 hops. Browser contexts send every request through a local validating proxy owned by the Worker_Runtime (Playwright's `proxy` option), which applies the same checks and IP pinning. A route handler alone cannot stop DNS rebinding, because Chromium resolves host names itself. |
| Oversized or slow responses | Streaming download with a byte limit (default 5 MB per listing page, 2 MB per description), connect and read timeouts, total-time limit per request |
| Prompt injection in job content | Content is wrapped in untrusted delimiters; the system instruction says to ignore instructions inside the content; output is strict schema-validated; backend-controlled fields are overwritten; output can never trigger actions (no tool calls) |
| LLM-generated configuration | Declarative schema only, allowlisted actions, domain-restricted URLs, validation before activation; no `eval` or `exec` path exists anywhere in the code |
| Secrets in logs | A logging filter redacts configured secret values and common patterns (`sk-…`, `Authorization`, `X-API-Key`, DSN passwords) (Property 67) |
| Database privilege | Roles: `jm_migrator` (DDL, used only by Alembic), `jm_app` (DML on all tables, except only SELECT and INSERT on `job_versions`), `jm_reporting` (SELECT on all tables, INSERT on `management_reports`), `jm_api_readonly` (optional, SELECT); no role has superuser; all SQL is parameterized through SQLAlchemy |
| Live-site access | `LIVE_ACCESS_ENABLED=false` by default; per-Source `access_policy.authorized_at` required for any request to a non-test host; scheduled monitoring also requires `access_policy.live_validation.status = 'passed'`; tests refuse non-allowlisted hosts |
| LLM spending | Disabled provider by default; atomic budget reservation; per-day request, token and cost limits |

## Performance Optimization Strategy

- **Network:**
  - The cheapest method first (APIs and JSON before HTML before browser).
  - The largest permitted page size.
  - Conditional requests and the page cache.
  - Incremental scans with early stops (Types 1, 2 and 4).
  - Descriptions fetched only when needed.
  - Bounded concurrent pagination.
  - HTTP/1.1 keep-alive pools per host, with HTTP/2 enabled where the server supports it.
  - Compression (`Accept-Encoding: gzip, br`).
  - Asset blocking in browsers.
  - Rate limits set the pace of large extractions. An initial extraction that must fetch 1,203 descriptions one by one takes about 40 minutes at the default 30 requests per minute for a domain. List endpoints that include full descriptions (for example Greenhouse with `content=true`) avoid those requests, and a long run continues in a follow-up run without repeating work (section 2, Long runs).
- **Database:**
  - One bulk read per run for identity comparison.
  - In-memory set operations.
  - Multi-row inserts or `COPY` for scan items and raw jobs.
  - `INSERT … ON CONFLICT` upserts.
  - Partial indexes sized to active rows only.
  - Batch heartbeats (one statement per process).
  - Fenced commits that are short and chunked.
  - A connection pool of 10 plus 5 overflow per worker process.
  - No transaction across network I/O.
  - `last_seen_at` is written at most once per `last_seen_granularity_s` (default 6 hours) per row, so hourly scans of a 1,000-job Source do not rewrite 1,000 rows every hour.
  - Row locks are taken in one fixed order (section 7, Lock ordering).
- **CPU and memory:**
  - Parsing runs in a thread pool (lxml releases the GIL).
  - Streaming parse for large JSON.
  - Per-run memory bounded by chunked persistence.
  - One shared Chromium process per Worker_Runtime with short-lived contexts.
  - Idle workers terminated after 60 s.
- **LLM:**
  - Batching with correlation IDs.
  - Dynamic batch size.
  - No resubmission of successful items.
  - Unchanged descriptions are skipped.
  - Reopened unchanged jobs reuse their version.
  - Cached-input pricing is tracked.
  - Stable system instructions placed first so providers can reuse cached prompt prefixes [Documented as a provider feature; the savings are not guaranteed].

## Risk Assessment

| ID | Risk | Likelihood | Impact | Mitigation |
|---|---|---|---|---|
| RK-1 | Advisory-lock contention on claims | low at 50, unknown at 500 | allocation latency | Short claim transactions, batch claims, capacity cache with NOTIFY wake-ups, separate lock keys per pool; measured in Phase 21; alternatives A to E in section 4 |
| RK-2 | Real websites differ from fixtures | high | broken or partial scans | Fixture variants per platform, structural detection, validation before activation, rollback, gated live validation (below) |
| RK-3 | No cross-server view of idle workers | resolved | weaker API visibility and autoscaling across servers | `agent_workers` adopted (Risk 3) |
| RK-4 | Undocumented endpoints change or are not permitted | medium | adapter breaks; policy risk | Undocumented adapters disabled per Source until authorized; repair workflow; no assumption of stability |
| RK-5 | LLM output quality (missing or wrong fields) | medium | data quality | Strict schema, cross-field validation, nulls for missing data, per-item retry, `unresolved` classification, version history |
| RK-6 | Mass false expiration | low | data loss in views | Validated complete scans only, mass-drop check, two-absence rule, review groups excluded |
| RK-7 | Budget defaults wrong for the chosen model | medium | stalled enrichment or spend | Configurable limits, CEO backlog reporting, defaults confirmed in Requested Approvals |
| RK-8 | Memory pressure from browsers | medium | slowdown on 8 GiB | Two contexts maximum, memory reserve, resource gate, asset blocking |
| RK-9 | Large initial extractions create long transactions | medium | lock time, bloat | Chunked fenced persistence (D-7) |
| RK-10 | Docker not available locally | unknown | integration and concurrency tests cannot run | Phase 1 check first; fallback: a local PostgreSQL 16 with a test DSN, reported to the user before continuing |

### Risk 1: Allocation contention

Facts used:
- Transaction-level advisory locks are released automatically at the end of the transaction, and lock requests for the same key serialize [Documented].
- `SKIP LOCKED` skips rows locked by other transactions [Documented].
- Advisory locks and regular locks share the lock table, which is sized by `max_locks_per_transaction` and `max_connections` [Documented].

The design uses one fixed key per capacity pool, so the number of locks stays constant.

Expected load: 500 workers with an average task length of 60 s produce about 8 claims per second. With claim transactions of 2 to 5 ms, one serialized lock supports roughly 200 to 500 claims per second before queueing. That is an estimate to be verified, not a measured number. Batch claims divide the lock acquisitions by the batch size.

Benchmark acceptance (AC-31):
- Claim p99 under 50 ms at 500 simulated workers.
- Zero limit violations.
- Zero duplicate Source assignments.

If the p99 is exceeded, the design document records the measurements and the chosen alternative from section 4 before any change is made.

### Risk 2: Real-site compatibility and the live-validation gate

Synthetic tests prove the logic of the framework. They do not prove that any real company website behaves like a fixture. The design therefore adds a gated process that must pass before a production rollout:

1. **Authorization.** The user approves the list of target Sources. For each Source, an administrator records `access_policy` (who, when, scope, robots.txt reviewed, terms reviewed) through `PUT /sources/{id}/access-authorization`. Without it, requests to non-test hosts are refused (Property 34).
2. **Deployment flag.** `LIVE_ACCESS_ENABLED=true` is set only in the validation environment.
3. **Dry run.** One learning task and one complete scan per Source run at the lowest rate (`host_limits` defaults), with the LLM provider set to mock. The output is a compatibility report: chosen type and method, identities found, pagination end reason, field coverage and any errors.
4. **Review.** The user reviews the report. Sources that fail stay `degraded` and are not scheduled.
5. **Pilot.** A small set of Sources runs on a schedule for at least 7 days, with the OpenAI adapter enabled only within an authorized budget. Expiration and repair events are reviewed manually.
6. **Rollout.** Sources are added in batches with monitoring of the CEO critical issues.

The gate is enforced in code as well as by process. Any request to a non-test host needs the authorization record from step 1. Scheduled monitoring of a Source also needs `access_policy.live_validation.status = 'passed'`, which the administrator records after the review in step 4 (Requirement 19.9).

This process appears in `tasks.md` as gated task 26, which cannot start without the user's explicit authorization. Task 25.2 writes it to `docs/live-validation.md`.

### Risk 3: agent_workers evaluation (19-table option)

**What the 18-table baseline cannot see.** Task ownership is exact through leases, and the global running count is exact. But no process can see Available, Starting, Draining or Failed workers in another process, because those states live only in that process's memory. Consequences:
- `GET /workers/active` lists busy workers (running leases) globally. Idle workers are visible only in each process's logs and local health endpoint.
- The Autoscaler in one process cannot know that another server has idle workers, so two servers may both scale up for the same burst. This is bounded by the global claim limit, so it wastes memory but never breaks a limit.
- Per-process shares of HTTP and domain parallelism depend on the static `WORKER_PROCESSES` setting.
- A worker that dies while idle is not noticed centrally. It holds nothing, so this is harmless.

**Options compared:**

| | A. Baseline (18 tables) | B. Runtime snapshots in `management_reports` (18 tables) | C. `agent_workers` table (19 tables) |
|---|---|---|---|
| Global registration | none | one row per process per minute | one row per worker |
| Cross-server idle discovery | no | yes, up to 60 s stale | yes, current |
| Allocation and deallocation | pull claims plus local pools | same; scaling can read stale global idle counts | leader can set per-instance targets and could assign tasks to specific workers |
| Worker reuse | within a process | within a process | across servers (leader can prefer instances with idle workers) |
| Dead-worker detection | leases only (busy workers) | per process (missing snapshot) | per worker (`last_heartbeat_at`) |
| Distributed autoscaling | independent per process | coarse coordination | coordinated |
| Resource monitoring | logs | per process in `resource_metrics` | per worker and instance in `worker_metadata` |
| Beyond 100 agents | works; shares are static | works | best support for dynamic shares and capacity grants (option E in section 4) |
| Source of truth risk | none | low (reporting data only) | registry can drift from leases; leases stay authoritative |
| Schema impact | none | none, but mixes operational telemetry into a reporting table | new table and code |

**Write rate (heartbeat 30 s):**
- Lease heartbeats exist in all options: one batched statement per process per 30 s, updating up to 50 rows at 50 busy workers (1.7 row updates per second) or 500 rows at 500 workers (16.7 per second).
- Option C adds idle-worker heartbeats in the same batched statement per process, at most the same row counts again. That is about 3.4 row updates per second at 50 workers and 33 per second at 500. State changes (Available to Busy and back) are written inside the existing claim and commit transactions, so they add no round trips.
- PostgreSQL handles this rate on a small table easily. The table stays at one row per worker. With `fillfactor = 50`, no index on frequently updated columns (only the primary key and `instance_id`) and aggressive per-table autovacuum, updates stay heap-only (HOT) and bloat stays bounded.
- Idle heartbeats could run at 60 s, because idle workers hold no work.
- Option B adds one insert per process per minute (1,440 rows per process per day, 30-day retention).

**Proposed `agent_workers` schema** (if approved):

| Column | Type | Note |
|---|---|---|
| worker_id | TEXT PK | `<instance>/<pid>/<n>` |
| instance_id | TEXT NOT NULL | server and process |
| worker_status | TEXT NOT NULL | `starting`, `available`, `busy`, `draining`, `failed`, `terminated` |
| current_task_id | BIGINT NULL | FK agent_tasks ON DELETE SET NULL; advisory only |
| last_heartbeat_at | TIMESTAMPTZ NOT NULL | |
| created_at | TIMESTAMPTZ NOT NULL | |
| last_active_at | TIMESTAMPTZ NULL | last task end |
| worker_metadata | JSONB NOT NULL | pools, browser capability, memory, version |

Rows of terminated workers are deleted after 7 days, and workers without a heartbeat for 3 intervals are marked `failed` by the leader.

**Decision: Option C (`agent_workers`) is adopted (final approval).** The leases remain the only authority for task ownership, and the registry is used for visibility, coordinated autoscaling, dead-worker detection and the API's worker views. The extra load is small, and it removes the visibility gap that Requirement 5.6 would otherwise meet only per process.

The table is created by the initial migration (Table 19). Workers register through a `WorkerRegistry` interface, implemented by `DatabaseRegistry`. Registry writes never decide task ownership.

## Research Findings

Every finding below was read from official documentation in this phase, unless it is marked [Site-specific]. No company website was accessed. Content is paraphrased.

| Topic | Finding | Label | Source |
|---|---|---|---|
| Greenhouse Job Board API | `GET /v1/boards/{board_token}/jobs` lists published posts. `content=true` adds the full description, departments and offices. Posts include `id`, `internal_job_id`, `requisition_id`, `updated_at`, `absolute_url` and `first_published`. Only application submission needs authentication. No updated-since filter or change feed is documented, so Greenhouse Sources are Type 3 by default, using `updated_at` as a modification signal and full content in the listing. | Documented | https://docs.greenhouse.io/job-board.html (redirected from developers.greenhouse.io) |
| Lever Postings API | `GET /v0/postings/{site}?mode=json` with `skip` and `limit`, plus filters for location, commitment, team, department and level. JSON fields include `id`, `text`, `categories` and `country`. Global and EU base URLs. `skip` is ordinary pagination, not an incremental cursor, so Lever is Type 1, 2 or 3 depending on verified sorting. | Documented | https://github.com/lever/postings-api |
| SmartRecruiters Posting API | `GET /v1/companies/{companyIdentifier}/postings` with `limit`, `offset` and filters (`q`, country, region, city, department, language). The list returns `totalFound`, and each posting has `id`, `uuid`, `releasedDate` and a `ref` link to the details endpoint `GET …/postings/{postingId}`. API key or OAuth authentication is described for the Posting API, while public example requests are shown without a key. Whether a key is needed per company must be confirmed during live validation. `offset` is ordinary pagination. | Documented (auth details: verify) | https://developers.smartrecruiters.com/docs/posting-api, https://developers.smartrecruiters.com/docs/endpoints |
| Workday career sites | No official public job board API was found. Community articles describe a JSON endpoint under `/wday/cxs/` used by `myworkdayjobs.com` pages, with about 20 results per page and a reported limit near 2,000 results per query. Treated as undocumented: the adapter is disabled per Source until authorized, and the result limit is handled by partitioned scans (facets) only after live validation. | Site-specific, not guaranteed | Community articles on dev.to (search results); no official source |
| Oracle Recruiting | Oracle documents `recruitingCEJobRequisitions` REST resources for the candidate experience and states that these endpoints are for Oracle internal use. They are not a supported public integration, so the adapter is gated in the same way as Workday. | Documented as internal-only | https://docs.oracle.com/en/cloud/saas/human-resources/farws/api-recruiting-ce-job-requisitions.html |
| HTTP conditional requests | `If-None-Match` (ETag) and `If-Modified-Since` (Last-Modified) produce `304 Not Modified` when the resource is unchanged. Some servers change ETags when compressing, so an ETag change alone is not proof of a content change; the content hash decides. | Documented | https://developer.mozilla.org/en-US/docs/Web/HTTP/Conditional_requests |
| PostgreSQL advisory locks | Session-level locks persist until released or the session ends. Transaction-level locks are released at transaction end. Both share the lock table sized by `max_locks_per_transaction` and `max_connections`. Locks taken in a query with `LIMIT` need care about evaluation order. | Documented | https://www.postgresql.org/docs/current/explicit-locking.html |
| PostgreSQL `SKIP LOCKED` | A PostgreSQL extension to `FOR UPDATE`. It is not allowed together with `FETCH … WITH TIES`. | Documented | https://www.postgresql.org/docs/current/sql-select.html |
| OpenAI Structured Outputs | `text.format` with `type: json_schema` and `strict: true` guarantees schema adherence for supported models. Every property must be `required`, with optional values expressed as nullable types. `additionalProperties: false` is mandatory. Limits are 5,000 object properties, 10 nesting levels, 120,000 characters of names and enum strings, and 1,000 enum values. | Documented | https://developers.openai.com/api/docs/guides/structured-outputs |
| OpenAI pricing and context limits | Prices are per million input, cached-input and output tokens, vary by model and tier, and change over time. Batch and some background tiers are discounted, and long-context rates apply above a documented input size. The design therefore stores pricing and limits in `llm_settings` and never in code; the user sets the values when choosing a model. | Documented (values change) | https://developers.openai.com/api/docs/pricing |
| Token-aware batching | Batch size is bounded by context window, output limit and observed output per item, with correlation IDs instead of positions (section 10). Token counts use the provider tokenizer where available. | Design decision based on the above | — |
| Playwright resource optimization | `page.route()` and `context.route()` can abort requests by URL pattern or `resource_type` (for example images). Routing applies to popups when set on the context. Service workers should be blocked so routing sees all requests. | Documented | https://playwright.dev/python/docs/network |

## Decisions

All pending decisions were approved in the final approval:

| # | Item | Outcome |
|---|---|---|
| 1 | `agent_workers` as a 19th table (Risk 3) | Approved. Created by the initial migration (Table 19). |
| 2 | `system_config.runtime_settings` | Approved. Holds tunables, the allocation pause flag and the operating window. |
| 3 | `career_sources.access_policy` | Approved. Holds the live-access authorization and the live-validation status. |
| 4 | `jobs.merged_into_job_id` | Approved. |
| 5 | LLM budget | Approved: 500 requests, 3,000,000 tokens and 2 USD per day; 60 USD per month (new column `monthly_llm_cost_budget`); batch size 10; 10 concurrent requests; paid access disabled by default. |
| 6 | Allocation model D-1 (pull-based claims from the shared PostgreSQL queue) | Approved. |
| 7 | `tiktoken` and `psutil` | Approved. |
| 8 | Reuse of a validated version when content, schema version and pipeline version match (D-11) | Approved. |
| 9 | Six-hour `last_seen_at` granularity | Approved, on the condition that expiration never depends on `last_seen_at` (Requirement 25.11). |
| 10 | Two-hour daily operating window | Approved, with graceful shutdown and resumable execution. |

With 3,000,000 tokens per day, the token limit is the binding constraint. At the default output estimate of 1,500 tokens per job plus about 1,000 input tokens, roughly 1,100 to 1,200 jobs per day can be enriched. The 500-request limit at batch size 10 would allow 5,000.

## Change Log

### Design update for requirements revision 2

The design was checked against requirements revision 2. One gap needed a requirement change, recorded as requirements revision 3. Gaps closed:
- **Pause and resume** (27.7, 27.8): section 3 now states that a paused reminder is never dispatched, that an Occurrence already attached to a task still runs, and that resume continues on the grid with no catch-up for the paused period. Property 16 covers it.
- **Production gate** (19.9): scheduled monitoring of a Source needs `access_policy.live_validation.status = 'passed'`, which the fetcher enforces (section 8, Risk 2, Security Architecture).
- **Report isolation** (2.8): section 14 states that report queries take no row locks.
- **Repeat enrichment of one snapshot** (30.1, 30.11): enrichment task keys now include the run that captured the snapshot, so a snapshot captured again can be enriched again. One open task per snapshot still holds.
- **Duplicate results** (25.5, and 18.7 added in requirements revision 3): a listing repeated on a later page of an offset or page-number scan now makes the run partial (section 8, Property 29).

Defects fixed in the same review:
- **Returning content** (D-11): a job that went back to earlier content kept the newer content's version, because the reused snapshot was not the latest. A reused snapshot now becomes the latest again, and its stored version is reused without an LLM call.
- **Carry-over key collision**: carried-over Occurrences reused the first task's idempotency key, which made the insert fail. Carry-over tasks now use `carry:<task id>`.
- **Global limit** (D-12): the claim counted only unexpired leases, so a stalled worker that was still executing could run next to its replacement beyond `max_agents`. Every running row now counts until it is recovered.
- **Autoscaler**: the local limit divided HTTP permits by 5 per worker, which capped two processes at 20 workers instead of 50. HTTP permits and the database pool now stop growth when they are saturated instead of capping the worker count.
- **Claim SQL**: the candidate query was written as an unused CTE. It is now a plain `SELECT … FOR UPDATE SKIP LOCKED`, and the pause flag is applied.
- **Batch sizing**: the formula referred to itself. It now has separate context, output and budget limits.
- **Learning tasks**: a website-learning task could start a browser without holding a browser slot. It now releases itself and is claimed again as a browser task.
- **Fully processed**: enrichment tasks carry `origin_run_id`, and the manager tick sets `fully_processed`. This removes a race between two enrichment transactions that finish a run at the same time.
- **Deadlocks**: section 7 defines one lock order for tasks, Sources and jobs (D-13).
- **Write volume**: `last_seen_at` is written at most once per 6 hours per row by default (section 9).
- **Smaller fixes**:
  - Heartbeats skip tasks that are committing.
  - Long runs stop at `max_task_duration` and continue in a follow-up run.
  - The cost formula is written out, including cached input tokens.
  - Browser traffic goes through a local validating proxy.
  - Each requested approval now states what happens if it is declined.
  - A missing type cast was added to the reminder index expression.

### Design update for the final approval

- 19 tables: `agent_workers` added as Table 19 and to the ER diagram. Risk 3 is resolved, and the registry feeds the API's worker counts and the per-process shares.
- New column `system_config.monthly_llm_cost_budget` (60 USD). The budget reservation also checks the calendar-month cost.
- Approved defaults: 3,000,000 tokens and 2 USD per day.
- The claim query takes only task types that the Worker_Runtime can run.
- A manual extraction assignment activates the configuration and cancels the open learning task.
- Expiration never reads `last_seen_at`.
- Test database: a private local PostgreSQL 18 cluster, because the machine has no Docker.

### Design update for the Milestone 1 implementation (tasks 8 to 10)
These clarify the design where the implementation had to choose; none changes the architecture, the 19 tables or an approved decision.
- Change detection: the listing hash covers content fields only. The modification timestamp and the URLs are compared separately, so a timestamp or URL that moves without a content change writes no event, snapshot or LLM call (section 9).
- Identity: a membership with a different requisition ID is never matched through a shared URL; a job already matched in the scan sends the second listing to review; review records get conflict-derived IDs and one REVIEW event (section 9).
- Description normalization ignores whitespace inside HTML text nodes; volatile fragments never span lines (section 9).
- Partial scans store their observations and return the task with a counted retry; a run that reaches `max_task_duration` completes as `partial` and carries its work over (sections 6 and 9).
- Lock order: the final chunk of a scan also locks the Source's waiting task and the superseded enrichment tasks in step 1 (section 7).
- Host_Limiter: a domain without a `host_limits` row is paced locally (section 8).
- Enrichment core: one claim is one batch with one lease token; `retry_mode = single` for individual retries; correlation IDs taken from the item id sequence; invented URLs are invalid; truncation retries each job alone until task 18.2 (section 10).
- The shared HTTP client stores no cookies (section 6).
- Progress snapshots and the current-status report: contents, period and the `jm_reporting` role switch (section 14).
- Staged build gate: extraction types other than 3 return 422 until task 14 (section 13).

### Design update for tasks 12 and 13
These record choices made while implementing consolidation (task 12) and the multi-process limits and isolation (task 13). None changes the architecture, the 19 tables or an approved decision.
- Occurrence outcomes are stored in the task's `execution_payload` (`occurrence_outcomes`, `carried_to`) instead of a new table, so the schema keeps 19 tables (section 3).
- The claim reads HTTP and browser candidates in two queries, which fixes browser tasks crowding HTTP tasks out of the candidate LIMIT; it skips Sources in failure backoff; a Worker_Runtime offers at most `claim_batch_size` workers per claim; and shutdown waits for a claim in flight (section 4).
- NOTIFY channels `jm_tasks`, `jm_capacity` and `jm_config`; the capacity estimate is discarded on `jm_capacity` and `jm_config` (section 4).
- The resource sampler, the pool-saturation approximation of the pool-wait gate, and the live process count from `agent_workers` (section 5).
- Source failure backoff lives in `scan_statistics` (`consecutive_failures`, `backoff_until_epoch`) instead of a new column. The alert threshold `runtime_settings.source_failure_alert_threshold` (default 3) and the browser memory reserve `runtime_settings.browser_memory_reserve_mb` (default 1,200 MB) are new `runtime_settings` keys (sections 5 and 14).
- Throttling is not a Source failure: a 429 or 503 blocks the domain, with an upsert of its `host_limits` row, and the task is retried once the block ends (section 8, Error Handling).
- Worker endpoints and the registry sweep (section 13, Table 19).

### Design update for task 14
These record choices made while implementing Types 1, 2, 4 and 5. None changes the architecture, the 19 tables or an approved decision.
- Incremental walk: the Paginator walks pages one at a time with a stop rule; drift continues the same walk to a valid end instead of starting over; an incremental outcome skips only the count checks (section 8).
- Mode selection, checkpoint shapes, `sorting_verified` on activation and its loss on drift, and `sort_field` for Type 1 (section 8, Table 3).
- Type 4 configuration in `extraction_parameters.sync`, the qualification check, the reconciliation reminder created at activation when there is no closure feed, and explicit closures from reported deletions (sections 8 and 9).
- Throttling of browser traffic: browser requests pass the Host_Limiter in the session's validating proxy, so a JavaScript page is paced like any other request to its domain.
- Browser sessions: a validating proxy per session, a refusing proxy for the browser itself, robots.txt for documents, in-page pagination, descriptions in pages of their own, and the `JM_BROWSER_*` settings (section 8). Playwright is an optional `browser` extra of the package, so the API and manager images need no browser.
- The shared website configuration is version 1.1.0: it adds `runtime_defaults.type1.inversion_tolerance` and the `sync`, `browser` and `sort_field` Source parameters to `definitions.source_config`.
- `PaginationConfig.type` accepts `load_more` and `infinite_scroll` for browser Sources only.

### Design update for task 15
These record choices made while implementing the platform adapters, onboarding and configuration learning. None changes the architecture, the 19 tables or an approved decision.
- Adapters are parameter templates under the Source's parameters. The engine gained POST listings, templated paging, description URL templates, field transforms and the JSON-LD format (section 8, Platform_Adapters).
- Fixture hosts serve platform-shaped responses on their own host, so a detected adapter uses the page's origin there and the official API host elsewhere (section 11).
- Type 2 is recommended only with evidence that new jobs come first: a stable order plus falling identity numbers. A single-response listing is Type 3 (section 11).
- Learning keeps its sorting samples in its payload and releases itself between them, and also when it switches to the browser; neither counts a retry (section 11).
- A failed onboarding sets `configuration_status = 'failed'` for a Source that is not active yet, and records the rejected candidate (section 11).
- Validation requests are recorded as `pending_validation` history entries and handled by the learning task (section 11, section 13).
- The shared website configuration is version 1.2.0: JSON-LD method defaults, `runtime_defaults.onboarding` and the new Source parameters.
- Playwright's per-session validating proxy is also used for learning's browser phase.

### Design update for tasks 16 and 17
These record choices made while implementing ambiguity handling, review resolution, the Reconciler and rolling verification. None changes the architecture, the 19 tables or an approved decision.
- Fingerprint groups are assigned by content first and then by order, members in review stay in their group, expired members map last and do not count toward the group size, and merged jobs leave the group (section 9, Rules).
- A resolved review record is recognized again by its derived IDs, and `confirm_separate` gives it the listing's free keys; `link_to` hands the listing to the target's membership on that Source (section 9, section 13).
- A job that a review record of the run points to counts no absence in that run (Requirement 25.5).
- The Reconciler, restorations and reopenings included, runs only for validated complete runs (Property 44). The structure check follows the Source's field map.
- The expiration verification re-scans the complete listing and samples the absent jobs' detail pages; an unconfirmed drop is reported through `scan_statistics.suspect` and not re-queued by the verification itself (section 9).
- Rolling verification sizes its batch from the verification runs that executed, picks from observed unchanged listings oldest first, and therefore reads the complete listing; the expiration and description verification task types are claimed by the scan pools (sections 3 and 9).
- The detecting signal is stored on MODIFIED events and snapshots; expired jobs that reappear have their description read once with a conditional request (section 9).
- CEO issues `verification_gap` and `suspect_reconciliation` (section 14).

### Design update for task 18
These record choices made while completing the Budget_Guard, dynamic batching and the OpenAI adapter. None changes the architecture, the 19 tables or an approved decision.
- A rejected reservation is checked again after at most 5 minutes instead of waiting for the next budget day, and a raised limit wakes the waiting tasks at once, so a raise takes effect without waiting (section 10).
- The halves of a truncated batch are sent within the same claim, each with its own reservation, instead of being re-queued with `retry_mode = split`; the claim query therefore needs no grouping. Each call is finalized right after its response (section 10).
- The single-job retry after truncation carries `reduced_output = true` in the task payload (section 10).
- The provider's rate-limit block uses its `host_limits` row under the endpoint's host, or `<provider>.llm` (section 10).
- `default_providers(settings)` adds the OpenAI adapter only when `OPENAI_API_KEY` is set (section 10).

### Design update for task 20
- Search semantics, the keyset cursor and the outer-to-inner join rule are recorded in section 13. Migration 0002 adds five indexes and no table.

### Design update for task 19
- A LINKED capture also cancels the job's queued enrichment tasks of other snapshots, as a MODIFIED capture does, because its snapshot becomes the job's latest (section 9, Writes per classification).
- The MODIFIED event of a snapshot whose result was superseded keeps `new_version_id` empty; the next event that gets a version records the previous and new versions and the structured differences between them, so the history shows every version that became current. `job_versions` stays insert-only: `jm_app` has no UPDATE or DELETE grant on it, and version numbers are assigned under the job's row lock, so they run from 1 without gaps (Property 68).

