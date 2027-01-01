# Implementation Plan: Intelligent Job Monitoring Agent Framework

## Overview

This plan builds the framework described in `design.md` in Python 3.12 and PostgreSQL 16, in the order of the 22 approved phases. Tasks 1 to 10 form **Milestone 1**, a vertical slice that runs the complete minimum lifecycle end to end, and checkpoint task 11 verifies it:

1. register a synthetic company
2. register its career URL
3. assign an extraction type
4. create a reminder
5. the manager finds the due reminder
6. the manager finds or creates an available worker
7. the worker claims the task
8. the worker runs a Type 3 extraction
9. the worker compares identities with PostgreSQL
10. the worker stores raw descriptions
11. the worker creates enrichment tasks
12. the mock LLM processes them in batches
13. results are validated
14. results are stored
15. the assignment is released and the worker is reused
16. progress is reported to the manager
17. the manager reports progress to the CEO

Each Milestone 1 task builds the minimum part of its phase. Later tasks complete the same phases.

**Gate:** The user approved the specifications and authorized Milestone 1 (tasks 1 to 10), then approved the remaining tasks 12 to 25 at checkpoint 11. Task 26 needs a separate, explicit authorization for live website access.

Rules for every task:
- Write the failing tests for the task's criteria first, then implement.
- Every task ends in a demoable, tested increment with no orphaned code.
- Tests use synthetic sites, local fixtures and the mock LLM only.
- No task deploys infrastructure or calls a paid API.
- Tasks marked "only if approved" depend on a decision in design.md, Requested Approvals.
- Requirement references use the criterion numbers in `requirements.md` (for example 35.3). Property numbers refer to design.md, Correctness Properties.

### Phase to task map

| Phase | Deliverable | Tasks |
|---:|---|---|
| 0 | Specification and design (current phase) | 0 |
| 1 | Repository setup and requirements | 1 |
| 2 | PostgreSQL schema and migrations | 2 |
| 3 | Configuration management | 3 |
| 4 | Company and URL management APIs | 4 (core), 15.3 (learning endpoints) |
| 5 | Reminder and scheduling engine | 5 (core), 12 (complete) |
| 6 | Manager and worker allocation | 6 (core), 13 (complete) |
| 7 | Dynamic autoscaling and worker reuse | 6 (core), 10.1, 13 (complete) |
| 8 | Lightweight HTTP extraction engine | 7 |
| 9 | Website extraction Types 1 to 5 | 8.1 (Type 3), 14 (Types 1, 2, 4, 5) |
| 10 | Website discovery and configuration learning | 15 |
| 11 | Identity matching and duplicate detection | 8.2 (core), 16 (complete) |
| 12 | Modification and expiration detection | 8.3 (core), 17 (complete) |
| 13 | Raw job storage | 8.4 |
| 14 | LLM provider abstraction | 9.1 (mock), 18.3 (OpenAI) |
| 15 | Bulk LLM processing and validation | 9.3 to 9.4 (core), 18 (complete) |
| 16 | Structured job storage and versioning | 9.4 (core), 19 (complete) |
| 17 | Job search and filtering APIs | 20 |
| 18 | CEO reporting and cost monitoring | 10.3 to 10.4 (core), 21 (complete) |
| 19 | Failure recovery and self-repair | 6.4 and 10.2 (core), 22 (complete) |
| 20 | Integration and concurrency testing | 23 |
| 21 | Performance benchmarking | 24 |
| 22 | Docker configuration and deployment documentation | 25 |
| Gated | Authorized live validation before production | 26 |

## Task Dependency Graph

```mermaid
flowchart LR
  T0[0 Spec] --> T1[1 Repo] --> T2[2 Schema] --> T3[3 Config] --> T4[4 APIs core]
  T4 --> T5[5 Reminders core] --> T6[6 Manager and workers core]
  T3 --> T7[7 HTTP engine]
  T6 --> T8[8 Type 3, identity, raw]
  T7 --> T8 --> T9[9 LLM core] --> T10[10 Release, progress, CEO core] --> T11[11 Milestone 1 checkpoint]
  T11 --> T12[12 Scheduling] & T13[13 Autoscaling] & T14[14 Types 1, 2, 4, 5]
  T14 --> T15[15 Learning and adapters]
  T11 --> T16[16 Identity complete] --> T17[17 Lifecycle]
  T11 --> T18[18 LLM and budget] --> T19[19 Versioning]
  T17 & T19 --> T20[20 Search APIs]
  T12 & T13 & T17 & T18 --> T21[21 CEO reporting]
  T15 & T17 & T21 --> T22[22 Recovery and repair]
  T22 & T20 --> T23[23 Full suite] --> T24[24 Benchmarks] --> T25[25 Docker and docs] --> T26[26 Live validation, gated]
```

Execution waves list the leaf tasks in document order. Implementation sub-tasks run one at a time. The test sub-tasks of one parent share a wave, because each writes its own test file. A wave starts only after the previous wave is complete, and the Milestone 1 checkpoint has a wave of its own.

```json
{
  "waves": [
    {"id": 0, "tasks": ["0.1"]}, {"id": 1, "tasks": ["0.2"]}, {"id": 2, "tasks": ["0.3"]},
    {"id": 3, "tasks": ["1.1"]}, {"id": 4, "tasks": ["1.2"]}, {"id": 5, "tasks": ["1.3"]}, {"id": 6, "tasks": ["1.4"]},
    {"id": 7, "tasks": ["2.1"]}, {"id": 8, "tasks": ["2.2"]}, {"id": 9, "tasks": ["2.3", "2.4", "2.5"]},
    {"id": 10, "tasks": ["3.1"]}, {"id": 11, "tasks": ["3.2"]}, {"id": 12, "tasks": ["3.3"]}, {"id": 13, "tasks": ["3.4", "3.5", "3.6"]},
    {"id": 14, "tasks": ["4.1"]}, {"id": 15, "tasks": ["4.2"]}, {"id": 16, "tasks": ["4.3"]}, {"id": 17, "tasks": ["4.4", "4.5"]},
    {"id": 18, "tasks": ["5.1"]}, {"id": 19, "tasks": ["5.2"]}, {"id": 20, "tasks": ["5.3"]}, {"id": 21, "tasks": ["5.4", "5.5", "5.6", "5.7"]},
    {"id": 22, "tasks": ["6.1"]}, {"id": 23, "tasks": ["6.2"]}, {"id": 24, "tasks": ["6.3"]}, {"id": 25, "tasks": ["6.4"]},
    {"id": 26, "tasks": ["6.5", "6.6", "6.7", "6.8", "6.9", "6.10", "6.11", "6.12"]},
    {"id": 27, "tasks": ["7.1"]}, {"id": 28, "tasks": ["7.2"]}, {"id": 29, "tasks": ["7.3"]}, {"id": 30, "tasks": ["7.4"]},
    {"id": 31, "tasks": ["7.5", "7.6", "7.7", "7.8", "7.9", "7.10"]},
    {"id": 32, "tasks": ["8.1"]}, {"id": 33, "tasks": ["8.2"]}, {"id": 34, "tasks": ["8.3"]}, {"id": 35, "tasks": ["8.4"]},
    {"id": 36, "tasks": ["8.5", "8.6", "8.7", "8.8", "8.9", "8.10", "8.11", "8.12", "8.13", "8.14", "8.15", "8.16"]},
    {"id": 37, "tasks": ["9.1"]}, {"id": 38, "tasks": ["9.2"]}, {"id": 39, "tasks": ["9.3"]}, {"id": 40, "tasks": ["9.4"]},
    {"id": 41, "tasks": ["9.5", "9.6", "9.7", "9.8", "9.9", "9.10"]},
    {"id": 42, "tasks": ["10.1"]}, {"id": 43, "tasks": ["10.2"]}, {"id": 44, "tasks": ["10.3"]}, {"id": 45, "tasks": ["10.4"]},
    {"id": 46, "tasks": ["10.5", "10.6"]},
    {"id": 47, "tasks": ["11"]},
    {"id": 48, "tasks": ["12.1"]}, {"id": 49, "tasks": ["12.2"]}, {"id": 50, "tasks": ["12.3"]}, {"id": 51, "tasks": ["12.4", "12.5"]},
    {"id": 52, "tasks": ["13.1"]}, {"id": 53, "tasks": ["13.2"]}, {"id": 54, "tasks": ["13.3"]}, {"id": 55, "tasks": ["13.4"]}, {"id": 56, "tasks": ["13.5"]},
    {"id": 57, "tasks": ["13.6", "13.7", "13.8", "13.9", "13.10"]},
    {"id": 58, "tasks": ["14.1"]}, {"id": 59, "tasks": ["14.2"]}, {"id": 60, "tasks": ["14.3"]}, {"id": 61, "tasks": ["14.4"]}, {"id": 62, "tasks": ["14.5"]},
    {"id": 63, "tasks": ["14.6", "14.7", "14.8", "14.9", "14.10", "14.11", "14.12", "14.13"]},
    {"id": 64, "tasks": ["15.1"]}, {"id": 65, "tasks": ["15.2"]}, {"id": 66, "tasks": ["15.3"]}, {"id": 67, "tasks": ["15.4"]},
    {"id": 68, "tasks": ["15.5", "15.6", "15.7", "15.8"]},
    {"id": 69, "tasks": ["16.1"]}, {"id": 70, "tasks": ["16.2"]}, {"id": 71, "tasks": ["16.3", "16.4"]},
    {"id": 72, "tasks": ["17.1"]}, {"id": 73, "tasks": ["17.2"]}, {"id": 74, "tasks": ["17.3"]},
    {"id": 75, "tasks": ["17.4", "17.5", "17.6", "17.7", "17.8", "17.9"]},
    {"id": 76, "tasks": ["18.1"]}, {"id": 77, "tasks": ["18.2"]}, {"id": 78, "tasks": ["18.3"]}, {"id": 79, "tasks": ["18.4"]},
    {"id": 80, "tasks": ["18.5", "18.6", "18.7", "18.8", "18.9"]},
    {"id": 81, "tasks": ["19.1"]}, {"id": 82, "tasks": ["19.2", "19.3"]},
    {"id": 83, "tasks": ["20.1"]}, {"id": 84, "tasks": ["20.2"]}, {"id": 85, "tasks": ["20.3"]},
    {"id": 86, "tasks": ["21.1"]}, {"id": 87, "tasks": ["21.2"]}, {"id": 88, "tasks": ["21.3"]}, {"id": 89, "tasks": ["21.4"]},
    {"id": 90, "tasks": ["22.1"]}, {"id": 91, "tasks": ["22.2"]}, {"id": 92, "tasks": ["22.3"]},
    {"id": 93, "tasks": ["22.4", "22.5", "22.6", "22.7"]},
    {"id": 94, "tasks": ["23.1"]}, {"id": 95, "tasks": ["23.2", "23.3"]},
    {"id": 96, "tasks": ["24.1"]}, {"id": 97, "tasks": ["24.2"]}, {"id": 98, "tasks": ["24.3"]},
    {"id": 99, "tasks": ["25.1"]}, {"id": 100, "tasks": ["25.2", "25.3"]},
    {"id": 101, "tasks": ["26.1"]}, {"id": 102, "tasks": ["26.2"]}
  ]
}
```

## Tasks

- [x] 0. Phase 0: Specification and technical design (current phase)
  - [x] 0.1 Write `requirements.md`
    - User stories, numbered acceptance criteria tagged with the earlier `R-` IDs, the 25 non-negotiable decisions, the field catalogue and acceptance scenarios AC-1 to AC-51 (revision 2 added criteria, split compound criteria, made thresholds measurable and added AC-51)
    - _Requirements: 44.1_
  - [x] 0.2 Write `design.md`
    - Architecture, diagrams, all 18 table schemas, correctness properties, risk assessment, research findings and requested approvals
    - _Requirements: 44.1, 33.7_
  - [x] 0.3 Write `tasks.md`
    - This plan, with dependencies, requirement references, scenarios and completion criteria
    - _Requirements: 44.1, 44.4_
  - Gate passed: the user approved all three documents and every pending decision (final approval).

### Milestone 1: minimum end-to-end lifecycle

- [x] 1. Phase 1: Repository setup and environment check
  - Objective: a working Python project and test harness with a PostgreSQL 16 test database.
  - Depends on: 0 (user approval)
  - Done when: `uv run pytest` passes the smoke tests against a real PostgreSQL database (a Docker container where available, otherwise a private local cluster), and any outbound connection to a non-allowlisted host fails a test.
  - Demo: run the test suite and show the container start and the network guard.
  - [x] 1.1 Verify Docker availability
    - Run `docker version` and `docker compose version`, and start a `postgres:16` container
    - Result: Docker is not installed and cannot be installed without administrator rights. The installed PostgreSQL 18 server binaries are used instead: the test harness creates a private cluster under `.pgtest/` (a compatible newer version, as the user's instructions allow when Docker is unavailable)
    - _Requirements: 44.3_
  - [x] 1.2 Create the project skeleton
    - `pyproject.toml` with `uv`, Python 3.12, ruff, mypy and pytest settings; packages under `app/` only as each task needs them (no empty modules)
    - Settings module (pydantic-settings) that reads secrets only from the environment; `.env.example`
    - Structured JSON logging with a redaction filter
    - `docker-compose.dev.yml` with a PostgreSQL 16 service for local development only
    - Backend only: no frontend, dashboard or mobile code
    - _Requirements: 41.1, 44.5, 44.7_
  - [x] 1.3 Build the test harness
    - Session-scoped PostgreSQL fixture: a private `initdb` cluster on a Unix socket (or `JM_TEST_DATABASE_URL`), migrated to head; Hypothesis profiles (`ci` at least 100 examples); pytest-asyncio
    - Outbound network guard fixture: allow only the synthetic server address; fail on any other connection
    - _Requirements: 44.3, 19.6_
  - [x] 1.4 Write the secret redaction property test
    - **Property 67: Secret redaction**
    - **Validates: Requirements 41.1, 41.7**

- [x] 2. Phase 2: PostgreSQL schema and migrations
  - Objective: all 19 tables, the `current_jobs` view, constraints, indexes and database roles, created only through Alembic.
  - Depends on: 1
  - Scenarios: AC-47 (schema part)
  - Done when: `alembic upgrade head` and `alembic downgrade base` both succeed on a fresh database, the table list equals the 19 names, and the constraint tests pass.
  - Demo: upgrade a fresh database and list the tables, indexes and the view.
  - [x] 2.1 Write the SQLAlchemy 2 async models for the 19 tables
    - Columns, types, defaults, checks and foreign-key rules exactly as in design.md, Data Models
    - Include every approved addition: `llm_settings`, `runtime_settings` and `monthly_llm_cost_budget` on `system_config`, the `reserved` status, `access_policy` and `merged_into_job_id`, and the `agent_workers` table
    - Async engine with a connection pool per process (pool size and overflow from settings)
    - _Requirements: 33.1, 33.3, 33.4, 33.6, 33.8, 34.7_
  - [x] 2.2 Write the initial Alembic migration
    - Tables, partial unique indexes (`ux_tasks_source_running`, `ux_tasks_source_waiting`, `ux_tasks_enrichment_open`), expression indexes, GIN indexes, the generated column `requires_browser` and the `current_jobs` view
    - Database roles `jm_migrator`, `jm_app` and `jm_reporting` with least privilege; `jm_app` gets only SELECT and INSERT on `job_versions`
    - _Requirements: 33.2, 33.5, 33.9, 34.1, 41.3_
  - [x] 2.3 Write the schema tests
    - Upgrade and downgrade round trip; exactly 19 tables; `system_config` rejects a second row; default values; the partial unique indexes reject a second running or waiting task per Source; the `dedupe_key` index rejects a duplicate event; `job_versions` idempotency key; a second open enrichment task for one raw snapshot is rejected; `ux_sources_url_scope` rejects a duplicate Source; role grants, including that `jm_app` cannot update or delete `job_versions` rows
    - _Requirements: 33.1, 6.1, 6.2, 34.6, 30.11, 33.9, 37.6_
  - [x] 2.4 Write the property test for scoped identifier uniqueness
    - **Property 39: Scoped identifier uniqueness**
    - **Validates: Requirements 22.8**
  - [x] 2.5 Write the property test for the structured data round trip
    - **Property 59: Structured data round trip**
    - **Validates: Requirements 33.2, 33.8**

- [x] 3. Phase 3: Configuration management
  - Objective: the two shared files, validated and hot-reloaded, plus `system_config` access with versioning.
  - Depends on: 2
  - Scenarios: AC-10 (reload part), AC-48
  - Done when: an invalid file or update is rejected while the old values stay in effect, and a `max_agents` change is visible to a running process within one reload interval.
  - Demo: change `max_agents` in the database and show a running process log the new value without a restart.
  - [x] 3.1 Create `configurations/website_extraction_config.json` and `configurations/llm_output_config.json`
    - Version fields, JSON Schemas and Pydantic models for both
    - The output schema follows the OpenAI strict-mode rules: every field required, nullable types, `additionalProperties: false`
    - `llm_output_config.json` holds every item listed in Requirement 10.8, and a test checks each one is present
    - _Requirements: 10.1, 10.2, 10.7, 10.8, 30.5_
  - [x] 3.2 Implement the Config_Service
    - Load and validate at start, check the file hash every 30 s and on SIGHUP, keep the last valid version
    - `system_config` repository with `configuration_version` increment, a 10 s poll and `LISTEN jm_config`
    - Pydantic validation of `llm_settings` (and `runtime_settings` if approved)
    - _Requirements: 6.3, 6.5, 6.6, 10.3, 4.5_
  - [x] 3.3 Implement the effective Source configuration merge
    - Shared method, strategy and platform defaults overlaid with `career_sources` overrides, validated against `definitions.source_config`
    - _Requirements: 10.4, 10.5_
  - [x] 3.4 Write the property test for the effective configuration merge
    - **Property 20: Effective configuration merge**
    - **Validates: Requirements 10.5**
  - [x] 3.5 Write the property test for rejected configuration
    - **Property 21: Invalid configuration is never activated**
    - **Validates: Requirements 6.5, 6.6, 10.3**
  - [x] 3.6 Write the property test for configured pricing
    - **Property 22: Configured pricing**
    - **Validates: Requirements 6.4, 32.6**

- [x] 4. Phase 4 (core): Company and Source APIs
  - Objective: a secured API that registers companies and career URLs and assigns extraction settings.
  - Depends on: 3
  - Done when: a company and a Source can be created through the API with an admin key, a read-only key is refused for writes, and an internal URL is rejected.
  - Demo: register a synthetic company and its URL through the OpenAPI page, then show the learning task that registration created.
  - [x] 4.1 Build the API skeleton
    - FastAPI app under `/api/v1`, response envelope, error format, request validation, OpenAPI docs, `GET /health`
    - `X-API-Key` authentication against SHA-256 hashes in `API_KEYS`, roles admin, operator and read-only, constant-time comparison
    - The `app` command-line tool with its first subcommand, `app api`; tasks 6.1, 6.3 and 10.4 add `manager`, `worker` and `reporting`
    - _Requirements: 40.2, 40.3, 40.4, 41.2, 42.1_
  - [x] 4.2 Implement the URL_Guard and URL normalization
    - Scheme and port checks; DNS resolution with blocked ranges (private, loopback, link-local including 169.254.169.254, CGNAT, multicast, reserved, IPv6 ULA, IPv4-mapped); normalization with the tracking-parameter denylist and the per-Source allowlist
    - _Requirements: 41.4, 22.3_
  - [x] 4.3 Implement company and Source endpoints
    - Company create, retrieve, update, list, enable and disable
    - Source registration: normalized URL, domain, `host_limits` row (`ON CONFLICT DO NOTHING`), a `website_learning` task
    - `PUT /sources/{id}/extraction` to assign the type and method manually; parameter update; enable and disable
    - `PUT /sources/{id}/access-authorization` (admin only) writing `access_policy`, if that column is approved
    - A duplicate normalized URL and monitoring scope returns 409 with the existing Source ID (CSV import reports it per row in task 15.3)
    - _Requirements: 37.1, 37.2, 37.3, 37.5, 37.6, 20.1_
  - [x] 4.4 Write the property test for URL normalization
    - **Property 36: URL normalization**
    - **Validates: Requirements 22.3**
  - [x] 4.5 Write the property test for API errors and authorization
    - **Property 66: API errors and authorization**
    - **Validates: Requirements 40.2, 40.4, 41.2**

- [x] 5. Phase 5 (core): Reminder engine
  - Objective: due reminders become exactly one task per Occurrence, with drift-free next times.
  - Depends on: 4
  - Scenarios: AC-35 (grid part)
  - Done when: a due reminder produces one waiting task whose payload lists the Occurrence, and the next execution lands on the grid.
  - Demo: create a 1-minute interval reminder and show the tasks created over 3 minutes and the stored next times.
  - [x] 5.1 Implement the grid calculation
    - Interval schedules anchored on the previous slot; fixed local times with `zoneinfo`; daylight saving gaps and repeated hours as in design.md section 3; the missed count
    - _Requirements: 27.2, 27.4, 27.5_
  - [x] 5.2 Implement the scheduler tick
    - `FOR UPDATE SKIP LOCKED` on due reminders; build Occurrences; upsert the Source's waiting task (`ON CONFLICT … WHERE` the waiting predicate) with key de-duplication; set reminder `dispatched` and the next grid slot; `NOTIFY jm_tasks`
    - _Requirements: 4.2, 27.1, 27.3, 27.6, 28.1_
  - [x] 5.3 Add the reminder create and upcoming-list endpoints
    - _Requirements: 38.1_
  - [x] 5.4 Write the property test for the grid calculation
    - **Property 16: Grid-based schedule calculation**
    - **Validates: Requirements 27.4, 28.7, 4.7**
  - [x] 5.5 Write the property test for Occurrence uniqueness
    - **Property 17: One task per Occurrence**
    - **Validates: Requirements 27.6, 4.2, 28.1**
  - [x] 5.6 Write the property test for active-only scheduling
    - **Property 19: Only active data schedules work**
    - **Validates: Requirements 4.1**
  - [x] 5.7 Write the daylight saving edge-case tests
    - Spring-forward and fall-back dates in at least two time zones
    - _Requirements: 27.5_

- [x] 6. Phases 6 and 7 (core): Manager leader, Allocator and worker pool
  - Objective: a leader manager plus a Worker_Runtime that reuses or creates workers, claims tasks within the global limit, heartbeats, commits under fencing and recovers expired leases.
  - Depends on: 5
  - Scenarios: AC-21, AC-39, AC-9 (single process)
  - Done when: with `max_agents = 3` and 10 tasks, exactly 3 run at once, workers are reused, a commit with an expired lease is rejected, and an expired task is reclaimed.
  - Demo: start the manager and one worker process with stub tasks and show the worker states and claims in the logs.
  - [x] 6.1 Implement leader election and the manager loop skeleton
    - Dedicated connection with `pg_try_advisory_lock`, standby retry, a liveness check per tick, loops for the scheduler (5 s) and recovery (15 s)
    - `app manager` entry point
    - _Requirements: 3.1, 3.2, 3.5, 1.3, 42.1_
  - [x] 6.2 Implement the monitoring claim transaction
    - Transaction-level advisory lock per pool; limits read fresh from `system_config`; running count over every running row, including expired leases not yet recovered (design D-12); the allocation pause flag; candidate selection with `SKIP LOCKED`, Source exclusivity and the domain block filter; batch update with new lease tokens; one `runs` row per claimed task
    - _Requirements: 7.1, 7.5, 9.1, 9.2, 9.3, 35.1, 4.4_
  - [x] 6.3 Implement the Worker_Runtime pool
    - Worker states (Starting, Available, Busy, Draining, Failed, Terminated); reuse Available workers before creating new ones; a basic Autoscaler (scale-up step, idle timeout); local counts in logs and on a local health endpoint
    - `WorkerRegistry` interface with `DatabaseRegistry` on `agent_workers`: registration, state changes inside the claim and commit transactions, batched registry heartbeats; neither in-memory nor registry state ever decides task ownership
    - `app worker` entry point with `--pools monitoring` (task 9.3 adds the `enrichment` pool)
    - _Requirements: 5.1, 5.3, 5.4, 5.5, 5.6, 5.7, 7.7, 1.7, 42.1_
  - [x] 6.4 Implement the lease heartbeat, fenced commit and recovery sweep
    - Batched heartbeat per process; local cancellation when renewal fails; fenced-commit helper (owner, token, attempt, status, `clock_timestamp()` expiry, final guard); recovery to `lost` runs with backoff and merge into the waiting task
    - _Requirements: 35.2, 35.3, 35.4, 35.6, 35.8, 4.6, 36.1_
  - [x] 6.5 Write the property test for the global limit (single process)
    - **Property 1: Global monitoring limit**
    - **Validates: Requirements 7.1, 7.2, 9.3, 42.3**
  - [x] 6.6 Write the property test for one active task per Source
    - **Property 2: One active task per Source**
    - **Validates: Requirements 4.4, 9.3, 28.5**
  - [x] 6.7 Write the property test for a lowered limit
    - **Property 5: Lowered limit blocks new claims only**
    - **Validates: Requirements 7.6**
  - [x] 6.8 Write the property test for capacity and reuse
    - **Property 6: Capacity arithmetic and worker reuse**
    - **Validates: Requirements 5.6, 5.7, 7.3**
  - [x] 6.9 Write the property test for the worker state machine
    - **Property 8: Worker state machine**
    - **Validates: Requirements 5.1, 5.2, 5.4**
  - [x] 6.10 Write the property test for lease fencing
    - **Property 9: Lease fencing**
    - **Validates: Requirements 35.1, 35.3, 35.4**
  - [x] 6.11 Write the property test for lease recovery
    - **Property 12: Lease recovery**
    - **Validates: Requirements 4.6, 35.6**
  - [x] 6.12 Write the leader election example tests
    - Two managers start and only one leads; terminate the leader's backend and the standby takes over
    - _Requirements: 3.1, 3.2, 3.3_

- [x] 7. Phase 8: Lightweight HTTP extraction engine and synthetic site server
  - Objective: a safe, polite, measurable HTTP fetch layer and a configurable synthetic career site for every later test.
  - Depends on: 3
  - Scenarios: AC-37 (pacing part), AC-46 (network guard part)
  - Done when: the engine paginates a synthetic site of 121 pages using each pagination style, reuses `304` pages, paces requests per domain and refuses internal addresses.
  - Demo: scan a synthetic site twice and show the request count fall on the second scan because of `304` responses.
  - [x] 7.1 Build the synthetic site server
    - A local ASGI app configured per test: job count, page size, the six pagination styles, sorting, dates, identifier presence, ETag and Last-Modified, delays, injected errors (5xx, 429 with `Retry-After`, timeouts), duplicate or missing pages, structural changes, JavaScript-only rendering, and platform-shaped JSON
    - Request and byte counters
    - _Requirements: 44.3, 19.3_
  - [x] 7.2 Implement the HTTP fetcher
    - Pooled HTTPX client; connect, read and total timeouts; streamed byte limits; `gzip` and `br`; URL_Guard on the first request and every redirect (at most 5); the transport pinned to the validated IP with the original Host and SNI; robots.txt cache; the live-access gate (`LIVE_ACCESS_ENABLED` plus `access_policy`), where tasks created by reminders also need `access_policy.live_validation.status = 'passed'`
    - _Requirements: 17.1, 17.2, 17.7, 41.4, 41.5, 19.6, 19.9_
  - [x] 7.3 Implement the Host_Limiter
    - Slot-block reservation on `host_limits.next_allowed_request_at`; per-process parallel share; `blocked_until` on 429 and 503
    - _Requirements: 17.5, 17.6, 8.3_
  - [x] 7.4 Implement the pagination framework and page cache
    - Page number, offset and limit, cursor and next link; bounded concurrency for independent pages and sequential cursors; duplicate-page, duplicate-result (page-number and offset pagination, unless `allow_duplicate_listings`), gap, runaway and count-shift checks; valid end conditions
    - `page_cache` with conditional requests and version-based invalidation; per-run network metrics
    - _Requirements: 18.1, 18.3, 18.4, 18.5, 18.6, 18.7, 17.3, 17.4, 17.8, 25.5_
  - [x] 7.5 Write the property test for pagination safety
    - **Property 29: Pagination safety**
    - **Validates: Requirements 18.3, 18.4, 18.5, 18.6**
  - [x] 7.6 Write the property test for safe HTTP fetching
    - **Property 31: Safe HTTP fetching**
    - **Validates: Requirements 17.1, 17.2, 41.4, 41.5**
  - [x] 7.7 Write the property test for conditional requests
    - **Property 32: Conditional request reuse**
    - **Validates: Requirements 17.3, 17.8, 26.3**
  - [x] 7.8 Write the property test for domain pacing
    - **Property 33: Domain pacing across workers**
    - **Validates: Requirements 17.5**
  - [x] 7.9 Write the property test for access rules
    - **Property 34: Access rules respected** (robots.txt and live-access parts; the browser part is in 14.10)
    - **Validates: Requirements 17.7, 19.6, 16.3**
  - [x] 7.10 Write the property test for network metrics
    - **Property 35: Network metrics accuracy**
    - **Validates: Requirements 17.4**

- [x] 8. Phases 9, 11, 12 and 13 (core): Type 3 scan, identity, change detection and raw storage
  - Objective: a worker that scans an unsorted Source, matches identities in bulk, detects new and modified jobs, and stores everything in one fenced transaction.
  - Depends on: 6, 7
  - Scenarios: AC-1, AC-4, AC-5 (URL and fingerprint parts), AC-40, AC-50
  - Done when: AC-1 (1,203 jobs over 121 pages) passes with no duplicate jobs, a second scan creates no events for unchanged jobs, and a modified job gets a new snapshot and an enrichment task.
  - Demo: run the AC-1 scan and then a rescan with 15 new and 8 modified jobs, and show the event and request counts.
  - [x] 8.1 Implement the FullSetScan strategy with generic JSON and HTML adapters
    - Listing extraction through configured selectors or JSON paths; description fetching only for the required set
    - The scan path has no dependency on the LLM provider
    - _Requirements: 14.1, 14.3, 11.1, 11.7_
  - [x] 8.2 Implement the Identity_Matcher core
    - One bulk load of the Source's memberships and the company's `job_keys`; key priority; URL keys; composite fingerprint; in-memory matching; new jobs with UUIDs and keys
    - _Requirements: 22.1, 22.2, 22.4, 14.2, 34.2_
  - [x] 8.3 Implement the Change_Detector core
    - Listing hash; description normalization (HTML to text, NFKC, whitespace, boilerplate, volatile fragments); description hash; classification into new, unchanged and modified
    - _Requirements: 23.1, 23.3, 23.4, 23.5_
  - [x] 8.4 Implement fenced bulk persistence
    - Multi-row upserts for `jobs`, `source_jobs`, `job_keys` and `scan_items`; `raw_jobs` with `ON CONFLICT (job_id, content_hash)` reuse that moves `captured_at` forward (design section 9, Snapshot rules); events with `dedupe_key`; enrichment tasks with `enrich:<raw_job_id>:<pipeline_version>:<origin_run_id>` keys and `origin_run_id` in the payload; run metrics including the Source and shared configuration versions; reconciliation timestamp for complete Type 3 runs; chunked commits above `persist_chunk_rows`
    - Row locks in the order of design section 7 (`jobs` rows by id); `last_seen_at` written only when older than `last_seen_granularity_s`
    - _Requirements: 30.1, 30.4, 30.11, 34.3, 34.6, 34.8, 35.5, 24.4, 10.6_
  - [x] 8.5 Write the property test for atomic persistence
    - **Property 10: Atomic persistence**
    - **Validates: Requirements 35.5, 24.4, 15.2**
  - [x] 8.6 Write the property test for at-least-once idempotency
    - **Property 11: At-least-once idempotency**
    - **Validates: Requirements 35.7, 3.4, 31.12, 34.6**
  - [x] 8.7 Write the property test for no transaction during network calls
    - **Property 14: No transaction during network calls**
    - **Validates: Requirements 34.4, 9.1**
  - [x] 8.8 Write the property test for bulk database access
    - **Property 15: Bulk database access**
    - **Validates: Requirements 34.2, 34.3, 14.2**
  - [x] 8.9 Write the property test for the Type 3 set comparison
    - **Property 28: Type 3 set comparison and minimal description fetches**
    - **Validates: Requirements 14.1, 14.2, 14.3**
  - [x] 8.10 Write the property test for stable identity
    - **Property 37: Stable identity and key priority**
    - **Validates: Requirements 22.1, 22.2, 22.4**
  - [x] 8.11 Write the property test for normalization invariance
    - **Property 41: Normalization invariance**
    - **Validates: Requirements 23.3, 23.4**
  - [x] 8.12 Write the property test for no unchanged events
    - **Property 42: No unchanged events**
    - **Validates: Requirements 23.5**
  - [x] 8.13 Write the property test for raw data first
    - **Property 49: Raw data first**
    - **Validates: Requirements 30.4**
  - [x] 8.14 Write the acceptance tests AC-1, AC-4 and AC-50
    - AC-1 step 6 (structured records stored) needs the enrichment workers and is checked in task 9.10
    - _Requirements: 14.1, 14.2, 14.3, 23.5, 30.1_
  - [x] 8.15 Write the property test for enrichment coverage
    - **Property 48: Enrichment coverage**
    - **Validates: Requirements 30.1, 30.2, 30.3**
  - [x] 8.16 Write the property test for no LLM calls during extraction
    - **Property 69: No LLM calls during extraction** (Type 3 and initial full extraction; task 14.13 extends it to Types 1, 2, 4 and 5)
    - **Validates: Requirements 11.7**

- [x] 9. Phases 14, 15 and 16 (core): Mock LLM, batching and structured versions
  - Objective: enrichment workers that batch raw jobs to the mock provider, validate each record and store versions safely.
  - Depends on: 8
  - Scenarios: AC-12, AC-26 (core)
  - Done when: AC-12 passes (8 saved, 2 retried individually, 1 call row and 10 item rows), and the results appear in `current_jobs`.
  - Demo: process the AC-1 jobs through the mock provider and query `current_jobs` for structured fields.
  - [x] 9.1 Implement the provider interface and the MockProvider
    - `complete_structured` and `estimate_tokens`; the mock is scriptable for missing, invalid, duplicate, truncated, late and timeout outcomes
    - _Requirements: 29.1, 29.2, 29.5_
  - [x] 9.2 Implement the request builder
    - System and extraction instructions from `llm_output_config.json`; correlation IDs `c-<item id>`; untrusted-content delimiters; Pydantic output models generated from the shared schema
    - _Requirements: 30.5, 30.8, 31.3_
  - [x] 9.3 Implement the enrichment claim and the core batcher
    - Claim under the enrichment pool lock; batch size from `llm_batch_size` with a basic token fit; one `llm_calls` row per request (with request-count reservation) and one `llm_call_items` row per job
    - Enrichment retries are counted on the enrichment task only and never change the monitoring task's retry count
    - The `enrichment` pool option for `app worker --pools`
    - Enrichment tasks are claimed independently of each other and of monitoring tasks, with at most one open task per raw snapshot
    - _Requirements: 31.1, 31.4, 32.2, 36.3, 42.1, 30.11_
  - [x] 9.4 Implement response handling and version storage
    - Map by correlation ID; detect missing, duplicate and unknown IDs; per-item validation including cross-field rules and backend-controlled fields; single retries for invalid and missing items
    - Version storage with every affected `jobs` row locked in id order, the latest-snapshot check, `ON CONFLICT` idempotency, `current_version_id`, the event `new_version_id` and raw status
    - Reuse before calling: a task whose snapshot already has a version for the current schema and pipeline versions completes without a provider call or budget reservation
    - _Requirements: 30.3, 30.6, 30.7, 30.12, 31.5, 31.8, 31.9, 31.11, 31.12_
  - [x] 9.5 Write the property test for output validation
    - **Property 50: Output validation and backend-controlled fields**
    - **Validates: Requirements 30.5, 30.6, 30.7, 41.6**
  - [x] 9.6 Write the property test for correlation mapping
    - **Property 53: Correlation-based mapping**
    - **Validates: Requirements 31.3, 31.5**
  - [x] 9.7 Write the property test for call accounting
    - **Property 54: Call accounting**
    - **Validates: Requirements 31.4, 31.10**
  - [x] 9.8 Write the property test for stale results
    - **Property 56: Stale results never replace newer versions**
    - **Validates: Requirements 31.11**
  - [x] 9.9 Write the property test for the fully processed rule
    - **Property 51: Fully processed definition**
    - **Validates: Requirements 30.9**
  - [x] 9.10 Write the acceptance test AC-12
    - Also completes AC-1 step 6: the AC-1 snapshots processed by the mock provider appear in `current_jobs`
    - _Requirements: 31.3, 31.4, 31.5, 31.8, 31.9, 31.10_

- [x] 10. Phases 7, 18 and 19 (core): Release and reuse, progress reporting and CEO basics
  - Objective: workers that reset and take the next company's task, Occurrence outcomes written at completion, and progress flowing from workers to the manager to the CEO.
  - Depends on: 9
  - Scenarios: AC-11 (single process), AC-14 (basic)
  - Done when: one worker processes two companies in sequence with clean state, the manager writes a progress snapshot, and the CEO current report shows extraction-complete and fully-processed counts.
  - Demo: show the same worker ID handling company A and then company B, then call `GET /reports/ceo?type=current`.
  - [x] 10.1 Implement release, state reset and graceful shutdown
    - Close browser contexts, clear cookies and extraction context, keep safe connection pools; release tasks on SIGTERM without counting a retry
    - _Requirements: 5.2, 5.3, 5.8, 5.9, 36.5_
  - [x] 10.2 Implement run outcomes and Occurrence outcomes at completion
    - Run statuses (`extracted_pending_enrichment`, `fully_processed`, `partial`, `failed`); satisfied Occurrences return a still-dispatched reminder to `scheduled`; unsatisfied ones are carried into the waiting task in the same transaction, and a new carry-over task gets a `carry:<task id>` key
    - A run that reaches `max_task_duration` commits its finished work, ends `partial` and carries its Occurrences over
    - _Requirements: 24.1, 28.2, 28.4, 36.4_
  - [x] 10.3 Implement the manager progress snapshot
    - A `management_reports` row of type `manager_progress` every 60 s with queue, run, worker-capacity and enrichment-backlog figures
    - The same tick sets `fully_processed` on each run that has no open enrichment task with its `origin_run_id`
    - _Requirements: 4.8, 1.6, 30.9_
  - [x] 10.4 Implement the CEO current-status report and its endpoints
    - Deterministic aggregation with no LLM; `GET /reports/ceo?type=current` and `GET /reports/manager-progress`
    - The `jm_reporting` role has no write access to `agent_tasks`
    - `app reporting` entry point serving the current-status report (the periodic report scheduler follows in 21.1)
    - _Requirements: 1.2, 2.1, 2.5, 2.8, 40.1, 42.1_
  - [x] 10.5 Write the property test for Occurrence outcomes (core cases)
    - **Property 18: Occurrence outcomes** (satisfied and carried-over cases; the full property is in 12.4)
    - **Validates: Requirements 28.2, 28.3, 28.4, 28.8**
  - [x] 10.6 Write the example tests for worker reuse, crash recovery and the CEO's read-only role
    - The worker object is reused across companies; a killed worker's task is reclaimed and its late commit is rejected; reporting runs leave `agent_tasks` unchanged and make zero LLM calls
    - _Requirements: 5.3, 35.4, 1.2, 1.5, 1.6_

- [x] 11. Checkpoint: Milestone 1 end-to-end lifecycle
  - Write and pass `tests/acceptance/test_milestone_1_lifecycle.py`, which runs all 17 steps against the synthetic site and the mock LLM, using real `manager`, `worker` and `reporting` processes and the API.
  - Status: the test passes with real `api`, `manager`, `worker` and `reporting` processes. The user reviewed the checkpoint report and approved the remaining tasks 12 to 25 (task 26 still needs its own authorization).
  - Ensure all tests pass. Show the user the demo and ask whether to continue to the remaining phases.
  - _Requirements: 1.1, 1.4, 1.5, 4.2, 4.3, 5.3, 10.5, 30.1, 30.4, 42.1_

### Remaining phases

- [x] 12. Phase 5 (complete): Consolidation, catch-up and schedule management
  - Objective: lossless consolidation of all reminder types, follow-up tasks, downtime catch-up and the full scheduling API.
  - Depends on: 11
  - Scenarios: AC-17, AC-33, AC-34, AC-35
  - Done when: every Occurrence in the consolidation tests ends with exactly one recorded outcome, and the downtime test shows one catch-up with the correct missed count.
  - Demo: create discovery, reconciliation and verification reminders for one Source, let them fall due together during a running task, and show the follow-up task and the Occurrence outcomes.
  - [x] 12.1 Implement operation compatibility and ordering
    - The compatibility table in design.md section 3; `learn` and `repair` run alone; `initial_full` and `reconcile` satisfy the operations they cover; verification runs only within `max_task_duration`; unperformed operations carry over
    - The verification operations themselves arrive with task 17; until then they are always carried over
    - _Requirements: 28.2, 28.3, 28.4, 28.5_
  - [x] 12.2 Implement permanent-failure and cancellation outcomes and the orphan sweep
    - _Requirements: 28.6, 28.8_
  - [x] 12.3 Implement catch-up, pause and resume, and the remaining reminder endpoints
    - One catch-up Occurrence with `missed_count`; resume computes the next slot from the grid with no catch-up for the paused period; a reminder paused while one of its Occurrences is attached stays paused after that Occurrence completes; update, pause and resume endpoints; several fixed times in one request
    - _Requirements: 28.7, 27.7, 27.8, 38.1_
  - [x] 12.4 Write the full property test for Occurrence outcomes
    - **Property 18: Occurrence outcomes**
    - **Validates: Requirements 28.2, 28.3, 28.4, 28.8**
  - [x] 12.5 Write the acceptance tests AC-17, AC-33, AC-34 and AC-35
    - _Requirements: 28.1, 28.2, 28.3, 28.4, 28.5, 28.7, 27.4, 27.5_

- [x] 13. Phases 6 and 7 (complete): Multi-process limits, autoscaling and workload isolation
  - Objective: exact global limits across several processes, resource-aware scaling with cooldowns, isolation per workload and the worker management API.
  - Depends on: 11
  - Scenarios: AC-9, AC-10, AC-18, AC-19, AC-28 (limits part), AC-36, AC-37, AC-38
  - Done when: three worker processes never exceed `max_agents` over 1,000 tasks, raising and lowering the limit behaves as specified, and each isolation scenario passes.
  - Demo: run three worker processes against 1,000 tasks, change `max_agents` from 50 to 100 and back to 50 through the API, and show the running counts over time.
  - [x] 13.1 Implement browser-slot counting, the allocation pause and per-process shares
    - Browser tasks counted in the claim transaction; `allocation_paused`; HTTP and domain shares from `WORKER_PROCESSES`; `NOTIFY jm_capacity` and the capacity cache
    - _Requirements: 8.1, 8.2, 16.4, 38.4_
  - [x] 13.2 Implement the resource sampler and the full Autoscaler
    - psutil sampling, smoothed CPU, memory gate with hysteresis, browser memory reserve, database pool wait gate, HTTP permit wait gate, scale-up and scale-down steps and cooldowns; HTTP permits and the database pool stop growth but never cap the worker count directly (design section 5)
    - _Requirements: 7.3, 7.4, 8.6_
  - [x] 13.3 Implement Source failure isolation
    - Per-Source backoff, a `consecutive_failures` statistic and a CEO issue above the threshold
    - _Requirements: 8.5, 36.6_
  - [x] 13.4 Implement the worker management endpoints
    - Active workers (running leases), capacity (configured maximum, running, global capacity), task and run status, execution history, update `max_agents`, pause and resume allocation, retry failed tasks
    - _Requirements: 38.2, 38.3, 5.6_
  - [x] 13.5 Complete the `agent_workers` registry
    - Dead-worker marking by the leader; per-instance HTTP and domain shares from the live instance count; API worker views with existing and available counts per server and in total; retention of terminated rows
    - _Requirements: 33.7, 5.6_
  - [x] 13.6 Write the multi-process property test for the global limit
    - **Property 1: Global monitoring limit** (separate processes)
    - **Validates: Requirements 7.1, 7.2, 9.3, 42.3**
  - [x] 13.7 Write the property test for browser isolation
    - **Property 3: Browser limit with HTTP isolation**
    - **Validates: Requirements 16.4, 8.2**
  - [x] 13.8 Write the property test for domain isolation
    - **Property 4: Domain block isolation**
    - **Validates: Requirements 8.3, 17.6**
  - [x] 13.9 Write the property test for cooldowns and hysteresis
    - **Property 7: Scaling cooldown and resource hysteresis**
    - **Validates: Requirements 7.4, 8.6**
  - [x] 13.10 Write the acceptance tests AC-9, AC-10, AC-18, AC-19, AC-36, AC-37 and AC-38
    - _Requirements: 7.1, 7.2, 7.5, 7.6, 7.7, 8.2, 8.3, 8.5_

- [x] 14. Phase 9 (complete): Extraction Types 1, 2, 4 and 5
  - Objective: incremental scans with safe checkpoints, drift fallback, verified incremental APIs and resource-limited browser extraction.
  - Depends on: 11
  - Scenarios: AC-2, AC-3, AC-22, AC-23, AC-24, AC-28, AC-41
  - Done when: AC-2 and AC-3 pass with the expected page counts, drift falls back to a complete scan, and a JavaScript-only fixture is extracted within the browser limit.
  - Demo: run AC-2 and show that the older pages were not requested; then run a Type 5 fixture and show the blocked resource counts.
  - [x] 14.1 Implement the Type 1 SortedDatedScan
    - Boundary timestamp plus boundary IDs; same-date handling; early stop; separate posting and modification dates; `older_modifications = reconcile` for creation-sorted Sources
    - _Requirements: 12.1, 12.2, 12.3, 12.4, 12.5, 12.6_
  - [x] 14.2 Implement the Type 2 SortedUndatedScan
    - `K_store` ordered identities; stop after `K_stop` consecutive known identities; fallback when checkpoint identities were removed; drift detection with `sorting_verified = false`
    - _Requirements: 13.1, 13.2, 13.3, 13.4, 13.5_
  - [x] 14.3 Implement the Type 4 IncrementalSyncScan
    - Cursor or updated-since with overlap; explicit deletions as closure evidence; cursor saved only in the final fenced commit; a reconciliation reminder when no closure feed exists; the qualification check that pagination cursors never become sync cursors
    - _Requirements: 15.1, 15.2, 15.3, 15.4, 11.3, 11.4, 11.5_
  - [x] 14.4 Implement checkpoint advancement rules
    - Incremental checkpoint separate from the reconciliation timestamp; no advance on partial, failed, lost or released runs; advance in the same transaction as the enrichment tasks
    - _Requirements: 24.2, 24.3, 24.5_
  - [x] 14.5 Implement the Type 5 BrowserFetcher
    - One Chromium per Worker_Runtime, a new context per assignment, `context.route` resource blocking, blocked service workers, declarative actions (`goto`, `wait_for_selector`, `click`, `scroll_until`, `select_option`, `extract`) with caps, load-more and infinite-scroll pagination, a required `scan_strategy`; all browser traffic through the Worker_Runtime's local validating proxy
    - _Requirements: 16.1, 16.2, 16.3, 16.5, 11.6, 18.1, 41.4_
  - [x] 14.6 Write the property test for pagination cursors
    - **Property 24: Pagination cursors never become checkpoints**
    - **Validates: Requirements 11.5**
  - [x] 14.7 Write the property test for Type 1
    - **Property 25: Type 1 completeness and early stop**
    - **Validates: Requirements 12.1, 12.2, 12.3, 12.4**
  - [x] 14.8 Write the property test for Type 2
    - **Property 26: Type 2 completeness and overlap stop**
    - **Validates: Requirements 13.1, 13.2, 13.3**
  - [x] 14.9 Write the property test for drift fallback
    - **Property 27: Drift fallback**
    - **Validates: Requirements 13.4**
  - [x] 14.10 Write the browser part of the access-rules property test
    - **Property 34: Access rules respected** (resource-type allowlist)
    - **Validates: Requirements 17.7, 19.6, 16.3**
  - [x] 14.11 Write the property test for run outcome and checkpoint rules
    - **Property 43: Run outcome and checkpoint rules**
    - **Validates: Requirements 24.1, 24.3, 24.5**
  - [x] 14.12 Write the acceptance tests AC-2, AC-3, AC-22, AC-23, AC-24, AC-28 and AC-41
    - _Requirements: 12.3, 13.2, 13.3, 13.4, 24.2, 16.4, 11.3_
  - [x] 14.13 Extend the no-LLM property test to Types 1, 2, 4 and 5
    - **Property 69: No LLM calls during extraction**
    - **Validates: Requirements 11.7**

- [x] 15. Phase 10: Platform adapters, onboarding and configuration learning
  - Objective: platform adapters with varied fixtures, automatic onboarding with recommendations, and validated declarative learning.
  - Depends on: 14
  - Scenarios: AC-44, AC-41 (classification part)
  - Done when: each adapter passes at least three fixture variants, onboarding recommends the expected type and method for each fixture, and an AI-generated configuration containing a script is rejected.
  - Demo: register five fixture Sources of different platforms and show the recommended settings and the initial full extraction tasks.
  - [x] 15.1 Implement the platform adapters and their fixtures
    - Greenhouse, Lever and SmartRecruiters from their documented formats; Workday and Oracle Recruiting marked undocumented and disabled per Source until authorized; generic HTML and generic JSON; at least three fixture variants each
    - _Requirements: 19.1, 19.2, 19.3, 19.5_
  - [x] 15.2 Implement the onboarding probe, capability detection and recommendation
    - Platform detection, JSON-LD and embedded JSON detection, pagination and page-size discovery, three-sample sorting verification, Type 4 verification, the decision tree, the override endpoint
    - A learning task that finds the Source needs a browser stores `requires_browser` and releases itself, so its browser phase is claimed under the browser limit
    - _Requirements: 20.2, 20.3, 18.2, 11.2, 11.3, 16.4_
  - [x] 15.3 Implement declarative validation, AI-assisted learning and activation
    - Schema and allowlist validation; the mock provider through the Budget_Guard with `learning_enabled = false` by default; validation on representative pages; the no-LLM extraction test; activation in one transaction that also deletes incompatible `page_cache` rows; the initial full extraction queued; the `:learn` and `:validate` endpoints; CSV import reports already registered Sources per row
    - _Requirements: 20.4, 20.5, 20.6, 20.7, 37.3, 37.6, 17.8_
  - [x] 15.4 Write the platform compatibility matrix in `docs/compatibility-matrix.md`
    - Each adapter, variant and result, with documented or site-specific labels
    - _Requirements: 19.4, 19.7_
  - [x] 15.5 Write the property test for strategy classification
    - **Property 23: Strategy classification**
    - **Validates: Requirements 11.1, 11.2, 11.3, 11.4**
  - [x] 15.6 Write the property test for page-size discovery
    - **Property 30: Page-size discovery**
    - **Validates: Requirements 18.2**
  - [x] 15.7 Write the property test for the activation invariant
    - **Property 62: Onboarding and repair activation invariant** (the manual rollback part is added in task 22.5)
    - **Validates: Requirements 20.1, 20.4, 20.5, 20.6, 21.5, 21.6**
  - [x] 15.8 Write the acceptance test AC-44
    - _Requirements: 19.3, 19.4_

- [x] 16. Phase 11 (complete): Ambiguity, review and multi-source linking
  - Objective: safe handling of identical-looking jobs, similarity candidates, review resolution and cross-Source linking.
  - Depends on: 11
  - Scenarios: AC-5, AC-25
  - Done when: AC-5 and AC-25 pass and no automatic merge happens in any conflict test.
  - Demo: show a fingerprint group of two identical openings stored as two jobs, and a review record resolved through the API.
  - [x] 16.1 Implement fingerprint groups, similarity candidates and review records
    - Occurrence keys per group; review on a group size decrease; RapidFuzz `token_set_ratio` candidates with location and department checks; `REVIEW` events with evidence
    - _Requirements: 22.5, 22.6_
  - [x] 16.2 Implement cross-Source linking and the review resolution endpoint
    - `LINKED` events; `POST /jobs/{id}/review-resolution` with `link_to` (sets `merged_into_job_id` if approved) or `confirm_separate`
    - _Requirements: 22.7, 39.4_
  - [x] 16.3 Write the property test for unsafe merges
    - **Property 38: No unsafe merges**
    - **Validates: Requirements 22.5, 22.6**
  - [x] 16.4 Write the acceptance tests AC-5 and AC-25
    - _Requirements: 22.2, 22.3, 22.5, 22.6, 22.7, 25.7_

- [x] 17. Phase 12 (complete): Modification signals, reconciliation, expiration and rolling verification
  - Objective: complete modification detection, safe expiration from validated complete scans only, and rotating description checks.
  - Depends on: 16
  - Scenarios: AC-6, AC-7, AC-8, AC-45, AC-49
  - Done when: expiration happens only after two validated absences, every failure in AC-45 leaves job states unchanged, and verification batches cover all jobs within the achievable interval.
  - Demo: remove a job from a synthetic site, run two reconciliations and show the missing and expired events; then break the site's selectors and show that nothing expires.
  - [x] 17.1 Implement the full modification signal priority
    - Timestamps, version IDs, full listing content, listing hash, conditional description requests with ETag and Last-Modified; reopened jobs with an unchanged hash reuse their version
    - _Requirements: 23.2, 23.4, 23.6_
  - [x] 17.2 Implement the Reconciler
    - Run validation (coverage, errors, structure, count tolerance, mass drop); absence counting guarded by `last_absence_run_id`; missing, expired, restored and reopened transitions; derived global status; explicit closure evidence; `suspect` runs queue `verify_expiration`
    - Absence is decided from the run's observed identities only, never from `last_seen_at`
    - _Requirements: 25.1, 25.2, 25.3, 25.4, 25.5, 25.6, 25.7, 25.8, 25.9, 25.10, 25.11_
  - [x] 17.3 Implement rolling description verification
    - Batch size from executed runs; oldest first; conditional requests; next verification times; `scan_statistics.verification`; the CEO gap issue
    - _Requirements: 26.1, 26.2, 26.3, 26.4, 26.5, 26.6, 14.4_
  - [x] 17.4 Write the property test for change classification
    - **Property 40: Change classification**
    - **Validates: Requirements 23.1, 23.2**
  - [x] 17.5 Write the property test for expiration safety
    - **Property 44: Expiration safety**
    - **Validates: Requirements 25.2, 25.5, 25.6**
  - [x] 17.6 Write the property test for the two-absence lifecycle
    - **Property 45: Two-absence lifecycle**
    - **Validates: Requirements 25.3, 25.4, 25.8, 25.9, 25.10**
  - [x] 17.7 Write the property test for global status
    - **Property 46: Global status derivation**
    - **Validates: Requirements 25.7**
  - [x] 17.8 Write the property test for rolling verification
    - **Property 47: Rolling verification scheduling**
    - **Validates: Requirements 26.1, 26.4, 26.5, 26.6**
  - [x] 17.9 Write the acceptance tests AC-6, AC-7, AC-8, AC-45 and AC-49
    - _Requirements: 23.4, 23.6, 25.3, 25.4, 25.5, 25.7, 25.8, 25.9, 25.10_

- [x] 18. Phases 14 and 15 (complete): Budget_Guard, dynamic batching and the OpenAI adapter
  - Objective: hard daily budgets across processes, token-aware batch sizing, the full failure handling and a disabled-by-default OpenAI adapter.
  - Depends on: 11
  - Scenarios: AC-15, AC-20, AC-27, AC-42, AC-43, AC-48
  - Done when: concurrent reservations never exceed any limit, exhaustion stops paid calls while extraction continues, and the OpenAI adapter passes its tests against an HTTP mock with the provider disabled by default.
  - Demo: set the request budget to 3, queue 50 enrichment tasks, show that 3 calls are made and the backlog is reported, then raise the budget and show processing resume.
  - [x] 18.1 Implement the full Budget_Guard
    - Request, token, daily cost, monthly cost and in-flight checks under the budget lock; budget-day boundaries in `budget_timezone`; the `reserved`, `sent`, `succeeded`, `failed`, `uncertain` and `released` statuses; compare-and-set before sending; the sweeper for abandoned and uncertain calls
    - _Requirements: 32.1, 32.2, 32.3, 32.4, 32.5, 32.6_
  - [x] 18.2 Implement dynamic batch sizing and the complete failure handling
    - Token estimates, the p90 of observed output per item, context and output fit; whole-request failure, truncation and context-limit splitting down to single items; `unresolved` for inputs that cannot fit; 429 handling through the provider's `host_limits` row
    - _Requirements: 31.2, 31.6, 31.7_
  - [x] 18.3 Implement the OpenAI adapter
    - Responses API with `text.format` strict JSON schema; model, endpoint and limits from `llm_settings`; disabled unless `enabled = true` and the key is present; usage and request ID capture; tests only against an HTTP mock of the documented formats
    - _Requirements: 29.3, 29.4, 31.10_
  - [x] 18.4 Implement budget exhaustion and resume behaviour
    - Enrichment waits until the next check or budget day; extraction continues; the CEO critical issue and backlog
    - _Requirements: 32.7, 32.8, 8.4, 2.6_
  - [x] 18.5 Write the property test for batch sizing
    - **Property 52: Batch fits limits**
    - **Validates: Requirements 31.2**
  - [x] 18.6 Write the property test for failure handling
    - **Property 55: Failure handling and selective retry**
    - **Validates: Requirements 31.6, 31.7, 31.8, 31.9**
  - [x] 18.7 Write the multi-process property test for the budget
    - **Property 57: Budget is never exceeded**
    - **Validates: Requirements 32.1, 32.2, 32.3**
  - [x] 18.8 Write the property test for reservation recovery
    - **Property 58: Reservation recovery**
    - **Validates: Requirements 32.4, 32.5**
  - [x] 18.9 Write the acceptance tests AC-15, AC-20, AC-27, AC-42, AC-43 and AC-48
    - _Requirements: 32.1, 32.2, 32.3, 32.4, 32.5, 32.6, 32.7, 32.8, 6.4_

- [x] 19. Phase 16 (complete): Structured versioning and history
  - Objective: complete version history, structured change records on events, and protection against stale results.
  - Depends on: 18
  - Scenarios: AC-26, AC-6 (version part)
  - Done when: AC-26 passes and every modified job shows its old and new versions with structured field differences.
  - Demo: modify a job twice with a delayed response for the first change and show that the current version is still the newest.
  - [x] 19.1 Implement structured change records and superseded handling
    - Structured field differences written into the `MODIFIED` event; queued enrichment tasks of older snapshots cancelled; superseded items recorded
    - _Requirements: 31.11, 30.10_
  - [x] 19.2 Write the acceptance test AC-26
    - _Requirements: 31.11_
  - [x] 19.3 Write the property test for append-only version history
    - **Property 68: Append-only version history**
    - **Validates: Requirements 33.9**

- [x] 20. Phase 17: Job search and filtering APIs
  - Objective: job list, detail, history, version and event endpoints with combinable filters and stable pagination.
  - Depends on: 17, 19
  - Done when: the search property test passes over seeded data and query plans for the main filters use the indexes.
  - Demo: query active jobs for one country with a skill, a graduation year and a salary range, sorted by posting date.
  - [x] 20.1 Implement the job endpoints
    - List, detail, history, versions and events; new, modified, expired and reopened lists with `since`
    - _Requirements: 39.1_
  - [x] 20.2 Implement filters, sorting and cursor pagination over `current_jobs`
    - _Requirements: 39.2, 39.3_
  - [x] 20.3 Write the property test for search correctness
    - **Property 65: Search correctness**
    - **Validates: Requirements 39.2, 39.3**

- [ ] 21. Phase 18 (complete): CEO reporting and cost monitoring
  - Objective: periodic and custom reports, idempotent for closed periods, with costs, failures, backlog and critical issues.
  - Depends on: 12, 13, 17, 18
  - Scenarios: AC-15 (report part), AC-29 (report part)
  - Done when: daily, weekly, monthly and custom reports match direct aggregates, closed periods are never rebuilt, and every critical issue type appears in its test.
  - Demo: generate a daily report after a test day and show the counts, costs and critical issues.
  - [ ] 21.1 Implement the report scheduler and builders
    - Daily, weekly and monthly reports from closed periods (built from daily reports); custom ranges; `critical_issues`; the unique period index
    - _Requirements: 2.1, 2.2, 2.3, 2.4, 2.5, 2.6_
  - [ ] 21.2 Implement the reporting endpoints
    - LLM usage, costs, company performance, failures, resources and health
    - _Requirements: 40.1_
  - [ ] 21.3 Implement the optional LLM summary, disabled by default, through the Budget_Guard
    - _Requirements: 2.7, 2.9_
  - [ ] 21.4 Write the property test for report accuracy and reuse
    - **Property 61: Report accuracy and reuse**
    - **Validates: Requirements 2.1, 2.2, 2.4**

- [ ] 22. Phase 19 (complete): Failure recovery, self-repair and retention
  - Objective: classified failures, validated repair with rollback, restart and failover recovery, and bounded table growth.
  - Depends on: 15, 17, 21
  - Scenarios: AC-11, AC-13, AC-14, AC-29, AC-30, AC-38 (reporting part), AC-51
  - Done when: each listed scenario passes with real processes being killed or restarted.
  - Demo: change a fixture site's selectors, show the repair attempt, the rejected candidate and the unchanged active version, then kill the manager leader and show the standby take over.
  - [ ] 22.1 Implement failure classification and the repair workflow
    - Temporary versus structural classes; repair after 2 structural failures; earlier configurations and adapter defaults first; AI candidates only if enabled; validation; rollback; `failed` status and a CEO issue after `repair_max_attempts`
    - Manual rollback: `POST /sources/{id}:rollback` (admin), accepted only for versions that passed validation, through the normal activation transaction (design.md section 11)
    - _Requirements: 21.1, 21.2, 21.3, 21.4, 21.5, 21.6, 21.7, 21.8, 21.9_
  - [ ] 22.2 Harden restart recovery and manager failover, and implement the operating modes
    - Startup recovery of released and expired tasks; TCP keepalive settings; idempotent manager writes during leader overlap
    - Operating modes: continuous; scheduled window (`runtime_settings.operating_window`, or the `OPERATING_WINDOW_*` environment variables if that column is not approved; default length 2 hours; at the window end, workers stop claiming and switch to Draining, and `app shutdown` releases leases once the queue is empty or the drain timeout passes); manual runs; `app worker --exit-when-idle`
    - _Requirements: 36.4, 3.3, 3.4, 42.2, 42.6_
  - [ ] 22.3 Implement the retention job
    - Nightly batched deletes with the keep rules in design.md, Retention
    - _Requirements: 34.5_
  - [ ] 22.4 Write the property test for backoff and permanent failure
    - **Property 13: Backoff and permanent failure**
    - **Validates: Requirements 36.1, 36.2**
  - [ ] 22.5 Write the property tests for failure classification and manual rollback
    - **Property 63: Failure classification**
    - **Validates: Requirements 21.1, 21.2**
    - **Property 62: Onboarding and repair activation invariant** (manual rollback part)
    - **Validates: Requirements 21.8, 21.9**
  - [ ] 22.6 Write the property test for retention
    - **Property 60: Retention**
    - **Validates: Requirements 34.5**
  - [ ] 22.7 Write the acceptance tests AC-11, AC-13, AC-14, AC-29, AC-30 and AC-51
    - _Requirements: 35.4, 35.6, 21.5, 21.6, 21.8, 21.9, 36.4, 3.3, 42.6, 17.8_

- [ ] 23. Phase 20: Integration, concurrency and security suite
  - Objective: every acceptance scenario automated and green together, with multi-process concurrency and security checks.
  - Depends on: 20, 22
  - Scenarios: AC-1 to AC-51 (except AC-16 and AC-31, which run in task 24)
  - Done when: `uv run pytest tests/acceptance tests/concurrency tests/property` passes on a clean container, and the suite makes no outbound connection to a non-test host.
  - Demo: run the full suite and show the scenario report.
  - [ ] 23.1 Complete the acceptance suite
    - One module per scenario; AC-21, AC-32, AC-39, AC-40, AC-46, AC-47 and AC-50 included; a coverage table from scenario to test file
    - _Requirements: 44.3, 35.3, 35.7, 19.6, 33.7, 23.5_
  - [ ] 23.2 Write the remaining CSV import and security tests
    - CSV partial import; SSRF and redirect cases; log redaction; role matrix; prompt-injection fixtures
    - _Requirements: 37.4, 41.4, 41.6, 30.8_
  - [ ] 23.3 Write the property test for CSV import
    - **Property 64: CSV import**
    - **Validates: Requirements 37.4**

- [ ] 24. Phase 21: Performance benchmarking
  - Objective: measured allocation and end-to-end performance, and a decision on the 4 vCPU and 8 GiB target based on evidence.
  - Depends on: 23
  - Scenarios: AC-16, AC-31, AC-32
  - Done when: `docs/benchmark-report.md` contains every metric in Requirement 43.1 and AC-31, the machine used, and a sufficiency statement drawn only from the measurements.
  - Demo: walk through the benchmark report.
  - [ ] 24.1 Run the allocation benchmark at 50, 100 and 500 simulated workers
    - 1, 2 and 4 processes; batch sizes 1, 5 and 10; claim latency percentiles, lock wait, throughput, database CPU and connections, violations (must be 0)
    - _Requirements: 9.4, 9.3_
  - [ ] 24.2 Run the 50-worker end-to-end benchmark
    - 200 synthetic Sources of mixed types, 2 browser Sources, synthetic latency and a mock LLM delay
    - _Requirements: 43.1_
  - [ ] 24.3 Write the benchmark report and decide on allocation alternatives
    - State how many Sources fit into the 2-hour daily window at the measured throughput, and the estimated daily LLM cost at the configured pricing for the 500-request budget
    - If the claim p99 exceeds 50 ms, record the measured alternatives from design.md section 4 and update design.md before changing the code
    - Run on a c6a.xlarge instance only with the user's explicit authorization; otherwise label every result as a development-machine result
    - _Requirements: 43.1, 43.2, 43.3, 9.5_

- [ ] 25. Phase 22: Docker configuration and deployment documentation
  - Objective: container images, Compose services and complete documentation for operating the framework.
  - Depends on: 24
  - Scenarios: AC-46 (process document part)
  - Done when: `docker compose up` starts the api, manager, worker and reporting services against PostgreSQL, and every document listed below exists.
  - Demo: start the stack with Compose and run the Milestone 1 demo against it.
  - [ ] 25.1 Write the Dockerfile and the Compose services
    - One image; services `api`, `manager`, `worker` and `reporting`; an optional standby manager profile; health checks; Playwright browsers only in the worker image layer
    - _Requirements: 42.1, 42.3_
  - [ ] 25.2 Write the AWS and operations documentation
    - EC2 sizing as a target, external start and stop scheduling, scheduled-window and drain modes, recovery after start, TCP keepalives, database roles, the fact that a stopped server runs no reminders
    - `docs/live-validation.md`: the authorized live-validation process from design.md, Risk 2, including the statement that passing synthetic tests does not prove compatibility with real websites
    - _Requirements: 42.2, 42.4, 42.5, 19.7, 19.8_
  - [ ] 25.3 Write the README, environment variable reference, API documentation, ER diagram export and architecture decision records (D-1 to D-10 and the approval outcomes)
    - _Requirements: 44.6, 40.3_

- [ ] 26. Gated: Authorized live validation before production
  - Objective: verify behaviour on real career websites under explicit authorization, following design.md, Risk 2.
  - Depends on: 25, plus the user's explicit written authorization listing the Sources, the environment and any LLM budget. Without it, this task must not start.
  - Done when: the user has reviewed the compatibility report for every authorized Source and approved the pilot results.
  - [ ] 26.1 Record authorization and run the dry run
    - `access_policy` per Source through the API; `LIVE_ACCESS_ENABLED=true` only in the validation environment; one learning task and one complete scan per Source at the lowest rate with the mock LLM; write the compatibility report; after the user's review, record `access_policy.live_validation` as `passed` or `failed` for each Source
    - _Requirements: 19.5, 19.6, 37.5_
  - [ ] 26.2 Run the pilot after user review
    - At least 7 days on a small Source set; the OpenAI adapter only within an authorized budget; manual review of expiration and repair events
    - A Source enters production monitoring only after it has passed this process
    - _Requirements: 19.7, 19.9, 44.2_

## Notes

- Every test sub-task is required. None is marked optional, because the user asked for comprehensive automated tests.
- Property tests use Hypothesis with at least 100 examples and carry the tag `Feature: job-monitoring-framework, Property <n>`.
- Checkpoint 11 asks the user to review the Milestone 1 demo before the remaining phases start.
- All decisions in design.md are approved (Decisions section). The schema has 19 tables.
- Docker is not available on the development machine (task 1.1). Tests use a private local PostgreSQL 18 cluster.

