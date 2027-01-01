# Requirements Document

## Introduction

This spec defines a backend-only framework that monitors company career websites, finds job openings, tracks their lifecycle, sends new or meaningfully changed job descriptions to an LLM in batches, and stores validated structured job data in PostgreSQL. It has one logical CEO agent, one active logical manager agent, and a pool of 0 to 50 reusable worker agents built from one template. It exposes documented REST APIs so a frontend can be added later.

Status: Approved for implementation (final approval). Milestone 1 (tasks 1 to 10) is implemented and passed checkpoint 11; the user approved the remaining tasks 12 to 25. Live validation (task 26) needs a separate authorization.

Development and testing use synthetic websites, local fixtures and mocked LLM responses only. No live company website is accessed, no paid API is called and no infrastructure is deployed without explicit authorization.

Each acceptance criterion ends with a tag such as `[R-MGR-2]`. These tags keep the requirement IDs from the earlier review rounds traceable, and criteria added later continue the same ID groups. Acceptance scenarios AC-1 to AC-51 are listed after the requirements. Open Decisions lists the choices still waiting for approval, and the Change Log lists what changed in each revision.

## Glossary

- **System**: The complete job monitoring framework.
- **CEO_Agent**: The single logical service that monitors progress and produces reports. It never assigns extraction tasks.
- **Manager_Agent**: The single active, deterministic service that schedules work, allocates and releases workers, recovers failed work and reports progress. It runs as a leader process plus an allocator module inside each Worker_Runtime (design decision D-1, see Open Decisions).
- **Scheduler**: The Manager_Agent component that turns due reminders into tasks.
- **Allocator**: The Manager_Agent component that matches claimable tasks to available workers within all capacity limits.
- **Autoscaler**: The Manager_Agent component that decides how many workers each Worker_Runtime keeps.
- **Worker_Runtime**: An operating-system process that hosts a pool of Worker_Agent instances.
- **Worker_Agent**: A reusable asyncio execution unit created from the single worker template. It runs one monitoring task at a time.
- **Enrichment_Worker**: An execution unit that sends batches of raw job descriptions to the LLM.
- **Task_Queue**: The `agent_tasks` table and its claim, heartbeat and completion operations.
- **Source**: A registered career URL, stored as one `career_sources` row.
- **Extraction_Engine**: The component that fetches and parses listing and description pages.
- **Extraction_Method**: How a page is fetched and parsed: public API, HTTP JSON, HTTP HTML, JSON-LD or browser automation.
- **Scanning_Strategy**: How a Source is scanned: Type 1, 2, 3, 4 or 5.
- **Platform_Adapter**: Reusable extraction logic for one recruitment platform.
- **Identity_Matcher**: The component that matches observed listings to canonical jobs.
- **Change_Detector**: The component that classifies listings as new, unchanged, modified or reopened.
- **Reconciler**: The component that applies missing, expired and restored states after a validated complete scan.
- **Enrichment_Service**: The component that batches raw jobs, calls the LLM, validates records and stores job versions.
- **LLM_Provider**: An implementation of the provider interface (mock provider or OpenAI adapter).
- **Budget_Guard**: The component that atomically reserves LLM request, token and cost budget before a provider call.
- **Config_Service**: The component that loads, validates and hot-reloads the shared configuration files and `system_config`.
- **Onboarding_Service**: The component that learns a new Source's structure and recommends its configuration.
- **Repair_Service**: The component that detects broken configurations, validates candidate repairs and rolls back failed repairs.
- **URL_Guard**: The component that validates outbound URLs and blocks server-side request forgery.
- **Host_Limiter**: The component that enforces per-domain request limits stored in `host_limits`.
- **API**: The FastAPI REST service.
- **Checkpoint**: The stored scan position of a Source (timestamps, ordered identities or a synchronization cursor).
- **Complete_Reconciliation**: A scan that covers every listing of a Source and passes completeness validation.
- **Lease**: Time-limited ownership of a running task, identified by a lease token and checked against the database wall clock.
- **Run**: One execution attempt of a monitoring task, stored in `runs`.
- **Occurrence**: One due instance of a reminder, identified by the reminder ID and its scheduled time.
- **Budget_Reservation**: An `llm_calls` row in `reserved` status that holds budget before a provider call is sent.
- **Operating_Window**: A configured daily period, initially 2 hours, during which Worker_Runtime processes claim new tasks.

## Constraints

### Technology

| Area | Decision |
|---|---|
| Language and tooling | Python 3.12, `uv`, `pyproject.toml` |
| API | FastAPI, Pydantic |
| Concurrency | AsyncIO |
| Database | PostgreSQL 16 or newer, SQLAlchemy 2 async ORM, asyncpg, Alembic |
| HTTP and parsing | HTTPX, lxml, BeautifulSoup |
| Browser automation | Playwright |
| Similarity matching | RapidFuzz |
| Fingerprints | SHA-256 |
| Task queue | PostgreSQL (`FOR UPDATE SKIP LOCKED`, advisory locks) |
| LLM | Provider-independent interface, mock provider, one OpenAI adapter disabled by default |
| Admin authentication | Static API keys with roles, defined in environment configuration (no authentication table) |
| Testing | pytest with async support and a real PostgreSQL database for integration and concurrency tests (PostgreSQL 16 in Docker where Docker exists; otherwise a private local cluster of a compatible newer version) |
| Logging | Structured JSON |
| Production target | AWS EC2 (not provisioned during this work) |

Redis, Kafka, Kubernetes, Celery, vector databases and multi-agent frameworks are excluded unless a measured technical need is documented and approved.

Docker is the selected test environment. Task 1.1 found that Docker is not installed on the development machine and cannot be installed without administrator rights. Local integration and concurrency tests therefore run against a private, disposable PostgreSQL 18 cluster created under the user's account from the installed server binaries. PostgreSQL 18 is a compatible newer version, and the Docker Compose file is kept for machines that have Docker.

### Non-negotiable architectural decisions

| ID | Decision |
|---|---|
| R-DEC-01 | One logical CEO agent. |
| R-DEC-02 | One logical manager agent (one active instance). |
| R-DEC-03 | One universal worker agent template. |
| R-DEC-04 | Minimum zero and maximum 50 monitoring workers initially. |
| R-DEC-05 | Future scaling through centralized configuration. |
| R-DEC-06 | One PostgreSQL database. |
| R-DEC-07 | Nineteen permanent application tables: the 18 core tables plus `agent_workers`, approved in the final approval. |
| R-DEC-08 | One centralized reminder table. |
| R-DEC-09 | Two shared operational configuration files. |
| R-DEC-10 | No individual physical configuration files per company URL. |
| R-DEC-11 | Lightweight HTTP extraction is the primary method. |
| R-DEC-12 | Browser automation is a resource-controlled fallback. |
| R-DEC-13 | Complete extraction during initial company registration. |
| R-DEC-14 | Incremental extraction during later monitoring whenever reliable. |
| R-DEC-15 | Every newly extracted or meaningfully modified job description undergoes LLM processing. |
| R-DEC-16 | Multiple job descriptions can be submitted in one LLM API request. |
| R-DEC-17 | Strict standardized JSON responses. |
| R-DEC-18 | Permanent structured data storage in PostgreSQL. |
| R-DEC-19 | Reliable job identity matching even without external job IDs. |
| R-DEC-20 | Historical preservation of job modifications. |
| R-DEC-21 | No false expiration caused by incomplete scans. |
| R-DEC-22 | Persistent website knowledge across worker lifecycles. |
| R-DEC-23 | Reusable workers instead of permanently allocated agents per company. |
| R-DEC-24 | Backend-only development. |
| R-DEC-25 | No real infrastructure deployment or paid API usage without authorization. |

## Requirements

### Requirement 1: Agent hierarchy and role boundaries

**User Story:** As the system owner, I want one CEO, one manager and reusable workers with clear duties, so that monitoring scales without per-company agents.

#### Acceptance Criteria

1. THE System SHALL run exactly one logical CEO_Agent, exactly one active Manager_Agent and Worker_Agent instances created from one worker template. `[R-DEC-01, R-DEC-02, R-DEC-03]`
2. THE CEO_Agent SHALL only monitor and report, and SHALL NOT create, assign or cancel individual website extraction tasks. `[R-CEO-1]`
3. THE Manager_Agent SHALL schedule reminders, create tasks, allocate and release workers, recover failed work, manage retries, monitor resources and report progress to the CEO_Agent. `[R-MGR-1]`
4. THE Worker_Agent SHALL extract listings, match job identities, detect changes, persist raw job data and create enrichment tasks. `[R-WRK-3]`
5. THE Worker_Agent SHALL NOT wait for LLM responses before releasing its Source assignment. `[R-WRK-3, R-LLM-4]`
6. THE System SHALL perform routine CEO_Agent and Manager_Agent operations without calling an LLM. `[R-CEO-4]`
7. THE System SHALL implement workers as asyncio execution units inside Worker_Runtime processes, and SHALL NOT create a separate service, container or server per worker. `[R-WRK-1]`

### Requirement 2: CEO monitoring and reporting

**User Story:** As the system owner, I want consolidated progress, cost and failure reports, so that I can see system health and spending without reading logs.

#### Acceptance Criteria

1. THE CEO_Agent SHALL report counts of companies, Sources, scheduled tasks, pending tasks, completed tasks, failed tasks, active workers, and new, modified, expired and reopened jobs. `[R-CEO-2]`
2. THE CEO_Agent SHALL report ambiguous job identities, website configuration failures, Sources needing manual intervention, LLM call counts, input and output tokens, estimated LLM spend and resource utilization. `[R-CEO-2]`
3. THE CEO_Agent SHALL generate current-status, daily, weekly, monthly and custom date-range reports and store each generated report in `management_reports`. `[R-CEO-3]`
4. WHEN a report for a closed period already exists, THE CEO_Agent SHALL reuse the stored report instead of recalculating it. `[R-CEO-3]`
5. THE CEO_Agent SHALL report extraction completion separately from complete LLM processing, including the pending enrichment backlog. `[R-CEO-5, R-LLM-9]`
6. WHILE the daily LLM budget is exhausted, THE CEO_Agent SHALL mark the budget limitation as a critical issue in the current report. `[R-CEO-5, R-BUD-4]`
7. WHERE optional LLM report summarization is enabled in configuration, THE CEO_Agent SHALL request a summary only after the Budget_Guard has reserved budget for it. `[R-CEO-4]`
8. THE CEO_Agent SHALL run in its own process, SHALL use only read queries plus inserts into `management_reports`, and SHALL NOT lock `agent_tasks` rows, so that report generation cannot delay Worker_Agent claims or commits. `[R-CEO-4]`
9. THE System SHALL keep optional LLM report summarization disabled by default. `[R-CEO-4]`

### Requirement 3: Manager singleton and failover

**User Story:** As an operator, I want exactly one active manager with automatic standby takeover, so that scheduling never runs twice and never stops.

#### Acceptance Criteria

1. THE Manager_Agent SHALL become leader only while it holds a PostgreSQL session-level advisory lock reserved for manager leadership. `[R-MGR-2]`
2. WHILE another process holds the leadership lock, THE Manager_Agent SHALL stay in standby and retry acquisition at a configured interval. `[R-MGR-2]`
3. WHEN the leader's database session ends, THE standby Manager_Agent SHALL acquire leadership and resume scheduling and recovery. `[R-MGR-2, R-REL-7]`
4. THE Manager_Agent SHALL perform every scheduling, recovery and reporting write idempotently, so that a brief overlap of two leaders creates no duplicate tasks, events or reports. `[R-MGR-2, R-REL-5]`
5. WHEN the leader detects that its leadership lock session is lost, THE Manager_Agent SHALL stop leader duties before its next tick. `[R-MGR-2]`

### Requirement 4: Manager orchestration

**User Story:** As an operator, I want the manager to turn schedules into work and keep work moving, so that Sources are monitored without manual action.

#### Acceptance Criteria

1. THE Manager_Agent SHALL read active companies, active Sources and active reminders from PostgreSQL. `[R-MGR-1]`
2. WHEN a reminder becomes due, THE Scheduler SHALL attach its Occurrence to a persistent task for that Source. `[R-MGR-1, R-SCH-4]`
3. THE Manager_Agent SHALL provide each assigned task with the Source ID, the extraction type and a reference to the execution configuration. `[R-MGR-6]`
4. THE Manager_Agent SHALL prevent two monitoring tasks for the same Source from running at the same time. `[R-MGR-3]`
5. WHEN `system_config` or a shared configuration file changes, THE Manager_Agent SHALL apply the new values without a restart. `[R-MGR-4]`
6. WHEN a running task's lease has expired, THE Manager_Agent SHALL record the attempt as lost and return the task to the queue or merge it into the Source's waiting task. `[R-MGR-5, R-REL-2]`
7. THE Manager_Agent SHALL calculate the next execution time of every dispatched reminder. `[R-MGR-1, R-SCH-2]`
8. THE Manager_Agent SHALL write a progress snapshot for the CEO_Agent at a configured interval. `[R-MGR-1]`

### Requirement 5: Worker template, reuse and runtime state

**User Story:** As an operator, I want workers to be reused across companies and to report clear states, so that resources are not wasted on creating and destroying workers.

#### Acceptance Criteria

1. THE Worker_Agent SHALL run at most one monitoring task at a time. `[R-WRK-2]`
2. WHEN a Worker_Agent finishes a task, THE Worker_Runtime SHALL clear the company-specific temporary state of that worker, including cookies, sessions, browser contexts and extraction context. `[R-WRK-2]`
3. WHEN a Worker_Agent finishes a task, THE Worker_Runtime SHALL make the same worker available for another Source without recreating the application environment. `[R-WRK-2, R-DEC-23]`
4. THE Worker_Runtime SHALL track each worker in one of these states: Starting, Available, Busy, Draining, Failed, Terminated. `[R-WRK-4]`
5. THE System SHALL hold durable task ownership only in Task_Queue leases, and SHALL treat in-memory worker state as non-authoritative. `[R-WRK-4]`
6. THE System SHALL report existing worker count, available worker count, running task count, configured maximum concurrency and actual available execution capacity as separate values, for each server and for the whole System. `[R-WRK-5]`
7. WHILE a Worker_Runtime has an Available worker, THE Allocator SHALL assign claimable work to that worker before creating a new worker. `[R-WRK-6]`
8. WHEN a Worker_Runtime receives a shutdown signal, THE Worker_Runtime SHALL stop claiming, let Busy workers finish or release their tasks, and then exit. `[R-WRK-8]`
9. THE Worker_Runtime SHALL reuse HTTP connection pools across assignments where the pool holds no company-specific state. `[R-WRK-2]`

### Requirement 6: Central runtime configuration

**User Story:** As an operator, I want every limit to live in one central place, so that I can tune the system without code changes.

#### Acceptance Criteria

1. THE System SHALL store runtime settings in exactly one active `system_config` row. `[R-CFG-5]`
2. THE System SHALL use these defaults: minimum workers 0, maximum workers 50, HTTP requests per worker 5, global HTTP requests 100, browser workers 2, simultaneous LLM requests 10, CPU threshold 75 percent, memory threshold 80 percent, idle timeout 60 seconds, heartbeat 30 seconds, lease 120 seconds, 3 retries after the first attempt, LLM batch size 10, a daily LLM request budget of 500, a daily LLM token budget of 3,000,000, a daily estimated LLM cost budget of 2 USD, a monthly estimated LLM cost budget of 60 USD, and paid LLM access disabled. `[R-WRK-7]`
3. THE System SHALL read the maximum worker count only from `system_config`, and source code SHALL NOT contain a hardcoded maximum. `[R-WRK-7, R-DEC-05]`
4. THE System SHALL store LLM model pricing and model limits in the `system_config.llm_settings` JSONB column, and source code SHALL NOT contain model prices. `[R-CFG-5, R-BUD-1]`
5. WHEN `system_config` is updated, THE System SHALL increment `configuration_version` and every running process SHALL apply the new values within one reload interval. `[R-MGR-4]`
6. IF a configuration update fails validation, THEN THE Config_Service SHALL reject the update and keep the previous values. `[R-CFG-3]`

### Requirement 7: Global concurrency limit and autoscaling

**User Story:** As an operator, I want the worker count to follow the workload within one global limit, so that the system scales up and down safely.

#### Acceptance Criteria

1. THE Allocator SHALL keep the number of running monitoring tasks across all processes and servers at or below `system_config.max_agents`. `[R-SCL-1]`
2. WHEN due tasks are 0, 1, 5, 25, 50, 100 or 1,000 and `max_agents` is 50, THE System SHALL run at most 0, 1, 5, 25, 50, 50 or 50 monitoring workers and leave 0, 0, 0, 0, 0, 50 or 950 tasks waiting. `[R-SCL-1]`
3. THE Autoscaler SHALL base scaling decisions on pending tasks, running tasks, available workers, CPU, memory, database connection availability, HTTP slots, browser slots, per-domain limits and per-server resources. `[R-SCL-2]`
4. THE Autoscaler SHALL apply scale-up and scale-down cooldowns and threshold hysteresis so that workers are not repeatedly created and terminated. `[R-SCL-3]`
5. WHEN `max_agents` is increased, THE Allocator SHALL allow the higher concurrency on the next claim without a code change or restart. `[R-SCL-4]`
6. WHEN `max_agents` is reduced below the running task count, THE Allocator SHALL let running tasks finish and SHALL reject new claims until the running count is below the new limit. `[R-SCL-4]`
7. WHEN a worker has been Available longer than the idle timeout, THE Autoscaler SHALL terminate that worker, unless the termination would reduce the worker count below `min_agents`. `[R-SCL-3]`

### Requirement 8: Workload isolation

**User Story:** As an operator, I want a limit on one workload to slow only that workload, so that one problem does not stop the whole system.

#### Acceptance Criteria

1. THE System SHALL enforce separate concurrency limits for monitoring workers, HTTP requests, browser sessions, LLM requests, database connections and each website domain. `[R-SCL-5]`
2. WHILE browser capacity is exhausted, THE Allocator SHALL continue to assign tasks that do not require a browser. `[R-SCL-6]`
3. WHILE a domain is rate limited or blocked, THE Allocator SHALL defer only tasks for that domain. `[R-SCL-6]`
4. WHILE the LLM budget is exhausted, THE System SHALL continue website extraction. `[R-SCL-6, R-BUD-4]`
5. WHEN a Source fails repeatedly, THE System SHALL apply backoff only to that Source and SHALL continue processing unrelated Sources. `[R-SCL-6]`
6. WHILE CPU or memory use on a server is above its threshold, THE Worker_Runtime on that server SHALL stop claiming new tasks and SHALL let running tasks continue. `[R-SCL-2]`

### Requirement 9: Task allocation performance

**User Story:** As an operator, I want task allocation to stay fast as workers increase, so that the database lock never becomes the bottleneck.

#### Acceptance Criteria

1. THE Allocator SHALL complete each claim transaction without performing HTTP, browser or LLM work inside it. `[R-ALC-1]`
2. THE Allocator SHALL support claiming several tasks in one short transaction. `[R-ALC-2]`
3. THE Allocator SHALL keep the global limit and the one-running-task-per-Source rule under every allocation method, including batch claims and any optimization adopted after benchmarking. `[R-ALC-3]`
4. THE System SHALL include a benchmark that simulates 50, 100 and 500 workers claiming tasks and reports allocation latency, lock wait time, claim throughput and database utilization. `[R-ALC-4]`
5. IF the allocation benchmark measures a 99th-percentile claim latency above 50 milliseconds at 500 simulated workers, THEN THE design documentation SHALL record the measured alternative allocation strategies and the selected one before the allocation code is changed. `[R-ALC-4]`

### Requirement 10: Shared configuration files and Source parameters

**User Story:** As an administrator, I want two shared configuration files plus per-Source parameters in the database, so that thousands of Sources use one set of strategies.

#### Acceptance Criteria

1. THE System SHALL use exactly two shared operational configuration files: `configurations/website_extraction_config.json` and `configurations/llm_output_config.json`. `[R-CFG-1, R-DEC-09]`
2. THE System SHALL NOT create a configuration file for an individual company or Source. `[R-CFG-2, R-DEC-10]`
3. WHEN a shared configuration file is loaded, THE Config_Service SHALL validate it against its schema and version; IF validation fails, THEN THE Config_Service SHALL keep the last valid version. `[R-CFG-3]`
4. THE System SHALL store per-Source extraction type, extraction method, sorting behaviour and parameters, API endpoint, pagination parameters, selectors, identity strategy, change-detection capabilities, overrides, checkpoints, validation results, configuration version and configuration history in `career_sources`, using JSONB for flexible values. `[R-CFG-4]`
5. WHEN a Worker_Agent starts a task, THE Worker_Agent SHALL load the shared strategy for the Source's extraction type and apply the Source's parameters. `[R-MGR-6, R-CFG-4]`
6. THE System SHALL record the shared configuration file versions and the Source configuration version used by every Run. `[R-CFG-3]`
7. THE website extraction configuration format SHALL allow a new strategy to be added without changing the worker template. `[R-CFG-3]`
8. THE `llm_output_config.json` file SHALL contain the system instructions, the job extraction instructions, the expected JSON schema and its version, field definitions with data types, required and nullable fields, allowed enumeration values, normalization rules, missing-information rules, bulk request instructions, correlation identifier rules and validation rules. `[R-CFG-7]`

### Requirement 11: Extraction methods, scanning strategies and priority

**User Story:** As an administrator, I want how a page is fetched kept separate from how a Source is scanned, so that each Source gets the cheapest reliable combination.

#### Acceptance Criteria

1. THE System SHALL model the Extraction_Method (public API, HTTP JSON, HTTP HTML, JSON-LD, browser automation) and the Scanning_Strategy (Type 1 to Type 5) as two independent Source settings. `[R-EXT-1]`
2. THE Extraction_Engine SHALL prefer, in this order: authorized public change feeds, official public recruitment APIs, supported job ID exports, public JSON endpoints, JSON-LD, lightweight HTML, Playwright, then AI-assisted configuration learning. `[R-EXT-7, R-DEC-11, R-DEC-12]`
3. THE System SHALL classify a Source as Type 4 only when onboarding has verified an incremental synchronization capability: an updated-since filter, a change feed, a synchronization token or a closure feed. `[R-EXT-8]`
4. IF a JSON API offers only ordinary pagination (page number, offset or pagination cursor), THEN THE System SHALL classify the Source as Type 1, 2 or 3 according to its verified sorting behaviour. `[R-EXT-8]`
5. THE System SHALL store a pagination cursor separately from an incremental synchronization cursor, and SHALL NOT use a pagination cursor as a Checkpoint. `[R-EXT-8]`
6. WHERE a Source uses browser automation, THE System SHALL also record the underlying Scanning_Strategy (Type 1, 2, 3 or 4) that the browser fetcher serves. `[R-EXT-6]`
7. THE Worker_Agent SHALL navigate, paginate and extract listings and descriptions without calling an LLM, except inside website-learning and website-repair tasks while AI-assisted learning is enabled in configuration. `[R-EXT-11]`

### Requirement 12: Type 1, sorted listings with reliable dates

**User Story:** As an administrator, I want date-sorted Sources scanned only back to the last checkpoint, so that requests are minimal and no job is missed.

#### Acceptance Criteria

1. WHEN a Type 1 scan starts, THE Worker_Agent SHALL load the Source's last successful incremental Checkpoint, which holds a boundary timestamp and the stable identities seen at that timestamp. `[R-EXT-2]`
2. WHILE listings on a page are newer than the boundary timestamp, THE Worker_Agent SHALL extract them and continue to the next page. `[R-EXT-2]`
3. WHEN a page contains listings at the boundary timestamp, THE Worker_Agent SHALL treat every listing at that timestamp whose identity is not in the Checkpoint as new, so that jobs posted later on the same date are not missed. `[R-EXT-2]`
4. WHEN the scan reaches listings older than the boundary timestamp, THE Worker_Agent SHALL stop paginating. `[R-EXT-2]`
5. THE System SHALL store posting date and modification date as separate values. `[R-EXT-2]`
6. WHERE a Source is sorted by creation date only, THE System SHALL detect modifications of older jobs through Complete_Reconciliation or rolling description verification. `[R-EXT-2]`

### Requirement 13: Type 2, sorted listings without dates

**User Story:** As an administrator, I want sorted Sources without dates to stop at a verified overlap with the previous scan, so that removed jobs do not cause missed jobs.

#### Acceptance Criteria

1. THE System SHALL store an ordered list of several identities from the top of the previous successful scan as the Type 2 Checkpoint. `[R-EXT-3]`
2. WHEN a Type 2 scan finds a configured number of consecutive identities that appear in the Checkpoint in the same relative order, THE Worker_Agent SHALL stop paginating. `[R-EXT-3]`
3. IF Checkpoint identities have been removed from the Source, THEN THE Worker_Agent SHALL match the remaining Checkpoint identities, and IF too few remain, THEN THE Worker_Agent SHALL fall back to a complete lightweight scan. `[R-EXT-3]`
4. IF known identities appear in an order that contradicts the stored ordering, THEN THE Worker_Agent SHALL record sorting drift, complete the run as a complete lightweight scan and flag the Source for sorting re-verification. `[R-EXT-3]`
5. WHEN a Type 2 scan succeeds, THE System SHALL store the new ordered identity Checkpoint. `[R-EXT-3]`

### Requirement 14: Type 3, unsorted listings

**User Story:** As an administrator, I want unsorted Sources compared as complete sets, so that only changed jobs have their descriptions downloaded.

#### Acceptance Criteria

1. WHEN a Type 3 scan runs, THE Worker_Agent SHALL retrieve every listing page using lightweight requests and collect the minimum fields needed for identity and change detection. `[R-EXT-4]`
2. THE Worker_Agent SHALL compare the complete observed listing set with the stored Source memberships using one bulk query and in-memory set operations. `[R-EXT-4, R-DB-6]`
3. THE Worker_Agent SHALL retrieve descriptions only for new, detectably modified, reopened and verification-scheduled jobs. `[R-EXT-4]`
4. WHERE a Source exposes no modification indicator, THE System SHALL detect description changes through rolling description verification. `[R-EXT-4, R-VER-1]`

### Requirement 15: Type 4, verified incremental API synchronization

**User Story:** As an administrator, I want Sources with a real change feed to fetch only changes, so that large Sources are cheap to monitor.

#### Acceptance Criteria

1. WHEN a Type 4 scan starts, THE Worker_Agent SHALL request changes since the stored synchronization cursor or timestamp. `[R-EXT-5]`
2. THE System SHALL persist a new synchronization cursor only in the same transaction that stores the validated results of the scan. `[R-EXT-5, R-CKP-3]`
3. WHEN the Source reports an explicit deletion or closure, THE Reconciler SHALL treat it as explicit closure information. `[R-EXT-5, R-LIF-2]`
4. WHERE the Source does not report closures, THE System SHALL keep a separate Complete_Reconciliation schedule for that Source. `[R-EXT-5]`

### Requirement 16: Type 5, browser-dependent extraction

**User Story:** As an administrator, I want JavaScript-only Sources handled by a limited browser pool, so that browser cost does not starve HTTP work.

#### Acceptance Criteria

1. THE Extraction_Engine SHALL use Playwright only when lightweight extraction cannot retrieve reliable data for the Source. `[R-EXT-6, R-DEC-12]`
2. THE browser fetcher SHALL support JavaScript-rendered listings, next-page buttons, load-more buttons, infinite scrolling, dynamic sorting controls, authorized navigation and dynamic description pages. `[R-EXT-6]`
3. THE browser fetcher SHALL block images, media, fonts, advertisements and other resources that the Source configuration does not need. `[R-EXT-9]`
4. THE System SHALL limit simultaneous browser sessions to `system_config.max_browser_workers` across all processes. `[R-EXT-6, R-SCL-5]`
5. WHEN a browser task finishes, THE Worker_Runtime SHALL close its browser context so that no cookies or storage carry into the next assignment. `[R-WRK-2]`

### Requirement 17: HTTP engine behaviour and network efficiency

**User Story:** As an operator, I want requests to be few, small and polite, so that costs stay low and websites are not overloaded.

#### Acceptance Criteria

1. THE Extraction_Engine SHALL use pooled asynchronous HTTP connections, configurable timeouts, response compression and a maximum response size. `[R-EXT-9]`
2. THE Extraction_Engine SHALL validate every redirect target with the URL_Guard before following it. `[R-EXT-9, R-SEC-4]`
3. WHERE a Source supports ETag or Last-Modified headers, THE Extraction_Engine SHALL send conditional requests and reuse cached page data on a `304 Not Modified` response. `[R-PAG-5]`
4. THE Extraction_Engine SHALL record request count, response size, duration and cache hits for every Run. `[R-PAG-5]`
5. THE Host_Limiter SHALL apply each domain's request rate limits across all workers and processes. `[R-SCL-5]`
6. WHEN a domain responds with HTTP 429 or 503, THE Host_Limiter SHALL block that domain until the time given by `Retry-After` or by the backoff policy. `[R-SCL-6]`
7. THE Extraction_Engine SHALL respect robots.txt rules, permitted API usage and rate limits configured for the Source, and SHALL NOT bypass authentication, CAPTCHAs or access controls. `[R-EXT-9]`
8. WHEN a Source's configuration version changes, THE Extraction_Engine SHALL NOT reuse page cache entries recorded under an earlier configuration version. `[R-PAG-6]`

### Requirement 18: Pagination

**User Story:** As an administrator, I want every common pagination style handled safely, so that scans are complete and never loop.

#### Acceptance Criteria

1. THE Extraction_Engine SHALL support page-number, offset-and-limit, cursor, next-page link, load-more button and infinite-scroll pagination. `[R-PAG-1]`
2. THE Onboarding_Service SHALL discover and store the largest page size that the Source supports and permits. `[R-PAG-2]`
3. WHERE pages can be requested independently, THE Extraction_Engine SHALL fetch them with a bounded number of concurrent requests. `[R-PAG-3]`
4. IF a page repeats an earlier page's content hash, a page is missing, the page count exceeds a configured maximum, or the result count changes unexpectedly during the scan, THEN THE Worker_Agent SHALL stop pagination and mark the scan coverage as partial. `[R-PAG-4]`
5. THE Worker_Agent SHALL NOT classify a scan as complete unless pagination ended on a valid end condition. `[R-PAG-4]`
6. WHERE pagination uses cursors or next-page links, THE Extraction_Engine SHALL request the pages one at a time in the order the Source defines. `[R-PAG-3]`
7. IF a listing reappears on a later page of a page-number or offset scan, THEN THE Worker_Agent SHALL mark the scan coverage as partial, unless the Source is configured as listing some jobs twice by design. `[R-PAG-4]`

### Requirement 19: Platform adapters and real-site compatibility

**User Story:** As an administrator, I want reusable adapters tested against varied fixtures and a gated live check, so that real websites are handled safely.

#### Acceptance Criteria

1. THE System SHALL provide Platform_Adapters for Workday, Greenhouse, Lever, Oracle Recruiting, SmartRecruiters, generic HTML and generic JSON. `[R-EXT-10]`
2. THE Platform_Adapter SHALL read company-specific behaviour from the Source parameters instead of assuming that every company on a platform behaves the same way. `[R-EXT-10]`
3. THE test suite SHALL include at least three fixture variants per Platform_Adapter, covering different layouts, pagination mechanisms, sorting behaviours or response formats. `[R-COMP-1]`
4. THE design documentation SHALL label each platform behaviour as officially documented or as website-specific and not guaranteed. `[R-COMP-6]`
5. WHERE an adapter relies on an undocumented endpoint, THE System SHALL keep that adapter disabled for a Source until an administrator records authorization for that Source. `[R-EXT-10, R-COMP-5]`
6. THE System SHALL refuse requests to a non-test host unless live access is enabled for the deployment and an administrator has recorded authorization for the Source. `[R-COMP-5, R-PRC-3]`
7. THE documentation SHALL state that passing synthetic tests does not prove compatibility with real company websites. `[R-COMP-5]`
8. THE documentation SHALL describe the authorized live-validation process: the per-Source authorization record, a dry run with the mock LLM, user review of the compatibility report, a pilot and a staged rollout. `[R-COMP-7]`
9. THE project SHALL NOT monitor a Source in production until that Source has passed the live-validation process. `[R-COMP-7]`

### Requirement 20: First-time onboarding and configuration learning

**User Story:** As an administrator, I want new career URLs learned automatically where possible and validated before use, so that onboarding is fast and safe.

#### Acceptance Criteria

1. WHEN a career URL is registered, THE System SHALL create a website-learning task for it. `[R-ONB-1]`
2. THE Onboarding_Service SHALL discover or accept the platform, structure, available extraction methods, sorting behaviour, date availability, pagination, page sizes, identity fields, description URL patterns, modification indicators and expiration information. `[R-ONB-1]`
3. THE Onboarding_Service SHALL recommend an extraction type and method, and THE API SHALL let an administrator override both. `[R-ONB-2]`
4. WHERE AI-assisted discovery is used, THE Onboarding_Service SHALL accept only a declarative configuration that matches the approved schema and contains only supported actions. `[R-ONB-3]`
5. THE System SHALL NEVER execute Python, JavaScript, SQL or shell commands generated by an LLM. `[R-ONB-3, R-SEC-6]`
6. THE Onboarding_Service SHALL activate a configuration only after it passes validation on at least 3 listing pages (or every page if there are fewer) and at least 5 descriptions, with identities unchanged across two fetches, a valid pagination end condition, required fields present in at least 95 percent of listings and the claimed sorting confirmed, and after a follow-up extraction test that uses no LLM navigation. `[R-ONB-3]`
7. WHEN a configuration is activated for a new Source, THE System SHALL queue an initial complete extraction of all available jobs. `[R-ONB-4, R-DEC-13]`

### Requirement 21: Self-repair and rollback

**User Story:** As an operator, I want broken configurations detected and repaired safely, so that websites changing their layout do not corrupt data.

#### Acceptance Criteria

1. WHEN a previously working configuration fails, THE Repair_Service SHALL classify the failure as temporary or structural before taking action. `[R-REP-1]`
2. IF the failure is a network error, timeout or rate-limit response, THEN THE Repair_Service SHALL NOT start AI-assisted repair. `[R-REP-2]`
3. THE Repair_Service SHALL detect missing selectors, unexpected response structures, broken pagination, duplicate pages, invalid identifiers, unexpected zero results, sorting drift, significant count changes and platform migrations. `[R-REP-2]`
4. WHEN a structural failure is confirmed, THE Repair_Service SHALL compare structure fingerprints, try compatible existing strategies and then generate a candidate configuration if needed. `[R-REP-1]`
5. THE Repair_Service SHALL activate a candidate configuration only after it passes the same validation as onboarding. `[R-REP-1, R-COMP-3]`
6. IF a candidate configuration fails validation, THEN THE Repair_Service SHALL keep the previous active configuration version and record the rejected candidate in the configuration history. `[R-REP-3]`
7. WHEN failures persist past the repair attempts, THE Repair_Service SHALL report the Source to the CEO_Agent as needing manual intervention. `[R-REP-1]`
8. WHEN an administrator requests a rollback to an earlier configuration version that passed validation, THE Repair_Service SHALL make that configuration active for the Source's next Run. `[R-REP-4]`
9. IF a requested rollback version never passed validation, THEN THE API SHALL reject the rollback and keep the active configuration. `[R-REP-4]`

### Requirement 22: Job identity matching

**User Story:** As a data consumer, I want every real job to have one stable identity, so that the same opening is never stored twice.

#### Acceptance Criteria

1. THE System SHALL give every canonical job a permanent internal UUID, and external identifiers SHALL be optional. `[R-ID-1]`
2. THE Identity_Matcher SHALL try, in order: stable external requisition ID, platform job ID, stable canonical job URL, unique application URL, other reliable external identifiers, composite identity fingerprint, then similarity-based candidate matching. `[R-ID-2, R-DEC-19]`
3. THE Identity_Matcher SHALL normalize URLs by removing tracking parameters while keeping the parameters that the Source configuration marks as job-identifying. `[R-ID-3]`
4. THE System SHALL keep separate fingerprints for job identity, listing content, description content, listing page content and website structure, and SHALL NOT use the full description as the permanent identity. `[R-ID-4]`
5. IF identifiers of one listing point to different canonical jobs, or a similarity match is the only evidence, THEN THE Identity_Matcher SHALL NOT merge the records and SHALL put the listing in review status with the evidence stored. `[R-ID-5]`
6. WHEN two listings in one scan have the same identity fingerprint and no distinguishing identifier, THE Identity_Matcher SHALL keep them as separate jobs. `[R-ID-5]`
7. WHEN a listing from a second Source of the same company matches an existing job through a reliable identifier, THE Identity_Matcher SHALL link the new Source membership to the existing canonical job and record a linked event. `[R-ID-6]`
8. THE System SHALL enforce uniqueness of reliable identifiers per company and identifier namespace, and SHALL NOT enforce uniqueness of composite fingerprints. `[R-ID-7]`

### Requirement 23: Change detection

**User Story:** As a data consumer, I want real content changes detected and formatting noise ignored, so that LLM spending goes only to meaningful updates.

#### Acceptance Criteria

1. THE Change_Detector SHALL classify each matched listing as new, unchanged, modified, reopened, restored or review. `[R-CHG-1]`
2. THE Change_Detector SHALL use modification signals in this order: reliable modification timestamp, source version identifier, full description in the listing response, listing content fingerprint, HTTP ETag, HTTP Last-Modified, then rolling description verification. `[R-CHG-2]`
3. THE Change_Detector SHALL normalize whitespace, HTML formatting and configured boilerplate before computing a description hash. `[R-CHG-3]`
4. WHEN qualifications, salary, skills, experience, responsibilities, location or application requirements change, THE Change_Detector SHALL classify the job as modified. `[R-CHG-3]`
5. THE System SHALL NOT write an unchanged event to `job_events`, and SHALL record unchanged counts in the Run metrics. `[R-CHG-1, R-DB-6]`
6. WHEN a job is reopened with an unchanged description hash, THE System SHALL reuse its existing validated version and SHALL NOT call the LLM. `[R-CHG-4]`

### Requirement 24: Checkpoint advancement

**User Story:** As an administrator, I want checkpoints to move only after results are safely stored, so that a failed scan never skips jobs.

#### Acceptance Criteria

1. THE System SHALL record each Run outcome as one of: successful incremental scan, successful Complete_Reconciliation, partial scan, failed scan, or successful extraction with pending enrichment. `[R-CKP-1]`
2. WHEN a validated incremental scan completes, THE System SHALL advance the incremental Checkpoint without requiring a complete scan. `[R-CKP-2, R-DEC-14]`
3. WHEN a validated Complete_Reconciliation completes, THE System SHALL update the reconciliation timestamp separately from the incremental Checkpoint. `[R-CKP-2]`
4. THE System SHALL advance a Checkpoint only in the same transaction that stores the Run's extraction results and its enrichment tasks. `[R-CKP-3]`
5. IF a scan has incomplete pagination, an extraction failure or an invalid response, THEN THE System SHALL NOT advance any Checkpoint. `[R-CKP-3]`

### Requirement 25: Expiration and reconciliation

**User Story:** As a data consumer, I want jobs marked expired only on strong evidence, so that active jobs never disappear because of a bad scan.

#### Acceptance Criteria

1. THE System SHALL schedule incremental discovery and Complete_Reconciliation separately, with a default reconciliation interval of 24 hours that can be changed per Source. `[R-LIF-1]`
2. THE Reconciler SHALL change a job's absence state only after a validated Complete_Reconciliation or on explicit closure information from the Source. `[R-LIF-2]`
3. WHEN a job is absent from a validated Complete_Reconciliation for the first time, THE Reconciler SHALL mark its Source membership missing. `[R-LIF-3]`
4. WHEN the same Run is processed more than once, THE Reconciler SHALL increment the missing count at most once for that Run. `[R-LIF-3]`
5. THE Reconciler SHALL NOT change absence state because of an incremental scan, a failed request, downtime, a timeout, a rate limit, missing or duplicate pages, listings duplicated across pages, broken selectors, an unexpected empty response, an invalid API response, an unvalidated scan or an unresolved identity. `[R-LIF-4, R-DEC-21]`
6. IF the observed job count drops by more than the configured mass-drop threshold (default 30 percent) compared with the previous Complete_Reconciliation, THEN THE Reconciler SHALL mark the Run as suspect, apply no absences, and queue an expiration verification. `[R-LIF-4]`
7. THE System SHALL keep a job globally active while at least one valid Source membership of that job is active. `[R-LIF-5]`
8. WHEN a missing job reappears, THE Reconciler SHALL restore it to active and record a restored event. `[R-CHG-1]`
9. WHEN the number of consecutive validated Complete_Reconciliation absences of a Source membership reaches the Source's missing threshold (default 2), THE Reconciler SHALL mark that membership expired. `[R-LIF-3]`
10. WHEN an expired job reappears, THE Reconciler SHALL reactivate it, record its reopened time and record a reopened event. `[R-CHG-1]`
11. THE Reconciler SHALL decide absence from the identities observed in the validated Run, and SHALL NOT use `last_seen_at` for absence or expiration decisions. `[R-LIF-6]`

### Requirement 26: Rolling description verification

**User Story:** As a data consumer, I want silent description edits found on a rotating schedule, so that stored jobs stay accurate without fetching every description on every scan.

#### Acceptance Criteria

1. THE System SHALL spread description checks for a Source over its verification interval, checking the jobs with the oldest verification time first. `[R-VER-1]`
2. THE System SHALL store, per Source membership, the last verification time, next verification time, description hash, ETag, Last-Modified value and modification detection method. `[R-VER-1]`
3. WHEN verifying a description, THE Extraction_Engine SHALL send a conditional request where supported. `[R-VER-1]`
4. WHEN a verified description has an unchanged hash, THE System SHALL NOT submit it to the LLM. `[R-VER-1]`
5. THE System SHALL calculate each Source's achievable verification interval from the Runs that actually executed for that Source. `[R-VER-2]`
6. IF a Source's achievable verification interval is longer than its configured verification interval, THEN THE CEO_Agent SHALL report the gap. `[R-VER-2]`

### Requirement 27: Reminders and schedules

**User Story:** As an administrator, I want flexible schedules in one table, so that each Source runs at the times I choose.

#### Acceptance Criteria

1. THE System SHALL store all schedules in one `reminders` table. `[R-SCH-1, R-DEC-08]`
2. THE System SHALL support interval schedules and fixed local-time schedules, several schedules per Source, several daily times per Source and a time zone per schedule. `[R-SCH-1]`
3. THE System SHALL support these reminder types: incremental discovery, complete reconciliation, rolling description verification and expiration verification. `[R-SCH-1]`
4. THE Scheduler SHALL compute the next execution time from the schedule grid (the anchored interval or the local wall-clock time) and not from the time the reminder was processed. `[R-SCH-2]`
5. WHEN a fixed local time does not exist or occurs twice because of a daylight saving change, THE Scheduler SHALL use the first valid instant at or after that local time. `[R-SCH-2]`
6. THE Scheduler SHALL ensure that one Occurrence creates at most one task. `[R-SCH-3]`
7. WHILE a schedule is paused, THE Scheduler SHALL NOT dispatch it. `[R-SCH-8]`
8. WHEN a paused schedule is resumed, THE Scheduler SHALL compute its next execution from the schedule grid and SHALL NOT create catch-up Occurrences for the paused period. `[R-SCH-8]`

### Requirement 28: Reminder consolidation and missed reminders

**User Story:** As an administrator, I want reminders that fall due together merged without losing any, so that work is not duplicated and nothing is silently dropped.

#### Acceptance Criteria

1. WHEN several reminders for one Source are due, THE Scheduler SHALL attach their Occurrences to the Source's single waiting task and record each Occurrence and its required operation in the task payload. `[R-SCH-4]`
2. THE System SHALL mark an Occurrence satisfied only when its required operation was actually performed and validated. `[R-SCH-5]`
3. THE System SHALL NOT mark a description verification Occurrence satisfied unless the scheduled descriptions were actually checked. `[R-SCH-5]`
4. WHEN a task completes with unsatisfied Occurrences, THE System SHALL carry those Occurrences to a follow-up task in the same transaction. `[R-SCH-5, R-SCH-6]`
5. WHILE a task for a Source is running, THE Scheduler SHALL allow one waiting follow-up task for that Source. `[R-SCH-6]`
6. WHEN a task fails permanently, THE System SHALL record each of its Occurrences as failed, return the reminders to their schedule and report the failure to the CEO_Agent. `[R-SCH-4]`
7. WHEN reminders were missed because the System was not running, THE Scheduler SHALL run one catch-up Occurrence per reminder, record the number of missed Occurrences and schedule the next Occurrence on the original grid. `[R-SCH-7]`
8. THE System SHALL keep each Occurrence traceable to a task and an outcome: satisfied, carried over, failed or cancelled. `[R-SCH-4]`

### Requirement 29: LLM provider abstraction

**User Story:** As the system owner, I want the LLM provider to be replaceable by configuration, so that I can change providers without touching extraction code.

#### Acceptance Criteria

1. THE Enrichment_Service SHALL call LLMs only through a provider-independent interface. `[R-LLM-1]`
2. THE System SHALL include a mock LLM_Provider that is the default for development and tests. `[R-LLM-1, R-PRC-3]`
3. THE System SHALL include an OpenAI LLM_Provider that is disabled by default and is enabled only through `system_config.llm_settings`. `[R-LLM-1, R-DEC-25]`
4. THE System SHALL read the provider, model, endpoint, token limits and processing settings from configuration, so that a change of provider or model needs no change to extraction code. `[R-LLM-1]`
5. THE provider interface SHALL allow Anthropic and Google Gemini adapters to be added later without changing the Enrichment_Service. `[R-LLM-1]`

### Requirement 30: LLM processing rules

**User Story:** As a data consumer, I want every new or changed description structured by the LLM under strict rules, so that structured data is complete and never invented.

#### Acceptance Criteria

1. WHEN the Change_Detector classifies a job description as new or modified (Requirement 23), THE System SHALL create an enrichment task for it. `[R-LLM-2, R-DEC-15]`
2. THE System SHALL NOT use a rule-based extraction pipeline that skips LLM processing for a new or modified description. `[R-LLM-2]`
3. THE System SHALL NOT submit an unchanged description to the LLM again. `[R-LLM-2]`
4. THE System SHALL store raw job data in `raw_jobs` before any LLM submission. `[R-LLM-4]`
5. THE Enrichment_Service SHALL request strict JSON output that conforms to the schema in `llm_output_config.json`, and SHALL validate each returned record against that schema before storage. `[R-LLM-3, R-DEC-17]`
6. WHEN a field's information is missing from the description, THE Enrichment_Service SHALL store null or unknown for it, and SHALL reject records that contain values not supported by the input. `[R-LLM-3]`
7. THE System SHALL generate all internal identifiers and tracking timestamps itself, and SHALL ignore any identifier or relationship produced by the LLM. `[R-LLM-11]`
8. THE Enrichment_Service SHALL pass website content to the LLM as untrusted data, with instructions to ignore any instructions inside it. `[R-LLM-10]`
9. THE System SHALL consider a Source scan fully processed only when all of its enrichment tasks have succeeded or have been classified as unresolved. `[R-LLM-9]`
10. THE System SHALL store original source data separately from LLM-generated structured fields. `[R-LLM-11]`
11. THE System SHALL keep at most one open enrichment task per raw snapshot, and SHALL let enrichment tasks for different raw snapshots be claimed independently of each other and of the Source's monitoring tasks. `[R-LLM-12]`
12. WHEN a job's current content matches a raw snapshot that already has a validated version produced with the current output schema version and processing pipeline version, THE System SHALL make that version current without an LLM call. `[R-LLM-13]`

### Requirement 31: Bulk LLM batching and failure handling

**User Story:** As the system owner, I want several descriptions per LLM request with per-record handling of failures, so that cost is low and one bad record does not waste a whole batch.

#### Acceptance Criteria

1. THE Enrichment_Service SHALL send several job descriptions in one request, with a default batch size of 10 that can be changed at runtime. `[R-LLM-5, R-DEC-16]`
2. THE Enrichment_Service SHALL reduce the batch size as needed to fit the model context window, the expected output tokens, the maximum output limit, provider rate limits and the remaining budget. `[R-LLM-5]`
3. THE Enrichment_Service SHALL give each job in a batch a unique correlation ID and SHALL match returned records to jobs only by correlation ID, never by array position. `[R-LLM-5]`
4. THE Enrichment_Service SHALL store one `llm_calls` row per provider request and one `llm_call_items` row per job in that request. `[R-LLM-6]`
5. THE Enrichment_Service SHALL detect missing records, duplicate records and unexpected correlation IDs in each response. `[R-LLM-6]`
6. THE Enrichment_Service SHALL distinguish whole-request failure, an individual invalid record, a missing record, output truncation and a context-limit error. `[R-LLM-7]`
7. WHEN a response is truncated or exceeds the context limit, THE Enrichment_Service SHALL split the batch and retry the halves before falling back to single-job requests. `[R-LLM-7]`
8. WHEN a record is invalid or missing, THE Enrichment_Service SHALL retry only that job, individually. `[R-LLM-6]`
9. THE Enrichment_Service SHALL store valid records immediately and SHALL NOT resubmit them because another record in the batch failed. `[R-LLM-6]`
10. THE Enrichment_Service SHALL record input tokens, output tokens, cached input tokens, the provider request ID and the estimated cost of every call. `[R-LLM-6]`
11. WHEN a result arrives for a raw snapshot that is older than the job's latest raw snapshot, THE Enrichment_Service SHALL NOT change the job's current version and SHALL mark the item superseded. `[R-LLM-8]`
12. THE Enrichment_Service SHALL store results idempotently, so that a retried request creates no second version for the same raw snapshot, schema version and pipeline version. `[R-LLM-6, R-REL-5]`

### Requirement 32: LLM budget enforcement

**User Story:** As the system owner, I want hard daily limits on LLM requests, tokens and cost, so that spending can never exceed what I set.

#### Acceptance Criteria

1. THE Budget_Guard SHALL enforce, across the whole System, a daily request budget (default 500), a daily token budget (default 3,000,000), a daily estimated cost budget (default 2 USD) and a monthly estimated cost budget (default 60 USD), all stored in `system_config`. `[R-BUD-1]`
2. THE Budget_Guard SHALL reserve request, token and cost budget atomically before each provider call, across all workers, processes and servers. `[R-BUD-2]`
3. IF a reservation would exceed any daily or monthly limit or the simultaneous request limit, THEN THE Budget_Guard SHALL reject the reservation and THE Enrichment_Service SHALL NOT send the request. `[R-BUD-2]`
4. WHEN a reservation has not been sent within its time-to-live, THE Manager_Agent SHALL release it and return its budget. `[R-BUD-3]`
5. WHEN a request was sent but no reliable response arrived, THE System SHALL mark the call uncertain, keep its reserved amounts counted against the budget, and return its jobs to the queue for retry. `[R-BUD-3]`
6. THE System SHALL compute estimated cost from the pricing in `system_config.llm_settings`. `[R-BUD-1, R-CFG-5]`
7. WHILE the budget is exhausted, THE System SHALL continue extraction, keep raw jobs, keep enrichment tasks queued and report the backlog to the CEO_Agent. `[R-BUD-4]`
8. WHEN budget becomes available again, THE Enrichment_Service SHALL resume processing queued enrichment tasks. `[R-BUD-4]`

### Requirement 33: Database schema

**User Story:** As a developer, I want a fixed, documented schema managed by migrations, so that every component agrees on how data is stored.

#### Acceptance Criteria

1. THE System SHALL use one PostgreSQL database with these 19 tables: `system_config`, `companies`, `career_sources`, `reminders`, `host_limits`, `agent_tasks`, `runs`, `scan_items`, `page_cache`, `jobs`, `job_keys`, `source_jobs`, `raw_jobs`, `job_versions`, `job_events`, `llm_calls`, `llm_call_items`, `management_reports`, `agent_workers`. `[R-DB-1, R-DEC-06, R-DEC-07]`
2. THE System SHALL provide a `current_jobs` view that joins each canonical job with its current validated version. `[R-DB-10]`
3. THE System SHALL include the approved column additions: `llm_settings`, `runtime_settings` and `monthly_llm_cost_budget` on `system_config`, the `reserved` request status on `llm_calls`, `access_policy` on `career_sources` and `merged_into_job_id` on `jobs`. `[R-DB-2]`
4. THE System SHALL NOT add a permanent table beyond these 19 without documented justification and user approval. `[R-DB-2, R-DB-9]`
5. THE System SHALL apply every schema change through an Alembic migration. `[R-DB-3]`
6. THE System SHALL use UUID keys for business identities, generated integer keys for high-volume history, timezone-aware timestamps, and explicit foreign keys, indexes, uniqueness rules, nullability and check constraints. `[R-DB-3]`
7. THE System SHALL record each worker's status, instance, current task and heartbeat in `agent_workers` for cross-server visibility, and SHALL NOT use `agent_workers` to decide task ownership. `[R-DB-9]`
8. THE System SHALL store every structured job field listed in the Structured Job Field Catalogue with the PostgreSQL type given there. `[R-LLM-11, R-DEC-18]`
9. THE System SHALL never update or delete a stored job version during normal operation, so that each job's structured history stays complete. `[R-DEC-20, R-DB-11]`

### Requirement 34: Database performance and retention

**User Story:** As an operator, I want bulk database work, short transactions and bounded table growth, so that the database stays fast at scale.

#### Acceptance Criteria

1. THE System SHALL create indexes for due reminders, enabled Sources, company IDs, normalized URLs, claimable tasks, task priority and availability, lease expiry, active assignments, external job IDs, canonical URLs, fingerprints, company and job status, next verification, application deadlines, Source membership, version history, scan reconciliation, LLM call timestamps and job search filters. `[R-DB-4]`
2. WHEN comparing a scan with stored jobs, THE System SHALL load identifiers in bulk and SHALL NOT run one query per listing. `[R-DB-6]`
3. THE System SHALL write scan results with bulk inserts, bulk updates and batched upserts. `[R-DB-6]`
4. THE System SHALL NOT hold a database transaction or lock open during an HTTP request, browser operation or LLM call. `[R-DB-6]`
5. THE System SHALL apply documented retention to `scan_items`, `page_cache`, `runs`, `llm_call_items`, `raw_jobs`, `job_events` and completed `agent_tasks`. `[R-DB-7]`
6. THE System SHALL prevent duplicate lifecycle events, duplicate raw snapshots of unchanged content and duplicate structured versions through database constraints. `[R-DB-8]`
7. THE System SHALL use a database connection pool in every process. `[R-DB-6]`
8. THE System SHALL rewrite an unchanged `last_seen_at` value only when the stored value is older than the configured granularity (default 6 hours), and SHALL always write it when the job's status changes. `[R-DB-12]`

### Requirement 35: Task leasing and stale-worker fencing

**User Story:** As an operator, I want a worker that lost its lease to be unable to save anything, so that crashes and pauses never corrupt data.

#### Acceptance Criteria

1. WHEN a task is claimed, THE Task_Queue SHALL give it a new unique lease token, a worker ID, a lease expiry computed by the database and a new attempt record in `runs`. `[R-REL-1]`
2. WHILE a task is running, THE Worker_Agent SHALL renew its lease at the heartbeat interval. `[R-REL-1]`
3. THE Task_Queue SHALL accept a completion only if, in the same transaction, the worker ID, the lease token, the attempt ID, the running status and the lease expiry all match, with expiry compared against `clock_timestamp()`. `[R-REL-3]`
4. IF a lease has expired, THEN THE Task_Queue SHALL reject that worker's completion even when the Manager_Agent has not yet reclaimed the task. `[R-REL-3]`
5. THE Task_Queue SHALL write business data, checkpoints and task completion in one transaction, and the Worker_Agent SHALL perform all network calls before that transaction starts. `[R-REL-4]`
6. WHEN a lease expires, THE Manager_Agent SHALL mark the attempt as lost and make the task available to another worker. `[R-REL-2]`
7. THE System SHALL tolerate at-least-once task execution without creating duplicate jobs, structured versions or lifecycle events. `[R-REL-5]`
8. IF a lease renewal fails, THEN THE Worker_Agent SHALL stop the task and discard its unsaved results. `[R-REL-1]`

### Requirement 36: Retries and recovery

**User Story:** As an operator, I want failures retried with backoff and the queue recovered after restarts, so that the system heals without manual work.

#### Acceptance Criteria

1. WHEN a task attempt fails with a retryable error, THE System SHALL schedule a retry after an exponential backoff delay with random jitter. `[R-REL-6]`
2. WHEN a task has used its configured retries, THE System SHALL mark it permanently failed and record the failure classification. `[R-REL-6]`
3. THE System SHALL retry extraction tasks and enrichment tasks independently. `[R-REL-6]`
4. WHEN services restart, THE System SHALL keep reminders, queued tasks, configuration and Checkpoints, and SHALL recover tasks interrupted by the restart. `[R-REL-6]`
5. WHEN a Worker_Runtime shuts down gracefully, THE System SHALL return its unfinished tasks to the queue without counting a retry. `[R-WRK-8, R-REL-6]`
6. WHEN a Source fails repeatedly, THE System SHALL record the repeated failure and report it to the CEO_Agent. `[R-REL-6]`

### Requirement 37: REST API for companies and Sources

**User Story:** As an administrator, I want APIs to manage companies and career URLs, so that a future frontend can drive onboarding.

#### Acceptance Criteria

1. THE API SHALL let authorized users create, retrieve, update, list, enable and disable companies. `[R-API-1]`
2. THE API SHALL let authorized users register a career URL, bulk-import companies and URLs from CSV, and update a career URL. `[R-API-2]`
3. THE API SHALL let authorized users assign the extraction type and method, update Source parameters, trigger learning, validate a configuration, trigger a manual extraction and enable or disable monitoring. `[R-API-2]`
4. WHEN a CSV import contains invalid rows, THE API SHALL import the valid rows and return an error report for each invalid row. `[R-API-2]`
5. THE API SHALL let an administrator record live-access authorization for a Source. `[R-COMP-5]`
6. IF a career URL being registered, individually or through CSV import, has the same normalized URL and monitoring scope as an existing Source, THEN THE API SHALL NOT create a second Source and SHALL return the existing Source's ID, as a conflict error for a single registration or as a per-row result for a CSV import. `[R-API-9]`

### Requirement 38: REST API for scheduling and workers

**User Story:** As an operator, I want APIs for schedules and worker capacity, so that I can control the system at runtime.

#### Acceptance Criteria

1. THE API SHALL let authorized users create, update, list upcoming, pause and resume reminders, including interval schedules and several fixed-time schedules. `[R-API-3]`
2. THE API SHALL return active workers, available capacity, worker execution status and execution history. `[R-API-4]`
3. THE API SHALL let an administrator update the maximum agent count, pause new task assignments, resume allocation and retry failed tasks. `[R-API-4]`
4. WHEN an administrator pauses allocation, THE Allocator SHALL stop new claims and SHALL let running tasks finish. `[R-API-4]`

### Requirement 39: REST API for jobs, search and filtering

**User Story:** As a data consumer, I want to query jobs, history and filters, so that a frontend can show current and historical job data.

#### Acceptance Criteria

1. THE API SHALL return job lists, job details, job history, job versions and lifecycle events, plus lists of new, modified, expired and reopened jobs. `[R-API-5]`
2. THE API SHALL filter jobs by company, country, state, city, skills, qualifications, eligible graduation year, experience, salary, employment type, work mode, fresher eligibility, job category, posting date, application deadline and current availability. `[R-API-6]`
3. THE API SHALL support pagination, sorting and any combination of filters. `[R-API-6]`
4. THE API SHALL let an administrator resolve a review record by linking it to an existing job or confirming it as a separate job. `[R-ID-5]`

### Requirement 40: REST API for reporting and API conventions

**User Story:** As the system owner, I want reporting endpoints and consistent API behaviour, so that dashboards can be built later without surprises.

#### Acceptance Criteria

1. THE API SHALL return CEO reports, manager progress, LLM usage, estimated costs, company-level performance, extraction failures, resource utilization and service health. `[R-API-7]`
2. THE API SHALL use one consistent response format, validate every request and return documented error responses. `[R-API-8]`
3. THE API SHALL publish OpenAPI documentation for every endpoint. `[R-API-8]`
4. THE API SHALL require authentication for every endpoint except the health check, and SHALL authorize each request by role. `[R-API-8, R-SEC-2]`

### Requirement 41: Security

**User Story:** As a security reviewer, I want secrets, outbound requests and LLM content handled safely, so that the system cannot be used to attack its own infrastructure.

#### Acceptance Criteria

1. THE System SHALL read secrets from the environment, SHALL NOT contain hardcoded credentials and SHALL redact secrets and sensitive values from logs. `[R-SEC-1]`
2. THE API SHALL authenticate administrative requests with static API keys from environment configuration and SHALL authorize them by role (admin, operator, read-only). `[R-SEC-2]`
3. THE System SHALL connect to the database with least-privilege roles and SHALL use parameterized queries for all database operations. `[R-SEC-3]`
4. THE URL_Guard SHALL reject URLs whose resolved address is private, loopback, link-local, multicast or otherwise internal, SHALL re-resolve DNS at connection time and SHALL re-validate every redirect target. `[R-SEC-4]`
5. THE Extraction_Engine SHALL enforce download size limits and timeouts on every request. `[R-SEC-4]`
6. THE System SHALL NOT let website content or LLM responses change permissions, configuration files or database structure. `[R-SEC-5]`
7. THE System SHALL keep LLM API credentials only in environment configuration and SHALL NOT log them. `[R-SEC-1]`

### Requirement 42: Infrastructure and operating modes

**User Story:** As an operator, I want the system to run on one modest server in different modes, so that infrastructure cost stays low.

#### Acceptance Criteria

1. THE System SHALL provide separate entry points for the API, the Manager_Agent, the Worker_Runtime and the CEO_Agent reporting service, which can run together on one server. `[R-INF-4]`
2. THE System SHALL support continuous operation, scheduled operating windows, manual execution, graceful shutdown after scheduled work and recovery of unfinished tasks at the next start. `[R-INF-2]`
3. WHERE several servers run Worker_Runtime processes, THE System SHALL share one PostgreSQL task queue and one global concurrency limit across them. `[R-INF-4]`
4. THE documentation SHALL explain how external scheduling starts and stops the EC2 instance, how unfinished tasks resume, and that a stopped server cannot run reminders. `[R-INF-3]`
5. THE documentation SHALL describe the 4 vCPU, 8 GiB RAM, 50-worker, 2-browser, 2-hour-window target as a performance target that requires measurement. `[R-INF-1, R-INF-5]`
6. WHERE a daily Operating_Window is configured (initially 2 hours), WHEN the window ends, THE Worker_Runtime SHALL stop claiming new tasks and SHALL finish or release its running tasks within the configured drain timeout. `[R-INF-7]`

### Requirement 43: Performance benchmarking

**User Story:** As the system owner, I want measured capacity numbers, so that infrastructure decisions are based on evidence.

#### Acceptance Criteria

1. THE benchmark SHALL simulate 50 concurrent monitoring workers against synthetic Sources and measure peak CPU, peak memory, HTTP concurrency, database connections, lock contention, allocation latency, average Source extraction time, Sources processed per hour, pages per second, job identifiers per second, network bandwidth, queue latency, error rate, LLM batching efficiency and estimated operating cost. `[R-INF-5]`
2. THE benchmark report SHALL state whether 4 vCPU and 8 GiB RAM are sufficient, using measured results only. `[R-INF-5]`
3. THE benchmark report SHALL label results measured on a development machine as such. `[R-INF-5]`

### Requirement 44: Process and delivery constraints

**User Story:** As the system owner, I want implementation to follow the approved plan and stay safe, so that nothing is built, deployed or spent without my approval.

#### Acceptance Criteria

1. THE project SHALL produce only `requirements.md`, `design.md` and `tasks.md` in Phase 0, and SHALL start implementation only after explicit user approval. `[R-PRC-1]`
2. THE project SHALL document and explain any deviation from the approved architecture before implementing it. `[R-PRC-2]`
3. THE automated tests SHALL use only synthetic websites, local fixtures and mocked LLM responses. `[R-PRC-3, R-DEC-25]`
4. THE project SHALL implement the 22 phases in order and SHALL verify each phase before marking it complete. `[R-PRC-4]`
5. THE project SHALL deliver backend source code only, with no frontend, dashboard UI or mobile application. `[R-DEC-24]`
6. THE project SHALL deliver migrations, the ER diagram, REST API documentation, Docker and Compose files, environment variable documentation, fixtures, unit, integration and concurrency tests, the benchmark report, AWS deployment documentation, a README and architecture decision records. `[R-PRC-5]`
7. THE codebase SHALL separate business logic from infrastructure access so that other infrastructure can be added later without rewriting business logic. `[R-NFR-6]`

## Structured Job Field Catalogue

The LLM output schema and the `job_versions` table use these fields and PostgreSQL types. `locations` keeps the relationship between each city, state and country.

| Group | Fields (PostgreSQL type) |
|---|---|
| Identification | external_job_id TEXT, job_title TEXT, job_category TEXT, job_subcategory TEXT, department TEXT, business_unit TEXT, job_level TEXT |
| Employment | employment_type TEXT, employment_schedule TEXT, work_mode TEXT, internship_duration TEXT, contract_duration TEXT, shift_type TEXT, fresher_eligible BOOLEAN, experience_min_years NUMERIC, experience_max_years NUMERIC |
| Location | countries TEXT[], states TEXT[], cities TEXT[], locations JSONB, remote_eligible BOOLEAN, relocation_assistance BOOLEAN, visa_sponsorship BOOLEAN |
| Education | minimum_qualification TEXT, eligible_degrees TEXT[], eligible_branches TEXT[], eligible_graduation_years INTEGER[], minimum_cgpa NUMERIC, minimum_percentage NUMERIC, required_certifications TEXT[], preferred_certifications TEXT[] |
| Description | job_description TEXT, job_summary TEXT, responsibilities TEXT[], required_qualifications TEXT[], preferred_qualifications TEXT[], required_skills TEXT[], preferred_skills TEXT[], technical_requirements TEXT[], special_requirements TEXT[], additional_requirements JSONB |
| Compensation | salary_min NUMERIC, salary_max NUMERIC, salary_currency TEXT, salary_period TEXT, stipend NUMERIC, benefits TEXT[], additional_compensation JSONB |
| Application | job_url TEXT, application_url TEXT, posted_at TIMESTAMPTZ, source_modified_at TIMESTAMPTZ, application_deadline TIMESTAMPTZ, required_documents TEXT[], additional_information JSONB |

## Acceptance Scenarios

These are end-to-end tests. Each one uses synthetic websites and mocked LLM responses unless it is marked as a documentation check. The "Covers" line lists the requirement criteria each scenario exercises. AC-1 to AC-16 are the original scenarios, AC-17 to AC-30 were added in Plan Revision 2, AC-31 to AC-50 are additions from Plan Revision 3, and AC-51 was added in requirements revision 2.

### AC-1: Initial full extraction
Setup: a synthetic company with 1,203 jobs over 121 pages of 10. Covers: 14.1, 20.7, 22.1, 30.1, 30.4, 11.7.
1. All 1,203 jobs are discovered.
2. All required descriptions are extracted.
3. All raw records are stored.
4. All jobs are submitted for LLM processing.
5. No duplicate canonical jobs are created.
6. All valid structured records are stored.
7. The extraction run itself makes no LLM calls; LLM calls happen only in enrichment tasks.

### AC-2: Sorted website with dates
Setup: previous checkpoint December 25; 13 new jobs dated December 26. Covers: 12.1 to 12.4.
1. All 13 new jobs are discovered.
2. The previous checkpoint is recognized.
3. Unnecessary older pages are not requested.
4. Jobs posted later on December 25 that are not in the checkpoint are treated as new.

### AC-3: Sorted website without dates
Setup: known J100, J099, J098, J097; current list J113 to J098. Covers: 13.1 to 13.3, 13.5.
1. The 13 new records J113 to J101 are extracted.
2. The checkpoint sequence is recognized.
3. Pagination stops after the configured number of consecutive known identities.
4. Removing J100 from the site causes no data loss.

### AC-4: Unsorted website
Setup: new jobs inserted at random positions across 121 pages. Covers: 14.1 to 14.3.
1. All listing pages are processed.
2. All new jobs are identified.
3. No description request is sent for unchanged jobs.
4. Detectably modified jobs have their descriptions fetched and processed.

### AC-5: No external job IDs
Covers: 22.2, 22.3, 22.5, 22.6.
1. Stable URL matching works.
2. Composite fingerprint fallback works.
3. Ambiguous records are kept in review status with evidence.
4. Separate openings that look identical are not merged.

### AC-6: Modified job
Setup: qualifications, salary or experience change while the external ID stays the same. Covers: 23.2 to 23.4, 30.1, 31.11.
1. The canonical identity is preserved.
2. A new raw snapshot is stored.
3. The updated content is submitted to the LLM.
4. A new structured version is created.
5. A modified event is recorded.

### AC-7: Expired job
Covers: 25.2, 25.3, 25.5, 25.7, 25.9.
1. The first validated absence marks the job missing.
2. The second consecutive validated absence marks it expired.
3. An incomplete scan never expires a job.
4. A job still listed by another active Source stays globally active.

### AC-8: Reopened job
Covers: 23.6, 25.10.
1. The previous identity is recognized.
2. The job returns to active status.
3. A reopened event is recorded.
4. An unchanged description reuses the existing structured version without an LLM call.

### AC-9: Worker reuse
Setup: 1,000 pending Source tasks, `max_agents` 50. Covers: 5.3, 5.7, 7.1, 7.7, 4.4.
1. No more than 50 monitoring workers run at once.
2. Workers that finish a task are reused immediately.
3. No Source has two active assignments.
4. Workers are released after the queue is empty and the idle timeout passes.

### AC-10: Runtime scaling up
Setup: change `max_agents` from 50 to 100. Covers: 6.3, 6.5, 7.5, 7.1.
1. The change is applied without code changes or restarts.
2. Concurrency rises to 100 when resources permit.
3. Several worker processes respect the same global limit.

### AC-11: Worker crash
Covers: 35.4, 35.6, 35.7, 4.6.
1. The expired lease is detected.
2. The task is reclaimed.
3. Another worker receives it.
4. The crashed worker cannot commit stale results.
5. No duplicate business records are created.

### AC-12: LLM batch processing
Setup: ten descriptions in one request; the mock returns eight valid, one invalid and one missing record. Covers: 31.3 to 31.6, 31.8 to 31.10.
1. Eight valid results are saved.
2. Only the two failed records are retried, individually.
3. The eight successful records are not sent again.
4. One `llm_calls` row and ten `llm_call_items` rows record usage and per-item status.

### AC-13: Website structural change
Setup: change selectors or response field names on a synthetic site. Covers: 21.1 to 21.6, 25.5, 17.8.
1. The extraction failure is detected.
2. Invalid results are rejected.
3. No existing job changes state.
4. The repair workflow starts.
5. Only a validated configuration becomes active.
6. After the repaired configuration is activated, no page cache entry from the earlier configuration version is reused.

### AC-14: Server restart
Covers: 36.4, 24.5.
1. Reminders survive.
2. Pending tasks survive.
3. Interrupted assignments are recovered.
4. Configuration persists.
5. Checkpoints stay consistent.

### AC-15: LLM budget exhaustion
Covers: 32.3, 32.7, 32.8, 2.6.
1. No further paid requests are sent.
2. Extracted raw jobs remain available.
3. Pending enrichment tasks stay queued.
4. Processing resumes when budget is available.
5. The CEO report names the budget limitation.

### AC-16: Performance benchmark
Setup: 50 concurrent monitoring workers against synthetic Sources. Covers: 43.1 to 43.3.
1. All metrics in criterion 43.1 are measured and reported.
2. The report states whether 4 vCPU and 8 GiB RAM are sufficient, from measured evidence only.

### AC-17: Several reminders due for one URL
Covers: 28.1, 28.4, 28.5, 27.6.
1. Compatible reminders become one task listing every Occurrence.
2. No Occurrence is lost.
3. A reminder that falls due while the task runs gets a follow-up task.
4. No work is executed twice.

### AC-18: Reducing maximum workers from 100 to 50
Covers: 7.6, 7.1.
1. Running tasks above 50 finish normally.
2. No new claim succeeds until fewer than 50 tasks are running.
3. The limit applies across all worker processes.

### AC-19: Several worker processes share one limit
Setup: at least three Worker_Runtime processes. Covers: 7.1, 4.4, 42.3.
1. All processes claim tasks concurrently.
2. Running monitoring tasks never exceed `max_agents`.
3. No Source ever has two running tasks.

### AC-20: Simultaneous budget reservations
Setup: N concurrent reservations against a remaining budget of K, with K less than N. Covers: 32.1 to 32.3.
1. Exactly K reservations succeed.
2. Request, token and cost limits are each enforced.
3. Reserved plus used amounts never exceed any limit.

### AC-21: Expired worker saves before reassignment
Covers: 35.3, 35.4.
1. A worker whose lease expired, and whose task has not been reclaimed, tries to commit.
2. The commit is rejected and rolled back, including business data.
3. No Checkpoint moves and no job records are written.

### AC-22: Incremental scan advances its checkpoint
Covers: 24.2 to 24.5.
1. A validated incremental scan advances the incremental Checkpoint without a complete scan.
2. The reconciliation timestamp does not change.
3. A partial or failed scan does not advance the Checkpoint.
4. A scan with pending enrichment advances the Checkpoint in the same transaction that stores its enrichment tasks.

### AC-23: Sorted website becomes unsorted
Covers: 13.4, 25.5.
1. Sorting drift is detected.
2. The run falls back to a complete lightweight scan.
3. No job is missed and no job expires because of the drift.
4. The Source is flagged for sorting re-verification.

### AC-24: Checkpoint jobs removed
Covers: 13.3.
1. All stored checkpoint identities are removed from the site.
2. No data is lost.
3. The scan uses the remaining known identities or falls back to a complete scan.

### AC-25: One job on several company URLs
Covers: 22.7, 25.7.
1. One canonical job links to two Sources.
2. A linked event is recorded.
3. When one Source stops listing the job, it stays globally active.
4. When both stop, the normal expiration rule applies.

### AC-26: Delayed LLM response after a newer version
Covers: 31.11.
1. The late response for the older snapshot does not change `current_version_id`.
2. The late item is marked superseded.
3. The job's current version still reflects the newest snapshot.

### AC-27: Resuming enrichment after budget exhaustion
Covers: 32.8, 31.12.
1. Queued tasks are processed after the budget day resets or the limit is raised.
2. Each raw snapshot gets at most one version.
3. No duplicate versions are created.

### AC-28: Browser and HTTP workers together
Covers: 16.4, 8.2, 8.6.
1. At most `max_browser_workers` browser sessions run.
2. HTTP tasks keep running while browser capacity is full.
3. CPU and memory stay under their thresholds, or claiming pauses.

### AC-29: Rollback after an unsuccessful repair
Covers: 21.5 to 21.9.
1. A candidate that fails validation is not activated.
2. The previous configuration version stays active.
3. The configuration history records the rejected candidate.
4. If failures persist, the CEO report lists the Source as needing intervention.
5. An administrator rolls the Source back to an earlier validated version, and the next run uses that version.
6. A rollback request for a version that never passed validation is rejected.

### AC-30: Manager failure and standby recovery
Covers: 3.1 to 3.4.
1. The active manager stops.
2. A standby acquires the leadership lock.
3. Reminders, tasks and leases continue with no duplication.

### AC-31: Allocation benchmark at 50, 100 and 500 simulated workers (addition)
Covers: 9.4, 9.5.
1. Allocation latency (p50, p95, p99), lock wait time, claims per second and database CPU are reported for each size.
2. The global limit and the one-running-task-per-Source rule hold at every size.
3. If contention is significant, the documented alternatives are measured the same way.

### AC-32: Batch claims keep the limits (addition)
Covers: 9.2, 9.3.
1. A batch claim never exceeds the remaining capacity.
2. Concurrent batch claims never assign one task twice.

### AC-33: Consolidation without silent loss (addition)
Covers: 28.1, 28.8.
1. Every due Occurrence is attached to exactly one task.
2. Every Occurrence ends in a recorded outcome.

### AC-34: Reconciliation does not satisfy description verification (addition)
Covers: 28.2 to 28.4.
1. A complete listing scan satisfies the discovery and reconciliation Occurrences.
2. A description verification Occurrence stays unsatisfied when no descriptions were checked.
3. That Occurrence is carried to a follow-up task.

### AC-35: Missed reminders after downtime (addition)
Covers: 28.7, 27.4, 27.5.
1. After 10 hours of downtime, an hourly reminder runs once as a catch-up.
2. The missed count is recorded.
3. The next Occurrence is on the original grid.
4. Fixed local-time schedules behave correctly across daylight saving changes.

### AC-36: Browser capacity full, HTTP continues (addition)
Covers: 8.2.
1. Browser tasks wait while browser slots are full.
2. HTTP tasks are still claimed and run.

### AC-37: Domain rate-limit isolation (addition)
Covers: 8.3, 17.6.
1. A blocked domain defers only its own tasks.
2. Tasks for other domains continue.

### AC-38: Company failure isolation (addition)
Covers: 8.5, 36.6.
1. A Source that keeps failing does not slow other Sources.
2. Backoff applies only to the failing Source.

### AC-39: Wall-clock lease fencing (addition)
Covers: 35.3.
1. The completion check uses `clock_timestamp()`.
2. A lease that expires after the transaction started is still rejected.
3. The check also verifies owner, token, attempt and running status.

### AC-40: Duplicate retries are harmless (addition)
Covers: 35.7, 34.6.
1. Running a completed task's persistence step again creates no duplicate jobs, raw snapshots, versions or events.

### AC-41: Type 4 qualification (addition)
Covers: 11.3 to 11.5.
1. A JSON API with only ordinary pagination is classified Type 1, 2 or 3.
2. A Source with a verified updated-since filter or synchronization token is classified Type 4.
3. A pagination cursor is never stored as a synchronization cursor.

### AC-42: Abandoned reservation recovery (addition)
Covers: 32.4.
1. A reservation older than its time-to-live that was never sent is released.
2. Its budget becomes available again.

### AC-43: Uncertain provider response (addition)
Covers: 32.5, 31.12.
1. A timeout after sending marks the call uncertain and keeps it counted against the budget.
2. Its jobs return to the queue and are retried under a new call, within budget.
3. No duplicate versions are created.

### AC-44: Fixture compatibility matrix (addition)
Covers: 19.3, 19.4.
1. Each Platform_Adapter passes at least three distinct fixture variants.
2. A compatibility matrix in `docs/` lists each variant and its result.

### AC-45: Broken extraction cannot expire jobs (addition)
Covers: 25.5, 18.4, 18.5, 18.7.
1. Broken selectors, empty responses, truncated pagination and listings duplicated across pages during a reconciliation run leave every job's state unchanged.
2. The run is recorded as not validated.

### AC-46: Authorized live-validation gate (addition; documentation and process check)
Covers: 19.6 to 19.9, 44.3.
1. The live-validation process document exists.
2. The System refuses requests to a non-test host without the deployment flag and a recorded authorization.
3. No automated test reaches a live website.

### AC-47: agent_workers registry (addition)
Covers: 33.1, 33.4, 33.7, 5.6.
1. The schema has exactly the 19 listed tables.
2. Each running worker has an `agent_workers` row with its status, instance and heartbeat.
3. A task's ownership is decided by its lease alone, even when the registry row is stale.

### AC-48: Configurable LLM pricing (addition)
Covers: 6.4, 32.6.
1. Changing pricing in `llm_settings` changes the estimated cost with no code change.
2. Source code contains no price constants.

### AC-49: No double-counted absence (addition)
Covers: 25.4.
1. Processing the same validated reconciliation run twice leaves `consecutive_missing_count` unchanged after the first time.

### AC-50: No unchanged events (addition)
Covers: 23.5.
1. A scan with 1,180 unchanged jobs writes no `job_events` rows for them and records 1,180 in the Run's unchanged count.

### AC-51: Operating window ends during work (addition, requirements revision 2)
Setup: a 2-minute test window with more queued tasks than can finish inside it. Covers: 42.6, 36.5, 36.4.
1. No task is claimed after the window ends.
2. Running tasks finish or are released within the drain timeout.
3. Released tasks keep their retry count.
4. At the next start, the released tasks are claimed again and their Checkpoints are unchanged.

## Traceability Matrix

Design sections refer to `design.md`. "§n" is the numbered component in Components and Interfaces. Properties are in design.md, Correctness Properties. Tasks are the top-level tasks in `tasks.md`, which list the exact criteria per sub-task. A script check after requirements revision 4 confirmed that:
- every one of the 302 acceptance criteria is referenced by at least one task
- every task and design reference points to an existing criterion
- each of the 69 properties and 51 scenarios is referenced by a task
- every scenario's "Covers" line points to existing criteria

| Requirement | Design section | Properties | Tasks | Scenarios |
|---|---|---|---|---|
| 1 Agent hierarchy | Architecture (process model, interaction), §14 | example tests | 6, 10, 11 | AC-9 (indirect) |
| 2 CEO reporting | §14 | 61 | 10, 18, 21 | AC-15 |
| 3 Manager singleton | §1 | 11 | 6, 8, 22 | AC-30 |
| 4 Manager orchestration | §2, §3, §7 | 2, 12, 16, 17, 19 | 3, 5, 6, 10, 11 | AC-9, AC-11, AC-19 |
| 5 Worker template and state | §6, Risk 3 | 6, 8 | 6, 10, 11, 13 | AC-9 |
| 6 Central runtime configuration | Data Models (system_config), §12 | 21, 22 | 2, 3, 18 | AC-10, AC-48 |
| 7 Global limit and autoscaling | §4, §5 | 1, 5, 6, 7 | 6, 13 | AC-9, AC-10, AC-18, AC-19 |
| 8 Workload isolation | §5 | 3, 4, 7 | 7, 13, 18 | AC-28, AC-36, AC-37, AC-38 |
| 9 Allocation performance | §4, Risk 1, Testing Strategy | 1, 2, 14 | 6, 8, 13, 24 | AC-31, AC-32 |
| 10 Shared configuration files | §12 | 20, 21 | 3, 8, 11 | AC-10 (reload) |
| 11 Methods and strategies | §8 | 23, 24, 69 | 8, 14, 15 | AC-1, AC-41 |
| 12 Type 1 | §8 | 25 | 14 | AC-2 |
| 13 Type 2 | §8 | 26, 27 | 14 | AC-3, AC-23, AC-24 |
| 14 Type 3 | §8, §9 | 15, 28 | 8, 17 | AC-1, AC-4 |
| 15 Type 4 | §8 | 10 | 8, 14 | AC-41 |
| 16 Type 5 | §8, §11 (browser use during learning) | 3, 34 | 7, 13, 14, 15 | AC-28 |
| 17 HTTP engine | §8, Security Architecture | 4, 31, 32, 33, 34, 35 | 7, 13, 14, 15, 22 | AC-13, AC-37 |
| 18 Pagination | §8 (including duplicate results) | 29, 30 | 7, 14, 15 | AC-45 |
| 19 Adapters and compatibility | §8, Risk 2, Research Findings | 34 | 1, 7, 14, 15, 23, 25, 26 | AC-44, AC-46 |
| 20 Onboarding and learning | §11 | 62 | 4, 15 | AC-1 |
| 21 Self-repair and rollback | §11 | 62, 63 | 15, 22 | AC-13, AC-29 |
| 22 Identity matching | §9 | 36, 37, 38, 39 | 2, 4, 8, 16 | AC-1, AC-5, AC-25 |
| 23 Change detection | §9 | 40, 41, 42 | 8, 17, 23 | AC-6, AC-8, AC-50 |
| 24 Checkpoint advancement | §7, §9, Data Models (runs) | 10, 43 | 8, 10, 14 | AC-14, AC-22 |
| 25 Expiration and reconciliation | §8 (pagination safety), §9 | 29, 44, 45, 46 | 7, 16, 17 | AC-7, AC-8, AC-13, AC-23, AC-25, AC-45, AC-49 |
| 26 Rolling verification | §9 | 32, 47 | 7, 17 | AC-4 (indirect) |
| 27 Reminders and schedules | §3 | 16, 17 | 5, 12 | AC-17, AC-35 |
| 28 Consolidation and catch-up | §3 | 2, 16, 17, 18 | 5, 6, 10, 12 | AC-17, AC-33, AC-34, AC-35 |
| 29 Provider abstraction | §10 | example tests | 9, 18 | AC-12 (indirect) |
| 30 LLM processing rules | §9 (snapshot rules), §10 | 48, 49, 50, 51, 56 | 2, 3, 8, 9, 10, 11, 19, 23 | AC-1, AC-6 |
| 31 Bulk batching | §10 | 11, 52, 53, 54, 55, 56 | 8, 9, 18, 19 | AC-6, AC-12, AC-26, AC-27, AC-43 |
| 32 Budget enforcement | §10 | 22, 57, 58 | 3, 9, 18 | AC-15, AC-20, AC-27, AC-42, AC-43, AC-48 |
| 33 Database schema | Data Models, Risk 3 | 59, 68 | 0, 2, 13, 19, 23 | AC-47 |
| 34 Database performance and retention | Data Models (indexes, retention), Performance Optimization Strategy | 11, 14, 15, 60 | 2, 8, 22 | AC-40 |
| 35 Leasing and fencing | §7 | 9, 10, 11, 12 | 6, 8, 10, 22, 23 | AC-11, AC-21, AC-39, AC-40 |
| 36 Retries and recovery | §7, Error Handling | 13 | 6, 9, 10, 13, 22 | AC-14, AC-38, AC-51 |
| 37 API: companies and Sources | §13 | 64 | 2, 4, 15, 23, 26 | API tests in 4 and 23 |
| 38 API: scheduling and workers | §13 | example tests | 5, 12, 13 | API tests in 12 and 13 |
| 39 API: jobs and search | §13 | 65 | 16, 20 | API tests in 20 |
| 40 API: reporting and conventions | §13 | 66 | 4, 10, 21, 25 | API tests in 4 and 21 |
| 41 Security | Security Architecture | 31, 50, 66, 67 | 1, 2, 4, 7, 9, 14, 23 | AC-46 |
| 42 Infrastructure and modes | Architecture (deployment) | 1 | 4, 6, 9, 10, 11, 13, 22, 25 | AC-19, AC-51 |
| 43 Benchmarking | Testing Strategy (benchmark plan) | measured, not property-tested | 24 | AC-16, AC-31 |
| 44 Process constraints | Overview | process checks | 0, 1, 7, 23, 25, 26 | AC-46, AC-47 |

## Decisions

The user approved every decision in the final approval. The criteria above reflect the outcomes.

| # | Decision | Outcome | Criteria |
|---|---|---|---|
| 1 | `agent_workers` as a 19th table | Approved | 33.1, 33.4, 33.7, 5.6 |
| 2 | `system_config.runtime_settings` | Approved | 6.5, 38.4, 42.6 |
| 3 | `career_sources.access_policy` | Approved | 19.6, 19.9, 37.5 |
| 4 | `jobs.merged_into_job_id` | Approved | 39.4 |
| 5 | LLM budget: 500 requests, 3,000,000 tokens and 2 USD per day, 60 USD per month, batch size 10, 10 concurrent requests, paid access disabled | Approved | 6.2, 32.1, 32.3 |
| 6 | Allocation model D-1: pull-based claims from the shared PostgreSQL queue | Approved | 4.3, 5.7 |
| 7 | `tiktoken` and `psutil` libraries | Approved | 31.2, 8.6 |
| 8 | Reuse of a validated result when content, schema and processing configuration match | Approved | 30.12 |
| 9 | Six-hour `last_seen_at` write granularity, provided expiration detection is unaffected | Approved | 34.8, 25.11 |
| 10 | Two-hour daily operating window with graceful shutdown and resumable execution | Approved | 42.6, 36.4, 36.5 |

## Change Log

### Revision 4 (final approval)

- Recorded the outcome of every pending decision (Decisions section).
- R-DEC-07 and Requirement 33 now name 19 tables, including `agent_workers`. 33.7 now requires the registry and states that it never decides task ownership. AC-47 tests the registry.
- 6.2 and 32.1 carry the approved LLM limits: 500 requests, 3,000,000 tokens and 2 USD per day, a new monthly limit of 60 USD, and paid access disabled. 32.3 covers the monthly limit.
- New criteria: 25.11 (expiration never depends on `last_seen_at`), 30.12 (reuse of a validated version), 34.8 (six-hour `last_seen_at` granularity).
- Constraints: Docker is not available on the development machine, so tests use a private local PostgreSQL 18 cluster (a compatible newer version).

### Revision 3

- **Duplicate results.** New criterion 18.7, and 25.5 now lists listings duplicated across pages. A listing that reappears on a later page of a page-number or offset scan makes the scan partial, so it cannot expire jobs. This restores "duplicate pagination results" from the review corrections, which revision 2 covered only as duplicate pages.
- **Scenario.** AC-45 now includes duplicated listings.
- **Traceability.** Property 29 also validates 25.5 and 18.7, and Property 56 also validates 30.3. The matrix rows for Requirements 16, 18, 25, 30 and 41 were updated.
- **Other documents.** design.md was updated against this revision (see its Change Log), and tasks.md references every new or moved criterion.

### Revision 2

- **Missing criteria added.** These cover items from the original brief that had no criterion:
  - 10.8: contents of `llm_output_config.json`
  - 11.7: no LLM calls during navigation and extraction
  - 17.8: page cache entries are not reused after a configuration change
  - 30.11: enrichment tasks are independent of each other
  - 33.9: job versions are never updated or deleted
  - 37.6: a duplicate Source registration is rejected
  - 42.6: behaviour at the end of the operating window
- **Risk mitigations added.**
  - 19.8 and 19.9: the live-validation process is documented and required before production.
  - 21.8 and 21.9: an administrator can roll back to a configuration that passed validation.
- **Compound criteria split.** Criteria that combined two triggers now have one each: 2.7 and new 2.9, 18.3 and new 18.6, 25.3 and new 25.9, 25.8 and new 25.10, 26.5 and new 26.6, 27.7 and new 27.8, 35.2 and new 35.8. Each existing number keeps the first part, so earlier references stay valid.
- **Criteria made measurable or consistent with the design.**
  - 2.8: how reporting avoids blocking workers
  - 7.7: idle termination no longer depends on an empty queue
  - 9.3: the limits hold for every allocation method
  - 9.5: the 50 ms p99 threshold
  - 10.4: validation results are stored
  - 20.6: validation sample sizes
  - 25.6: the 30 percent default
  - 30.1: "modified" means classified by the Change_Detector
- **Scenarios.**
  - AC-1, AC-13 and AC-29 gained criteria.
  - AC-7, AC-8 and AC-46 cover the new criteria.
  - AC-51 (operating window) was added.
- **Other documents.**
  - design.md gained Properties 68 and 69, the manual rollback flow, the operating window settings, the duplicate-Source response and the insert-only grant on `job_versions`.
  - tasks.md references every new criterion. The new sub-tasks are 8.16, 14.13 and 19.3.

### Revision 1

- First version in spec format: 44 requirements written as user stories with WHEN/THEN acceptance criteria, and scenarios AC-1 to AC-50.
