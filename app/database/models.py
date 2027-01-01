"""SQLAlchemy 2 models for the 19 tables (design.md, Data Models).

Database-side defaults are used throughout because the queue and persistence code writes
with Core statements. Enumerations are TEXT with CHECK constraints (design decision D-10).
"""

from __future__ import annotations

import uuid
from datetime import datetime, time, timedelta
from decimal import Decimal
from typing import Any

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Column,
    Computed,
    DateTime,
    ForeignKey,
    Identity,
    Index,
    Integer,
    Interval,
    MetaData,
    Numeric,
    SmallInteger,
    Table,
    Text,
    Time,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB, UUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from app.database import catalogue as cat

NAMING_CONVENTION = {
    "ix": "ix_%(table_name)s_%(column_0_N_name)s",
    "uq": "uq_%(table_name)s_%(column_0_N_name)s",
    "ck": "ck_%(table_name)s_%(constraint_name)s",
    "fk": "fk_%(table_name)s_%(column_0_name)s",
    "pk": "pk_%(table_name)s",
}

TZ = DateTime(timezone=True)
NOW = func.now()
EMPTY_OBJ = text("'{}'::jsonb")
EMPTY_ARR = text("'[]'::jsonb")
GEN_UUID = text("gen_random_uuid()")


class Base(DeclarativeBase):
    metadata = MetaData(naming_convention=NAMING_CONVENTION)
    type_annotation_map = {
        dict[str, Any]: JSONB,
        list[Any]: JSONB,
        datetime: TZ,
        uuid.UUID: UUID(as_uuid=True),
        timedelta: Interval,
        time: Time,
        Decimal: Numeric,
        str: Text,
    }


def one_of(column: str, values: tuple[str, ...]) -> str:
    return f"{column} IN ({', '.join(repr(v) for v in values)})"


def check(sql: str, name: str) -> CheckConstraint:
    return CheckConstraint(sql, name=name)


# --------------------------------------------------------------------------- 1 system_config


class SystemConfig(Base):
    __tablename__ = "system_config"

    id: Mapped[int] = mapped_column(SmallInteger, primary_key=True, server_default=text("1"))
    max_agents: Mapped[int] = mapped_column(Integer, server_default=text("50"))
    min_agents: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    max_enrichment_workers: Mapped[int] = mapped_column(Integer, server_default=text("10"))
    max_global_http_requests: Mapped[int] = mapped_column(Integer, server_default=text("100"))
    max_http_requests_per_worker: Mapped[int] = mapped_column(Integer, server_default=text("5"))
    max_browser_workers: Mapped[int] = mapped_column(Integer, server_default=text("2"))
    cpu_threshold: Mapped[Decimal] = mapped_column(Numeric(5, 2), server_default=text("75"))
    memory_threshold: Mapped[Decimal] = mapped_column(Numeric(5, 2), server_default=text("80"))
    worker_idle_timeout: Mapped[timedelta] = mapped_column(server_default=text("interval '60 seconds'"))
    request_timeout: Mapped[timedelta] = mapped_column(server_default=text("interval '30 seconds'"))
    heartbeat_interval: Mapped[timedelta] = mapped_column(server_default=text("interval '30 seconds'"))
    lease_duration: Mapped[timedelta] = mapped_column(server_default=text("interval '120 seconds'"))
    max_retries: Mapped[int] = mapped_column(SmallInteger, server_default=text("3"))
    llm_batch_size: Mapped[int] = mapped_column(SmallInteger, server_default=text("10"))
    daily_llm_request_budget: Mapped[int] = mapped_column(Integer, server_default=text("500"))
    daily_llm_token_budget: Mapped[int] = mapped_column(BigInteger, server_default=text("3000000"))
    daily_llm_cost_budget: Mapped[Decimal] = mapped_column(Numeric(12, 4), server_default=text("2.0000"))
    monthly_llm_cost_budget: Mapped[Decimal] = mapped_column(Numeric(12, 4), server_default=text("60.0000"))
    default_verification_interval: Mapped[timedelta] = mapped_column(server_default=text("interval '24 hours'"))
    default_reconciliation_interval: Mapped[timedelta] = mapped_column(server_default=text("interval '24 hours'"))
    default_missing_threshold: Mapped[int] = mapped_column(SmallInteger, server_default=text("2"))
    configuration_version: Mapped[int] = mapped_column(BigInteger, server_default=text("1"))
    updated_at: Mapped[datetime] = mapped_column(server_default=NOW)
    llm_settings: Mapped[dict[str, Any]] = mapped_column(server_default=EMPTY_OBJ)
    runtime_settings: Mapped[dict[str, Any]] = mapped_column(server_default=EMPTY_OBJ)

    __table_args__ = (
        check("id = 1", "single_row"),
        check("max_agents >= 0 AND min_agents >= 0 AND min_agents <= max_agents", "agents"),
        check("max_enrichment_workers >= 0 AND max_browser_workers >= 0", "pools"),
        check("max_global_http_requests > 0 AND max_http_requests_per_worker > 0", "http"),
        check("cpu_threshold > 0 AND cpu_threshold <= 100 AND memory_threshold > 0 AND memory_threshold <= 100",
              "thresholds"),
        check("worker_idle_timeout > interval '0' AND request_timeout > interval '0' "
              "AND heartbeat_interval > interval '0'", "intervals"),
        check("lease_duration >= 2 * heartbeat_interval", "lease"),
        check("max_retries BETWEEN 0 AND 10", "retries"),
        check("llm_batch_size BETWEEN 1 AND 100", "batch"),
        check("daily_llm_request_budget >= 0 AND daily_llm_token_budget >= 0 AND daily_llm_cost_budget >= 0 "
              "AND monthly_llm_cost_budget >= 0", "budgets"),
        check("default_missing_threshold >= 1", "missing_threshold"),
    )


# --------------------------------------------------------------------------- 2 companies


class Company(Base):
    __tablename__ = "companies"

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, server_default=GEN_UUID)
    company_name: Mapped[str]
    company_website: Mapped[str | None]
    company_logo: Mapped[str | None]
    industry: Mapped[str | None]
    headquarters: Mapped[str | None]
    country: Mapped[str | None]
    metadata_: Mapped[dict[str, Any]] = mapped_column("metadata", server_default=EMPTY_OBJ)
    is_active: Mapped[bool] = mapped_column(server_default=text("true"))
    created_at: Mapped[datetime] = mapped_column(server_default=NOW)
    updated_at: Mapped[datetime] = mapped_column(server_default=NOW)

    __table_args__ = (
        check("length(trim(company_name)) > 0", "name_not_blank"),
        Index("ix_companies_active", "is_active"),
    )


Index("ux_companies_name_website", func.lower(Company.company_name),
      func.lower(func.coalesce(Company.company_website, "")), unique=True)


# --------------------------------------------------------------------------- 3 career_sources


class CareerSource(Base):
    __tablename__ = "career_sources"

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, server_default=GEN_UUID)
    company_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("companies.id", ondelete="RESTRICT"))
    career_url: Mapped[str]
    normalized_url: Mapped[str]
    domain: Mapped[str]
    monitoring_scope: Mapped[str] = mapped_column(server_default=text("'all'"))
    extraction_type: Mapped[int | None] = mapped_column(SmallInteger)
    extraction_method: Mapped[str | None]
    recruitment_platform: Mapped[str | None]
    sorting_mode: Mapped[str | None]
    sorting_field: Mapped[str | None]
    sorting_verified: Mapped[bool] = mapped_column(server_default=text("false"))
    date_available: Mapped[bool] = mapped_column(server_default=text("false"))
    pagination_type: Mapped[str | None]
    extraction_parameters: Mapped[dict[str, Any]] = mapped_column(server_default=EMPTY_OBJ)
    identity_strategy: Mapped[dict[str, Any]] = mapped_column(server_default=EMPTY_OBJ)
    change_detection_strategy: Mapped[dict[str, Any]] = mapped_column(server_default=EMPTY_OBJ)
    configuration_version: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    configuration_status: Mapped[str] = mapped_column(server_default=text("'pending_onboarding'"))
    configuration_history: Mapped[list[Any]] = mapped_column(server_default=EMPTY_ARR)
    structure_fingerprint: Mapped[str | None]
    previous_checkpoint: Mapped[dict[str, Any]] = mapped_column(server_default=EMPTY_OBJ)
    scan_statistics: Mapped[dict[str, Any]] = mapped_column(server_default=EMPTY_OBJ)
    priority: Mapped[int] = mapped_column(SmallInteger, server_default=text("100"))
    missing_threshold: Mapped[int | None] = mapped_column(SmallInteger)
    verification_interval: Mapped[timedelta | None]
    reconciliation_interval: Mapped[timedelta | None]
    last_attempt_at: Mapped[datetime | None]
    last_success_at: Mapped[datetime | None]
    last_full_scan_at: Mapped[datetime | None]
    next_verification_at: Mapped[datetime | None]
    is_active: Mapped[bool] = mapped_column(server_default=text("true"))
    created_at: Mapped[datetime] = mapped_column(server_default=NOW)
    updated_at: Mapped[datetime] = mapped_column(server_default=NOW)
    requires_browser: Mapped[bool] = mapped_column(
        Boolean,
        Computed("extraction_method IS NOT DISTINCT FROM 'browser' OR "
                 "coalesce((extraction_parameters ->> 'requires_browser')::boolean, false)", persisted=True),
    )
    access_policy: Mapped[dict[str, Any]] = mapped_column(server_default=EMPTY_OBJ)

    __table_args__ = (
        UniqueConstraint("normalized_url", "monitoring_scope", name="ux_sources_url_scope"),
        check("extraction_type IS NULL OR extraction_type BETWEEN 1 AND 5", "extraction_type"),
        check(f"extraction_method IS NULL OR {one_of('extraction_method', cat.EXTRACTION_METHODS)}", "method"),
        check(f"recruitment_platform IS NULL OR {one_of('recruitment_platform', cat.PLATFORMS)}", "platform"),
        check(f"sorting_mode IS NULL OR {one_of('sorting_mode', cat.SORTING_MODES)}", "sorting_mode"),
        check(f"pagination_type IS NULL OR {one_of('pagination_type', cat.PAGINATION_TYPES)}", "pagination"),
        check(one_of("configuration_status", cat.CONFIGURATION_STATUSES), "configuration_status"),
        check("extraction_type IS NULL OR extraction_type <> 5 OR extraction_parameters ? 'scan_strategy'",
              "type5_strategy"),
        check("priority BETWEEN 0 AND 1000", "priority"),
        check("missing_threshold IS NULL OR missing_threshold >= 1", "missing_threshold"),
        Index("ix_sources_company", "company_id"),
        Index("ix_sources_active_status", "is_active", "configuration_status"),
        Index("ix_sources_domain", "domain"),
        Index("ix_sources_next_verification", "next_verification_at", postgresql_where=text("is_active")),
    )


# --------------------------------------------------------------------------- 4 reminders


class Reminder(Base):
    __tablename__ = "reminders"

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, server_default=GEN_UUID)
    source_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("career_sources.id", ondelete="CASCADE"))
    reminder_type: Mapped[str]
    schedule_type: Mapped[str]
    interval_seconds: Mapped[int | None] = mapped_column(Integer)
    scheduled_local_time: Mapped[time | None]
    timezone: Mapped[str] = mapped_column(server_default=text("'UTC'"))
    next_execution_at: Mapped[datetime]
    last_execution_at: Mapped[datetime | None]
    last_success_at: Mapped[datetime | None]
    priority: Mapped[int] = mapped_column(SmallInteger, server_default=text("100"))
    status: Mapped[str] = mapped_column(server_default=text("'scheduled'"))
    is_active: Mapped[bool] = mapped_column(server_default=text("true"))
    created_at: Mapped[datetime] = mapped_column(server_default=NOW)
    updated_at: Mapped[datetime] = mapped_column(server_default=NOW)

    __table_args__ = (
        check(one_of("reminder_type", cat.REMINDER_TYPES), "reminder_type"),
        check("schedule_type IN ('interval', 'fixed_time')", "schedule_type"),
        check("(schedule_type = 'interval' AND interval_seconds IS NOT NULL AND interval_seconds >= 60 "
              "AND scheduled_local_time IS NULL) OR (schedule_type = 'fixed_time' AND scheduled_local_time "
              "IS NOT NULL AND interval_seconds IS NULL)", "schedule_shape"),
        check("status IN ('scheduled', 'dispatched', 'paused')", "status"),
        check("priority BETWEEN 0 AND 1000", "priority"),
        Index("ix_reminders_due", "next_execution_at",
              postgresql_where=text("is_active AND status = 'scheduled'")),
        Index("ix_reminders_source", "source_id"),
    )


Index("ux_reminders_schedule", Reminder.source_id, Reminder.reminder_type, Reminder.schedule_type,
      func.coalesce(Reminder.interval_seconds, 0),
      func.coalesce(Reminder.scheduled_local_time, text("'00:00'::time")), Reminder.timezone, unique=True)


# --------------------------------------------------------------------------- 5 host_limits


class HostLimit(Base):
    __tablename__ = "host_limits"

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    domain: Mapped[str] = mapped_column(unique=True)
    max_parallel_requests: Mapped[int] = mapped_column(SmallInteger, server_default=text("2"))
    minimum_request_interval_ms: Mapped[int] = mapped_column(Integer, server_default=text("1000"))
    requests_per_minute: Mapped[int] = mapped_column(Integer, server_default=text("30"))
    blocked_until: Mapped[datetime | None]
    next_allowed_request_at: Mapped[datetime | None]
    consecutive_failures: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    last_response_status: Mapped[int | None] = mapped_column(SmallInteger)
    updated_at: Mapped[datetime] = mapped_column(server_default=NOW)

    __table_args__ = (
        check("max_parallel_requests >= 1 AND minimum_request_interval_ms >= 0 AND requests_per_minute >= 1 "
              "AND consecutive_failures >= 0", "limits"),
    )


# --------------------------------------------------------------------------- 6 agent_tasks

_SOURCE_LEVEL = "task_type <> 'llm_enrichment'"
_WAITING = "task_status IN ('queued', 'retry_waiting')"


class AgentTask(Base):
    __tablename__ = "agent_tasks"

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    reminder_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("reminders.id", ondelete="SET NULL"))
    source_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("career_sources.id", ondelete="CASCADE"))
    raw_job_id: Mapped[int | None] = mapped_column(BigInteger, ForeignKey("raw_jobs.id", ondelete="CASCADE"))
    task_type: Mapped[str]
    task_priority: Mapped[int] = mapped_column(SmallInteger, server_default=text("100"))
    task_status: Mapped[str] = mapped_column(server_default=text("'queued'"))
    worker_id: Mapped[str | None]
    execution_payload: Mapped[dict[str, Any]] = mapped_column(server_default=EMPTY_OBJ)
    scheduled_at: Mapped[datetime] = mapped_column(server_default=NOW)
    available_at: Mapped[datetime] = mapped_column(server_default=NOW)
    started_at: Mapped[datetime | None]
    completed_at: Mapped[datetime | None]
    lease_token: Mapped[uuid.UUID | None]
    lease_expires_at: Mapped[datetime | None]
    last_heartbeat_at: Mapped[datetime | None]
    retry_count: Mapped[int] = mapped_column(SmallInteger, server_default=text("0"))
    pipeline_version: Mapped[str]
    idempotency_key: Mapped[str | None] = mapped_column(unique=True)
    error_message: Mapped[str | None]
    created_at: Mapped[datetime] = mapped_column(server_default=NOW)
    updated_at: Mapped[datetime] = mapped_column(server_default=NOW)

    __table_args__ = (
        check(one_of("task_type", cat.TASK_TYPES), "task_type"),
        check(one_of("task_status", cat.TASK_STATUSES), "task_status"),
        check("(task_type = 'llm_enrichment') = (raw_job_id IS NOT NULL)", "enrichment_raw_job"),
        check("task_type = 'llm_enrichment' OR source_id IS NOT NULL", "source_level_source"),
        check("(task_status = 'running') = (lease_token IS NOT NULL AND worker_id IS NOT NULL "
              "AND lease_expires_at IS NOT NULL)", "running_lease"),
        check("retry_count >= 0 AND task_priority BETWEEN 0 AND 1000", "counters"),
        Index("ux_tasks_source_running", "source_id", unique=True,
              postgresql_where=text(f"task_status = 'running' AND {_SOURCE_LEVEL}")),
        Index("ux_tasks_source_waiting", "source_id", unique=True,
              postgresql_where=text(f"{_WAITING} AND {_SOURCE_LEVEL}")),
        Index("ux_tasks_enrichment_open", "raw_job_id", unique=True,
              postgresql_where=text("task_type = 'llm_enrichment' AND "
                                    "task_status IN ('queued', 'running', 'retry_waiting')")),
        Index("ix_tasks_claim_monitoring", text("task_priority DESC"), "available_at", "id",
              postgresql_where=text(f"{_WAITING} AND {_SOURCE_LEVEL}")),
        Index("ix_tasks_claim_enrichment", text("task_priority DESC"), "created_at", "id",
              postgresql_where=text(f"{_WAITING} AND task_type = 'llm_enrichment'")),
        Index("ix_tasks_lease", "lease_expires_at", postgresql_where=text("task_status = 'running'")),
        Index("ix_tasks_worker", "worker_id", postgresql_where=text("task_status = 'running'")),
        Index("ix_tasks_source_created", "source_id", text("created_at DESC")),
        Index("ix_tasks_raw_job", "raw_job_id"),
        Index("ix_tasks_finished", "completed_at",
              postgresql_where=text("task_status IN ('completed', 'failed_permanent', 'cancelled')")),
        Index("ix_tasks_enrich_origin", text("(execution_payload ->> 'origin_run_id')"),
              postgresql_where=text("task_type = 'llm_enrichment' AND "
                                    "task_status IN ('queued', 'running', 'retry_waiting')")),
    )


# --------------------------------------------------------------------------- 7 runs


class Run(Base):
    __tablename__ = "runs"

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    task_id: Mapped[int | None] = mapped_column(BigInteger, ForeignKey("agent_tasks.id", ondelete="SET NULL"))
    source_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("career_sources.id", ondelete="CASCADE"))
    worker_id: Mapped[str]
    configuration_version: Mapped[int] = mapped_column(Integer)
    execution_type: Mapped[str]
    started_at: Mapped[datetime]
    ended_at: Mapped[datetime | None]
    execution_duration_ms: Mapped[int | None] = mapped_column(Integer)
    execution_status: Mapped[str] = mapped_column(server_default=text("'running'"))
    scan_coverage: Mapped[str] = mapped_column(server_default=text("'none'"))
    expected_job_count: Mapped[int | None] = mapped_column(Integer)
    observed_job_count: Mapped[int | None] = mapped_column(Integer)
    pages_processed: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    http_requests: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    bytes_downloaded: Mapped[int] = mapped_column(BigInteger, server_default=text("0"))
    new_jobs_count: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    modified_jobs_count: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    unchanged_jobs_count: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    missing_jobs_count: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    expired_jobs_count: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    reopened_jobs_count: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    duplicate_jobs_count: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    validation_status: Mapped[str] = mapped_column(server_default=text("'not_validated'"))
    validated_complete: Mapped[bool] = mapped_column(server_default=text("false"))
    performance_metrics: Mapped[dict[str, Any]] = mapped_column(server_default=EMPTY_OBJ)
    error_details: Mapped[dict[str, Any] | None]

    __table_args__ = (
        check(one_of("execution_status", cat.RUN_STATUSES), "execution_status"),
        check(one_of("scan_coverage", cat.SCAN_COVERAGES), "scan_coverage"),
        check(one_of("validation_status", cat.VALIDATION_STATUSES), "validation_status"),
        check("NOT validated_complete OR (scan_coverage = 'complete' AND validation_status = 'valid')",
              "validated_complete"),
        check("execution_duration_ms IS NULL OR execution_duration_ms >= 0", "duration"),
        Index("ix_runs_source_started", "source_id", text("started_at DESC")),
        Index("ix_runs_task", "task_id", "id"),
        Index("ix_runs_open", "execution_status",
              postgresql_where=text("execution_status IN ('running', 'extracted_pending_enrichment')")),
        Index("ix_runs_started", "started_at"),
        Index("ix_runs_reconciliation", "source_id", text("started_at DESC"),
              postgresql_where=text("validated_complete")),
    )


# --------------------------------------------------------------------------- 8 scan_items


class ScanItem(Base):
    __tablename__ = "scan_items"

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    run_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("runs.id", ondelete="CASCADE"))
    source_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("career_sources.id", ondelete="CASCADE"))
    source_job_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("source_jobs.id", ondelete="SET NULL"))
    occurrence_key: Mapped[str]
    external_job_id: Mapped[str | None]
    listing_title: Mapped[str | None]
    listing_url: Mapped[str | None]
    listing_hash: Mapped[str | None]
    listing_metadata: Mapped[dict[str, Any]] = mapped_column(server_default=EMPTY_OBJ)
    page_number: Mapped[int | None] = mapped_column(Integer)
    observed_at: Mapped[datetime] = mapped_column(server_default=NOW)
    matching_status: Mapped[str]

    __table_args__ = (
        UniqueConstraint("run_id", "occurrence_key", name="ux_scan_items_run_occurrence"),
        check("matching_status IN ('matched', 'new', 'review', 'duplicate_in_scan', 'linked')", "matching_status"),
        Index("ix_scan_items_source_run", "source_id", "run_id"),
        Index("ix_scan_items_source_job", "source_job_id"),
        Index("ix_scan_items_observed", "observed_at"),
    )


# --------------------------------------------------------------------------- 9 page_cache


class PageCache(Base):
    __tablename__ = "page_cache"

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    source_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("career_sources.id", ondelete="CASCADE"))
    configuration_version: Mapped[int] = mapped_column(Integer)
    request_key: Mapped[str]
    page_identifier: Mapped[str]
    page_hash: Mapped[str]
    etag: Mapped[str | None]
    http_last_modified: Mapped[str | None]
    cached_job_identifiers: Mapped[list[str]] = mapped_column(ARRAY(Text), server_default=text("'{}'::text[]"))
    cached_listing_metadata: Mapped[list[Any]] = mapped_column(server_default=EMPTY_ARR)
    next_page_information: Mapped[dict[str, Any]] = mapped_column(server_default=EMPTY_OBJ)
    last_checked_at: Mapped[datetime] = mapped_column(server_default=NOW)
    expires_at: Mapped[datetime]

    __table_args__ = (
        UniqueConstraint("source_id", "configuration_version", "request_key", name="ux_page_cache_key"),
        Index("ix_page_cache_expires", "expires_at"),
    )


# --------------------------------------------------------------------------- 10 jobs


class Job(Base):
    __tablename__ = "jobs"

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, server_default=GEN_UUID)
    company_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("companies.id", ondelete="RESTRICT"))
    current_version_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("job_versions.id", ondelete="SET NULL", use_alter=True, deferrable=True,
                   initially="DEFERRED", name="fk_jobs_current_version_id"))
    status: Mapped[str] = mapped_column(server_default=text("'active'"))
    first_seen_at: Mapped[datetime]
    last_seen_at: Mapped[datetime]
    closed_at: Mapped[datetime | None]
    reopened_at: Mapped[datetime | None]
    created_at: Mapped[datetime] = mapped_column(server_default=NOW)
    updated_at: Mapped[datetime] = mapped_column(server_default=NOW)
    merged_into_job_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("jobs.id", ondelete="SET NULL"))

    __table_args__ = (
        check(one_of("status", cat.JOB_STATUSES), "status"),
        Index("ix_jobs_company_status", "company_id", "status"),
        Index("ix_jobs_status_last_seen", "status", text("last_seen_at DESC")),
        Index("ix_jobs_current_version", "current_version_id"),  # migration 0002: search joins versions to jobs
    )


# --------------------------------------------------------------------------- 11 job_keys


class JobKey(Base):
    __tablename__ = "job_keys"

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    company_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("companies.id", ondelete="CASCADE"))
    job_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("jobs.id", ondelete="CASCADE"))
    identifier_namespace: Mapped[str]
    identifier_value: Mapped[str]
    created_at: Mapped[datetime] = mapped_column(server_default=NOW)

    __table_args__ = (
        UniqueConstraint("company_id", "identifier_namespace", "identifier_value", name="ux_job_keys_scope"),
        Index("ix_job_keys_job", "job_id"),
    )


# --------------------------------------------------------------------------- 12 source_jobs


class SourceJob(Base):
    __tablename__ = "source_jobs"

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, server_default=GEN_UUID)
    source_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("career_sources.id", ondelete="CASCADE"))
    company_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("companies.id"))
    job_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("jobs.id", ondelete="CASCADE"))
    external_job_id: Mapped[str | None]
    canonical_job_url: Mapped[str | None]
    application_url: Mapped[str | None]
    identity_fingerprint: Mapped[str | None]
    matching_method: Mapped[str]
    matching_confidence: Mapped[Decimal] = mapped_column(Numeric(4, 3), server_default=text("1.0"))
    listing_hash: Mapped[str | None]
    description_hash: Mapped[str | None]
    source_updated_at: Mapped[datetime | None]
    first_seen_at: Mapped[datetime]
    last_seen_at: Mapped[datetime]
    last_verified_at: Mapped[datetime | None]
    next_verification_at: Mapped[datetime | None]
    expiration_at: Mapped[datetime | None]
    etag: Mapped[str | None]
    http_last_modified: Mapped[str | None]
    consecutive_missing_count: Mapped[int] = mapped_column(SmallInteger, server_default=text("0"))
    last_absence_run_id: Mapped[int | None] = mapped_column(BigInteger, ForeignKey("runs.id", ondelete="SET NULL"))
    status: Mapped[str] = mapped_column(server_default=text("'active'"))
    created_at: Mapped[datetime] = mapped_column(server_default=NOW)
    updated_at: Mapped[datetime] = mapped_column(server_default=NOW)

    __table_args__ = (
        UniqueConstraint("source_id", "job_id", name="ux_source_jobs_source_job"),
        check(one_of("matching_method", cat.MATCHING_METHODS), "matching_method"),
        check("matching_confidence BETWEEN 0 AND 1", "confidence"),
        check("consecutive_missing_count >= 0", "missing_count"),
        check(one_of("status", cat.JOB_STATUSES), "status"),
        Index("ux_source_jobs_external", "source_id", "external_job_id", unique=True,
              postgresql_where=text("external_job_id IS NOT NULL")),
        Index("ix_source_jobs_url", "source_id", "canonical_job_url"),
        Index("ix_source_jobs_fingerprint", "source_id", "identity_fingerprint"),
        Index("ix_source_jobs_job", "job_id"),
        Index("ix_source_jobs_status", "source_id", "status"),
        Index("ix_source_jobs_verification", "source_id", "next_verification_at",
              postgresql_where=text("status = 'active'")),
    )


# --------------------------------------------------------------------------- 13 raw_jobs


class RawJob(Base):
    __tablename__ = "raw_jobs"

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    company_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("companies.id"))
    source_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("career_sources.id", ondelete="CASCADE"))
    source_job_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("source_jobs.id", ondelete="CASCADE"))
    job_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("jobs.id", ondelete="CASCADE"))
    run_id: Mapped[int | None] = mapped_column(BigInteger, ForeignKey("runs.id", ondelete="SET NULL"))
    raw_title: Mapped[str | None]
    raw_description: Mapped[str | None]
    raw_content: Mapped[str | None]
    source_metadata: Mapped[dict[str, Any]] = mapped_column(server_default=EMPTY_OBJ)
    content_hash: Mapped[str]
    processing_status: Mapped[str] = mapped_column(server_default=text("'pending'"))
    captured_at: Mapped[datetime]
    created_at: Mapped[datetime] = mapped_column(server_default=NOW)

    __table_args__ = (
        UniqueConstraint("job_id", "content_hash", name="ux_raw_jobs_job_hash"),
        check(one_of("processing_status", cat.RAW_STATUSES), "processing_status"),
        Index("ix_raw_jobs_job_captured", "job_id", text("captured_at DESC"), text("id DESC")),
        Index("ix_raw_jobs_run", "run_id"),
        Index("ix_raw_jobs_status", "processing_status",
              postgresql_where=text("processing_status IN ('pending', 'processing')")),
    )


# --------------------------------------------------------------------------- 14 job_versions

_KIND_TYPES = {
    "text": Text, "bool": Boolean, "numeric": Numeric, "text[]": ARRAY(Text), "int[]": ARRAY(Integer),
    "jsonb": JSONB, "timestamptz": TZ,
}

job_versions_table = Table(
    "job_versions",
    Base.metadata,
    Column("id", UUID(as_uuid=True), primary_key=True, server_default=GEN_UUID),
    Column("job_id", UUID(as_uuid=True), ForeignKey("jobs.id", ondelete="CASCADE"), nullable=False),
    Column("raw_job_id", BigInteger, ForeignKey("raw_jobs.id", ondelete="RESTRICT"), nullable=False),
    Column("version_number", Integer, nullable=False),
    Column("schema_version", Text, nullable=False),
    Column("model_name", Text, nullable=False),
    Column("processing_pipeline_version", Text, nullable=False),
    *[Column(name, _KIND_TYPES[kind]) for name, kind in cat.JOB_FIELDS],
    Column("validation_status", Text, nullable=False, server_default=text("'valid'")),
    Column("generated_at", TZ, nullable=False),
    Column("created_at", TZ, nullable=False, server_default=NOW),
    UniqueConstraint("job_id", "version_number", name="ux_job_versions_number"),
    UniqueConstraint("raw_job_id", "schema_version", "processing_pipeline_version", name="ux_job_versions_idem"),
    check("version_number >= 1", "version_number"),
    check("validation_status IN ('valid', 'valid_with_warnings')", "validation_status"),
    check("salary_min IS NULL OR salary_max IS NULL OR salary_min <= salary_max", "salary_range"),
    check("experience_min_years IS NULL OR experience_max_years IS NULL OR "
          "experience_min_years <= experience_max_years", "experience_range"),
    Index("ix_job_versions_job", "job_id", text("version_number DESC")),
    *[Index(f"ix_job_versions_{name}", name, postgresql_using="gin")
      for name in ("countries", "states", "cities", "required_skills", "preferred_skills", "eligible_degrees",
                   "eligible_graduation_years")],
    Index("ix_job_versions_employment_type", "employment_type"),
    Index("ix_job_versions_work_mode", "work_mode"),
    Index("ix_job_versions_job_category", "job_category"),
    Index("ix_job_versions_posted_at", "posted_at"),
    Index("ix_job_versions_application_deadline", "application_deadline"),
    Index("ix_job_versions_salary", "salary_min", "salary_max"),
    Index("ix_job_versions_experience", "experience_min_years", "experience_max_years"),
    # migration 0002: the range-overlap expressions of the search filters (app/services/job_search.py)
    Index("ix_job_versions_salary_upper", text("coalesce(salary_max, salary_min)")),
    Index("ix_job_versions_salary_lower", text("coalesce(salary_min, salary_max)")),
    Index("ix_job_versions_experience_upper", text("coalesce(experience_max_years, experience_min_years)")),
    Index("ix_job_versions_experience_lower", text("coalesce(experience_min_years, experience_max_years)")),
)


class JobVersion(Base):
    __table__ = job_versions_table


# --------------------------------------------------------------------------- 15 job_events


class JobEvent(Base):
    __tablename__ = "job_events"

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    job_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("jobs.id", ondelete="CASCADE"))
    source_job_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("source_jobs.id", ondelete="SET NULL"))
    source_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("career_sources.id", ondelete="SET NULL"))
    run_id: Mapped[int | None] = mapped_column(BigInteger, ForeignKey("runs.id", ondelete="SET NULL"))
    event_type: Mapped[str]
    previous_status: Mapped[str | None]
    new_status: Mapped[str | None]
    previous_version_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("job_versions.id", ondelete="SET NULL"))
    new_version_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("job_versions.id", ondelete="SET NULL"))
    changed_fields: Mapped[list[Any]] = mapped_column(server_default=EMPTY_ARR)
    event_evidence: Mapped[dict[str, Any]] = mapped_column(server_default=EMPTY_OBJ)
    event_timestamp: Mapped[datetime] = mapped_column(server_default=func.clock_timestamp())

    __table_args__ = (
        check(one_of("event_type", cat.EVENT_TYPES), "event_type"),
        check("event_evidence ? 'dedupe_key'", "dedupe_key"),
        Index("ux_job_events_dedupe", text("(event_evidence ->> 'dedupe_key')"), unique=True),
        Index("ix_job_events_job_time", "job_id", text("event_timestamp DESC")),
        Index("ix_job_events_type_time", "event_type", text("event_timestamp DESC")),
        Index("ix_job_events_run", "run_id"),
    )


# --------------------------------------------------------------------------- 16 llm_calls


class LlmCall(Base):
    __tablename__ = "llm_calls"

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    provider: Mapped[str]
    model: Mapped[str]
    provider_request_id: Mapped[str | None]
    purpose: Mapped[str]
    batch_size: Mapped[int] = mapped_column(SmallInteger)
    schema_version: Mapped[str]
    input_tokens: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    output_tokens: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    cached_input_tokens: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    estimated_cost: Mapped[Decimal] = mapped_column(Numeric(12, 6), server_default=text("0"))
    currency: Mapped[str] = mapped_column(server_default=text("'USD'"))
    request_status: Mapped[str] = mapped_column(server_default=text("'reserved'"))
    requested_at: Mapped[datetime] = mapped_column(server_default=func.clock_timestamp())
    completed_at: Mapped[datetime | None]
    duration_ms: Mapped[int | None] = mapped_column(Integer)
    retry_count: Mapped[int] = mapped_column(SmallInteger, server_default=text("0"))
    error_details: Mapped[dict[str, Any] | None]

    __table_args__ = (
        check(one_of("request_status", cat.LLM_CALL_STATUSES), "request_status"),
        check("purpose IN ('job_enrichment', 'website_learning', 'report_summary')", "purpose"),
        check("batch_size >= 1 AND input_tokens >= 0 AND output_tokens >= 0 AND cached_input_tokens >= 0 "
              "AND estimated_cost >= 0", "amounts"),
        Index("ix_llm_calls_requested", "requested_at"),
        Index("ix_llm_calls_open", "request_status", "requested_at",
              postgresql_where=text("request_status IN ('reserved', 'sent')")),
        Index("ix_llm_calls_provider_request", "provider", "provider_request_id"),
    )


# --------------------------------------------------------------------------- 17 llm_call_items


class LlmCallItem(Base):
    __tablename__ = "llm_call_items"

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    llm_call_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("llm_calls.id", ondelete="CASCADE"))
    raw_job_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("raw_jobs.id", ondelete="CASCADE"))
    job_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("jobs.id", ondelete="CASCADE"))
    enrichment_task_id: Mapped[int | None] = mapped_column(
        BigInteger, ForeignKey("agent_tasks.id", ondelete="SET NULL"))
    correlation_id: Mapped[str]
    batch_position: Mapped[int] = mapped_column(SmallInteger)
    processing_status: Mapped[str] = mapped_column(server_default=text("'pending'"))
    validation_status: Mapped[str | None]
    validation_errors: Mapped[list[Any]] = mapped_column(server_default=EMPTY_ARR)
    resulting_job_version_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("job_versions.id", ondelete="SET NULL"))
    created_at: Mapped[datetime] = mapped_column(server_default=NOW)
    completed_at: Mapped[datetime | None]

    __table_args__ = (
        UniqueConstraint("llm_call_id", "correlation_id", name="ux_llm_call_items_corr"),
        UniqueConstraint("llm_call_id", "raw_job_id", name="ux_llm_call_items_raw"),
        check(one_of("processing_status", cat.LLM_ITEM_STATUSES), "processing_status"),
        check("validation_status IS NULL OR validation_status IN ('valid', 'invalid')", "validation_status"),
        Index("ix_llm_call_items_raw", "raw_job_id"),
        Index("ix_llm_call_items_task", "enrichment_task_id"),
        Index("ix_llm_call_items_created", "created_at"),
    )


# --------------------------------------------------------------------------- 18 management_reports


class ManagementReport(Base):
    __tablename__ = "management_reports"

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    report_type: Mapped[str]
    reporting_period_start: Mapped[datetime]
    reporting_period_end: Mapped[datetime]
    total_companies: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    total_sources: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    scheduled_tasks: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    completed_tasks: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    failed_tasks: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    pending_tasks: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    active_workers: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    new_jobs: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    modified_jobs: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    expired_jobs: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    reopened_jobs: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    llm_calls_count: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    total_tokens: Mapped[int] = mapped_column(BigInteger, server_default=text("0"))
    total_estimated_cost: Mapped[Decimal] = mapped_column(Numeric(14, 6), server_default=text("0"))
    resource_metrics: Mapped[dict[str, Any]] = mapped_column(server_default=EMPTY_OBJ)
    report_summary: Mapped[str | None]
    critical_issues: Mapped[list[Any]] = mapped_column(server_default=EMPTY_ARR)
    generated_at: Mapped[datetime] = mapped_column(server_default=NOW)

    __table_args__ = (
        check(one_of("report_type", cat.REPORT_TYPES), "report_type"),
        check("reporting_period_end >= reporting_period_start", "period"),
        Index("ux_reports_period", "report_type", "reporting_period_start", "reporting_period_end", unique=True,
              postgresql_where=text("report_type IN ('daily', 'weekly', 'monthly')")),
        Index("ix_reports_type_generated", "report_type", text("generated_at DESC")),
    )


# --------------------------------------------------------------------------- 19 agent_workers


class AgentWorker(Base):
    __tablename__ = "agent_workers"

    worker_id: Mapped[str] = mapped_column(primary_key=True)
    instance_id: Mapped[str]
    worker_status: Mapped[str] = mapped_column(server_default=text("'starting'"))
    current_task_id: Mapped[int | None] = mapped_column(
        BigInteger, ForeignKey("agent_tasks.id", ondelete="SET NULL"))
    last_heartbeat_at: Mapped[datetime] = mapped_column(server_default=NOW)
    created_at: Mapped[datetime] = mapped_column(server_default=NOW)
    last_active_at: Mapped[datetime | None]
    worker_metadata: Mapped[dict[str, Any]] = mapped_column(server_default=EMPTY_OBJ)

    __table_args__ = (
        check(one_of("worker_status", cat.WORKER_STATUSES), "worker_status"),
        Index("ix_agent_workers_instance", "instance_id"),
        {"postgresql_with": {"fillfactor": 50}},
    )


TABLE_NAMES: tuple[str, ...] = (
    "system_config", "companies", "career_sources", "reminders", "host_limits", "agent_tasks", "runs",
    "scan_items", "page_cache", "jobs", "job_keys", "source_jobs", "raw_jobs", "job_versions", "job_events",
    "llm_calls", "llm_call_items", "management_reports", "agent_workers",
)
