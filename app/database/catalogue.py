"""Enumerations and the structured job field catalogue (requirements.md, field catalogue).

The catalogue is the single source for the ``job_versions`` columns, the LLM output schema
and the ``current_jobs`` view.
"""

from __future__ import annotations

from typing import Final, Literal

FieldKind = Literal["text", "bool", "numeric", "text[]", "int[]", "jsonb", "timestamptz"]

JOB_FIELDS: Final[tuple[tuple[str, FieldKind], ...]] = (
    # identification
    ("external_job_id", "text"), ("job_title", "text"), ("job_category", "text"),
    ("job_subcategory", "text"), ("department", "text"), ("business_unit", "text"), ("job_level", "text"),
    # employment
    ("employment_type", "text"), ("employment_schedule", "text"), ("work_mode", "text"),
    ("internship_duration", "text"), ("contract_duration", "text"), ("shift_type", "text"),
    ("fresher_eligible", "bool"), ("experience_min_years", "numeric"), ("experience_max_years", "numeric"),
    # location
    ("countries", "text[]"), ("states", "text[]"), ("cities", "text[]"), ("locations", "jsonb"),
    ("remote_eligible", "bool"), ("relocation_assistance", "bool"), ("visa_sponsorship", "bool"),
    # education
    ("minimum_qualification", "text"), ("eligible_degrees", "text[]"), ("eligible_branches", "text[]"),
    ("eligible_graduation_years", "int[]"), ("minimum_cgpa", "numeric"), ("minimum_percentage", "numeric"),
    ("required_certifications", "text[]"), ("preferred_certifications", "text[]"),
    # description and requirements
    ("job_description", "text"), ("job_summary", "text"), ("responsibilities", "text[]"),
    ("required_qualifications", "text[]"), ("preferred_qualifications", "text[]"),
    ("required_skills", "text[]"), ("preferred_skills", "text[]"), ("technical_requirements", "text[]"),
    ("special_requirements", "text[]"), ("additional_requirements", "jsonb"),
    # compensation
    ("salary_min", "numeric"), ("salary_max", "numeric"), ("salary_currency", "text"),
    ("salary_period", "text"), ("stipend", "numeric"), ("benefits", "text[]"),
    ("additional_compensation", "jsonb"),
    # application
    ("job_url", "text"), ("application_url", "text"), ("posted_at", "timestamptz"),
    ("source_modified_at", "timestamptz"), ("application_deadline", "timestamptz"),
    ("required_documents", "text[]"), ("additional_information", "jsonb"),
)
JOB_FIELD_NAMES: Final[tuple[str, ...]] = tuple(name for name, _ in JOB_FIELDS)

# Fields whose value is controlled by the backend when the Source supplies it (Requirement 30.7).
BACKEND_CONTROLLED_FIELDS: Final[frozenset[str]] = frozenset({"job_url", "application_url"})

TASK_TYPES: Final = (
    "website_learning", "website_repair", "initial_full_extraction", "complete_reconciliation",
    "incremental_discovery", "expiration_verification", "description_verification", "llm_enrichment",
)
SOURCE_LEVEL_TASK_TYPES: Final = tuple(t for t in TASK_TYPES if t != "llm_enrichment")
TASK_STATUSES: Final = ("queued", "running", "retry_waiting", "completed", "failed_permanent", "cancelled")
WAITING_STATUSES: Final = ("queued", "retry_waiting")

# Operation names carried in a task payload, in execution order (design.md section 3).
OPERATION_ORDER: Final = ("learn", "repair", "initial_full", "reconcile", "discover",
                          "verify_expiration", "verify_descriptions")
OPERATION_TASK_TYPE: Final = {
    "learn": "website_learning", "repair": "website_repair", "initial_full": "initial_full_extraction",
    "reconcile": "complete_reconciliation", "discover": "incremental_discovery",
    "verify_expiration": "expiration_verification", "verify_descriptions": "description_verification",
}
REMINDER_OPERATION: Final = {
    "incremental_discovery": "discover", "complete_reconciliation": "reconcile",
    "description_verification": "verify_descriptions", "expiration_verification": "verify_expiration",
}

RUN_STATUSES: Final = ("running", "extracted_pending_enrichment", "fully_processed", "partial", "failed",
                       "lost", "released")
SCAN_COVERAGES: Final = ("none", "incremental", "complete", "partial")
VALIDATION_STATUSES: Final = ("not_validated", "valid", "invalid", "suspect")
JOB_STATUSES: Final = ("active", "missing", "expired", "review")
EVENT_TYPES: Final = ("new", "modified", "missing", "expired", "reopened", "restored", "linked", "review",
                      "review_resolved")
RAW_STATUSES: Final = ("pending", "processing", "processed", "reused", "superseded", "unresolved")
MATCHING_METHODS: Final = ("req_id", "platform_id", "canonical_url", "apply_url", "ext_id", "fingerprint",
                           "fingerprint_occurrence", "manual")
LLM_CALL_STATUSES: Final = ("reserved", "sent", "succeeded", "failed", "uncertain", "released")
LLM_ITEM_STATUSES: Final = ("pending", "succeeded", "invalid", "missing", "duplicate_conflict", "truncated",
                            "context_limit", "request_failed", "uncertain", "superseded", "unresolved")
REPORT_TYPES: Final = ("current", "daily", "weekly", "monthly", "custom", "manager_progress")
WORKER_STATUSES: Final = ("starting", "available", "busy", "draining", "failed", "terminated")
EXTRACTION_METHODS: Final = ("public_api", "http_json", "http_html", "json_ld", "browser")
PLATFORMS: Final = ("workday", "greenhouse", "lever", "oracle_recruiting", "smartrecruiters",
                    "generic_html", "generic_json", "other")
SORTING_MODES: Final = ("newest_first", "oldest_first", "stable_custom", "unsorted", "unknown")
PAGINATION_TYPES: Final = ("page_number", "offset_limit", "cursor", "next_link", "load_more",
                           "infinite_scroll", "none")
CONFIGURATION_STATUSES: Final = ("pending_onboarding", "learning", "validating", "active", "degraded",
                                 "repairing", "failed", "disabled")
REMINDER_TYPES: Final = ("incremental_discovery", "complete_reconciliation", "description_verification",
                         "expiration_verification")
