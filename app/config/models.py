"""Validated configuration models.

* ``SystemConfigValues``: the single ``system_config`` row, including ``llm_settings`` and
  ``runtime_settings``.
* ``WebsiteExtractionConfig`` and ``LlmOutputConfig``: the two shared files (Requirement 10.1).
* ``SourceConfig``: the per-Source extraction parameters stored in ``career_sources`` JSONB.
"""

from __future__ import annotations

from datetime import timedelta
from decimal import Decimal
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from app.database.catalogue import JOB_FIELD_NAMES

# --------------------------------------------------------------------------- system_config


class ModelLimits(BaseModel):
    model_config = ConfigDict(extra="forbid")

    context_window: int = Field(gt=0)
    max_output_tokens: int = Field(gt=0)
    price_input_per_mtok: Decimal = Field(ge=0)
    price_cached_input_per_mtok: Decimal = Field(ge=0)
    price_output_per_mtok: Decimal = Field(ge=0)
    rpm: int | None = Field(default=None, gt=0)
    tpm: int | None = Field(default=None, gt=0)


class LlmSettings(BaseModel):
    model_config = ConfigDict(extra="forbid")

    provider: Literal["mock", "openai"] = "mock"
    model: str = "mock-structured-1"
    enabled: bool = False  # paid providers are only called when enabled
    endpoint: str | None = None
    currency: str = "USD"
    budget_timezone: str = "UTC"
    reservation_ttl_s: int = Field(default=120, gt=0)
    uncertain_grace_s: int = Field(default=300, gt=0)
    learning_enabled: bool = False
    report_summary_enabled: bool = False
    models: dict[str, ModelLimits] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _model_is_configured(self) -> LlmSettings:
        if self.model not in self.models:
            raise ValueError(f"llm_settings.models has no entry for the selected model {self.model!r}")
        return self

    @property
    def limits(self) -> ModelLimits:
        return self.models[self.model]


class OperatingWindow(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: bool = False
    start_local_time: str = "02:00"
    duration_s: int = Field(default=7200, gt=0)
    timezone: str = "UTC"
    drain_timeout_s: int = Field(default=600, ge=0)

    @field_validator("start_local_time")
    @classmethod
    def _hh_mm(cls, value: str) -> str:
        hours, _, minutes = value.partition(":")
        if not (hours.isdigit() and minutes.isdigit() and int(hours) < 24 and int(minutes) < 60):
            raise ValueError("start_local_time must be HH:MM")
        return value


class RuntimeSettings(BaseModel):
    model_config = ConfigDict(extra="forbid")

    allocation_paused: bool = False
    claim_batch_size: int = Field(default=10, ge=1, le=100)
    scale_up_step: int = Field(default=10, ge=1)
    scale_up_cooldown_s: float = Field(default=2, ge=0)
    scale_down_step: int = Field(default=5, ge=1)
    scale_down_cooldown_s: float = Field(default=30, ge=0)
    backoff_base_s: float = Field(default=30, gt=0)
    backoff_max_s: float = Field(default=3600, gt=0)
    max_task_duration_s: float = Field(default=7200, gt=0)
    progress_snapshot_interval_s: float = Field(default=60, gt=0)
    leader_retry_interval_s: float = Field(default=5, gt=0)
    operating_window: OperatingWindow = Field(default_factory=OperatingWindow)
    browser_memory_reserve_mb: int = Field(default=1200, ge=0)  # free memory a new browser task needs
    source_failure_alert_threshold: int = Field(default=3, ge=1)  # consecutive failures before a CEO issue


class SystemConfigValues(BaseModel):
    """One validated ``system_config`` row."""

    model_config = ConfigDict(extra="forbid")

    max_agents: int = Field(ge=0)
    min_agents: int = Field(ge=0)
    max_enrichment_workers: int = Field(ge=0)
    max_global_http_requests: int = Field(gt=0)
    max_http_requests_per_worker: int = Field(gt=0)
    max_browser_workers: int = Field(ge=0)
    cpu_threshold: Decimal = Field(gt=0, le=100)
    memory_threshold: Decimal = Field(gt=0, le=100)
    worker_idle_timeout: timedelta
    request_timeout: timedelta
    heartbeat_interval: timedelta
    lease_duration: timedelta
    max_retries: int = Field(ge=0, le=10)
    llm_batch_size: int = Field(ge=1, le=100)
    daily_llm_request_budget: int = Field(ge=0)
    daily_llm_token_budget: int = Field(ge=0)
    daily_llm_cost_budget: Decimal = Field(ge=0)
    monthly_llm_cost_budget: Decimal = Field(ge=0)
    default_verification_interval: timedelta
    default_reconciliation_interval: timedelta
    default_missing_threshold: int = Field(ge=1)
    configuration_version: int = Field(ge=1)
    llm_settings: LlmSettings
    runtime_settings: RuntimeSettings

    @model_validator(mode="after")
    def _cross_field(self) -> SystemConfigValues:
        if self.min_agents > self.max_agents:
            raise ValueError("min_agents must not exceed max_agents")
        for name in ("worker_idle_timeout", "request_timeout", "heartbeat_interval", "default_verification_interval",
                     "default_reconciliation_interval"):
            if getattr(self, name) <= timedelta(0):
                raise ValueError(f"{name} must be positive")
        if self.lease_duration < 2 * self.heartbeat_interval:
            raise ValueError("lease_duration must be at least twice heartbeat_interval")
        return self


# --------------------------------------------------------------------------- source parameters

LISTING_FIELDS = ("external_job_id", "platform_job_id", "title", "location", "department", "business_unit",
                  "employment_type", "url", "apply_url", "posted_at", "updated_at", "version", "description",
                  "expires_at")


class FieldMap(BaseModel):
    """Where a listing field comes from: a JSON path, or a CSS selector and attribute for HTML. ``transform``
    turns a platform's value into the engine's form: HTML-escaped markup, or epoch timestamps."""

    model_config = ConfigDict(extra="forbid")

    path: str | None = None
    css: str | None = None
    attr: str | None = None
    transform: Literal["html_unescape", "epoch_ms", "epoch_s"] | None = None

    @model_validator(mode="after")
    def _one_source(self) -> FieldMap:
        if not self.path and not self.css and not self.attr:
            raise ValueError("a field map needs path, css or attr")
        return self


class ListingConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    url: str
    # json_ld: JobPosting objects in <script type="application/ld+json"> blocks; field paths apply to each object
    format: Literal["json", "html", "json_ld"]
    method: Literal["GET", "POST"] = "GET"  # POST sends ``body`` as JSON (an undocumented platform search API)
    body: dict[str, Any] | None = None
    items_path: str | None = None
    item_selector: str | None = None
    total_path: str | None = None
    total_selector: str | None = None
    fields: dict[str, FieldMap]
    query: dict[str, str] = Field(default_factory=dict)

    @field_validator("fields")
    @classmethod
    def _known_fields(cls, value: dict[str, FieldMap]) -> dict[str, FieldMap]:
        unknown = set(value) - set(LISTING_FIELDS)
        if unknown:
            raise ValueError(f"unknown listing fields: {sorted(unknown)}")
        if not {"title", "url"} & set(value) and "external_job_id" not in value:
            raise ValueError("listing fields need at least a title, url or external_job_id")
        return value

    @model_validator(mode="after")
    def _items(self) -> ListingConfig:
        if self.format == "json" and self.items_path is None:
            raise ValueError("JSON listings need items_path")
        if self.format == "html" and not self.item_selector:
            raise ValueError("HTML listings need item_selector")
        if self.method == "POST" and self.format != "json":
            raise ValueError("POST listings must return JSON")
        return self


class PaginationConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    # load_more and infinite_scroll exist only in a browser (Type 5); next_link also accepts a button that the
    # browser clicks (BrowserConfig.next_button_selector).
    type: Literal["page_number", "offset_limit", "cursor", "next_link", "load_more", "infinite_scroll",
                  "none"] = "none"
    page_param: str = "page"
    start_page: int = Field(default=1, ge=0)
    offset_param: str = "offset"
    limit_param: str = "limit"
    page_size_param: str | None = None
    page_size: int | None = Field(default=None, gt=0)
    max_permitted_page_size: int | None = Field(default=None, gt=0)
    cursor_param: str = "cursor"
    next_cursor_path: str | None = None
    next_link_path: str | None = None
    next_link_selector: str | None = None
    concurrency: int = Field(default=3, ge=1, le=10)
    in_body: bool = False  # page, offset and limit go into the JSON body of a POST listing
    # Query parameters built from templates with {page}, {offset}, {limit} and {cursor}, for platforms that pack
    # paging into one parameter (for example "finder=findReqs;limit={limit},offset={offset}").
    template: dict[str, str] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _shape(self) -> PaginationConfig:
        if self.type == "offset_limit" and not self.page_size:
            raise ValueError("offset_limit pagination needs page_size")
        if self.type == "cursor" and not self.next_cursor_path:
            raise ValueError("cursor pagination needs next_cursor_path")
        if self.type == "next_link" and not (self.next_link_path or self.next_link_selector):
            raise ValueError("next_link pagination needs next_link_path or next_link_selector")
        return self


class SyncConfig(BaseModel):
    """Type 4 incremental synchronization (design.md section 8, Requirement 15).

    ``updated_since`` sends the time of the last successful synchronization minus ``overlap_s``; ``sync_token``
    sends the token the API returned at ``cursor_path`` on the last page of the previous synchronization. A
    pagination cursor is a page reference and is never a synchronization cursor (Requirement 11.5)."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["updated_since", "sync_token"]
    param: str
    cursor_path: str | None = None
    overlap_s: int = Field(default=600, ge=0)
    deleted_path: str | None = None  # response path of a list of deleted or closed identifiers
    closure_feed: bool = False  # deletions are reported reliably: no separate reconciliation schedule is needed
    verified_at: str | None = None  # when onboarding verified the capability (Requirement 11.3)

    @model_validator(mode="after")
    def _shape(self) -> SyncConfig:
        if self.kind == "sync_token" and not self.cursor_path:
            raise ValueError("sync_token synchronization needs cursor_path")
        return self


class BrowserAction(BaseModel):
    """One declarative browser action (design.md section 8). No script text is ever evaluated."""

    model_config = ConfigDict(extra="forbid")

    action: Literal["goto", "wait_for_selector", "click", "scroll_until", "select_option", "extract"]
    selector: str | None = None
    url: str | None = None
    value: str | None = None
    timeout_ms: int = Field(default=10_000, ge=100, le=60_000)
    max_iterations: int = Field(default=20, ge=1, le=500)

    @model_validator(mode="after")
    def _needs(self) -> BrowserAction:
        if self.action in ("wait_for_selector", "click", "scroll_until", "select_option", "extract") \
                and not self.selector:
            raise ValueError(f"browser action {self.action} needs a selector")
        if self.action == "select_option" and self.value is None:
            raise ValueError("select_option needs a value")
        return self


class BrowserConfig(BaseModel):
    """How the Type 5 browser fetcher renders a Source (design.md section 8, Requirement 16)."""

    model_config = ConfigDict(extra="forbid")

    actions: list[BrowserAction] = Field(default_factory=list)  # run after each listing navigation
    ready_selector: str | None = None  # waited for before a listing page is read
    wait_for_network_idle: bool = False  # or wait until the page's own requests have finished
    next_button_selector: str | None = None  # next_link pagination through a button without a usable href
    load_more_selector: str | None = None
    end_selector: str | None = None  # infinite scroll: present once every listing is loaded
    max_iterations: int = Field(default=200, ge=1, le=2000)  # clicks or scrolls per listing scan
    settle_ms: int = Field(default=300, ge=0, le=10_000)  # wait after a click or scroll before reading
    render_descriptions: bool = False  # description pages need JavaScript as well
    description_ready_selector: str | None = None
    allowed_resource_types: list[str] = Field(
        default_factory=lambda: ["document", "script", "xhr", "fetch"])
    blocked_hosts: list[str] = Field(default_factory=list)  # ad or analytics hosts, aborted by the route handler
    navigation_timeout_ms: int = Field(default=30_000, ge=1_000, le=120_000)

    @field_validator("allowed_resource_types")
    @classmethod
    def _types(cls, value: list[str]) -> list[str]:
        known = {"document", "stylesheet", "image", "media", "font", "script", "texttrack", "xhr", "fetch",
                 "eventsource", "websocket", "manifest", "other"}
        unknown = set(value) - known
        if unknown:
            raise ValueError(f"unknown resource types: {sorted(unknown)}")
        if "document" not in value:
            raise ValueError("the document resource type cannot be blocked")
        return value


class DescriptionConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    source: Literal["page", "listing"] = "page"
    url_field: str = "url"
    # A detail URL built from listing fields, for example "/jobs/{external_job_id}"; {url_path} is the path of the
    # listing's url. Relative templates resolve against the listing URL. Overrides url_field when set.
    url_template: str | None = None
    format: Literal["html", "json", "json_ld"] = "html"
    selector: str | None = None
    path: str | None = None


class IdentityConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    url_param_allowlist: list[str] = Field(default_factory=list)
    fingerprint_fields: list[str] = Field(default_factory=lambda: ["title", "location", "department"])
    platform: str | None = None


class SourceConfig(BaseModel):
    """Effective extraction configuration of one Source (shared defaults plus Source overrides)."""

    model_config = ConfigDict(extra="forbid")

    listing: ListingConfig
    pagination: PaginationConfig = Field(default_factory=PaginationConfig)
    description: DescriptionConfig = Field(default_factory=DescriptionConfig)
    identity: IdentityConfig = Field(default_factory=IdentityConfig)
    boilerplate: list[str] = Field(default_factory=list)
    scan_strategy: int | None = Field(default=None, ge=1, le=4)
    requires_browser: bool = False
    allow_duplicate_listings: bool = False
    expected_total_tolerance: int | None = Field(default=None, ge=0)
    sort_field: Literal["posted_at", "updated_at"] = "posted_at"  # the listing date a Type 1 Source sorts by
    # The Platform_Adapter and its per-Source options (board token, site, tenant, API base); the adapter's
    # parameter template lies under the Source's own parameters (app/extraction/adapters.py).
    adapter: dict[str, Any] | None = None
    sync: SyncConfig | None = None  # Type 4
    browser: BrowserConfig | None = None  # Type 5

    @model_validator(mode="after")
    def _consistent(self) -> SourceConfig:
        if self.pagination.type in ("load_more", "infinite_scroll") and not self.requires_browser:
            raise ValueError(f"{self.pagination.type} pagination needs the browser method")
        if self.pagination.type == "load_more" and not (self.browser and self.browser.load_more_selector):
            raise ValueError("load_more pagination needs browser.load_more_selector")
        if self.sync is not None:
            if self.listing.format != "json":
                raise ValueError("incremental synchronization needs a JSON listing")
            # The qualification check of Requirement 11.5: a pagination cursor never becomes a sync cursor.
            paging = self.pagination
            page_params = {paging.page_param, paging.offset_param, paging.limit_param, paging.cursor_param,
                           paging.page_size_param}
            if self.sync.param in page_params:
                raise ValueError("sync.param must not be a pagination parameter")
            if self.sync.cursor_path and self.sync.cursor_path in (paging.next_cursor_path, paging.next_link_path):
                raise ValueError("sync.cursor_path must not be the pagination cursor")
        return self


# --------------------------------------------------------------------------- shared files


class CountTolerance(BaseModel):
    model_config = ConfigDict(extra="forbid")

    abs: int = Field(default=2, ge=0)
    pct: float = Field(default=0.005, ge=0, le=1)


class HostLimitDefaults(BaseModel):
    model_config = ConfigDict(extra="forbid")

    max_parallel_requests: int = Field(default=2, ge=1)
    minimum_request_interval_ms: int = Field(default=1000, ge=0)
    requests_per_minute: int = Field(default=30, ge=1)


class Type2Settings(BaseModel):
    model_config = ConfigDict(extra="forbid")

    k_store: int = Field(default=20, ge=1)
    k_stop: int = Field(default=3, ge=1)


class Type1Settings(BaseModel):
    model_config = ConfigDict(extra="forbid")

    inversion_tolerance: int = Field(default=0, ge=0)  # out-of-order dates accepted before drift is declared


class OnboardingSettings(BaseModel):
    """Onboarding and validation thresholds (design.md section 11, Requirement 20.6)."""

    model_config = ConfigDict(extra="forbid")

    sorting_samples: int = Field(default=3, ge=2, le=10)
    sorting_sample_gap_s: int = Field(default=600, ge=0)  # fixture hosts are sampled without waiting
    page_size_candidates: list[int] = Field(default_factory=lambda: [10, 20, 50, 100, 250, 500])
    validation_listing_pages: int = Field(default=3, ge=1)
    validation_descriptions: int = Field(default=5, ge=1)
    required_field_ratio: float = Field(default=0.95, gt=0, le=1)


class RuntimeDefaults(BaseModel):
    model_config = ConfigDict(extra="forbid")

    max_pages: int = Field(default=2000, ge=1)
    count_tolerance: CountTolerance = Field(default_factory=CountTolerance)
    mass_drop_threshold: float = Field(default=0.30, gt=0, lt=1)
    type1: Type1Settings = Field(default_factory=Type1Settings)
    type2: Type2Settings = Field(default_factory=Type2Settings)
    persist_chunk_rows: int = Field(default=2000, ge=1)
    last_seen_granularity_s: int = Field(default=21600, ge=0)
    host_limit_defaults: HostLimitDefaults = Field(default_factory=HostLimitDefaults)
    description_concurrency: int = Field(default=3, ge=1, le=20)
    page_cache_ttl_s: int = Field(default=604800, gt=0)
    max_listing_bytes: int = Field(default=5_000_000, gt=0)
    max_description_bytes: int = Field(default=2_000_000, gt=0)
    max_redirects: int = Field(default=5, ge=0, le=10)
    robots_cache_ttl_s: int = Field(default=86400, gt=0)
    http_retries: int = Field(default=2, ge=0, le=5)
    onboarding: OnboardingSettings = Field(default_factory=OnboardingSettings)


class WebsiteExtractionConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    config_version: str
    schema_version: int
    runtime_defaults: RuntimeDefaults
    methods: dict[str, dict[str, Any]]
    strategies: dict[str, dict[str, Any]]
    pagination: dict[str, dict[str, Any]]
    platforms: dict[str, dict[str, Any]]
    url_normalization: dict[str, list[str]]
    browser_actions_allowed: list[str]
    definitions: dict[str, dict[str, Any]]

    @model_validator(mode="after")
    def _required_entries(self) -> WebsiteExtractionConfig:
        from app.database.catalogue import EXTRACTION_METHODS, PLATFORMS

        missing = [m for m in EXTRACTION_METHODS if m not in self.methods]
        missing += [p for p in PLATFORMS if p not in self.platforms and p != "other"]
        if missing:
            raise ValueError(f"missing method or platform entries: {missing}")
        if "source_config" not in self.definitions:
            raise ValueError("definitions.source_config is required")
        if "tracking_param_denylist" not in self.url_normalization:
            raise ValueError("url_normalization.tracking_param_denylist is required")
        return self


class LlmOutputConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    config_version: str
    schema_version: str
    system_instructions: str
    extraction_instructions: str
    bulk_request_instructions: str
    correlation_id_rules: str
    missing_information_rules: str
    normalization_rules: dict[str, str]
    validation_rules: dict[str, Any]
    field_definitions: dict[str, dict[str, Any]]
    output_schema: dict[str, Any]

    @model_validator(mode="after")
    def _schema_matches_catalogue(self) -> LlmOutputConfig:
        from jsonschema import Draft202012Validator

        Draft202012Validator.check_schema(self.output_schema)
        job = self.output_schema["properties"]["records"]["items"]["properties"]["job"]
        if set(job["properties"]) != set(JOB_FIELD_NAMES):
            raise ValueError("output_schema job properties must equal the structured field catalogue")
        if set(self.field_definitions) != set(JOB_FIELD_NAMES):
            raise ValueError("field_definitions must cover exactly the structured field catalogue")
        _assert_strict(self.output_schema, "output_schema")
        return self


def _assert_strict(node: Any, where: str) -> None:
    """Strict structured-output rules: every object closes and requires all of its properties."""
    if isinstance(node, dict):
        if node.get("type") == "object" or (isinstance(node.get("type"), list) and "object" in node["type"]):
            props = node.get("properties", {})
            if node.get("additionalProperties") is not False:
                raise ValueError(f"{where}: objects must set additionalProperties to false")
            if set(node.get("required", [])) != set(props):
                raise ValueError(f"{where}: every property must be listed in required")
        for key, child in node.items():
            _assert_strict(child, f"{where}.{key}")
    elif isinstance(node, list):
        for index, child in enumerate(node):
            _assert_strict(child, f"{where}[{index}]")
