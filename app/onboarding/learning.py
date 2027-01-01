"""The ``website_learning`` task (design.md section 11; Requirements 20.1 to 20.7, 11.2, 16.4 and 18.2).

Steps, with no transaction open during network work:
1. Probe the career URL over HTTP and build a candidate: a Platform_Adapter's documented API, the Source's
   public JSON endpoint, JSON-LD, then lightweight HTML. A page that renders its listings with JavaScript marks
   the Source ``requires_browser`` and releases the task, so the browser phase is claimed under the browser
   limit like any browser task.
2. Take the sorting samples (``sorting_samples``, ``sorting_sample_gap_s`` apart; fixture hosts without
   waiting). Between samples the task releases itself with its samples in the payload, without a retry.
3. Verify an incremental capability (Type 4), discover the page size, and recommend the type and method.
4. If nothing valid was found and AI-assisted learning is enabled, ask the LLM for a declarative candidate.
5. Validate the candidate and, in one fenced transaction, activate it (queuing the initial full extraction)
   or record the rejected candidate.

A candidate recorded by ``POST /sources/{id}:validate`` is validated the same way and activated only on request.
"""

from __future__ import annotations

import json
import logging
import uuid
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urljoin, urlsplit

from sqlalchemy import text

from app.agents.runtime import TaskContext
from app.config.merge import SourceConfigError, effective_source_config
from app.config.models import SourceConfig, SyncConfig
from app.extraction.http import AccessContext, FetchError, FetchStats, HttpFetcher
from app.extraction.listing import ListingScanner, listing_identity
from app.intelligence.fingerprints import parse_timestamp
from app.onboarding import adapters
from app.onboarding.ai import propose_configuration
from app.onboarding.capabilities import (
    Capabilities,
    Sample,
    classify_sorting,
    discover_page_size,
    recommend,
    sample_of,
)
from app.onboarding.infer import (
    PAGE_SIZE_PARAMS,
    Candidate,
    decode_json,
    description_selector,
    find_json_endpoint,
    html_candidate,
    json_fields,
    json_ld_candidate,
    json_shape,
    needs_browser,
    parse_html,
)
from app.onboarding.validate import Report, check_declarative, validate_candidate
from app.queue.lease import Lease, complete_task, fail_task, fenced, finish_run, notify_capacity
from app.queue.occurrences import record_outcomes, resolve_occurrences
from app.queue.tasks import merge_payload

log = logging.getLogger(__name__)

LEARNING = "website_learning"
UPDATED_SINCE_PARAMS = ("updated_since", "updatedSince", "modified_since", "since")


class Stop(Exception):
    """The task was released or finished early; nothing else to do."""


# --------------------------------------------------------------------------- the handler


async def run_learning(ctx: TaskContext) -> None:
    source = await _load_source(ctx)
    access = AccessContext.from_source(source["access_policy"], scheduled=False)
    pending = [e for e in (source["configuration_history"] or []) if e.get("status") == "pending_validation"]
    try:
        if pending:
            await _validate_requested(ctx, source, pending, access)
            return
        await _learn(ctx, source, access)
    except Stop:
        return


async def _load_source(ctx: TaskContext) -> dict[str, Any]:
    async with ctx.engine.connect() as conn:
        return dict((await conn.execute(text("SELECT * FROM career_sources WHERE id = :s"),
                                        {"s": ctx.claim.source_id})).mappings().one())


async def _fetch(fetcher: HttpFetcher, url: str, access: AccessContext, defaults: Any,
                 stats: FetchStats) -> bytes:
    return (await fetcher.get(url, access=access, max_bytes=defaults.max_listing_bytes, stats=stats)).body


async def _learn(ctx: TaskContext, source: dict[str, Any], access: AccessContext) -> None:
    services = ctx.services["scan"]
    shared = services.shared.current.website
    defaults = shared.runtime_defaults
    fetcher: HttpFetcher = services.fetcher
    stats = FetchStats()
    state = dict(ctx.claim.execution_payload.get("learning") or {})
    url = source["normalized_url"]
    fixture = fetcher.guard.is_fixture_host(urlsplit(url).hostname or "")
    report: dict[str, Any] = {"started_at": datetime.now(UTC).isoformat(), "probe": url}
    try:
        body = await _fetch(fetcher, url, access, defaults, stats)
    except FetchError as exc:
        if exc.temporary:
            await _network_failure(ctx, exc)  # retried with backoff; a throttled domain is blocked
        else:  # 4xx, robots.txt or access policy: recorded as a failed onboarding
            report["problems"] = [f"the career URL could not be read: {exc}"]
            await _record_outcome(ctx, source, None, report, activate=False)
        return
    candidate = await build_candidate(fetcher, url, body, access, defaults, fixture=fixture, stats=stats)
    if candidate is not None and candidate.source == "adapter":
        name = candidate.parameters["adapter"]["name"]
        if not adapters.authorized(name, source["access_policy"]):  # Requirement 19.5
            report["candidate"] = {"source": "adapter", "adapter": name, "evidence": candidate.evidence}
            report["problems"] = [f"the {name} adapter relies on an undocumented endpoint; record an authorization "
                                  "for this Source (access_policy.undocumented_adapters) and learn again"]
            await _record_outcome(ctx, source, None, report, activate=False)
            return
    renderer = None
    try:
        if candidate is None and (source["requires_browser"] or needs_browser(body)):
            if not source["requires_browser"]:
                await _switch_to_browser(ctx, state)  # releases the task; its next claim holds a browser slot
            renderer = await _browser_session(ctx, access)
            rendered = await renderer.render_listing(url)
            candidate = browser_candidate(url, rendered)
            if candidate is not None:
                candidate.parameters["listing"]["url"] = urlsplit(url).path or "/"
                await _describe(fetcher, candidate.parameters, url, rendered, access, defaults, stats)
        ai_notes: dict[str, Any] = {}
        if candidate is None:
            proposal, ai_notes = await propose_configuration(
                ctx.engine, ctx.services, page_url=url, body=body,
                schema=shared.definitions["source_config"])
            report["ai"] = ai_notes
            if proposal is not None:
                candidate = _ai_candidate(proposal, source, shared, report)
        if candidate is None:
            report["problems"] = report.get("problems") or ["no candidate configuration was found"]
            await _record_outcome(ctx, source, None, report, activate=False)
            return
        report["candidate"] = {"source": candidate.source, "method": candidate.method, "evidence": candidate.evidence}
        config = _config(shared, candidate)
        if config is None:
            report["problems"] = ["the candidate does not match the configuration schema"]
            await _record_outcome(ctx, source, None, report, activate=False)
            return
        # 2. sorting samples
        samples = [Sample(tuple(s["identities"]), tuple(parse_timestamp(d) for d in s["dates"]))
                   for s in state.get("samples", [])]
        needed = defaults.onboarding.sorting_samples
        gap = 0 if fixture else defaults.onboarding.sorting_sample_gap_s
        while len(samples) < needed:
            samples.append(await _sample(fetcher, config, url, access, defaults, renderer, stats))
            if len(samples) < needed and gap > 0:
                state["samples"] = [{"identities": list(s.identities),
                                     "dates": [d.isoformat() if d else None for d in s.dates]} for s in samples]
                await _release(ctx, {"learning": state}, delay_s=gap, reason="sorting_sample_gap")
                raise Stop
        # 3. capabilities and the recommendation
        sync = None
        if candidate.source == "json_api":
            sync = await verify_incremental(fetcher, config, url, access, defaults, stats)
            await _discover_page_size(fetcher, candidate, config, url, access, defaults, stats, report)
            config = _config(shared, candidate) or config
        verdict = classify_sorting(samples, required=needed)
        capabilities = Capabilities(method=candidate.method, pagination=config.pagination.type, sorting=verdict,
                                    incremental_verified=sync is not None, requires_browser=renderer is not None,
                                    notes=tuple(candidate.evidence[:3]))
        rec = recommend(capabilities)
        parameters = dict(candidate.parameters)
        if sync is not None and rec.scan_strategy == 4:
            parameters["sync"] = sync.model_dump(exclude_none=True)
        if rec.extraction_type == 5:
            parameters["scan_strategy"] = rec.scan_strategy
        if rec.scan_strategy == 1:
            parameters["sort_field"] = "posted_at"
        candidate.parameters = parameters
        config = _config(shared, candidate)
        report["recommendation"] = {"extraction_type": rec.extraction_type, "extraction_method": rec.extraction_method,
                                    "scan_strategy": rec.scan_strategy, "sorting_mode": rec.sorting_mode,
                                    "reasons": list(rec.reasons), "platform": candidate.platform}
        # 5. validation, then the fenced outcome
        validation = await validate_candidate(fetcher, config, source_url=url, access=access, defaults=defaults,
                                              strategy=rec.scan_strategy, samples=samples, renderer=renderer) \
            if config is not None else Report(False, problems=["invalid candidate"])
        report["validation"] = validation.as_dict()
        report["requests"] = stats.requests
        settings = {"extraction_type": rec.extraction_type, "extraction_method": rec.extraction_method,
                    "pagination_type": config.pagination.type if config else "none",
                    "sorting_mode": rec.sorting_mode, "recruitment_platform": candidate.platform,
                    "extraction_parameters": parameters}
        await _record_outcome(ctx, source, settings, report, activate=validation.passed)
    finally:
        if renderer is not None:
            await renderer.close()


# --------------------------------------------------------------------------- candidates


async def build_candidate(fetcher: HttpFetcher, url: str, body: bytes, access: AccessContext, defaults: Any, *,
                          fixture: bool, stats: FetchStats) -> Candidate | None:
    """The preferred candidate for a probed page (Requirement 11.2): a documented platform API, the Source's
    public JSON endpoint, JSON-LD, then lightweight HTML."""
    text_body = body.decode("utf-8", errors="replace")
    detection = adapters.detect(url, text_body, fixture=fixture)
    if detection is not None:
        info = adapters.info(detection.adapter)
        template = adapters.template({"name": detection.adapter, **detection.options})
        return Candidate(info.method, template.get("pagination", {}).get("type", "none"),  # type: ignore[union-attr]
                         {"adapter": {"name": detection.adapter, **detection.options}}, "adapter",
                         info.platform, [detection.evidence])  # type: ignore[union-attr]
    data = decode_json(body)
    endpoint = url if data is not None else find_json_endpoint(url, body)
    if endpoint is not None:
        found = await json_candidate(fetcher, url, endpoint, data, access, defaults, stats)
        if found is not None:
            return found
    json_ld = json_ld_candidate(url, body)
    if json_ld is not None:
        await _describe(fetcher, json_ld, url, body, access, defaults, stats)
        return Candidate("json_ld", json_ld["pagination"]["type"], json_ld, "json_ld", "generic_html",
                         ["JobPosting blocks in JSON-LD"])
    html = html_candidate(url, body)
    if html is not None:
        await _describe(fetcher, html, url, body, access, defaults, stats)
        return Candidate("http_html", html["pagination"]["type"], html, "html", "generic_html",
                         [f"repeated listing elements {html['listing']['item_selector']}"])
    return None


async def json_candidate(fetcher: HttpFetcher, page_url: str, endpoint: str, data: Any, access: AccessContext,
                         defaults: Any, stats: FetchStats) -> Candidate | None:
    if data is None or endpoint != page_url:
        try:
            data = decode_json(await _fetch(fetcher, endpoint, access, defaults, stats))
        except FetchError:
            return None
    shape = json_shape(data) if data is not None else None
    if shape is None or not shape.items:
        return None
    fields = json_fields(shape.items)
    if "title" not in fields or not ({"url", "external_job_id"} & set(fields)):
        return None
    path = urlsplit(endpoint).path or "/"
    listing: dict[str, Any] = {"url": path, "format": "json", "items_path": shape.items_path, "fields": fields}
    if shape.total_path:
        listing["total_path"] = shape.total_path
    pagination: dict[str, Any] = {"type": "none"}
    evidence = [f"JSON listing at {path} ({shape.items_path or 'root'})"]
    first_ids = [listing_identity({k: _raw(i, v) for k, v in fields.items()}) for i in shape.items]
    if shape.cursor_path and isinstance(data, dict) and data.get(shape.cursor_path):
        cursor = str(data[shape.cursor_path])
        for param in ("cursor", "after", "page_token", "pageToken"):
            other = await _json_at(fetcher, _with(endpoint, {param: cursor}), access, defaults, stats)
            if other is not None and _ids(other, shape.items_path, fields) not in ([], first_ids):
                pagination = {"type": "cursor", "next_cursor_path": shape.cursor_path, "cursor_param": param}
                evidence.append(f"cursor pagination ({shape.cursor_path} -> {param})")
                break
    elif shape.next_path:
        pagination = {"type": "next_link", "next_link_path": shape.next_path}
        evidence.append(f"next links at {shape.next_path}")
    elif shape.total_path and isinstance(data, dict) and int(data[shape.total_path]) > len(shape.items):
        second = await _json_at(fetcher, _with(endpoint, {"page": 2}), access, defaults, stats)
        if second is not None and _ids(second, shape.items_path, fields) not in ([], first_ids):
            pagination = {"type": "page_number", "page_param": "page", "start_page": 1}
            evidence.append("page-number pagination")
        else:
            second = await _json_at(fetcher, _with(endpoint, {"offset": len(shape.items), "limit": len(shape.items)}),
                                    access, defaults, stats)
            if second is not None and _ids(second, shape.items_path, fields) not in ([], first_ids):
                pagination = {"type": "offset_limit", "offset_param": "offset", "limit_param": "limit",
                              "page_size": len(shape.items)}
                evidence.append("offset pagination")
    if pagination["type"] in ("page_number", "cursor", "next_link"):  # the page-size parameter, if any
        for param in PAGE_SIZE_PARAMS:
            answer = await _json_at(fetcher, _with(endpoint, {param: 3}), access, defaults, stats)
            if answer is not None and len(_ids(answer, shape.items_path, fields)) == min(3, len(shape.items)) < \
                    len(shape.items):
                pagination["page_size_param"] = param
                pagination["page_size"] = len(shape.items)
                break
    parameters: dict[str, Any] = {"listing": listing, "pagination": pagination}
    await _describe(fetcher, parameters, page_url, None, access, defaults, stats, items=shape.items)
    return Candidate("http_json", pagination["type"], parameters, "json_api", "generic_json", evidence)


def _raw(item: dict[str, Any], spec: dict[str, Any]) -> Any:
    current: Any = item
    for part in str(spec.get("path", "")).split("."):
        if isinstance(current, dict):
            current = current.get(part)
        elif isinstance(current, list) and part.isdigit() and int(part) < len(current):
            current = current[int(part)]
        else:
            return None
    return current


def _ids(data: Any, items_path: str, fields: dict[str, Any]) -> list[str | None]:
    found = data
    for part in [p for p in items_path.split(".") if p]:
        found = found.get(part) if isinstance(found, dict) else (
            found[int(part)] if isinstance(found, list) and part.isdigit() else None)
    if not isinstance(found, list):
        return []
    return [listing_identity({k: _raw(i, v) for k, v in fields.items()}) for i in found if isinstance(i, dict)]


def _with(url: str, params: dict[str, Any]) -> str:
    from app.extraction.pagination import with_query

    return with_query(url, params)


async def _json_at(fetcher: HttpFetcher, url: str, access: AccessContext, defaults: Any, stats: FetchStats) -> Any:
    try:
        return decode_json(await _fetch(fetcher, url, access, defaults, stats))
    except FetchError:
        return None


async def _describe(fetcher: HttpFetcher, parameters: dict[str, Any], page_url: str, body: bytes | None,
                    access: AccessContext, defaults: Any, stats: FetchStats,
                    items: list[dict[str, Any]] | None = None) -> None:
    """Where descriptions come from: the listing itself, or a detail page and its container."""
    fields = parameters["listing"]["fields"]
    if "description" in fields:
        parameters["description"] = {"source": "listing"}
        return
    first_url = None
    if items:
        url_spec = fields.get("url")
        first_url = _raw(items[0], url_spec) if url_spec else None
    elif body is not None:
        root = parse_html(body)
        selector = parameters["listing"].get("item_selector")
        if root is not None and selector:
            links = root.cssselect(selector)
            if links:
                anchors = links[0].xpath(".//a[@href]")
                first_url = anchors[0].get("href") if anchors else None
        elif root is not None and parameters["listing"]["format"] == "json_ld":
            return
    if not first_url:
        return
    try:
        detail = await _fetch(fetcher, urljoin(page_url, str(first_url)), access, defaults, stats)
    except FetchError:
        return
    if decode_json(detail) is not None:
        parameters["description"] = {"source": "page", "url_field": "url", "format": "json", "path": "description"}
        return
    selector = description_selector(detail)
    parameters["description"] = {"source": "page", "url_field": "url", "format": "html",
                                 **({"selector": selector} if selector else {})}


def browser_candidate(url: str, rendered: bytes) -> Candidate | None:
    """A candidate from the rendered page of a JavaScript Source: the generic HTML inference on the DOM, with the
    in-page pagination control that is visible."""
    html = html_candidate(url, rendered)
    if html is None:
        return None
    root = parse_html(rendered)
    browser: dict[str, Any] = {"wait_for_network_idle": True, "settle_ms": 300}
    pagination: dict[str, Any] = {"type": "none"}
    for element in root.xpath("//button|//a") if root is not None else []:
        label = " ".join(element.itertext()).strip().lower()
        style = (element.get("style") or "").replace(" ", "").lower()
        if "display:none" in style or element.get("disabled") is not None:
            continue
        selector = f"#{element.get('id')}" if element.get("id") else None
        if selector is None:
            continue
        if label in ("load more", "show more", "more jobs", "view more"):
            pagination = {"type": "load_more"}
            browser["load_more_selector"] = selector
            break
        if label in ("next", "next page", "›", "»"):
            pagination = {"type": "next_link", "next_link_selector": selector}
            browser["next_button_selector"] = f"{selector}:not([disabled])"
            break
    if root is not None and root.cssselect("#end"):
        pagination, browser["end_selector"] = {"type": "infinite_scroll"}, "#end"
    parameters = {**html, "pagination": pagination, "browser": browser}
    parameters.setdefault("description", {"source": "page", "url_field": "url", "format": "html"})
    return Candidate("browser", pagination["type"], parameters, "browser", "generic_html",
                     ["listings rendered by JavaScript", f"pagination: {pagination['type']}"])


def _ai_candidate(proposal: dict[str, Any], source: dict[str, Any], shared: Any,
                  report: dict[str, Any]) -> Candidate | None:
    method = str(proposal.pop("extraction_method", "http_html")) if isinstance(proposal, dict) else "http_html"
    if method not in ("http_html", "http_json", "json_ld", "browser"):
        report["problems"] = [f"the proposed method {method} is not allowed"]
        return None
    pagination = str(((proposal.get("pagination") or {}) if isinstance(proposal, dict) else {}).get("type", "none"))
    problems = check_declarative(proposal, source_url=source["normalized_url"], shared=shared,
                                 extraction_method=method, pagination_type=pagination)
    if problems:
        report["problems"] = ["the AI-proposed configuration was rejected", *problems]
        report["rejected_candidate"] = {"source": "ai", "parameters": proposal}
        return None
    return Candidate(method, pagination, proposal, "ai", "generic_html", ["proposed by AI-assisted learning"])


def _config(shared: Any, candidate: Candidate) -> SourceConfig | None:
    try:
        return effective_source_config(shared, candidate.method, candidate.pagination_type, candidate.parameters)
    except SourceConfigError:
        return None


# --------------------------------------------------------------------------- capabilities


async def _sample(fetcher: HttpFetcher, config: SourceConfig, url: str, access: AccessContext, defaults: Any,
                  renderer: Any, stats: FetchStats) -> Sample:
    """The first listing page, observed once."""
    scanner = ListingScanner(fetcher, config, url, access, defaults, {}, stats, renderer=renderer)
    if renderer is not None and config.pagination.type in ("load_more", "infinite_scroll", "next_link"):
        body = await renderer.render_listing(scanner.listing_url)
        from app.extraction.parsing import parse_listing

        items = parse_listing(config.listing, config.pagination, body, base_url=scanner.listing_url).items
    else:
        from app.extraction.pagination import Paginator

        paginator = Paginator(config.pagination, scanner.listing_url, max_pages=1, tolerance=defaults.count_tolerance,
                              allow_duplicate_listings=True, identity=listing_identity,
                              base_query=config.listing.query, base_body=config.listing.body)
        items = (await scanner.fetch_page(paginator.ref(1))).listing.items
    return sample_of(items, listing_identity, config.sort_field)


async def verify_incremental(fetcher: HttpFetcher, config: SourceConfig, url: str, access: AccessContext,
                             defaults: Any, stats: FetchStats) -> SyncConfig | None:
    """Type 4 qualification (Requirement 11.3): an updated-since filter that returns only newer listings, or a
    synchronization token that round-trips. Ordinary pagination never qualifies."""
    listing_url = urljoin(url, config.listing.url)
    base = decode_json(await _fetch(fetcher, listing_url, access, defaults, stats))
    shape = json_shape(base) if base is not None else None
    if shape is None or not shape.items:
        return None
    fields = json_fields(shape.items)
    stamp_key = next((fields[k]["path"] for k in ("updated_at", "posted_at") if k in fields), None)
    if isinstance(base, dict):
        for key in ("sync_token", "syncToken", "next_sync_token", "deltaToken"):
            if base.get(key):
                answer = await _json_at(fetcher, _with(listing_url, {key: base[key]}), access, defaults, stats)
                if answer is not None and json_shape(answer) is not None:
                    return SyncConfig(kind="sync_token", param=key, cursor_path=key,
                                      deleted_path="deleted" if "deleted" in answer else None,
                                      verified_at=datetime.now(UTC).isoformat())
    if stamp_key is None:
        return None
    stamps = sorted(t for t in (parse_timestamp(_raw(i, {"path": stamp_key})) for i in shape.items) if t)
    if len(stamps) < 2:
        return None
    since = stamps[len(stamps) // 2]
    total = int(base.get(shape.total_path, len(shape.items))) if isinstance(base, dict) and shape.total_path \
        else len(shape.items)
    for param in UPDATED_SINCE_PARAMS:
        answer = await _json_at(fetcher, _with(listing_url, {param: since.isoformat()}), access, defaults, stats)
        answer_shape = json_shape(answer) if answer is not None else None
        if answer_shape is None:
            continue
        filtered = [parse_timestamp(_raw(i, {"path": stamp_key})) for i in answer_shape.items]
        count = int(answer.get(answer_shape.total_path, len(filtered))) if isinstance(answer, dict) \
            and answer_shape.total_path else len(filtered)
        if count < total and all(t is not None and t > since for t in filtered):
            return SyncConfig(kind="updated_since", param=param,
                              deleted_path="deleted" if isinstance(answer, dict) and "deleted" in answer else None,
                              verified_at=datetime.now(UTC).isoformat())
    return None


async def _discover_page_size(fetcher: HttpFetcher, candidate: Candidate, config: SourceConfig, url: str,
                              access: AccessContext, defaults: Any, stats: FetchStats, report: dict[str, Any]) -> None:
    paging = candidate.parameters["pagination"]
    param = paging.get("page_size_param") or (paging.get("limit_param") if paging.get("type") == "offset_limit" else None)
    if not param:
        return
    listing_url = urljoin(url, config.listing.url)
    fields = candidate.parameters["listing"]["fields"]
    items_path = candidate.parameters["listing"]["items_path"]
    total_path = candidate.parameters["listing"].get("total_path")

    async def probe(size: int) -> tuple[int, int | None] | None:
        answer = await _json_at(fetcher, _with(listing_url, {param: size}), access, defaults, stats)
        if answer is None:
            return None
        total = answer.get(total_path) if isinstance(answer, dict) and total_path else None
        return len(_ids(answer, items_path, fields)), int(total) if isinstance(total, int) else None

    size = await discover_page_size(probe, defaults.onboarding.page_size_candidates,
                                    config.pagination.max_permitted_page_size)
    report["page_size"] = size
    if size:
        paging["page_size"] = size


# --------------------------------------------------------------------------- task outcomes


async def _network_failure(ctx: TaskContext, exc: FetchError) -> None:
    services = ctx.services["scan"]
    if exc.kind == "rate_limited":
        host = urlsplit(exc.url or "").hostname or ""
        await services.limiter.block(host, exc.status, exc.retry_after)
    await fail_task(ctx.engine, ctx.lease, f"learning probe failed: {exc}", retryable=exc.temporary,
                    throttled=exc.kind in ("rate_limited", "domain_blocked"),
                    run_fields={"error_details": {"classification": exc.kind}})


async def _browser_session(ctx: TaskContext, access: AccessContext) -> Any:
    services = ctx.services["scan"]
    if getattr(services, "browser", None) is None:
        await _release(ctx, {}, delay_s=0, reason="no_browser_in_this_worker")
        raise Stop
    discovery = SourceConfig.model_validate({
        "listing": {"url": "/", "format": "html", "item_selector": "body", "fields": {"title": {"css": "title"}}},
        "requires_browser": True, "browser": {"wait_for_network_idle": True, "settle_ms": 300}})
    return await services.browser.session(discovery, access)


async def _switch_to_browser(ctx: TaskContext, state: dict[str, Any]) -> None:
    """Record that the Source needs a browser and release the task without a retry (design.md section 11)."""
    async with fenced(ctx.engine, ctx.lease) as conn:
        await conn.execute(text("""
            UPDATE career_sources
               SET extraction_parameters = coalesce(extraction_parameters, '{}'::jsonb) || '{"requires_browser": true}',
                   updated_at = clock_timestamp()
             WHERE id = :s"""), {"s": ctx.claim.source_id})
        await _requeue_learning(conn, ctx.lease, ctx.claim, {"learning": {**state, "phase": "browser"}}, 0.0,
                                "browser_required")
    raise Stop


async def _release(ctx: TaskContext, update: dict[str, Any], *, delay_s: float, reason: str) -> None:
    async with fenced(ctx.engine, ctx.lease) as conn:
        await _requeue_learning(conn, ctx.lease, ctx.claim, update, delay_s, reason)


async def _requeue_learning(conn: Any, lease: Lease, claim: Any, update: dict[str, Any], delay_s: float,
                            reason: str) -> None:
    """Return the learning task to the queue with its state, without counting a retry. Work that was queued for
    the Source meanwhile is merged into it, so the Source still has one waiting task."""
    if lease.run_id is not None:
        await finish_run(conn, lease.run_id, "released", {"error_details": {"reason": reason}})
    await conn.execute(text("UPDATE agent_workers SET worker_status = 'available', current_task_id = NULL "
                            "WHERE worker_id = :w AND worker_status = 'busy'"), {"w": lease.worker_id})
    payload = {**claim.execution_payload, **update}
    other = (await conn.execute(text("""
        SELECT id, execution_payload FROM agent_tasks
         WHERE source_id = :s AND id <> :t AND task_status IN ('queued', 'retry_waiting')
           AND task_type <> 'llm_enrichment' FOR UPDATE"""), {"s": claim.source_id, "t": lease.task_id})
             ).mappings().first()
    if other is not None:
        kept = {k: v for k, v in payload.items() if k not in ("operations", "occurrences", "merged_from",
                                                             "manual_request_ids")}
        payload = {**merge_payload(payload, {**other["execution_payload"], "merged_from": [int(other["id"])]}),
                   **kept}
        await conn.execute(text("""
            UPDATE agent_tasks SET task_status = 'cancelled', error_message = :m, completed_at = clock_timestamp(),
                   updated_at = clock_timestamp() WHERE id = :o"""), {"m": f"merged_into:{lease.task_id}",
                                                                      "o": other["id"]})
        await record_outcomes(conn, int(other["id"]), {o["key"]: "carried_over"
                                                       for o in other["execution_payload"].get("occurrences", [])},
                              carried_to=lease.task_id)
    await conn.execute(text("""
        UPDATE agent_tasks
           SET task_status = 'queued', worker_id = NULL, lease_token = NULL, lease_expires_at = NULL,
               execution_payload = CAST(:p AS jsonb), available_at = clock_timestamp() + make_interval(secs => :d),
               updated_at = clock_timestamp()
         WHERE id = :t"""), {"p": json.dumps(payload, default=str), "d": delay_s, "t": lease.task_id})
    await notify_capacity(conn, "released")
    await conn.execute(text("SELECT pg_notify('jm_tasks', 'learning')"))


async def _record_outcome(ctx: TaskContext, source: dict[str, Any], settings: dict[str, Any] | None,
                          report: dict[str, Any], *, activate: bool) -> None:
    """One fenced transaction: activate the validated configuration (queuing the initial full extraction), or
    record the rejected candidate and mark onboarding as failed. The report is kept on the Source."""
    from app.services.sources import activate_configuration

    shared = ctx.services["scan"].shared.current.website
    report["finished_at"] = datetime.now(UTC).isoformat()
    async with fenced(ctx.engine, ctx.lease) as conn:
        if activate and settings is not None:
            await activate_configuration(conn, shared, source["id"], settings, reason="onboarding",
                                         queue_initial_extraction=True, validation_report=report.get("validation"))
        else:
            await _reject(conn, source["id"], settings, report)
        await conn.execute(text("""
            UPDATE career_sources
               SET scan_statistics = coalesce(scan_statistics, '{}'::jsonb) || jsonb_build_object('onboarding',
                                     CAST(:r AS jsonb)), updated_at = clock_timestamp()
             WHERE id = :s"""), {"r": json.dumps({**report, "activated": bool(activate and settings)}, default=str),
                                 "s": source["id"]})
        outcomes = await resolve_occurrences(conn, task_id=ctx.lease.task_id, source_id=source["id"],
                                             payload=ctx.claim.execution_payload, performed={"learn"},
                                             priority=int(source["priority"]))
        await complete_task(conn, ctx.lease, run_status="fully_processed" if activate else "failed",
                            run_fields={"performance_metrics": {"onboarding": report, "occurrences": outcomes},
                                        "validation_status": "valid" if activate else "invalid"})


async def _reject(conn: Any, source_id: uuid.UUID, settings: dict[str, Any] | None, report: dict[str, Any]) -> None:
    row = (await conn.execute(text("SELECT configuration_history, configuration_status FROM career_sources "
                                   "WHERE id = :s FOR UPDATE"), {"s": source_id})).mappings().one()
    history = list(row["configuration_history"] or [])
    history.append({"status": "rejected", "reason": "onboarding", "at": datetime.now(UTC).isoformat(),
                    "snapshot": settings or report.get("rejected_candidate"),
                    "validation_report": report.get("validation") or {"passed": False,
                                                                      "problems": report.get("problems", [])}})
    # An active configuration is never replaced by a failed candidate; a new Source needs attention.
    status = row["configuration_status"] if row["configuration_status"] == "active" else "failed"
    await conn.execute(text("UPDATE career_sources SET configuration_history = CAST(:h AS jsonb), "
                            "configuration_status = :st, updated_at = clock_timestamp() WHERE id = :s"),
                       {"h": json.dumps(history[-20:], default=str), "st": status, "s": source_id})


async def _validate_requested(ctx: TaskContext, source: dict[str, Any], pending: list[dict[str, Any]],
                              access: AccessContext) -> None:
    """Candidates recorded by ``POST /sources/{id}:validate``: validate each one and record the result; activate
    one only when its request asked for that and validation passed (Requirements 20.6 and 21.5)."""
    from app.services.sources import activate_configuration

    services = ctx.services["scan"]
    shared = services.shared.current.website
    results: list[tuple[dict[str, Any], Report]] = []
    for entry in pending:
        snapshot = entry["snapshot"]
        problems = check_declarative(snapshot["extraction_parameters"], source_url=source["normalized_url"],
                                     shared=shared, extraction_method=snapshot["extraction_method"],
                                     pagination_type=snapshot.get("pagination_type"))
        if problems:
            results.append((entry, Report(False, problems=problems)))
            continue
        config = effective_source_config(shared, snapshot["extraction_method"], snapshot.get("pagination_type"),
                                         snapshot["extraction_parameters"])
        strategy = int(config.scan_strategy or 3) if snapshot["extraction_type"] == 5 \
            else int(snapshot["extraction_type"])
        renderer = await _browser_session(ctx, access) if config.requires_browser else None
        try:
            report = await validate_candidate(services.fetcher, config, source_url=source["normalized_url"],
                                              access=access, defaults=shared.runtime_defaults, strategy=strategy,
                                              renderer=renderer)
        finally:
            if renderer is not None:
                await renderer.close()
        results.append((entry, report))
    payload = ctx.claim.execution_payload
    async with fenced(ctx.engine, ctx.lease) as conn:
        row = (await conn.execute(text("SELECT configuration_history, configuration_status FROM career_sources "
                                       "WHERE id = :s FOR UPDATE"), {"s": source["id"]})).mappings().one()
        by_id = {entry["candidate_id"]: report for entry, report in results}
        now = datetime.now(UTC).isoformat()
        history = [dict(e, status="validated" if by_id[e["candidate_id"]].passed else "rejected",
                        validation_report=by_id[e["candidate_id"]].as_dict(), validated_at=now)
                   if e.get("candidate_id") in by_id else e for e in row["configuration_history"]]
        await conn.execute(text("UPDATE career_sources SET configuration_history = CAST(:h AS jsonb) WHERE id = :s"),
                           {"h": json.dumps(history, default=str), "s": source["id"]})
        activated = False
        for entry, report in results:
            if report.passed and entry.get("activate"):
                await activate_configuration(conn, shared, source["id"], entry["snapshot"],
                                             reason="validated_candidate",
                                             queue_initial_extraction=row["configuration_status"] != "active",
                                             validation_report=report.as_dict())
                activated = True
        # A learning run that was requested as well (registration or POST :learn) still runs, unless a validated
        # candidate has just become active.
        requests = payload.get("manual_request_ids", [])
        learning_requested = payload.get("origin") == "system" or any(r.startswith("learn:") for r in requests)
        performed = {"learn"} if activated or not learning_requested else set()
        outcomes = await resolve_occurrences(conn, task_id=ctx.lease.task_id, source_id=source["id"],
                                             payload=payload, performed=performed, priority=int(source["priority"]))
        passed = all(report.passed for _, report in results)
        await complete_task(conn, ctx.lease, run_status="fully_processed" if passed else "failed",
                            run_fields={"performance_metrics": {"validations": {e["candidate_id"]: r.as_dict()
                                                                                for e, r in results},
                                                                "occurrences": outcomes},
                                        "validation_status": "valid" if passed else "invalid"})
