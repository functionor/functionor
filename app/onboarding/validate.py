"""Validation of candidate configurations (design.md section 11, steps 5 and 6; Requirements 20.4 to 20.6, 21.5).

Two gates:
* ``check_declarative``: a configuration from any source (and always one an LLM proposed) must match the
  approved schema, use only allowlisted browser actions, stay on the Source's own host or the platform API host,
  and contain no script, code, SQL-like or shell-like text. Nothing in a configuration is ever executed
  (Requirement 20.5).
* ``validate_candidate``: at least 3 listing pages (or every page if fewer) and at least 5 descriptions, identities
  unchanged across two fetches, a valid pagination end, required fields in at least 95 percent of listings, the
  claimed sorting confirmed, and a complete extraction test that uses no LLM.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urljoin, urlsplit

from pydantic import ValidationError

from app.config.merge import SourceConfigError, effective_source_config
from app.config.models import RuntimeDefaults, SourceConfig, WebsiteExtractionConfig
from app.extraction.http import AccessContext, FetchError, FetchStats, HttpFetcher
from app.extraction.listing import ListingScanner, listing_identity
from app.extraction.parsing import StructuralError, parse_description, render_template
from app.onboarding.capabilities import Sample, SortingVerdict, classify_sorting, sample_of
from app.scans.strategies import SortedDatedRule

FORBIDDEN = [
    (re.compile(r"(?i)javascript\s*:"), "javascript URL"),
    (re.compile(r"(?i)<\s*script"), "script element"),
    (re.compile(r"(?i)\b(eval|Function|setTimeout|setInterval|import)\s*\("), "code call"),
    (re.compile(r"=>|\bfunction\s*\("), "JavaScript function"),
    (re.compile(r"(?i)\b(select|insert|update|delete|drop|alter|create|truncate)\b\s+[\w*]+\s+\b(from|into|table|set)\b"),
     "SQL-like text"),
    (re.compile(r"(?i);\s*(drop|delete|truncate|update|insert)\b"), "SQL-like text"),
    (re.compile(r"\$\(|`|\|\s*\w+|&&|\brm\s+-|\bcurl\s|\bwget\s"), "shell-like text"),
    (re.compile(r"(?i)\bon(load|error|click|mouse\w*)\s*="), "event handler"),
    (re.compile(r"(?i)\b(__import__|os\.system|subprocess|exec\()"), "Python code"),
]
URL_KEYS = ("url", "url_template")


@dataclass
class Report:
    passed: bool
    checks: dict[str, Any] = field(default_factory=dict)
    problems: list[str] = field(default_factory=list)

    def fail(self, problem: str) -> None:
        self.passed = False
        self.problems.append(problem)

    def as_dict(self) -> dict[str, Any]:
        return {"passed": self.passed, "checks": self.checks, "problems": self.problems}


def _strings(node: Any, path: str = "") -> list[tuple[str, str]]:
    if isinstance(node, dict):
        return [s for key, value in node.items() for s in _strings(value, f"{path}.{key}" if path else str(key))]
    if isinstance(node, list):
        return [s for n, value in enumerate(node) for s in _strings(value, f"{path}[{n}]")]
    return [(path, node)] if isinstance(node, str) else []


def check_declarative(parameters: dict[str, Any], *, source_url: str, shared: WebsiteExtractionConfig,
                      extraction_method: str, pagination_type: str | None,
                      allowed_hosts: tuple[str, ...] = ()) -> list[str]:
    """Problems that make a configuration unacceptable; empty when it is a valid declarative configuration."""
    problems: list[str] = []
    try:
        effective = effective_source_config(shared, extraction_method, pagination_type, parameters)
    except SourceConfigError as exc:
        return [f"schema: {str(exc)[:500]}"]
    for path, value in _strings(parameters):
        for pattern, label in FORBIDDEN:
            if pattern.search(value):
                problems.append(f"{label} in {path}")
                break
    host = (urlsplit(source_url).hostname or "").lower()
    hosts = {host, *(h.lower() for h in allowed_hosts)}
    if effective.adapter:  # an adapter's own API host is part of its template
        hosts.add((urlsplit(str(effective.adapter.get("api_base", ""))).hostname or "").lower())
    urls = [(p, v) for p, v in _strings(parameters) if p.rsplit(".", 1)[-1] in URL_KEYS]
    if effective.browser:
        urls += [(f"browser.actions[{n}].url", a.url) for n, a in enumerate(effective.browser.actions) if a.url]
        allowed = set(shared.browser_actions_allowed)
        problems += [f"browser action {a.action} is not allowed" for a in effective.browser.actions
                     if a.action not in allowed]
    for path, value in urls:
        target = urlsplit(urljoin(source_url, value.replace("{", "").replace("}", "")))
        if target.scheme not in ("http", "https") or (target.hostname or "").lower() not in hosts:
            problems.append(f"{path} leaves the Source's host")
    return problems


def _required_ratio(items: list[dict[str, Any]]) -> float:
    if not items:
        return 1.0
    ok = sum(1 for i in items if i.get("title") and (i.get("url") or i.get("external_job_id")
                                                      or i.get("platform_job_id")))
    return ok / len(items)


async def validate_candidate(fetcher: HttpFetcher, config: SourceConfig, *, source_url: str, access: AccessContext,
                             defaults: RuntimeDefaults, strategy: int, samples: list[Sample] | None = None,
                             renderer: Any = None) -> Report:
    """Validate a candidate on the live listing (design.md section 11, step 6). No LLM is involved."""
    settings = defaults.onboarding
    report = Report(True)
    stats = FetchStats()
    first = ListingScanner(fetcher, config, source_url, access, defaults, {}, stats, renderer=renderer)
    outcome = await first.scan()  # the complete no-LLM extraction test, with no page cache
    items = outcome.items
    report.checks.update(pages=len(outcome.pages), listings=len(items), end_reason=outcome.end_reason,
                         coverage=outcome.coverage, requests=stats.requests)
    if outcome.coverage != "complete":
        report.fail(f"pagination did not end on a valid end condition ({outcome.end_reason})")
    if outcome.errors:
        report.fail(f"listing errors: {outcome.errors[0].get('message', '')[:200]}")
    ratio = _required_ratio(items)
    report.checks["required_fields_ratio"] = round(ratio, 3)
    if ratio < settings.required_field_ratio:
        report.fail(f"required fields present in {ratio:.0%} of listings")
    identities = [listing_identity(i) for i in items]
    if items and (None in identities or len(set(identities)) != len(identities)):
        report.fail("listing identities are missing or not unique")
    # Identities unchanged across two fetches of the first pages.
    wanted = min(settings.validation_listing_pages, len(outcome.pages))
    again = ListingScanner(fetcher, config, source_url, access, defaults, {}, stats, renderer=renderer)
    if renderer is None and outcome.pages:
        refetched = []
        for page in sorted(outcome.pages, key=lambda p: p.ref.number)[:wanted]:
            try:
                refetched.append(await again.fetch_page(page.ref))
            except (FetchError, StructuralError) as exc:
                report.fail(f"second fetch failed: {exc}")
                break
        before = [listing_identity(i) for p in sorted(outcome.pages, key=lambda p: p.ref.number)[:wanted]
                  for i in p.listing.items]
        after = [listing_identity(i) for p in refetched for i in p.listing.items]
        report.checks["stable_pages"] = len(refetched)
        if refetched and before != after:
            report.fail("listing identities changed between two fetches")
    # At least 5 descriptions (or every listing if fewer).
    read, failed = 0, []
    for item in items[: settings.validation_descriptions]:
        try:
            if config.description.source == "listing":
                text = item.get("description") or ""
            else:
                template = config.description.url_template
                url = render_template(template, item) if template else item.get(config.description.url_field)
                if not url:
                    raise StructuralError("listing has no description URL")
                url = urljoin(first.listing_url, url)
                if renderer is not None:
                    renderer.use(config)
                body = (await renderer.render_description(url)) if renderer is not None and config.browser \
                    and config.browser.render_descriptions else (
                    await fetcher.get(url, access=access, max_bytes=defaults.max_description_bytes, stats=stats)).body
                text = parse_description(config.description, body)
            if len(re.sub(r"<[^>]+>", " ", text).strip()) < 20:
                raise StructuralError("description is empty")
            read += 1
        except (FetchError, StructuralError) as exc:
            failed.append(str(exc)[:200])
    report.checks.update(descriptions_read=read, description_errors=failed)
    if failed:
        report.fail(f"{len(failed)} descriptions could not be read")
    # The claimed sorting holds on this listing as well: the learning samples plus the first page read now.
    if strategy in (1, 2):
        ordered = sorted(outcome.pages, key=lambda p: p.ref.number)
        current = sample_of(ordered[0].listing.items if ordered else [], listing_identity, config.sort_field)
        pool = [*(samples or []), current]
        verdict = classify_sorting(pool, required=min(len(pool), settings.sorting_samples))
        if strategy == 1 and verdict.strategy == 1:  # every listing, not only the first page, descends by date
            rule = SortedDatedRule(field_name=config.sort_field, inversion_tolerance=defaults.type1.inversion_tolerance)
            rule.observe(items)
            if rule.drift:
                verdict = SortingVerdict(3, "unsorted", f"the complete listing is not sorted ({rule.drift})")
        report.checks["sorting"] = {"strategy": verdict.strategy, "reason": verdict.reason, "samples": len(pool)}
        if verdict.strategy != strategy:
            report.fail(f"claimed Type {strategy} sorting is not confirmed: {verdict.reason}")
    return report


def validated_source_config(shared: WebsiteExtractionConfig, method: str, pagination_type: str | None,
                            parameters: dict[str, Any]) -> SourceConfig | None:
    try:
        return effective_source_config(shared, method, pagination_type, parameters)
    except (SourceConfigError, ValidationError):
        return None
