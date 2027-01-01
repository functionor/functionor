"""Generic JSON and HTML listing parsers driven by Source parameters (design.md section 8).

Selectors and JSON paths come from ``career_sources.extraction_parameters``; nothing here is
specific to one company. Missing structures raise ``StructuralError`` so the run is marked
invalid instead of looking like an empty site (Requirement 21.3).
"""

from __future__ import annotations

import html
import json
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urljoin, urlsplit

import lxml.html
from lxml import etree

from app.config.models import DescriptionConfig, FieldMap, ListingConfig, PaginationConfig

_URL_FIELDS = ("url", "apply_url")


class StructuralError(ValueError):
    """The response does not have the structure the configuration expects."""


@dataclass
class ParsedListing:
    items: list[dict[str, Any]]
    total: int | None
    next_cursor: str | None
    next_link: str | None
    # Values read from the response besides the listings, by name: for Type 4 the synchronization token and the
    # identifiers the Source reports as deleted (``extra_paths`` of ``parse_listing``).
    extras: dict[str, Any] = field(default_factory=dict)


def json_path(data: Any, path: str) -> Any:
    """Dotted path with numeric list indexes, for example ``data.jobs`` or ``meta.0.total``."""
    if path in ("", "$", "."):
        return data
    current = data
    for part in path.split("."):
        if isinstance(current, dict):
            if part not in current:
                raise KeyError(path)
            current = current[part]
        elif isinstance(current, list) and part.lstrip("-").isdigit():
            current = current[int(part)]
        else:
            raise KeyError(path)
    return current


def _text(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, (dict, list)):
        return json.dumps(value, sort_keys=True)
    text_value = str(value).strip()
    return text_value or None


def _transform(value: str | None, transform: str | None) -> str | None:
    """A platform's value in the engine's form. A value that does not convert becomes None."""
    if value is None or transform is None:
        return value
    if transform == "html_unescape":  # for example Greenhouse's escaped ``content``
        return html.unescape(value)
    try:
        number = float(value)
    except ValueError:
        return None
    seconds = number / 1000 if transform == "epoch_ms" else number
    try:
        return datetime.fromtimestamp(seconds, tz=UTC).isoformat()
    except (OverflowError, OSError, ValueError):
        return None


def _json_field(item: Any, spec: FieldMap) -> str | None:
    if spec.path is None:
        return None
    try:
        return _transform(_text(json_path(item, spec.path)), spec.transform)
    except (KeyError, IndexError):
        return None


def _html_field(element: Any, spec: FieldMap) -> str | None:
    target = element
    if spec.css:
        found = element.cssselect(spec.css)
        if not found:
            return None
        target = found[0]
    if spec.attr:
        return _transform(_text(target.get(spec.attr)), spec.transform)
    return _transform(_text(" ".join(target.itertext())), spec.transform)


def json_ld_postings(root: Any) -> list[dict[str, Any]]:
    """Every schema.org ``JobPosting`` object in the page's JSON-LD blocks, in document order. Blocks that do not
    parse are skipped; nothing in them is executed."""
    postings: list[dict[str, Any]] = []

    def visit(node: Any) -> None:
        if isinstance(node, list):
            for child in node:
                visit(child)
        elif isinstance(node, dict):
            kind = node.get("@type")
            kinds = kind if isinstance(kind, list) else [kind]
            if "JobPosting" in kinds:
                postings.append(node)
            for key in ("@graph", "itemListElement", "item"):
                if key in node:
                    visit(node[key])

    for script in root.xpath('//script[@type="application/ld+json"]'):
        try:
            visit(json.loads(script.text or ""))
        except (json.JSONDecodeError, TypeError):
            continue
    return postings


def render_template(template: str, item: dict[str, Any]) -> str | None:
    """Fill ``{field}`` placeholders from a listing item; ``{url_path}`` is the path of the item's url. Returns
    None when a placeholder has no value, so no request goes to a half-built URL."""
    values = {k: str(v) for k, v in item.items() if v not in (None, "")}
    if item.get("url"):
        values["url_path"] = urlsplit(str(item["url"])).path
    try:
        return template.format_map(_Strict(values))
    except (KeyError, ValueError, IndexError):
        return None


class _Strict(dict[str, str]):
    def __missing__(self, key: str) -> str:
        raise KeyError(key)


def parse_listing(listing: ListingConfig, pagination: PaginationConfig, body: bytes, *, base_url: str,
                  extra_paths: dict[str, str] | None = None) -> ParsedListing:
    extras: dict[str, Any] = {}
    if listing.format == "json":
        try:
            data = json.loads(body)
        except json.JSONDecodeError as exc:
            raise StructuralError(f"listing is not valid JSON: {exc}") from exc
        try:
            raw_items = json_path(data, listing.items_path or "")
        except (KeyError, IndexError) as exc:
            raise StructuralError(f"listing has no items at {listing.items_path!r}") from exc
        if not isinstance(raw_items, list):
            raise StructuralError(f"{listing.items_path!r} is not a list")
        items = [{name: _json_field(item, spec) for name, spec in listing.fields.items()} for item in raw_items]
        total = _int(_safe_json(data, listing.total_path))
        next_cursor = _text(_safe_json(data, pagination.next_cursor_path))
        next_link = _text(_safe_json(data, pagination.next_link_path))
        for name, path in (extra_paths or {}).items():
            value = _safe_json(data, path)
            if value is not None:
                extras[name] = value
    elif listing.format == "json_ld":
        try:
            root = lxml.html.fromstring(body)
        except (etree.ParserError, ValueError) as exc:
            raise StructuralError(f"listing is not parseable HTML: {exc}") from exc
        postings = json_ld_postings(root)
        if not postings and not root.cssselect("body"):
            raise StructuralError("JSON-LD listing has no body")
        items = [{name: _json_field(posting, spec) for name, spec in listing.fields.items()} for posting in postings]
        total = None
        next_cursor = None
        next_link = None
        if pagination.next_link_selector:
            found = root.cssselect(pagination.next_link_selector)
            next_link = _text(found[0].get("href")) if found else None
    else:
        try:
            root = lxml.html.fromstring(body)
        except (etree.ParserError, ValueError) as exc:
            raise StructuralError(f"listing is not parseable HTML: {exc}") from exc
        elements = root.cssselect(listing.item_selector or "")
        items = [{name: _html_field(el, spec) for name, spec in listing.fields.items()} for el in elements]
        total = None
        if listing.total_selector:
            found = root.cssselect(listing.total_selector)
            total = _int(_text(" ".join(found[0].itertext()))) if found else None
        next_cursor = None
        next_link = None
        if pagination.next_link_selector:
            found = root.cssselect(pagination.next_link_selector)
            next_link = _text(found[0].get("href")) if found else None
        if not elements and total is None and not root.cssselect("body"):
            raise StructuralError("HTML listing has no body")
    for item in items:
        for name in _URL_FIELDS:
            if item.get(name):
                item[name] = urljoin(base_url, item[name])
    if next_link:
        next_link = urljoin(base_url, next_link)
    return ParsedListing(items, total, next_cursor, next_link, extras)


def _safe_json(data: Any, path: str | None) -> Any:
    if not path:
        return None
    try:
        return json_path(data, path)
    except (KeyError, IndexError):
        return None


def _int(value: Any) -> int | None:
    if value is None:
        return None
    try:
        return int(str(value).replace(",", "").strip())
    except ValueError:
        return None


def parse_description(config: DescriptionConfig, body: bytes) -> str:
    """Return the description markup or text selected by the configuration."""
    if config.format == "json_ld":
        try:
            postings = json_ld_postings(lxml.html.fromstring(body))
        except (etree.ParserError, ValueError) as exc:
            raise StructuralError(f"description page is not parseable HTML: {exc}") from exc
        for posting in postings:
            try:
                return str(json_path(posting, config.path or "description"))
            except (KeyError, IndexError):
                continue
        raise StructuralError("no JobPosting with a description on the page")
    if config.format == "json":
        try:
            value = json_path(json.loads(body), config.path or "description")
        except (json.JSONDecodeError, KeyError, IndexError) as exc:
            raise StructuralError(f"description not found at {config.path!r}") from exc
        return str(value)
    try:
        root = lxml.html.fromstring(body)
    except (etree.ParserError, ValueError) as exc:
        raise StructuralError(f"description page is not parseable HTML: {exc}") from exc
    if config.selector:
        found = root.cssselect(config.selector)
        if not found:
            raise StructuralError(f"description selector {config.selector!r} not found")
        return lxml.html.tostring(found[0], encoding="unicode")
    return lxml.html.tostring(root, encoding="unicode")
