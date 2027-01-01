"""Configuration inference from a probed career page (design.md section 11, steps 1 and 2; Requirement 20.2).

Candidates, in the order of Requirement 11.2: a Platform_Adapter's documented API, the Source's own public JSON
endpoint, JSON-LD ``JobPosting`` blocks, then lightweight HTML. Each inference returns declarative extraction
parameters only; nothing found on a page is executed.
"""

from __future__ import annotations

import json
import re
from collections import Counter
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urljoin, urlsplit

import lxml.html
from lxml import etree

from app.extraction.parsing import json_ld_postings

ID_KEYS = ("requisition_id", "requisitionId", "req_id", "reqId", "job_id", "jobId", "id", "refNumber", "reference")
TITLE_KEYS = ("title", "name", "job_title", "jobTitle", "text", "position")
URL_KEYS = ("url", "absolute_url", "hostedUrl", "link", "job_url", "jobUrl", "href", "detail_url")
LOCATION_KEYS = ("location", "city", "locationsText", "location_name", "office")
DEPARTMENT_KEYS = ("department", "team", "function", "category")
POSTED_KEYS = ("posted_at", "postedAt", "datePosted", "published_at", "first_published", "created_at", "createdAt",
               "releasedDate", "PostedDate")
UPDATED_KEYS = ("updated_at", "updatedAt", "modified_at", "dateModified", "last_modified")
DESCRIPTION_KEYS = ("description", "content", "body", "descriptionHtml", "job_description")
TOTAL_KEYS = ("total", "totalCount", "total_count", "totalFound", "count", "hits")
CURSOR_KEYS = ("next_cursor", "nextCursor", "cursor", "next_page_token", "nextPageToken")
NEXT_KEYS = ("next", "next_url", "nextUrl", "next_page", "links.next")
PAGE_SIZE_PARAMS = ("per_page", "limit", "page_size", "pageSize", "size")
DESCRIPTION_SELECTORS = ("#description", ".description", ".job-description", "[itemprop=description]",
                         "#job-description", "article", "main")
SYNC_TOKEN_KEYS = ("sync_token", "syncToken", "next_sync_token", "deltaToken", "delta_token")


@dataclass
class Candidate:
    """A candidate configuration: method, pagination type and extraction parameters, plus its evidence."""

    method: str
    pagination_type: str
    parameters: dict[str, Any]
    source: str  # adapter, json_api, json_ld or html
    platform: str | None = None
    evidence: list[str] = field(default_factory=list)


def parse_html(body: bytes) -> Any | None:
    try:
        return lxml.html.fromstring(body)
    except (etree.ParserError, ValueError):
        return None


def find_json_endpoint(page_url: str, body: bytes) -> str | None:
    """A JSON listing endpoint that the page advertises (an alternate link or a ``data-jobs-api`` attribute)."""
    root = parse_html(body)
    if root is None:
        return None
    for link in root.xpath('//link[@rel="alternate"][@type="application/json"]/@href'):
        return urljoin(page_url, link)
    for value in root.xpath("//@data-jobs-api"):
        return urljoin(page_url, value)
    return None


def _items_path(data: Any, prefix: str = "") -> tuple[str, list[dict[str, Any]]] | None:
    """The path of the longest list of objects in a JSON document."""
    best: tuple[str, list[dict[str, Any]]] | None = None
    if isinstance(data, list) and data and all(isinstance(i, dict) for i in data):
        best = (prefix, data)
    if isinstance(data, dict):
        for key, value in data.items():
            found = _items_path(value, f"{prefix}.{key}" if prefix else key)
            if found and (best is None or len(found[1]) > len(best[1])):
                best = found
    return best


def _first_key(items: list[dict[str, Any]], keys: tuple[str, ...], *, share: float = 0.5) -> str | None:
    for key in keys:
        present = sum(1 for i in items if i.get(key) not in (None, "", [], {}))
        if present >= max(1, share * len(items)):
            return key
    return None


def _nested_text(items: list[dict[str, Any]], key: str) -> str:
    """A path to text for a key whose value may be an object (``location.name``) or a list."""
    value = next((i[key] for i in items if i.get(key) not in (None, "")), None)
    if isinstance(value, dict):
        for inner in ("name", "label", "city", "text"):
            if inner in value:
                return f"{key}.{inner}"
    if isinstance(value, list) and value and isinstance(value[0], dict):
        for inner in ("name", "label"):
            if inner in value[0]:
                return f"{key}.0.{inner}"
    return key


def json_fields(items: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Field mapping for JSON listing items, from common key names."""
    fields: dict[str, dict[str, Any]] = {}
    for name, keys in (("external_job_id", ID_KEYS), ("title", TITLE_KEYS), ("url", URL_KEYS),
                       ("location", LOCATION_KEYS), ("department", DEPARTMENT_KEYS), ("posted_at", POSTED_KEYS),
                       ("updated_at", UPDATED_KEYS), ("description", DESCRIPTION_KEYS)):
        key = _first_key(items, keys, share=0.95 if name == "external_job_id" else 0.5)
        if key is None:
            continue
        spec: dict[str, Any] = {"path": _nested_text(items, key) if name in ("location", "department") else key}
        sample = next((i[key] for i in items if i.get(key) not in (None, "")), None)
        if name in ("posted_at", "updated_at") and isinstance(sample, int | float):
            spec["transform"] = "epoch_ms" if sample > 10**11 else "epoch_s"
        fields[name] = spec
    return fields


def _path_value(data: Any, path: str) -> Any:
    current = data
    for part in path.split("."):
        if isinstance(current, dict) and part in current:
            current = current[part]
        else:
            return None
    return current


@dataclass
class JsonShape:
    items_path: str
    items: list[dict[str, Any]]
    total_path: str | None
    cursor_path: str | None
    next_path: str | None
    sync_token_path: str | None


def json_shape(data: Any) -> JsonShape | None:
    found = _items_path(data)
    if found is None:
        return None
    path, items = found
    top = data if isinstance(data, dict) else {}
    total = next((k for k in TOTAL_KEYS if isinstance(top.get(k), int)), None)
    cursor = next((k for k in CURSOR_KEYS if k in top), None)
    nxt = next((k for k in NEXT_KEYS if isinstance(_path_value(top, k), str)), None)
    sync = next((k for k in SYNC_TOKEN_KEYS if k in top), None)
    return JsonShape(path, items, total, cursor, nxt, sync)


def html_candidate(page_url: str, body: bytes) -> dict[str, Any] | None:
    """Listing parameters for a page of repeated job elements: the largest group of elements with the same tag
    and class that each hold a link."""
    root = parse_html(body)
    if root is None:
        return None
    groups: Counter[tuple[str, str]] = Counter()
    for element in root.iter():
        if not isinstance(element.tag, str) or element.tag in ("a", "html", "body", "head", "nav", "script"):
            continue
        classes = (element.get("class") or "").split()
        if not classes or not element.xpath(".//a[@href]"):
            continue
        groups[(element.tag, classes[0])] += 1
    candidates = [(n, key) for key, n in groups.items() if n >= 2]
    if not candidates:
        return None
    _, (tag, cls) = max(candidates)
    selector = f"{tag}.{cls}"
    sample = root.cssselect(selector)
    first = sample[0]
    link = first.xpath(".//a[@href]")[0]
    link_css = f"a.{link.get('class').split()[0]}" if link.get("class") else "a"
    fields: dict[str, Any] = {"title": {"css": link_css}, "url": {"css": link_css, "attr": "href"}}
    for attribute in first.attrib:
        if attribute.startswith("data-") and all(e.get(attribute) for e in sample):
            values = [e.get(attribute) for e in sample]
            if len(set(values)) == len(values):
                fields["external_job_id"] = {"attr": attribute}
                break
    for child in first.iter():
        child_classes = " ".join((child.get("class") or "").split())
        if child is not first and re.search(r"location|where|city|meta", child_classes):
            fields["location"] = {"css": f"{child.tag}.{child_classes.split()[0]}"}
            break
    dated = first.xpath(".//time[@datetime]")
    if dated:  # a machine-readable date on the listing: a posting date, or a modification date by its class
        time_classes = (dated[0].get("class") or "").split()
        name = "updated_at" if re.search(r"updat|modif", " ".join(time_classes)) else "posted_at"
        fields[name] = {"css": f"time.{time_classes[0]}" if time_classes else "time", "attr": "datetime"}
    parameters: dict[str, Any] = {"listing": {"url": urlsplit(page_url).path or "/", "format": "html",
                                              "item_selector": selector, "fields": fields}}
    if root.cssselect("#total"):
        parameters["listing"]["total_selector"] = "#total"
    if root.cssselect("a[rel=next]"):
        parameters["pagination"] = {"type": "next_link", "next_link_selector": "a[rel=next]"}
    else:
        parameters["pagination"] = {"type": "none"}
    return parameters


def json_ld_candidate(page_url: str, body: bytes) -> dict[str, Any] | None:
    root = parse_html(body)
    if root is None:
        return None
    postings = json_ld_postings(root)
    if not postings:
        return None
    fields: dict[str, Any] = {"title": {"path": "title"}, "url": {"path": "url"}}
    if all(isinstance(p.get("identifier"), dict) and p["identifier"].get("value") for p in postings):
        fields["external_job_id"] = {"path": "identifier.value"}
    for name, path in (("posted_at", "datePosted"), ("expires_at", "validThrough"),
                       ("location", "jobLocation.address.addressLocality"), ("description", "description"),
                       ("employment_type", "employmentType")):
        if any(_path_value(p, path) not in (None, "") for p in postings):
            fields[name] = {"path": path}
    parameters: dict[str, Any] = {"listing": {"url": urlsplit(page_url).path or "/", "format": "json_ld",
                                              "fields": fields},
                                  "description": {"source": "listing" if "description" in fields else "page"}}
    parameters["pagination"] = ({"type": "next_link", "next_link_selector": "a[rel=next]"}
                                if root.cssselect("a[rel=next]") else {"type": "none"})
    return parameters


def description_selector(body: bytes) -> str | None:
    """The first common description container present on a detail page."""
    root = parse_html(body)
    if root is None:
        return None
    for selector in DESCRIPTION_SELECTORS:
        found = root.cssselect(selector)
        if found and len(" ".join(found[0].itertext()).strip()) >= 40:
            return selector
    return None


def needs_browser(body: bytes) -> bool:
    """A page that renders its listings with JavaScript: scripts, and no job content in the markup."""
    root = parse_html(body)
    if root is None:
        return False
    scripts = root.xpath("//script[@src or string-length(normalize-space(text())) > 0]")
    links = root.xpath("//a[@href]")
    return bool(scripts) and len(links) < 3 and not json_ld_postings(root)


def sample_identities(items: list[dict[str, Any]]) -> list[str]:
    out = []
    for item in items:
        for key in ("external_job_id", "platform_job_id", "url"):
            if item.get(key):
                out.append(f"{key}:{item[key]}")
                break
    return out


def decode_json(body: bytes) -> Any | None:
    try:
        return json.loads(body)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None
