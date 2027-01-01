"""Content normalization and fingerprints (design.md section 9, Requirements 22.4, 23.3, 23.4).

Separate fingerprints exist for job identity, listing content, description content and listing
pages. The full description is never part of the identity.
"""

from __future__ import annotations

import hashlib
import json
import re
import unicodedata
import uuid
from collections.abc import Iterable
from datetime import UTC, datetime
from typing import Any

from bs4 import BeautifulSoup, Comment

# Content-bearing listing fields. Two kinds of field are deliberately absent, so that neither creates a
# raw snapshot or an LLM call without a content change (Requirements 30.3 and 34.6):
# * ``updated_at`` is a modification signal compared with ``source_jobs.source_updated_at`` (design.md
#   section 9, signal 1);
# * ``url`` and ``apply_url`` are identity keys, compared with the membership's stored URLs; a changed URL
#   updates the membership and adds a key, and the old key stays (design.md section 9).
LISTING_HASH_FIELDS = ("title", "location", "department", "business_unit", "employment_type", "posted_at",
                       "version", "expires_at")

_WS = re.compile(r"[ \t\f\v\u00a0\u2000-\u200b\u3000]+")
_BLANK_LINES = re.compile(r"\n{2,}")
_SOURCE_WS = re.compile(r"\s+")
# Volatile fragments never span lines: "[^\S\n]" is whitespace other than a line break.
_VOLATILE = [
    re.compile(r"(?i)\b(posted|updated|published)[^\S\n]+(today|yesterday|just[^\S\n]+now|"
               r"\d+\+?[^\S\n]+(minute|hour|day|week|month)s?[^\S\n]+ago)\b"),
    re.compile(r"(?i)\b\d[\d,]*\+?[^\S\n]+(applicants?|applications?|views?)\b"),
    re.compile(r"(?i)\bbe[^\S\n]+among[^\S\n]+the[^\S\n]+first[^\S\n]+\d+[^\S\n]+applicants\b"),
]
_BLOCK_TAGS = ("p", "div", "section", "article", "br", "tr", "table", "header", "footer", "h1", "h2", "h3", "h4", "h5",
               "h6", "ul", "ol")


def sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def clean_text(value: str | None) -> str:
    """NFKC, no control characters (PostgreSQL rejects NUL), collapsed spaces."""
    if not value:
        return ""
    value = unicodedata.normalize("NFKC", value)
    value = "".join(ch for ch in value if ch in "\n\t" or unicodedata.category(ch)[0] != "C")
    lines = [_WS.sub(" ", line).strip() for line in value.split("\n")]
    return _BLANK_LINES.sub("\n", "\n".join(line for line in lines if line)).strip()


def html_to_text(markup: str) -> str:
    """Readable text that keeps list items and headings as separate lines.

    Whitespace inside text nodes, including line breaks in the HTML source, renders as one space, so
    reflowed markup produces the same text; only block elements start new lines.
    """
    soup = BeautifulSoup(markup, "lxml")
    for tag in soup(["script", "style", "noscript", "template", "iframe", "svg", "nav"]):
        tag.decompose()
    for comment in soup.find_all(string=lambda node: isinstance(node, Comment)):
        comment.extract()
    for node in list(soup.find_all(string=True)):
        collapsed = _SOURCE_WS.sub(" ", str(node))
        if collapsed != node:
            node.replace_with(collapsed)
    for li in soup.find_all("li"):
        li.insert_before("\n- ")
        li.insert_after("\n")
    for tag in soup.find_all(_BLOCK_TAGS):
        tag.insert_before("\n")
        tag.insert_after("\n")
    return clean_text(soup.get_text(""))


def _boilerplate_patterns(patterns: Iterable[str]) -> list[re.Pattern[str]]:
    compiled = []
    for pattern in patterns:
        if pattern.startswith("re:"):
            compiled.append(re.compile(pattern[3:], re.IGNORECASE))
        elif pattern:
            compiled.append(re.compile(re.escape(pattern), re.IGNORECASE))
    return compiled


def normalize_description(markup: str | None, boilerplate: Iterable[str] = ()) -> str:
    """Normalized description text used for hashing and for the LLM (Requirement 23.3)."""
    text = html_to_text(markup or "") if markup and "<" in markup else clean_text(markup)
    for pattern in [*_boilerplate_patterns(boilerplate), *_VOLATILE]:
        text = pattern.sub(" ", text)
    return clean_text(text)


def description_hash(normalized: str) -> str:
    return sha256(normalized)


def normalize_field(value: Any) -> str:
    return clean_text(str(value)).casefold() if value not in (None, "") else ""


def listing_hash(item: dict[str, Any]) -> str:
    """Hash of the stable listing fields. A change means the listing itself changed."""
    core = {name: normalize_field(item.get(name)) for name in LISTING_HASH_FIELDS if item.get(name) not in (None, "")}
    return sha256(json.dumps(core, sort_keys=True))


def content_hash(description_digest: str, item: dict[str, Any]) -> str:
    """Raw snapshot hash: the normalized description and the key listing fields together."""
    return sha256(f"{description_digest}|{listing_hash(item)}")


def identity_fingerprint(company_id: uuid.UUID, item: dict[str, Any], fields: Iterable[str]) -> str:
    """Composite identity from stable attributes only (Requirement 22.3). Never unique."""
    parts = [str(company_id)] + [f"{name}={normalize_field(item.get(name))}" for name in fields
                                 if name != "description"]
    return sha256("|".join(parts))


def parse_timestamp(value: Any) -> datetime | None:
    """An ISO 8601 date or timestamp from a listing, as an aware datetime (UTC when no offset is given).

    Anything that does not parse returns None, so a malformed website value can never break a commit.
    """
    if value in (None, ""):
        return None
    if isinstance(value, datetime):
        parsed = value
    else:
        text_value = str(value).strip()
        if text_value.endswith(("Z", "z")):
            text_value = text_value[:-1] + "+00:00"
        try:
            parsed = datetime.fromisoformat(text_value)
        except ValueError:
            return None
    if not 1970 <= parsed.year <= 9999:
        return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)
