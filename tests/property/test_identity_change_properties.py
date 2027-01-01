"""Feature: job-monitoring-framework, Properties 37 and 41.
Property 37 (stable identity and key priority) validates Requirements 22.1, 22.2 and 22.4.
Property 41 (normalization invariance) validates Requirements 23.3 and 23.4.
"""

from __future__ import annotations

import string
import uuid
from typing import Any

from hypothesis import assume, given
from hypothesis import strategies as st

from app.intelligence.fingerprints import (
    description_hash,
    identity_fingerprint,
    listing_hash,
    normalize_description,
)
from app.intelligence.identity import Membership, match

COMPANY = uuid.UUID("00000000-0000-4000-8000-000000000001")
FIELDS = ["title", "location", "department"]
PRIORITY = ("req_id", "platform_id", "canonical_url", "apply_url", "fingerprint")

# --------------------------------------------------------------------------- Property 37

_word = st.text(alphabet=string.ascii_letters + string.digits, min_size=1, max_size=8)
_phrase = st.lists(_word, min_size=1, max_size=4).map(" ".join)


@st.composite
def _listing(draw: Any, n: int, identifiers: frozenset[str]) -> dict[str, Any]:
    item: dict[str, Any] = {"title": f"Role {n} " + draw(_phrase), "location": draw(_phrase),
                            "department": draw(_phrase)}
    if "req_id" in identifiers:
        item["external_job_id"] = f"R-{n}"
    if "platform_id" in identifiers:
        item["platform_job_id"] = f"P-{n}"
    if "canonical_url" in identifiers:
        item["url"] = f"https://careers.example/jobs/{n}?utm_source=" + draw(_word)
    if "apply_url" in identifiers:
        item["apply_url"] = f"https://apply.example/{n}?gclid=" + draw(_word)
    return item


def _remember(obs: Any, job_id: uuid.UUID, member_id: uuid.UUID, description: str) -> Membership:
    """The membership the fenced commit would store for this observation."""
    return Membership(member_id, job_id, obs.keys.get("req_id"), obs.keys.get("canonical_url"),
                      obs.keys.get("apply_url"), obs.fingerprint, obs.listing_hash,
                      description_hash(normalize_description(description)), "active", None, "active", None, None)


_identifier_sets = st.frozensets(st.sampled_from(PRIORITY[:-1]))


@given(identifiers=_identifier_sets, data=st.data(), scans=st.integers(2, 5), others=st.integers(0, 4))
def test_a_job_keeps_one_uuid_and_matches_by_its_strongest_key(identifiers: frozenset[str], data: Any, scans: int,
                                                                others: int) -> None:
    """Rescans with stable identifiers and changing descriptions always map to the same job."""
    def scan(items: list[dict[str, Any]], memberships: list[Membership],
             keys: dict[tuple[str, str], uuid.UUID]) -> Any:
        return match([(1, item) for item in items], memberships, keys, company_id=COMPANY, fingerprint_fields=FIELDS,
                     url_allowlist=[], denylist=["utm_*", "gclid"], platform="acme")

    target = data.draw(_listing(0, identifiers))
    noise = [data.draw(_listing(n, frozenset({"req_id", "canonical_url"}))) for n in range(1, others + 1)]
    first = scan([target, *noise], [], {})
    obs = first.observations[0]
    assert obs.status == "new"
    job_id, member_id = uuid.uuid4(), uuid.uuid4()
    memberships = [_remember(obs, job_id, member_id, "first description")]
    keys = {(ns, value): job_id for ns, value in obs.keys.items()}
    expected = next(p for p in PRIORITY if p in identifiers) if identifiers else "fingerprint"
    for round_ in range(scans):
        item = dict(target, description=data.draw(st.text(max_size=40)))
        if identifiers:  # with reliable keys, title and location may change without changing the identity
            item["title"] = data.draw(st.sampled_from([target["title"], target["title"] + " (Senior)"]))
        order = data.draw(st.permutations([item, *noise]))
        result = scan(list(order), memberships, keys)
        found = next(o for o in result.observations if o.item is item)
        assert found.status == "matched", (round_, found.status, found.evidence)
        assert found.membership is not None and found.membership.job_id == job_id
        assert found.matching_method == expected
        same = identity_fingerprint(COMPANY, item, FIELDS)
        assert same == identity_fingerprint(COMPANY, dict(item, description="something else entirely"), FIELDS)


@given(identifiers=_identifier_sets, data=st.data())
def test_description_never_changes_the_identity_fingerprint(identifiers: frozenset[str], data: Any) -> None:
    item = data.draw(_listing(7, identifiers))
    a, b = data.draw(st.text(max_size=200)), data.draw(st.text(max_size=200))
    assert identity_fingerprint(COMPANY, dict(item, description=a), FIELDS + ["description"]) == \
        identity_fingerprint(COMPANY, dict(item, description=b), FIELDS + ["description"])
    assert listing_hash(dict(item, description=a)) == listing_hash(dict(item, description=b))


# --------------------------------------------------------------------------- Property 41

BOILERPLATE = ["Equal opportunity employer statement", "re:Applications? reviewed on a rolling basis[.!]?"]
_STOP = {"posted", "updated", "published", "today", "yesterday", "just", "now", "applicant", "applicants",
         "application", "applications", "view", "views", "be", "among", "the", "first", "ago"}
_token = st.text(alphabet=string.ascii_letters + string.digits + ",.:;%$-/()", min_size=1, max_size=10).filter(
    lambda w: w.casefold().strip(",.:;%$-/()") not in _STOP)
_content = st.lists(st.lists(_token, min_size=1, max_size=8), min_size=1, max_size=8)
_blocks = ("p", "div", "h2", "h3", "section", "li")
_spaces = st.sampled_from([" ", "  ", "\n", " \t ", "&nbsp;", "\n    ", " \r\n "])
_noise = st.sampled_from(["<!-- tracking -->", "<script>var t = 1;</script>", "<style>p {color: red}</style>",
                          "<p>Equal opportunity employer statement</p>", "<div>Posted 3 days ago</div>",
                          "<p>Applications reviewed on a rolling basis.</p>", "<span>1,204 applicants</span>",
                          "<nav>Home | Jobs</nav>", ""])


@st.composite
def _render(draw: Any, lines: list[list[str]], structure: list[str]) -> str:
    """One formatting of the same content: inline wrappers, attributes, whitespace and noise vary."""
    out: list[str] = [draw(_noise)]
    for words, block in zip(lines, structure, strict=True):
        inner = []
        for word in words:
            wrapper = draw(st.sampled_from(["", "b", "i", "em", "strong", "span", "a"]))
            if wrapper:
                attrs = draw(st.sampled_from(["", ' class="x"', ' style="font-weight:bold"', ' data-k="1"']))
                word = f"<{wrapper}{attrs}>{word}</{wrapper}>"
            inner.append(word + draw(_spaces))
        body = draw(_spaces) + "".join(inner)
        element = f"<{block}>{body}</{block}>"
        out.append(f"<ul>{element}</ul>" if block == "li" else element)
        out.append(draw(_noise) + draw(_spaces))
    return f"<div class=\"{draw(st.sampled_from(['job', 'posting', 'd']))}\">{''.join(out)}</div>"


def _digest(markup: str) -> str:
    return description_hash(normalize_description(markup, BOILERPLATE))


@given(lines=_content, data=st.data())
def test_formatting_whitespace_and_boilerplate_do_not_change_the_hash(lines: list[list[str]], data: Any) -> None:
    structure = [data.draw(st.sampled_from(_blocks)) for _ in lines]
    first = data.draw(_render(lines, structure))
    second = data.draw(_render(lines, structure))
    assert _digest(first) == _digest(second), (normalize_description(first, BOILERPLATE),
                                               normalize_description(second, BOILERPLATE))


@given(lines=_content, data=st.data())
def test_any_content_change_changes_the_hash(lines: list[list[str]], data: Any) -> None:
    structure = [data.draw(st.sampled_from(_blocks)) for _ in lines]
    row = data.draw(st.integers(0, len(lines) - 1))
    column = data.draw(st.integers(0, len(lines[row]) - 1))
    replacement = data.draw(_token)
    assume(replacement != lines[row][column])
    changed = [list(words) for words in lines]
    changed[row][column] = replacement
    before = data.draw(_render(lines, structure))
    after = data.draw(_render(changed, structure))
    assert _digest(before) != _digest(after)
