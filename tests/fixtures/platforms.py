"""Platform-shaped responses for the synthetic site (design.md, Testing strategy; Requirement 19.3).

Each platform has three variants that differ in layout, pagination, identifiers or response format. The shapes
follow the platforms' documented formats (Greenhouse Job Board API, Lever Postings API, SmartRecruiters Posting
API) or the undocumented endpoints that their career pages use (Workday, Oracle Recruiting). They are fixtures:
no request ever goes to a real platform.
"""

from __future__ import annotations

import hashlib
import html
import json
import re
import uuid
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qs, unquote

if TYPE_CHECKING:
    from tests.fixtures.synthetic_site import Site, SyntheticJob

PLATFORMS = ("greenhouse", "lever", "smartrecruiters", "workday", "oracle_recruiting", "generic_json",
             "generic_html", "json_ld")
VARIANTS = ("a", "b", "c")
Response = tuple[int, dict[str, str], bytes, str]


def platform_id(job: SyntheticJob) -> int:
    return int(hashlib.sha1(job.id.encode()).hexdigest()[:8], 16)


def _json(payload: Any) -> Response:
    return 200, {}, json.dumps(payload).encode(), "application/json"


def _page(body: str) -> Response:
    return 200, {}, f"<html><body>{body}</body></html>".encode(), "text/html; charset=utf-8"


def _city(job: SyntheticJob) -> str:
    return job.location.split(",")[0].strip()


def career_page(site: Site, base: str) -> Response:
    """The company's career page: it names its platform the way real pages do (an embed script or links)."""
    opts = site.platform_options
    marker = {
        "greenhouse": f'<div id="grnhse_app"></div><script src="https://boards.greenhouse.io/embed/job_board/js'
                      f'?for={opts.get("board", "acme")}"></script>',
        "lever": f'<a href="https://jobs.lever.co/{opts.get("site", "acme")}">Open roles</a>',
        "smartrecruiters": f'<a href="https://jobs.smartrecruiters.com/{opts.get("company", "Acme")}">Open roles</a>',
        "workday": f'<a href="https://{opts.get("tenant", "acme")}.wd1.myworkdayjobs.com/'
                   f'{opts.get("site", "External")}">Search jobs</a>',
        "oracle_recruiting": f'<a href="{base}/hcmUI/CandidateExperience/en/sites/{opts.get("site", "CX_1")}'
                             f'/requisitions">Search jobs</a>',
    }.get(site.platform or "", "")
    return _page(f"<header>Careers at Acme</header>{marker}<p>We are hiring.</p>")


def respond(site: Site, base: str, method: str, path: str, query: dict[str, str], body: bytes) -> Response | None:
    handler = {"greenhouse": _greenhouse, "lever": _lever, "smartrecruiters": _smartrecruiters,
               "workday": _workday, "oracle_recruiting": _oracle}.get(site.platform or "")
    if handler is None:
        return None
    return handler(site, base, method, path, query, body)


# --------------------------------------------------------------------------- Greenhouse Job Board API

def _gh_job(site: Site, job: SyntheticJob, base: str, content: bool) -> dict[str, Any]:
    board = site.platform_options.get("board", "acme")
    variant = site.variant
    row: dict[str, Any] = {
        "id": platform_id(job), "internal_job_id": platform_id(job) // 10, "title": job.title,
        "updated_at": (job.updated_at or job.posted_at).isoformat(), "first_published": job.posted_at.isoformat(),
        "requisition_id": None if variant == "b" else job.id,
        "absolute_url": f"{base}/{board}/jobs/{platform_id(job)}",
        "location": {"name": job.location},
        "departments": [] if variant == "b" else [{"id": 1, "name": job.department}],
        "offices": [{"id": 2, "name": _city(job)}], "metadata": None,
    }
    if content:
        row["content"] = html.escape(job.body() + ("<p>R&amp;D &copy; Acme</p>" if variant == "c" else ""))
    return row


def _greenhouse(site: Site, base: str, method: str, path: str, query: dict[str, str], body: bytes) -> Response | None:
    match = re.fullmatch(r"/v1/boards/([\w-]+)/jobs(?:/(\d+))?", path)
    if not match or match.group(1) != site.platform_options.get("board", "acme"):
        return None
    if match.group(2):
        job = next((j for j in site.jobs if platform_id(j) == int(match.group(2))), None)
        return _json(_gh_job(site, job, base, True)) if job else (404, {}, b"not found", "text/plain")
    jobs = [_gh_job(site, j, base, query.get("content") == "true") for j in site.jobs]
    return _json({"jobs": jobs, "meta": {"total": len(jobs)}})


# --------------------------------------------------------------------------- Lever Postings API

def _lever(site: Site, base: str, method: str, path: str, query: dict[str, str], body: bytes) -> Response | None:
    match = re.fullmatch(r"/v0/postings/([\w-]+)", path)
    if not match or match.group(1) != site.platform_options.get("site", "acme"):
        return None
    skip = int(query.get("skip", 0))
    limit = int(query.get("limit", 10_000))
    rows = []
    for job in site.jobs[skip:skip + limit]:
        posting = str(uuid.uuid5(uuid.NAMESPACE_URL, job.id))
        categories: dict[str, Any] = {"location": job.location, "team": job.department, "commitment": "Full-time"}
        if site.variant != "c":
            categories["department"] = job.department
        rows.append({"id": posting, "text": job.title, "categories": categories,
                     "createdAt": int(job.posted_at.timestamp() * 1000),
                     "description": f"<div>{job.body()}</div>", "descriptionPlain": re.sub("<[^>]+>", " ", job.body()),
                     "lists": [], "additional": "", "country": "IN",
                     "hostedUrl": f"{base}/{site.platform_options.get('site', 'acme')}/{posting}",
                     "applyUrl": f"{base}/{site.platform_options.get('site', 'acme')}/{posting}/apply"})
    return _json(rows)


# --------------------------------------------------------------------------- SmartRecruiters Posting API

def _smartrecruiters(site: Site, base: str, method: str, path: str, query: dict[str, str],
                     body: bytes) -> Response | None:
    company = site.platform_options.get("company", "Acme")
    match = re.fullmatch(rf"/v1/companies/{re.escape(company)}/postings(?:/([\w-]+))?", path)
    if not match:
        return None
    if match.group(1):
        job = next((j for j in site.jobs if str(platform_id(j)) == match.group(1)), None)
        if job is None:
            return 404, {}, b"not found", "text/plain"
        return _json({"id": str(platform_id(job)), "name": job.title, "jobAd": {"sections": {
            "companyDescription": {"title": "About us", "text": "<p>Acme builds things.</p>"},
            "jobDescription": {"title": "Job Description", "text": job.body()},
            "qualifications": {"title": "Qualifications", "text": "<p>See above.</p>"}}}})
    offset, limit = int(query.get("offset", 0)), int(query.get("limit", 10))
    content = []
    for job in site.jobs[offset:offset + limit]:
        row: dict[str, Any] = {
            "id": str(platform_id(job)), "uuid": str(uuid.uuid5(uuid.NAMESPACE_DNS, job.id)), "name": job.title,
            "releasedDate": job.posted_at.isoformat().replace("+00:00", "Z"),
            "location": {"city": _city(job), "region": job.location.split(",")[1].strip(), "country": "in",
                         "remote": False},
            "department": {"id": "d1", "label": job.department},
            "ref": f"{base}/v1/companies/{company}/postings/{platform_id(job)}", "company": {"identifier": company}}
        if site.variant != "c":
            row["refNumber"] = job.id
        content.append(row)
    return _json({"offset": offset, "limit": limit, "totalFound": len(site.jobs), "content": content})


# --------------------------------------------------------------------------- Workday (undocumented CXS)

def _slug(job: SyntheticJob) -> str:
    return f"/job/{_city(job)}/{re.sub(r'[^A-Za-z0-9]+', '-', job.title).strip('-')}_{job.id}"


def _workday(site: Site, base: str, method: str, path: str, query: dict[str, str], body: bytes) -> Response | None:
    tenant, name = site.platform_options.get("tenant", "acme"), site.platform_options.get("site", "External")
    prefix = f"/wday/cxs/{tenant}/{name}"
    if path == f"{prefix}/jobs" and method == "POST":
        request = json.loads(body or b"{}")
        offset, limit = int(request.get("offset", 0)), min(int(request.get("limit", 20)), 20)
        postings = []
        for job in site.jobs[offset:offset + limit]:
            row: dict[str, Any] = {"title": job.title, "externalPath": _slug(job), "locationsText": job.location,
                                   "postedOn": "Posted 3 Days Ago"}
            row["bulletFields"] = [] if site.variant == "c" else [job.id]
            postings.append(row)
        return _json({"total": len(site.jobs), "jobPostings": postings, "facets": []})
    if path.startswith(f"{prefix}/job/") and method == "GET":
        suffix = path.removeprefix(prefix)
        job = next((j for j in site.jobs if _slug(j) == suffix), None)
        if job is None:
            return 404, {}, b"not found", "text/plain"
        return _json({"jobPostingInfo": {"id": job.id, "title": job.title, "jobDescription": job.body(),
                                         "location": job.location, "jobReqId": job.id,
                                         "externalUrl": f"{base}/{name}{_slug(job)}"}})
    return None


# --------------------------------------------------------------------------- Oracle Recruiting (internal-only API)

def _finder(value: str) -> dict[str, str]:
    name, _, rest = unquote(value).partition(";")
    out = {"_name": name}
    for part in re.split(r",(?=\w+=)", rest):
        key, _, val = part.partition("=")
        out[key] = val
    return out


def _oracle(site: Site, base: str, method: str, path: str, query: dict[str, str], body: bytes) -> Response | None:
    number = site.platform_options.get("site", "CX_1")
    if path == "/hcmRestApi/resources/latest/recruitingCEJobRequisitions":
        finder = _finder(query.get("finder", ""))
        if finder.get("_name") != "findReqs" or finder.get("siteNumber") != number:
            return 400, {}, b"bad finder", "text/plain"
        offset, limit = int(finder.get("offset", 0)), int(finder.get("limit", 25))
        rows = []
        for job in site.jobs[offset:offset + limit]:
            row: dict[str, Any] = {"Id": str(platform_id(job)), "Title": job.title, "PrimaryLocation": job.location,
                                   "ShortDescriptionStr": job.title, "Organization": job.department}
            if site.variant != "c":
                row["PostedDate"] = job.posted_at.date().isoformat()
            else:
                row["secondaryLocations"] = [{"Name": "Remote"}]
            rows.append(row)
        return _json({"items": [{"SearchId": 1, "TotalJobsCount": len(site.jobs), "requisitionList": rows}],
                      "count": 1, "hasMore": False})
    if path == "/hcmRestApi/resources/latest/recruitingCEJobRequisitionDetails":
        finder = _finder(query.get("finder", ""))
        wanted = finder.get("Id", "").strip('"')
        job = next((j for j in site.jobs if str(platform_id(j)) == wanted), None)
        if job is None or finder.get("siteNumber") != number:
            return _json({"items": [], "count": 0})
        return _json({"items": [{"Id": wanted, "Title": job.title, "ExternalDescriptionStr": job.body()}], "count": 1})
    return None


# --------------------------------------------------------------------------- generic HTML layouts and JSON-LD

def html_listing(site: Site, items: list[SyntheticJob], page: int, more: bool, total: int) -> Response:
    """Three generic HTML layouts: a list (a), a table (b) and cards without identifiers (c)."""
    nxt = f'<a rel="next" href="/careers?page={page + 1}">Next</a>' if more else ""
    total_html = f'<span id="total">{total}</span>' if site.include_total else ""
    if site.variant == "b":
        rows = "".join(f'<tr class="posting" data-req="{j.id}"><td><a class="job-link" href="/jobs/{j.id}">'
                       f'{html.escape(j.title)}</a></td><td class="where">{html.escape(j.location)}</td></tr>'
                       for j in items)
        return _page(f"{total_html}<table><tbody>{rows}</tbody></table>{nxt}")
    if site.variant == "plain":  # no classes on the listing elements: generic inference finds nothing
        lis = "".join(f'<li><a href="/jobs/{j.id}">{html.escape(j.title)}</a> <em>{html.escape(j.location)}</em></li>'
                      for j in items)
        return _page(f'<ul class="plain">{lis}</ul>')
    if site.variant == "c":
        cards = "".join(f'<div class="card"><h3><a href="/jobs/{j.id}">{html.escape(j.title)}</a></h3>'
                        f'<p class="meta">{html.escape(j.location)}</p></div>' for j in items)
        return _page(f"{total_html}<section class='openings'>{cards}</section>{nxt}")
    lis = "".join(f'<li class="job" data-id="{j.id}"><a class="title" href="/jobs/{j.id}">{html.escape(j.title)}</a>'
                  f'<span class="location">{html.escape(j.location)}</span></li>' for j in items)
    return _page(f"{total_html}<ul>{lis}</ul>{nxt}")


def json_ld_listing(site: Site, items: list[SyntheticJob], page: int, more: bool, base: str) -> Response:
    """JobPosting objects in JSON-LD: one block per job (a), one ItemList (b), or an @graph (c)."""
    def posting(job: SyntheticJob) -> dict[str, Any]:
        return {"@context": "https://schema.org", "@type": "JobPosting", "title": job.title,
                "identifier": {"@type": "PropertyValue", "name": "Acme", "value": job.id},
                "datePosted": job.posted_at.isoformat(), "url": f"{base}/jobs/{job.id}",
                "jobLocation": {"@type": "Place", "address": {"@type": "PostalAddress",
                                                             "addressLocality": _city(job)}},
                "description": job.body()}

    if site.variant == "b":
        blocks = [{"@context": "https://schema.org", "@type": "ItemList",
                   "itemListElement": [{"@type": "ListItem", "position": n + 1, "item": posting(j)}
                                       for n, j in enumerate(items)]}]
    elif site.variant == "c":
        blocks = [{"@context": "https://schema.org", "@graph": [posting(j) for j in items]}]
    else:
        blocks = [posting(j) for j in items]
    scripts = "".join(f'<script type="application/ld+json">{json.dumps(b)}</script>' for b in blocks)
    nxt = f'<a rel="next" href="/careers?page={page + 1}">Next</a>' if more else ""
    return _page(f"{scripts}<h1>Careers</h1>{nxt}")


def parse_query(raw: str) -> dict[str, str]:
    return {k: v[0] for k, v in parse_qs(raw).items()}
