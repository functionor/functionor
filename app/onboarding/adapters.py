"""Platform_Adapters (design.md section 8 and Platform research; Requirements 19.1 to 19.5).

An adapter turns per-Source options (board token, site, company, tenant, API base, page size) into an
extraction-parameter template in the engine's declarative form. The template lies under the Source's own
parameters, so company-specific behaviour always comes from the Source (Requirement 19.2), and detection reads
the signatures that career pages carry (embed scripts, links, URL patterns).

Documented platforms: Greenhouse Job Board API, Lever Postings API and SmartRecruiters Posting API. Workday and
Oracle Recruiting rely on endpoints that are undocumented or documented as internal-only; their adapters stay
disabled for a Source until an administrator records authorization for that Source (Requirement 19.5).
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit


class AdapterError(ValueError):
    pass


@dataclass(frozen=True)
class Detection:
    adapter: str
    options: dict[str, Any]
    evidence: str


@dataclass(frozen=True)
class AdapterInfo:
    name: str
    platform: str  # career_sources.recruitment_platform
    documented: bool
    method: str  # the extraction method of the template
    reference: str  # where the format is described


def origin(url: str) -> str:
    parts = urlsplit(url)
    return f"{parts.scheme}://{parts.netloc}"


def api_base(official: str, page_url: str, fixture: bool) -> str:
    """The platform's API host, or the page's own origin for a fixture host (tests and local development serve
    platform-shaped responses from the same synthetic host)."""
    return origin(page_url) if fixture else official


class Adapter:
    info: AdapterInfo
    patterns: tuple[str, ...] = ()
    option_name = "board"
    official_api = ""

    def detect(self, page_url: str, text: str, *, fixture: bool) -> Detection | None:
        for pattern in self.patterns:
            match = re.search(pattern, page_url + "\n" + text, re.IGNORECASE)
            if match:
                options = {**self.options_from(match), "api_base": api_base(self.official_api, page_url, fixture)}
                return Detection(self.info.name, options, f"signature {pattern!r}: {match.group(0)[:120]}")
        return None

    def options_from(self, match: re.Match[str]) -> dict[str, Any]:
        return {self.option_name: match.group(1)}

    def required(self, options: dict[str, Any], *names: str) -> list[str]:
        missing = [n for n in names if not options.get(n)]
        if missing:
            raise AdapterError(f"{self.info.name} adapter needs options {missing}")
        return [str(options[n]).rstrip("/") if n == "api_base" else str(options[n]) for n in names]

    def template(self, options: dict[str, Any]) -> dict[str, Any]:
        raise NotImplementedError

    def strategy(self) -> int:
        """The scanning strategy without verified sorting: every adapter starts as Type 3."""
        return 3


class Greenhouse(Adapter):
    info = AdapterInfo("greenhouse", "greenhouse", True, "public_api", "https://docs.greenhouse.io/job-board.html")
    patterns = (r"greenhouse\.io/embed/job_board/js\?for=([\w-]+)", r"(?:job-)?boards\.greenhouse\.io/([\w-]+)")
    official_api = "https://boards-api.greenhouse.io"

    def template(self, options: dict[str, Any]) -> dict[str, Any]:
        api, board = self.required(options, "api_base", "board")
        return {
            "listing": {"url": f"{api}/v1/boards/{board}/jobs", "format": "json", "query": {"content": "true"},
                        "items_path": "jobs", "total_path": "meta.total",
                        "fields": {"platform_job_id": {"path": "id"}, "external_job_id": {"path": "requisition_id"},
                                   "title": {"path": "title"}, "url": {"path": "absolute_url"},
                                   "location": {"path": "location.name"}, "department": {"path": "departments.0.name"},
                                   "updated_at": {"path": "updated_at"}, "posted_at": {"path": "first_published"},
                                   "description": {"path": "content", "transform": "html_unescape"}}},
            "pagination": {"type": "none"},  # the board lists every published post in one response
            "description": {"source": "listing"},
            "identity": {"platform": "greenhouse"},
        }


class Lever(Adapter):
    info = AdapterInfo("lever", "lever", True, "public_api", "https://github.com/lever/postings-api")
    patterns = (r"jobs\.(?:eu\.)?lever\.co/([\w-]+)",)
    official_api = "https://api.lever.co"
    option_name = "site"

    def detect(self, page_url: str, text: str, *, fixture: bool) -> Detection | None:
        found = super().detect(page_url, text, fixture=fixture)
        if found and "jobs.eu.lever.co" in (page_url + text) and not fixture:  # EU accounts use the EU API host
            found.options["api_base"] = "https://api.eu.lever.co"
        return found

    def template(self, options: dict[str, Any]) -> dict[str, Any]:
        api, site = self.required(options, "api_base", "site")
        return {
            "listing": {"url": f"{api}/v0/postings/{site}", "format": "json", "query": {"mode": "json"},
                        "items_path": "",
                        "fields": {"platform_job_id": {"path": "id"}, "title": {"path": "text"},
                                   "url": {"path": "hostedUrl"}, "apply_url": {"path": "applyUrl"},
                                   "location": {"path": "categories.location"},
                                   "department": {"path": "categories.team"},
                                   "posted_at": {"path": "createdAt", "transform": "epoch_ms"},
                                   "description": {"path": "description"}}},
            # skip and limit are ordinary pagination, never an incremental cursor (Requirement 11.5)
            "pagination": {"type": "offset_limit", "offset_param": "skip", "limit_param": "limit",
                           "page_size": int(options.get("page_size", 100))},
            "description": {"source": "listing"},
            "identity": {"platform": "lever"},
        }


class SmartRecruiters(Adapter):
    info = AdapterInfo("smartrecruiters", "smartrecruiters", True, "public_api",
                       "https://developers.smartrecruiters.com/docs/posting-api")
    patterns = (r"(?:jobs|careers)\.smartrecruiters\.com/([\w-]+)",)
    official_api = "https://api.smartrecruiters.com"
    option_name = "company"

    def template(self, options: dict[str, Any]) -> dict[str, Any]:
        api, company = self.required(options, "api_base", "company")
        return {
            "listing": {"url": f"{api}/v1/companies/{company}/postings", "format": "json", "items_path": "content",
                        "total_path": "totalFound",
                        "fields": {"platform_job_id": {"path": "id"}, "external_job_id": {"path": "refNumber"},
                                   "title": {"path": "name"}, "url": {"path": "ref"},
                                   "location": {"path": "location.city"}, "department": {"path": "department.label"},
                                   "posted_at": {"path": "releasedDate"}}},
            "pagination": {"type": "offset_limit", "offset_param": "offset", "limit_param": "limit",
                           "page_size": int(options.get("page_size", 100))},
            "description": {"source": "page", "url_field": "url", "format": "json",
                            "path": "jobAd.sections.jobDescription.text"},
            "identity": {"platform": "smartrecruiters"},
        }


class Workday(Adapter):
    info = AdapterInfo("workday", "workday", False, "http_json", "no official public job board API (site-specific)")
    patterns = (r"https?://([\w-]+)\.wd\d+\.myworkdayjobs\.com/(?:[a-z]{2}-[A-Z]{2}/)?([\w-]+)",)
    official_api = ""

    def options_from(self, match: re.Match[str]) -> dict[str, Any]:
        return {"tenant": match.group(1), "site": match.group(2), "host": match.group(0).split("/")[2]}

    def detect(self, page_url: str, text: str, *, fixture: bool) -> Detection | None:
        found = super().detect(page_url, text, fixture=fixture)
        if found and not fixture:
            found.options["api_base"] = f"https://{found.options['host']}"
        return found

    def template(self, options: dict[str, Any]) -> dict[str, Any]:
        api, tenant, site = self.required(options, "api_base", "tenant", "site")
        return {
            "listing": {"url": f"{api}/wday/cxs/{tenant}/{site}/jobs", "format": "json", "method": "POST",
                        "body": {"appliedFacets": {}, "searchText": ""}, "items_path": "jobPostings",
                        "total_path": "total",
                        "fields": {"external_job_id": {"path": "bulletFields.0"}, "title": {"path": "title"},
                                   "url": {"path": "externalPath"}, "location": {"path": "locationsText"}}},
            "pagination": {"type": "offset_limit", "offset_param": "offset", "limit_param": "limit",
                           "page_size": 20, "in_body": True},
            "description": {"source": "page", "url_template": f"/wday/cxs/{tenant}/{site}{{url_path}}",
                            "format": "json", "path": "jobPostingInfo.jobDescription"},
            "identity": {"platform": "workday"},
        }


class OracleRecruiting(Adapter):
    info = AdapterInfo("oracle_recruiting", "oracle_recruiting", False, "http_json",
                       "https://docs.oracle.com/en/cloud/saas/human-resources/farws/"
                       "api-recruiting-ce-job-requisitions.html (internal use)")
    patterns = (r"/hcmUI/CandidateExperience/[a-z]{2}/sites/([\w-]+)",)
    official_api = ""
    option_name = "site"

    def detect(self, page_url: str, text: str, *, fixture: bool) -> Detection | None:
        found = super().detect(page_url, text, fixture=fixture)
        if found and not fixture:
            link = re.search(r"https?://[^\"'\s]+/hcmUI/CandidateExperience", page_url + "\n" + text)
            found.options["api_base"] = origin(link.group(0)) if link else origin(page_url)
        return found

    def template(self, options: dict[str, Any]) -> dict[str, Any]:
        api, site = self.required(options, "api_base", "site")
        resources = f"{api}/hcmRestApi/resources/latest"
        return {
            "listing": {"url": f"{resources}/recruitingCEJobRequisitions", "format": "json",
                        "query": {"onlyData": "true", "expand": "requisitionList.secondaryLocations"},
                        "items_path": "items.0.requisitionList", "total_path": "items.0.TotalJobsCount",
                        "fields": {"platform_job_id": {"path": "Id"}, "title": {"path": "Title"},
                                   "location": {"path": "PrimaryLocation"}, "department": {"path": "Organization"},
                                   "posted_at": {"path": "PostedDate"}}},
            "pagination": {"type": "offset_limit", "page_size": 25, "template": {
                "finder": f"findReqs;siteNumber={site},limit={{limit}},offset={{offset}},sortBy=POSTING_DATES_DESC"}},
            "description": {"source": "page", "format": "json", "path": "items.0.ExternalDescriptionStr",
                            "url_template": f'{resources}/recruitingCEJobRequisitionDetails?expand=all&onlyData=true'
                                            f'&finder=ById;Id="{{platform_job_id}}",siteNumber={site}'},
            "identity": {"platform": "oracle_recruiting"},
        }


ADAPTERS: dict[str, Adapter] = {a.info.name: a for a in (Greenhouse(), Lever(), SmartRecruiters(), Workday(),
                                                          OracleRecruiting())}
# The generic adapters have no template: onboarding infers their parameters from the page (app/onboarding/infer.py).
GENERIC = {"generic_json": AdapterInfo("generic_json", "generic_json", True, "http_json", "the Source's own API"),
           "generic_html": AdapterInfo("generic_html", "generic_html", True, "http_html", "the Source's own pages")}


def detect(page_url: str, text: str, *, fixture: bool) -> Detection | None:
    for adapter in ADAPTERS.values():
        found = adapter.detect(page_url, text, fixture=fixture)
        if found is not None:
            return found
    return None


def template(adapter: dict[str, Any]) -> dict[str, Any]:
    """The parameter template of ``extraction_parameters.adapter`` ({"name": ..., options})."""
    name = adapter.get("name")
    if name not in ADAPTERS:
        raise AdapterError(f"unknown platform adapter {name!r}")
    return ADAPTERS[name].template(adapter)


def info(name: str) -> AdapterInfo | None:
    found = ADAPTERS.get(name)
    return found.info if found is not None else GENERIC.get(name)


def authorized(name: str | None, access_policy: dict[str, Any] | None) -> bool:
    """Whether a Source may use the adapter: documented adapters always, the others only with an administrator's
    recorded authorization for this Source (``access_policy.undocumented_adapters``)."""
    if not name:
        return True
    adapter = info(name)
    if adapter is None or adapter.documented:
        return True
    return name in ((access_policy or {}).get("undocumented_adapters") or [])
