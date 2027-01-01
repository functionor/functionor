"""AC-44: Fixture compatibility matrix (Requirements 19.3 and 19.4).

Every Platform_Adapter (and each generic method) is onboarded and scanned on three fixture variants. The results
form the compatibility matrix in ``docs/compatibility-matrix.md``; the test fails if the document and the
measured results differ. Regenerate the document with ``WRITE_COMPATIBILITY_MATRIX=1 uv run pytest <this file>``.
"""

from __future__ import annotations

import os
from typing import Any

from app.agents.handlers import build_services, close_services
from app.extraction.http import AccessContext, FetchStats
from app.onboarding import adapters
from app.onboarding.learning import build_candidate
from tests.conftest import ROOT, reset_database
from tests.fixtures.platforms import PLATFORMS, VARIANTS
from tests.platform_support import create_platform_source
from tests.scan_support import claim_one, execute, queue_scan, rows, run_row

DOC = ROOT / "docs" / "compatibility-matrix.md"
BEGIN, END = "<!-- matrix:begin -->", "<!-- matrix:end -->"
NOTES = {
    ("greenhouse", "a"): "embed script; requisition IDs; departments; full content in the listing",
    ("greenhouse", "b"): "no requisition IDs (platform IDs only); no departments",
    ("greenhouse", "c"): "HTML entities inside the escaped content",
    ("lever", "a"): "one response; categories with department",
    ("lever", "b"): "skip and limit pagination over three pages",
    ("lever", "c"): "categories without department; team only",
    ("smartrecruiters", "a"): "one page; refNumber; details endpoint for descriptions",
    ("smartrecruiters", "b"): "offset and limit pagination over three pages",
    ("smartrecruiters", "c"): "no refNumber (platform IDs only)",
    ("workday", "a"): "POST search, one page; requisition ID in bulletFields",
    ("workday", "b"): "POST search, offset in the body, three pages",
    ("workday", "c"): "no bulletFields: identity by URL",
    ("oracle_recruiting", "a"): "finder parameter with limit and offset; one page",
    ("oracle_recruiting", "b"): "finder pagination over three pages",
    ("oracle_recruiting", "c"): "no PostedDate; secondary locations",
    ("generic_json", "a"): "page-number pagination with a total",
    ("generic_json", "b"): "cursor pagination",
    ("generic_json", "c"): "next-link pagination",
    ("generic_html", "a"): "list items with data IDs and next links",
    ("generic_html", "b"): "table rows with requisition attributes",
    ("generic_html", "c"): "cards without identifiers (identity by URL)",
    ("json_ld", "a"): "one JobPosting block per job, next links",
    ("json_ld", "b"): "an ItemList of JobPostings",
    ("json_ld", "c"): "JobPostings inside an @graph",
}
EXPECTED_SOURCE = {"generic_json": "json_api", "generic_html": "html", "json_ld": "json_ld"}


def _label(platform: str) -> str:
    info = adapters.info(platform)
    if platform == "json_ld":
        return "documented (schema.org JobPosting)"
    if info is None:
        return "site-specific"
    if platform in ("generic_json", "generic_html"):
        return "the Source's own format (site-specific)"
    return "documented" if info.documented else "undocumented: disabled per Source until authorized"


def render(rows_: list[dict[str, Any]]) -> str:
    lines = ["| Platform | Variant | What the variant changes | Label | Detected by onboarding | Jobs | Result |",
             "|---|---|---|---|---|---|---|"]
    for r in rows_:
        lines.append(f"| {r['platform']} | {r['variant']} | {r['note']} | {r['label']} | {r['detected']} | "
                     f"{r['jobs']} | {r['result']} |")
    return "\n".join(lines)


async def test_ac_44_fixture_compatibility_matrix(db, settings, synthetic_web) -> None:
    services = build_services(db, settings)
    matrix: list[dict[str, Any]] = []
    try:
        for platform in PLATFORMS:
            for variant in VARIANTS:
                await reset_database(db)
                source = await create_platform_source(db, synthetic_web, platform, variant,
                                                      name=f"ac44-{platform}-{variant}")
                # Onboarding's detection on the fixture's career page.
                base = synthetic_web.base(source.host)
                body = (await services["scan"].fetcher.get(f"{base}/careers", access=AccessContext(),
                                                           max_bytes=1_000_000)).body
                candidate = await build_candidate(services["scan"].fetcher, f"{base}/careers", body, AccessContext(),
                                                  services["shared"].current.website.runtime_defaults, fixture=True,
                                                  stats=FetchStats())
                detected = "none" if candidate is None else (
                    candidate.parameters["adapter"]["name"] if candidate.source == "adapter" else candidate.source)
                # A complete scan with the adapter's configuration.
                await queue_scan(db, source.source_id, "initial_full_extraction")
                claim = await claim_one(db)
                await execute(db, services, claim)
                run = await run_row(db, claim.run_id)
                stored = await rows(db, "SELECT count(*) FROM raw_jobs WHERE source_id = :s", s=source.source_id)
                expected = EXPECTED_SOURCE.get(platform, platform)
                ok = (run["scan_coverage"] == "complete" and run["observed_job_count"] == len(source.site.jobs)
                      and stored[0][0] == len(source.site.jobs) and detected == expected)
                matrix.append({"platform": platform, "variant": variant, "note": NOTES[(platform, variant)],
                               "label": _label(platform), "detected": detected, "jobs": len(source.site.jobs),
                               "result": "pass" if ok else "FAIL"})
    finally:
        await close_services(services)
    table = render(matrix)
    # 1. Each Platform_Adapter passes at least three distinct fixture variants.
    for platform in PLATFORMS:
        assert [r["result"] for r in matrix if r["platform"] == platform] == ["pass"] * 3, table
    # 2. The compatibility matrix in docs/ lists each variant and its result.
    if os.environ.get("WRITE_COMPATIBILITY_MATRIX") == "1":
        text_ = DOC.read_text() if DOC.exists() else f"{BEGIN}\n{END}\n"
        head, _, rest = text_.partition(BEGIN)
        _, _, tail = rest.partition(END)
        DOC.write_text(f"{head}{BEGIN}\n{table}\n{END}{tail}")
    document = DOC.read_text()
    assert document.split(BEGIN, 1)[1].split(END, 1)[0].strip() == table.strip()
