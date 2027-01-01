"""Platform_Adapters against their fixture variants (tasks.md, task 15.1; Requirements 19.1 to 19.5).

Each adapter and generic method runs a complete scan of three fixture variants with the configuration an
administrator or onboarding records; every job and every description must be extracted. AC-44 adds the
onboarding side and the compatibility matrix.
"""

from __future__ import annotations

import pytest
from sqlalchemy import text

from app.onboarding import adapters
from tests.conftest import reset_database
from tests.fixtures.platforms import PLATFORMS, VARIANTS
from tests.platform_support import create_platform_source
from tests.scan_support import claim_one, execute, queue_scan, rows, run_row

CASES = [(p, v) for p in PLATFORMS for v in VARIANTS]


@pytest.mark.parametrize(("platform", "variant"), CASES)
async def test_each_adapter_extracts_every_job_of_each_variant(db, scan_services, synthetic_web, platform: str,
                                                              variant: str) -> None:
    await reset_database(db)
    source = await create_platform_source(db, synthetic_web, platform, variant, name=f"pa-{platform}-{variant}")
    await queue_scan(db, source.source_id, "initial_full_extraction")
    claim = await claim_one(db)
    await execute(db, scan_services, claim)
    run = await run_row(db, claim.run_id)
    assert run["scan_coverage"] == "complete", run["error_details"] or run["performance_metrics"]
    assert run["observed_job_count"] == len(source.site.jobs)
    stored = await rows(db, "SELECT r.raw_description FROM raw_jobs r WHERE r.source_id = :s", s=source.source_id)
    assert len(stored) == len(source.site.jobs)
    assert all("Python" in (d or "") for (d,) in stored)  # every description was read and normalized
    memberships = await rows(db, "SELECT matching_method FROM source_jobs WHERE source_id = :s", s=source.source_id)
    assert len(memberships) == len(source.site.jobs)


@pytest.mark.parametrize("platform", ["workday", "oracle_recruiting"])
async def test_undocumented_adapters_stay_disabled_until_authorized(db, scan_services, synthetic_web,
                                                                    platform: str) -> None:
    await reset_database(db)
    source = await create_platform_source(db, synthetic_web, platform, "a", name=f"gate-{platform}", authorized=False)
    assert adapters.info(platform).documented is False  # type: ignore[union-attr]
    await queue_scan(db, source.source_id, "initial_full_extraction")
    claim = await claim_one(db)
    await execute(db, scan_services, claim)
    run = await run_row(db, claim.run_id)
    assert run["execution_status"] == "failed" and run["error_details"]["classification"] == "access"
    assert synthetic_web.requests.get(source.host, 0) == 0  # no request reached the platform
    async with db.connect() as conn:
        status = (await conn.execute(text("SELECT task_status FROM agent_tasks WHERE id = :t"),
                                     {"t": claim.task_id})).scalar_one()
    assert status == "failed_permanent"
