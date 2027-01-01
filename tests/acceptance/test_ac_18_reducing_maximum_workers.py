"""AC-18: Reducing maximum workers from 100 to 50 (Requirements 7.6 and 7.1).

Setup: ``max_agents`` goes back from 100 to 50 through the API while about 100 tasks are running in three
Worker_Runtime processes (tests/acceptance/shared_limit.py).
"""

from __future__ import annotations

from tests.acceptance.shared_limit import PROCESSES, observe


async def test_ac_18_reducing_maximum_workers(running_log, api_client, migrated_url) -> None:
    seen = await observe(running_log, api_client, migrated_url)
    # 1. Running tasks above 50 finish normally: none is interrupted, released or failed.
    assert seen.running_at_decrease > 50
    assert seen.unfinished_after_decrease == 0 and seen.abnormal_runs == 0
    # 2. No new claim succeeds until fewer than 50 tasks are running: every claim after the change leaves at
    #    most 50 running, and claims did happen again.
    assert seen.claims_after_decrease >= 5
    assert seen.claim_peak_after_decrease <= 50
    # 3. The limit applies across all worker processes: each process claimed again under the lower limit.
    assert len(seen.runs_per_phase["lowered"]) == PROCESSES
    assert all(n > 0 for n in seen.runs_per_phase["lowered"].values())
