"""AC-10: Runtime scaling up (Requirements 6.3, 6.5, 7.5 and 7.1).

Setup: ``max_agents`` changes from 50 to 100 through the API while three Worker_Runtime processes run
(tests/acceptance/shared_limit.py).
"""

from __future__ import annotations

from tests.acceptance.shared_limit import PROCESSES, observe


async def test_ac_10_runtime_scaling_up(running_log, api_client, migrated_url) -> None:
    seen = await observe(running_log, api_client, migrated_url)
    # 1. The change is applied without code changes or restarts: the same processes picked up the new value.
    assert seen.processes_kept_running
    assert all(s["configuration_version"] == seen.final_configuration_version for s in seen.process_stats.values())
    # 2. Concurrency rises to 100 when resources permit, and never above the limit in force.
    assert seen.first_peak == 50
    assert seen.raised_peak == 100 and seen.overall_peak == 100
    # 3. Several worker processes respect the same global limit: all of them ran tasks after the raise.
    assert len(seen.runs_per_phase["raised"]) == PROCESSES
    assert all(n > 0 for n in seen.runs_per_phase["raised"].values())
