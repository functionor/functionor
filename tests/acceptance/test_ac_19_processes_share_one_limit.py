"""AC-19: Several worker processes share one limit (Requirements 7.1, 4.4 and 42.3).

Setup: three Worker_Runtime processes in separate operating-system processes (tests/acceptance/shared_limit.py).
Each task queues its Source's next task while it is still running, so a waiting task of a busy Source is at the
head of the queue all the time.
"""

from __future__ import annotations

from tests.acceptance.shared_limit import PROCESSES, observe


async def test_ac_19_processes_share_one_limit(running_log, api_client, migrated_url) -> None:
    seen = await observe(running_log, api_client, migrated_url)
    # 1. All processes claim tasks concurrently, over more than 1,000 tasks.
    assert seen.total_runs > 1000
    assert seen.concurrent_processes == PROCESSES
    assert all(len(runs) == PROCESSES and min(runs.values()) > 0 for runs in seen.runs_per_phase.values())
    # 2. Running monitoring tasks never exceed max_agents (50, then 100; exact high-water marks).
    assert seen.first_peak <= 50 and seen.overall_peak <= 100 and seen.claim_peak_after_decrease <= 50
    # 3. No Source ever has two running tasks, although most Sources ran several times.
    assert seen.overlapping_source_runs == 0
    assert seen.sources_with_follow_ups > 100
    assert seen.abnormal_tasks == 0
