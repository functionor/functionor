"""AC-48: Configurable LLM pricing (Requirements 6.4 and 32.6).

1. Changing pricing in ``llm_settings`` changes the estimated cost with no code change.
2. Source code contains no price constants.
"""

from __future__ import annotations

import ast
import json
from decimal import Decimal

from app.llm.mock import MockProvider
from tests.acceptance.budget_support import run_enrichment_rounds
from tests.conftest import ROOT, auth
from tests.enrichment_support import enrichment_services
from tests.fixtures.synthetic_site import Site, make_jobs
from tests.scan_support import create_source, rows, scan


async def _prices(api_client, prices: dict[str, float]) -> None:  # type: ignore[no-untyped-def]
    current = (await api_client.get("/api/v1/system-config", headers=auth())).json()["data"]["llm_settings"]
    models = json.loads(json.dumps(current["models"]))
    models[current["model"]].update(prices)
    response = await api_client.patch("/api/v1/system-config", headers=auth(), json={"llm_settings": {"models": models}})
    assert response.status_code == 200, response.text


async def test_ac_48_1_changed_prices_change_the_estimated_cost(db, scan_services, settings, synthetic_web,
                                                                api_client) -> None:
    site = Site(make_jobs(2), page_size=5)
    source = await create_source(db, synthetic_web, site)
    services = enrichment_services(db, settings, MockProvider())
    try:
        costs = []
        for prices in ({"price_input_per_mtok": 1, "price_cached_input_per_mtok": 0.5, "price_output_per_mtok": 4},
                       {"price_input_per_mtok": 3, "price_cached_input_per_mtok": 1, "price_output_per_mtok": 15}):
            await _prices(api_client, prices)
            await services["config"].refresh()
            site.jobs.append(make_jobs(1, prefix=f"P{len(costs)}")[0])  # a new job: one more enrichment call
            await scan(db, scan_services, source, "complete_reconciliation" if costs else "initial_full_extraction")
            await run_enrichment_rounds(db, services)
            tokens, output, cost = (await rows(db, "SELECT input_tokens, output_tokens, estimated_cost FROM llm_calls "
                                                   "ORDER BY id DESC LIMIT 1"))[0]
            expected = (Decimal(tokens) * Decimal(str(prices["price_input_per_mtok"]))
                        + Decimal(output) * Decimal(str(prices["price_output_per_mtok"]))) / 1_000_000
            assert cost == expected.quantize(Decimal("0.000001"))
            costs.append(cost)
    finally:
        await services["scan"].fetcher.aclose()
    assert costs[0] != costs[1]


def test_ac_48_2_source_code_contains_no_price_constants() -> None:
    """No number is assigned to, passed as, or stored under a name that holds a price anywhere in ``app``."""
    found = []
    for path in sorted((ROOT / "app").rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            pairs: list[tuple[str, ast.AST]] = []
            if isinstance(node, ast.Assign | ast.AnnAssign):
                targets = node.targets if isinstance(node, ast.Assign) else [node.target]
                pairs += [(getattr(t, "id", getattr(t, "attr", "")), node.value) for t in targets if node.value]
            elif isinstance(node, ast.keyword) and node.arg:
                pairs.append((node.arg, node.value))
            elif isinstance(node, ast.Dict):
                pairs += [(k.value, v) for k, v in zip(node.keys, node.values, strict=True)
                          if isinstance(k, ast.Constant) and isinstance(k.value, str)]
            for name, value in pairs:
                if ("price" in name.lower() or "per_mtok" in name.lower()) and _numbers(value):
                    found.append(f"{path.relative_to(ROOT)}:{getattr(value, 'lineno', '?')} {name}")
    assert found == []


BOUNDS = {"ge", "gt", "le", "lt"}  # validation limits such as Field(ge=0) are not prices


def _numbers(node: ast.AST) -> list[object]:
    if isinstance(node, ast.keyword) and node.arg in BOUNDS:
        return []
    if isinstance(node, ast.Constant):
        return [node.value] if isinstance(node.value, int | float) and not isinstance(node.value, bool) else []
    return [n for child in ast.iter_child_nodes(node) for n in _numbers(child)]
