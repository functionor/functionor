"""Effective per-Source configuration (Requirement 10.5, Property 20).

Effective configuration = shared method and pagination defaults, overlaid with the Source's
``extraction_parameters``, then validated against ``SourceConfig``.
"""

from __future__ import annotations

import copy
from typing import Any

from pydantic import ValidationError

from app.config.models import SourceConfig, WebsiteExtractionConfig


class SourceConfigError(ValueError):
    pass


def deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    """Recursively overlay ``override`` on ``base``. Non-dict values in ``override`` replace."""
    result = copy.deepcopy(base)
    for key, value in override.items():
        if isinstance(value, dict) and isinstance(result.get(key), dict):
            result[key] = deep_merge(result[key], value)
        else:
            result[key] = copy.deepcopy(value)
    return result


def source_defaults(shared: WebsiteExtractionConfig, extraction_method: str | None,
                    pagination_type: str | None) -> dict[str, Any]:
    method = shared.methods.get(extraction_method or "", {})
    defaults: dict[str, Any] = {}
    if "listing" in method:
        defaults["listing"] = copy.deepcopy(method["listing"])
    if "description" in method:
        defaults["description"] = copy.deepcopy(method["description"])
    if method.get("requires_browser"):
        defaults["requires_browser"] = True
    if pagination_type:
        defaults["pagination"] = {"type": pagination_type, **shared.pagination.get(pagination_type, {})}
    return defaults


def effective_source_config(shared: WebsiteExtractionConfig, extraction_method: str | None,
                            pagination_type: str | None, extraction_parameters: dict[str, Any]) -> SourceConfig:
    """Shared defaults, then the Platform_Adapter's template (``extraction_parameters.adapter``), then the Source's
    own parameters, validated as one ``SourceConfig``."""
    from app.onboarding.adapters import AdapterError, template

    base = source_defaults(shared, extraction_method, pagination_type)
    adapter = (extraction_parameters or {}).get("adapter")
    if adapter:
        try:
            base = deep_merge(base, template(adapter))
        except AdapterError as exc:
            raise SourceConfigError(str(exc)) from exc
    merged = deep_merge(base, extraction_parameters)
    merged.pop("access_policy", None)
    try:
        return SourceConfig.model_validate(merged)
    except ValidationError as exc:
        raise SourceConfigError(str(exc)) from exc
