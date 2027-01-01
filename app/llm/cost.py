"""Estimated LLM cost from configured pricing only (Requirements 6.4 and 32.6, Property 22)."""

from __future__ import annotations

from decimal import ROUND_HALF_UP, Decimal

from app.config.models import ModelLimits

_MILLION = Decimal(1_000_000)
_QUANTUM = Decimal("0.000001")


def estimate_cost(limits: ModelLimits, input_tokens: int, output_tokens: int, cached_input_tokens: int = 0) -> Decimal:
    """Cost = uncached input x input price + cached input x cached price + output x output price."""
    cached = min(max(cached_input_tokens, 0), max(input_tokens, 0))
    uncached = max(input_tokens, 0) - cached
    total = (Decimal(uncached) * limits.price_input_per_mtok
             + Decimal(cached) * limits.price_cached_input_per_mtok
             + Decimal(max(output_tokens, 0)) * limits.price_output_per_mtok) / _MILLION
    return total.quantize(_QUANTUM, rounding=ROUND_HALF_UP)
