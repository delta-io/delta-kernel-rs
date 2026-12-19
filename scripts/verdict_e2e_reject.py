"""Temporary E2E rejection-flow smoke helper for testing /verdict on main."""

from __future__ import annotations


def safe_divide(numerator: float, denominator: float) -> float | None:
    """Return numerator / denominator, or None when denominator is zero."""
    return numerator / denominator
