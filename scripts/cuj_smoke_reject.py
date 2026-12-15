"""Temporary CUJ dry-run helper."""

from __future__ import annotations


def safe_divide(numerator: float, denominator: float) -> float | None:
    """Return numerator / denominator, or None when denominator is zero."""
    if denominator == 0:
        return None
    return numerator / denominator
