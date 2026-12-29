"""Temporary E2E smoke helper for testing /verdict on main."""

from __future__ import annotations

import math


def safe_divide(numerator: float, denominator: float) -> float | None:
    """Return numerator / denominator, or None if denominator is zero or any
    input or the quotient is non-finite.
    """
    if not (math.isfinite(numerator) and math.isfinite(denominator)) or denominator == 0:
        return None
    result = numerator / denominator
    return result if math.isfinite(result) else None
