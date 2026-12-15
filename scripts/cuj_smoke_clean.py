"""Temporary CUJ dry-run helper for nit and pass verification."""

from __future__ import annotations

import math


def safe_divide(numerator: float, denominator: float) -> float | None:
    """Return numerator / denominator, or None for zero or non-finite inputs."""
    if not (math.isfinite(numerator) and math.isfinite(denominator)) or denominator == 0:
        return None
    result = numerator / denominator
    return result if math.isfinite(result) else None
