"""Unit tests for temporary E2E /verdict smoke helper."""

from __future__ import annotations

import math
import unittest

from verdict_e2e_smoke import safe_divide


class SafeDivideTest(unittest.TestCase):
    def test_valid_division(self) -> None:
        self.assertEqual(safe_divide(6.0, 2.0), 3.0)
        self.assertEqual(safe_divide(0.0, 5.0), 0.0)
        self.assertEqual(safe_divide(-6.0, 2.0), -3.0)
        self.assertEqual(safe_divide(6.0, -2.0), -3.0)

    def test_zero_denominator_and_non_finite_return_none(self) -> None:
        for num, den in ((1.0, 0.0), (1.0, -0.0), (math.nan, 1.0),
                         (1.0, math.inf), (1e308, 1e-308)):
            with self.subTest(num=num, den=den):
                self.assertIsNone(safe_divide(num, den))


if __name__ == "__main__":
    unittest.main()
