"""Tests for temporary CUJ dry-run helper."""

from __future__ import annotations

import unittest

from cuj_smoke_reject import safe_divide


class SafeDivideRejectTest(unittest.TestCase):
    def test_nonzero(self) -> None:
        self.assertEqual(safe_divide(6.0, 2.0), 3.0)

    def test_zero_returns_none(self) -> None:
        self.assertIsNone(safe_divide(1.0, 0.0))


if __name__ == "__main__":
    unittest.main()
