"""Replay scored changes with supplied access and line totals to check every policy row."""

from dataclasses import asdict, replace
from pathlib import Path
import sys
import unittest

from classifier_answers import CHANGE

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
try:
    from classifier.policy import Policy, recommendation
    from classifier.schema import EvidenceError
finally:
    sys.path.pop(0)


class PolicyTest(unittest.TestCase):
    def test_default_reviewer_counts_for_change_criteria(self):
        for changes, expected in [
            ({}, 0), (dict(complexity=2, risk=3), 1),
            (dict(complexity=2, risk=3, public_api="breaking"), 2),
            (dict(risk=5), 2), (dict(complexity=4), 2), (dict(uncertainty=5), 2),
            (dict(public_api="additive"), 1), (dict(persisted_data=True), 2),
            (dict(security="sensitive"), 1), (dict(security="uncertain"), 1),
        ]:
            with self.subTest(changes=changes):
                result = recommendation(CHANGE | changes, Policy(), author_write_access=True,
                                        lines_changed=2)
                self.assertEqual(result["reviewer_count"], expected)

    def test_author_floor_cannot_lower_a_change_minimum(self):
        for access, floor in [(True, 0), (False, 1), (None, 1)]:
            for change, minimum in [({}, 0), ({"complexity": 2}, 1), ({"complexity": 5}, 2)]:
                with self.subTest(access=access, change=change):
                    result = recommendation(CHANGE | change, Policy(), author_write_access=access,
                                            lines_changed=2)
                    self.assertEqual(result["reviewer_count"], max(minimum, floor))

    def test_author_access_rejects_non_boolean_values(self):
        for access in (1, 0, "true", "false"):
            with self.subTest(access=access), self.assertRaisesRegex(
                    EvidenceError, "Invalid author write access"):
                recommendation(CHANGE, Policy(), author_write_access=access, lines_changed=2)

    def test_tunable_author_floor_requires_verified_access_for_zero(self):
        for n in (0, 1, 2):
            policy = Policy(author_without_write_access_minimum=n)
            for access, expected in ((True, 0), (False, n), (None, max(1, n))):
                result = recommendation(CHANGE, policy, author_write_access=access, lines_changed=2)
                self.assertEqual(result["reviewer_count"], expected)

    def test_size_minimum_and_when_it_changes_the_result(self):
        for lines, floor in [(0, 0), (300, 0), (301, 1), (600, 1), (601, 2)]:
            for risk, other in [(1, 0), (3, 1), (5, 2)]:
                with self.subTest(lines=lines, risk=risk):
                    result = recommendation(dict(CHANGE, risk=risk), Policy(),
                                            author_write_access=True, lines_changed=lines)
                    self.assertEqual(result["minimums"]["size"], floor)
                    self.assertEqual(result["reviewer_count"], max(other, floor))
                    self.assertIs(result["size_raised_count"], floor > other)

    def test_custom_size_limits_and_invalid_line_counts(self):
        policy = Policy(max_lines_for_zero=0, max_lines_for_one=1)
        for lines in (0, 1, 2):
            result = recommendation(CHANGE, policy, author_write_access=True, lines_changed=lines)
            self.assertEqual(result["reviewer_count"], lines)
        for invalid in (True, 3.0, -1, None):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(
                    EvidenceError, "Invalid change size"):
                recommendation(CHANGE, policy, author_write_access=True, lines_changed=invalid)

    def test_inclusive_cutoffs_and_ties(self):
        def count(change, policy=Policy()):
            return recommendation(change, policy, author_write_access=True,
                                  lines_changed=2)["reviewer_count"]

        for key, expected in [("complexity", [0, 1, 1, 2, 2]), ("risk", [0, 0, 1, 2, 2]),
                              ("uncertainty", [0, 0, 1, 1, 2])]:
            self.assertEqual([count(CHANGE | {key: i}) for i in range(1, 6)], expected)
        self.assertEqual(count(CHANGE, Policy(complexity_for_two=1)), 2)
        policy = Policy(complexity_for_two=5)
        self.assertEqual(count(CHANGE | dict(complexity=4), policy), 1)
        self.assertEqual(count(CHANGE | dict(complexity=4, risk=4), policy), 2)
        result = recommendation(CHANGE | dict(complexity=4, public_api="breaking"), Policy(),
                                author_write_access=True, lines_changed=2)
        self.assertEqual(result["minimums"], dict(
            complexity=2, risk=0, uncertainty=0, additive_api=0, breaking_api=2,
            persisted_data=0, security=0, author=0, size=0,
        ))

    def test_policy_rejects_invalid_settings_even_for_inactive_rules(self):
        for key in asdict(Policy()):
            invalids = [True, 1.0, -1]
            if not key.startswith("max_lines_"):
                invalids.append(3 if key.endswith("minimum") else 6)
            for invalid in invalids:
                with self.subTest(key=key, invalid=invalid), self.assertRaisesRegex(
                        ValueError, f"Invalid policy setting {key}"):
                    replace(Policy(max_lines_for_zero=0), **{key: invalid})
        with self.assertRaisesRegex(ValueError, "Invalid policy setting security_minimum"):
            Policy(security_minimum=0)
        with self.assertRaisesRegex(ValueError, "ascending"):
            Policy(max_lines_for_zero=601)
