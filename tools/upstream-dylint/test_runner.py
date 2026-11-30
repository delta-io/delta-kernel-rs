"""Regressions for lint selections that could otherwise silently skip coverage."""

import copy
import json
import unittest

import run as runner


class SelectionTests(unittest.TestCase):
    def test_catalog_subsets_preserve_selected_positive_coverage(self):
        config = copy.deepcopy(runner.CONFIG)
        config["advisory"] = {"collapsible_unwrap": config["advisory"]["collapsible_unwrap"]}
        config["effects"] = {}
        rules = runner.selected_rules(config, False)
        source = (runner.HERE / "fixture/src/lib.rs").read_text()
        self.assertEqual({rule for _, rule in runner.fixture_expectations(source, rules)}, set(rules))

    def test_misspelled_lint_with_valid_library_is_rejected(self):
        config = copy.deepcopy(runner.CONFIG)
        path = config["advisory"].pop("unnecessary_conversion_for_trait")
        config["advisory"]["unnecessary_conversion_for_traits"] = path
        with self.assertRaisesRegex(ValueError, "unsupported"):
            runner.selected_rules(config, False)

    def test_valid_name_with_wrong_library_is_rejected(self):
        config = copy.deepcopy(runner.CONFIG)
        config["advisory"]["collapsible_unwrap"] = "examples/testing/clippy"
        with self.assertRaisesRegex(ValueError, "unsupported"):
            runner.selected_rules(config, False)

    def test_selected_rule_requires_a_positive_example(self):
        with self.assertRaisesRegex(ValueError, "lack positive"):
            runner.fixture_expectations("fn negative() {}", {"collapsible_unwrap": "unused"})

    def test_unknown_compiler_lint_fails_in_fixture_and_audit(self):
        output = json.dumps({"reason": "compiler-message", "message": {
            "code": {"code": "unknown_lints"}, "message": "unknown lint: renamed_rule",
        }})
        with self.assertRaisesRegex(ValueError, "did not recognize"):
            runner.reject_unknown_lints(output)


if __name__ == "__main__":
    unittest.main()
