"""Regressions for lint selections that could otherwise silently skip coverage."""

import copy
import json
import tomllib
import unittest

import run as runner


class SelectionTests(unittest.TestCase):
    def test_recurring_stock_profiles_keep_the_focused_wildcard_check(self):
        aliases = tomllib.loads((runner.ROOT / ".cargo/config.toml").read_text())["alias"]
        for name in ("clippy-review", "clippy-review-audit", "clippy-nesting-audit", "clippy-safety-audit"):
            self.assertNotIn("clippy::wildcard_enum_match_arm", aliases[name])
        self.assertIn("clippy::match_wildcard_for_single_variants", aliases["clippy-safety-audit"])

    def test_prose_heuristic_is_not_enabled_by_default_or_effects(self):
        for effects in (False, True):
            self.assertNotIn("commented_out_code", runner.selected_rules(runner.CONFIG, effects))

    def test_manual_comment_review_keeps_its_catalog_and_positive_fixtures(self):
        entry = next(item for item in runner.CATALOG["libraries"]
                     if item["path"].endswith("/commented_out_code"))
        self.assertEqual(entry["status"], "manual-review")
        source = (runner.HERE / "fixture/src/lib.rs").read_text()
        rules = {"commented_out_code": entry["path"]}
        self.assertEqual(len(runner.fixture_expectations(source, rules)), 2)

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
