"""Check the real rule selection at the FFI boundary."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


LINT_DIR = Path(__file__).resolve().parent
RETIRED = {"kernel-ffi-no-reference-parameters", "kernel-ffi-miri-ignored-unsafe"}


class PolicyInventoryTests(unittest.TestCase):
    def test_active_inventory_and_coverage_agree(self):
        entries = []
        for path in (LINT_DIR / "rules").rglob("metadata.json"):
            document = json.loads(path.read_text())
            entries.extend(document["rules"] if isinstance(document, dict) else document)
        active = {entry["id"] for entry in entries}
        self.assertEqual(len(active), len(entries))
        self.assertTrue(active.isdisjoint(RETIRED))
        rules = {path.read_text().splitlines()[0].split(": ", 1)[1]
                 for path in (LINT_DIR / "rules").rglob("*.yml")}
        self.assertEqual(rules, active)
        coverage = json.loads((LINT_DIR / "coverage.json").read_text())
        self.assertEqual(coverage["executableRuleCount"], len(active))
        for entry in coverage["docDerivedRules"] + coverage["userSupplementedRules"]:
            self.assertTrue(set(entry["executableRuleIds"]).issubset(active))
            if entry["auditId"] in {"DOC18", "DOC20"}:
                self.assertEqual(entry["status"], "deferred-semantic")
                self.assertEqual(entry["executableRuleIds"], [])
        baseline = json.loads((LINT_DIR / "baseline.json").read_text())
        self.assertTrue(all(entry["ruleId"] in active for entry in baseline["findings"]))


@unittest.skipUnless(
    shutil.which(os.environ.get("AST_GREP", "ast-grep")),
    "ast-grep or an AST_GREP executable override is required",
)
class FfiPolicySelectionTests(unittest.TestCase):
    def test_review_only_shapes_are_allowed_and_other_ffi_checks_still_report(self):
        with tempfile.TemporaryDirectory(prefix="kernel-lint-ffi-policy-") as temp:
            root = Path(temp)
            shutil.copytree(LINT_DIR / "rules", root / "tools/kernel-lint/rules")
            (root / "sgconfig.yml").write_text(json.dumps({
                "ruleDirs": ["tools/kernel-lint/rules"],
            }))
            source = root / "ffi/src/lib.rs"
            source.parent.mkdir(parents=True)
            reviewed_shapes = (
                'pub unsafe extern "C" fn legacy(value: &u8) {}\n'
                '#[cfg_attr(miri, ignore = "unsupported foreign call")]\n'
                '#[test] fn ignored() { unsafe { legacy(&0); } }\n'
            )

            def scan(command):
                return subprocess.run(
                    [sys.executable, str(LINT_DIR / "run.py"), "--root", str(root),
                     command, "ffi/src", "--format", "json"],
                    capture_output=True, text=True,
                )

            source.write_text(reviewed_shapes)
            result = scan("check")
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertEqual(json.loads(result.stdout)["findings"], [])

            source.write_text(reviewed_shapes + (
                'fn review_candidates(flag: bool) {\n'
                '    use std::ptr;\n'
                '    consume(if flag { 1 } else { 2 });\n'
                '    let column = Expression::column(["name"]);\n'
                '}\n'
            ))
            result = scan("check")
            self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
            self.assertEqual({finding["ruleId"] for finding in
                              json.loads(result.stdout)["findings"]}, {
                "kernel-policy-no-local-imports",
                "kernel-policy-no-control-flow-arguments",
                "kernel-expression-column-macro",
            })


if __name__ == "__main__":
    unittest.main()
