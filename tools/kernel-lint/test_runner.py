"""Check the generic runner with temporary rules and the pinned ast-grep CLI."""

import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


RUNNER = Path(__file__).resolve().parent / "run.py"
RULE = "smoke"
POSITIVE = "fn checks() { todo!(); }\n"
CLEAN = "fn checks() {}\n"
SMOKE_RULE = """id: smoke
language: Rust
severity: warning
rule:
  pattern: todo!()
"""
SMOKE_FIXTURE = """id: smoke
valid:
  - "fn checks() {}"
invalid:
  - "fn checks() { todo!(); }"
"""
SMOKE_SNAPSHOT = """id: smoke
snapshots:
  "fn checks() { todo!(); }":
    labels:
    - source: todo!()
      style: primary
      start: 14
      end: 21
"""


class RunnerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="kernel-ast-test-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name) / "repo with spaces; $literal"
        self.root.mkdir()
        rules = self.root / "rules"
        rules.mkdir()
        (rules / "smoke.yml").write_text(SMOKE_RULE)
        tests = self.root / "tests"
        (tests / "__snapshots__").mkdir(parents=True)
        (tests / "smoke.yml").write_text(SMOKE_FIXTURE)
        (tests / "__snapshots__/smoke-snapshot.yml").write_text(SMOKE_SNAPSHOT)
        (self.root / "sgconfig.yml").write_text(
            "ruleDirs:\n  - rules\ntestConfigs:\n  - testDir: tests\n"
        )
        self.source = self.root / "kernel/src/lib.rs"
        self.source.parent.mkdir(parents=True)
        self.source.write_text(POSITIVE)

    def cli(self, *args, env=None):
        return subprocess.run(
            [sys.executable, str(RUNNER), "--root", str(self.root), *args],
            capture_output=True, text=True, env=env,
        )

    def test_check_reports_all_hits_and_accepts_clean_source_without_writing_it(self):
        before = self.source.read_bytes()
        result = self.cli("check", "kernel", "--format", "json")
        self.assertEqual(result.returncode, 1, result.stderr)
        findings = json.loads(result.stdout)["findings"]
        self.assertEqual([finding["ruleId"] for finding in findings], [RULE])
        self.assertEqual(self.source.read_bytes(), before)
        self.assertEqual(self.cli("scan", "kernel").returncode, 0)
        self.source.write_text(CLEAN)
        result = self.cli("check", "kernel", "--format", "json")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["summary"]["total"], 0)

    def test_default_scan_includes_other_crates_and_excludes_ignored_build_output(self):
        subprocess.run(["git", "init", "-q", str(self.root)], check=True)
        self.source.unlink()
        extra = self.root / "default-engine/src/tests.rs"
        extra.parent.mkdir(parents=True)
        extra.write_text(POSITIVE)
        (self.root / ".gitignore").write_text("target/\n")
        ignored = self.root / "target/generated.rs"
        ignored.parent.mkdir()
        ignored.write_text(POSITIVE)
        result = self.cli("check", "--format", "json")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual([f["file"] for f in json.loads(result.stdout)["findings"]],
                         ["default-engine/src/tests.rs"])

    def test_native_ignore_is_scoped_to_its_rule_without_changing_source(self):
        for rule, expected in [(RULE, 0), ("unrelated-rule", 1)]:
            with self.subTest(rule=rule):
                source = (
                    "fn checks() {\n"
                    " // This temporary fixture exercises scoped ignores.\n"
                    " // ast-grep-ignore: " + rule + "\n"
                    " todo!();\n}\n"
                )
                self.source.write_text(source)
                result = self.cli("check", "kernel", "--format", "json")
                self.assertEqual(result.returncode, int(bool(expected)), result.stderr)
                findings = json.loads(result.stdout)["findings"]
                self.assertEqual(sum(finding["ruleId"] == RULE for finding in findings), expected)
                self.assertEqual(self.source.read_text(), source)

    def test_missing_or_outside_paths_and_removed_commands_fail(self):
        for args in [("check", "missing"), ("check", ".."), ("baseline",), ("fix",)]:
            with self.subTest(args=args):
                self.assertEqual(self.cli(*args).returncode, 2)

    def test_wrong_version_invalid_json_and_tool_failure_are_errors(self):
        binary = self.root / "fake ast-grep"
        for mode in ["version", "json", "error"]:
            with self.subTest(mode=mode):
                binary.write_text(
                    "#!" + sys.executable + "\nimport sys\n"
                    "if '--version' in sys.argv:\n"
                    " print('ast-grep " + ("0.1.0" if mode == "version" else "0.37.0") + "')\n"
                    "else:\n print('invalid JSON')\n"
                    " sys.exit(" + ("2" if mode == "error" else "0") + ")\n"
                )
                binary.chmod(0o755)
                result = self.cli("check", "kernel", env={**os.environ, "AST_GREP": str(binary)})
                self.assertEqual(result.returncode, 2, result.stdout + result.stderr)

    def test_temporary_fixture_and_snapshot_pass_without_changes(self):
        paths = [path for path in self.root.rglob("*") if path.is_file()]
        before = {path: hashlib.sha256(path.read_bytes()).hexdigest() for path in paths}
        result = self.cli("test")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(before, {path: hashlib.sha256(path.read_bytes()).hexdigest()
                                  for path in paths})


if __name__ == "__main__":
    unittest.main()
