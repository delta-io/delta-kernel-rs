"""Tests for unified-kernel/check-rust-revision.sh and its build.yml wiring."""

from __future__ import annotations

import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

import yaml


REPO_ROOT = Path(__file__).resolve().parents[3]
SCRIPT_SRC = REPO_ROOT / "unified-kernel" / "check-rust-revision.sh"


def _git(cwd: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", *args],
        cwd=cwd,
        check=True,
        capture_output=True,
        text=True,
        env={
            **os.environ,
            "GIT_AUTHOR_NAME": "Test",
            "GIT_AUTHOR_EMAIL": "test@example.com",
            "GIT_COMMITTER_NAME": "Test",
            "GIT_COMMITTER_EMAIL": "test@example.com",
        },
    )
    return result.stdout.strip()


class RustKernelRevisionCheckTest(unittest.TestCase):
    def _make_repo(self, root: Path) -> tuple[Path, str, str, str]:
        _git(root, "init", "-b", "main")
        (root / "unified-kernel").mkdir()
        script = root / "unified-kernel" / "check-rust-revision.sh"
        shutil.copy2(SCRIPT_SRC, script)
        script.chmod(0o755)
        (root / "README.md").write_text("v1\n")
        _git(root, "add", ".")
        _git(root, "commit", "-m", "initial")
        ancestor_sha = _git(root, "rev-parse", "HEAD")

        (root / "README.md").write_text("v2\n")
        _git(root, "add", "README.md")
        _git(root, "commit", "-m", "main tip")
        base_sha = _git(root, "rev-parse", "HEAD")

        _git(root, "checkout", "-b", "feature")
        (root / "README.md").write_text("pr branch\n")
        _git(root, "add", "README.md")
        _git(root, "commit", "-m", "pr commit")
        pr_sha = _git(root, "rev-parse", "HEAD")
        return script, ancestor_sha, base_sha, pr_sha

    def _run_check(self, script: Path, content: str, base_sha: str = "") -> subprocess.CompletedProcess:
        (script.parent / "rust-kernel-revision").write_text(content)
        env = {**os.environ}
        if base_sha:
            env["BASE_SHA"] = base_sha
        else:
            env.pop("BASE_SHA", None)
        return subprocess.run(
            ["bash", str(script)],
            cwd=script.parent,
            env=env,
            capture_output=True,
            text=True,
        )

    def test_accepts_ancestor_of_base_and_base_itself(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            script, ancestor_sha, base_sha, _ = self._make_repo(Path(directory))
            for sha in (ancestor_sha, base_sha):
                with self.subTest(sha=sha):
                    result = self._run_check(script, f"{sha}\n", base_sha=base_sha)
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertIn(sha, result.stdout)

    def test_rejects_unreachable_pr_branch_commit(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            script, _, base_sha, pr_sha = self._make_repo(Path(directory))
            result = self._run_check(script, f"{pr_sha}\n", base_sha=base_sha)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("not an ancestor of base", result.stderr)

    def test_rejects_malformed_or_missing_sha(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            script, ancestor_sha, base_sha, _ = self._make_repo(Path(directory))
            split_sha = f"{ancestor_sha[:20]}\n{ancestor_sha[20:]}\n"
            for bad, base in (
                (ancestor_sha[:12], base_sha),
                ("main\n", base_sha),
                ("", ""),
                (f"{ancestor_sha}\r\n", base_sha),
                (split_sha, base_sha),
            ):
                with self.subTest(bad=bad, has_base=bool(base)):
                    result = self._run_check(script, bad, base_sha=base)
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn("40-char lowercase hex", result.stderr)

    def test_rejects_unresolvable_revision_with_and_without_base_sha(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            script, _, base_sha, _ = self._make_repo(Path(directory))
            for base in ("", base_sha):
                with self.subTest(has_base=bool(base)):
                    result = self._run_check(script, "0" * 40 + "\n", base_sha=base)
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn("does not resolve to a commit", result.stderr)

    def test_rejects_non_hex_base_sha_values(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            script, ancestor_sha, base_sha, _ = self._make_repo(Path(directory))
            for bad_base in ("main", base_sha[:12], base_sha.upper()):
                with self.subTest(bad_base=bad_base):
                    result = self._run_check(script, f"{ancestor_sha}\n", base_sha=bad_base)
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn("BASE_SHA must be a 40-char lowercase hex", result.stderr)

    def test_rejects_unresolvable_base_sha_with_distinct_message(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            script, ancestor_sha, _, _ = self._make_repo(Path(directory))
            result = self._run_check(script, f"{ancestor_sha}\n", base_sha="0" * 40)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("BASE_SHA", result.stderr)
            self.assertIn("does not resolve to a commit", result.stderr)

    def test_allows_existing_commit_when_base_sha_is_empty(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            script, _, _, pr_sha = self._make_repo(Path(directory))
            result = self._run_check(script, f"{pr_sha}\n", base_sha="")
            self.assertEqual(result.returncode, 0, result.stderr)

    def test_build_workflow_runs_revision_check_before_native_build(self) -> None:
        workflow = yaml.safe_load((REPO_ROOT / ".github/workflows/build.yml").read_text())
        job = workflow["jobs"]["unified-kernel"]
        self.assertEqual(job["defaults"]["run"]["working-directory"], "unified-kernel")
        steps = job["steps"]
        names = [step.get("name") for step in steps]
        check_idx = names.index("Validate pinned Rust kernel revision")
        build_idx = names.index("Build native libraries and run C ABI tests")
        self.assertLess(check_idx, build_idx)
        check_step = steps[check_idx]
        self.assertNotIn("if", check_step)
        self.assertFalse(check_step.get("continue-on-error", False))
        self.assertEqual(check_step["run"], "./check-rust-revision.sh")
        self.assertEqual(
            check_step["env"]["BASE_SHA"],
            "${{ github.event.pull_request.base.sha || github.event.merge_group.base_sha || '' }}",
        )
        self.assertNotIn("${{", check_step["run"])


if __name__ == "__main__":
    unittest.main()
