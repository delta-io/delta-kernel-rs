"""Tests for stale-base overlapping-file detection and summary warning rendering."""

from __future__ import annotations

import contextlib
import io
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import yaml

sys.path.insert(0, str(Path(__file__).parents[1]))
try:
    import stale_base
    from review_publish import format_review_summary, strip_review_body
finally:
    sys.path.pop(0)

REPO = "delta-io/delta-kernel-rs"
BASE_SHA = "a" * 40
HEAD_SHA = "b" * 40


def _metadata(*, base_ref: str = "main") -> dict:
    return {
        "number": 42,
        "base": {"ref": base_ref, "sha": BASE_SHA},
        "head": {"ref": "feature", "sha": HEAD_SHA},
    }


def _diff(*paths: str) -> str:
    return "".join(
        f"diff --git a/{p} b/{p}\n--- a/{p}\n+++ b/{p}\n@@ -1 +1 @@\n-old\n+new\n"
        for p in paths
    )


class StaleBaseTest(unittest.TestCase):
    def test_returns_empty_when_up_to_date_invalid_ahead_by_or_no_overlap(self) -> None:
        # GIVEN: PR modifies kernel/src/a.rs, while main is unchanged, disjoint, or bad ahead_by.
        cases = (
            ("identical", {"status": "identical", "ahead_by": 0, "files": []}),
            ("behind", {"status": "behind", "ahead_by": 0, "files": []}),
            (
                "bool_ahead",
                {
                    "status": "diverged",
                    "ahead_by": True,
                    "files": [{"filename": "kernel/src/a.rs"}],
                },
            ),
            (
                "str_ahead",
                {
                    "status": "diverged",
                    "ahead_by": "3",
                    "files": [{"filename": "kernel/src/a.rs"}],
                },
            ),
            (
                "disjoint_files",
                {"status": "diverged", "ahead_by": 12, "files": [{"filename": "kernel/src/b.rs"}]},
            ),
        )
        for name, response in cases:
            with self.subTest(case=name):
                get_json = Mock(return_value=response)
                # WHEN: checking stale-base overlap.
                warning = stale_base.detect_stale_base_overlap(
                    _metadata(), REPO, _diff("kernel/src/a.rs"), get_json
                )
                # THEN: no warning is produced and compare used head...base order.
                self.assertEqual(warning, "")
                get_json.assert_called_once_with(
                    f"repos/{REPO}/compare/{HEAD_SHA}...{BASE_SHA}"
                )

        # Empty diff skips the API call entirely.
        unused_api = Mock()
        empty = stale_base.detect_stale_base_overlap(_metadata(), REPO, "", unused_api)
        self.assertEqual(empty, "")
        unused_api.assert_not_called()

    def test_rejects_malformed_inputs_and_compare_responses(self) -> None:
        bad_base = _metadata()
        bad_base["base"]["sha"] = "short"
        bad_head = _metadata()
        bad_head["head"]["sha"] = "../x"
        str_base = _metadata()
        str_base["base"] = "main"
        for label, meta, repo, expected in (
            ("bad_repo", _metadata(), "../evil/repo", "invalid repository"),
            ("non_dict_meta", [], REPO, "metadata must be a JSON object"),
            ("str_base", str_base, REPO, "base and head must be JSON objects"),
            ("bad_base_sha", bad_base, REPO, "invalid base SHA"),
            ("bad_head_sha", bad_head, REPO, "invalid head SHA"),
        ):
            with self.subTest(case=label):
                unused_api = Mock()
                with self.assertRaisesRegex(ValueError, expected):
                    stale_base.detect_stale_base_overlap(meta, repo, _diff("a.rs"), unused_api)
                unused_api.assert_not_called()

        for label, resp, expected in (
            ("none_response", None, "comparison response must be a JSON object"),
            ("list_response", [], "comparison response must be a JSON object"),
            (
                "dict_files",
                {"status": "diverged", "ahead_by": 2, "files": {"a": 1}},
                "comparison files must be a list",
            ),
        ):
            with self.subTest(case=label):
                with self.assertRaisesRegex(ValueError, expected):
                    stale_base.detect_stale_base_overlap(
                        _metadata(), REPO, _diff("a.rs"), Mock(return_value=resp)
                    )

    def test_github_json_jq_projection_extracts_required_fields(self) -> None:
        # GIVEN: a realistic GitHub compare API payload.
        endpoint = f"repos/{REPO}/compare/{HEAD_SHA}...{BASE_SHA}"
        raw_payload = {
            "status": "diverged",
            "ahead_by": 2,
            "behind_by": 1,
            "files": [
                {"filename": "kernel/src/a.rs", "status": "modified", "patch": "@@ -1 +1 @@"},
                {
                    "filename": "kernel/src/new.rs",
                    "previous_filename": "kernel/src/old.rs",
                    "status": "renamed",
                },
            ],
        }
        expected = {
            "status": "diverged",
            "ahead_by": 2,
            "files": [
                {"filename": "kernel/src/a.rs", "previous_filename": None},
                {"filename": "kernel/src/new.rs", "previous_filename": "kernel/src/old.rs"},
            ],
        }
        with patch.object(
            stale_base.subprocess, "check_output", return_value=json.dumps(expected)
        ) as check_output:
            # WHEN: invoking _github_json.
            result = stale_base._github_json(endpoint)
        check_output.assert_called_once_with(
            ["gh", "api", endpoint, "--jq", stale_base._COMPARE_JQ_FILTER], text=True
        )
        self.assertEqual(result, expected)
        projected = subprocess.check_output(
            ["jq", stale_base._COMPARE_JQ_FILTER], input=json.dumps(raw_payload), text=True
        )
        # THEN: the real jq binary produces the exact expected structure.
        self.assertEqual(json.loads(projected), expected)

    def test_detects_pr_side_rename_and_binary_overlap(self) -> None:
        # GIVEN: PR renames old.rs -> new.rs (pure rename) and modifies binary.bin; main edited both.
        pr_diff = (
            "diff --git a/kernel/src/old.rs b/kernel/src/new.rs\n"
            "similarity index 100%\n"
            "rename from kernel/src/old.rs\n"
            "rename to kernel/src/new.rs\n"
            "diff --git a/assets/blob.bin b/assets/blob.bin\n"
            "Binary files a/assets/blob.bin and b/assets/blob.bin differ\n"
        )
        response = {
            "status": "diverged",
            "ahead_by": 4,
            "files": [
                {"filename": "kernel/src/old.rs"},
                {"filename": "assets/blob.bin"},
            ],
        }
        get_json = Mock(return_value=response)

        # WHEN: detecting stale-base overlap.
        warning = stale_base.detect_stale_base_overlap(_metadata(), REPO, pr_diff, get_json)

        # THEN: both the PR-side rename source and binary path are detected under status=diverged.
        self.assertIn("4 commits behind `main`", warning)
        self.assertIn("`kernel/src/old.rs`", warning)
        self.assertIn("`assets/blob.bin`", warning)

    def test_caps_listed_files_at_five(self) -> None:
        # GIVEN: main is 7 commits ahead and modified 6 overlapping files (including a base rename).
        pr_paths = [f"kernel/src/f{i}.rs" for i in range(6)]
        response = {
            "status": "diverged",
            "ahead_by": 7,
            "files": [
                {"filename": "kernel/src/f0.rs"},
                {"filename": "kernel/src/f1.rs"},
                {"filename": "kernel/src/f2.rs"},
                {"filename": "kernel/src/f3.rs"},
                {"filename": "kernel/src/f4.rs"},
                {"filename": "kernel/src/renamed.rs", "previous_filename": "kernel/src/f5.rs"},
            ],
        }
        get_json = Mock(return_value=response)

        # WHEN: detecting stale-base overlap.
        warning = stale_base.detect_stale_base_overlap(
            _metadata(), REPO, _diff(*pr_paths), get_json
        )

        # THEN: warning names commits behind, first 5 files, remainder count, and rebase advice.
        self.assertIn("7 commits behind `main`", warning)
        self.assertIn(f"`{BASE_SHA[:8]}`", warning)
        self.assertIn("`kernel/src/f0.rs`", warning)
        self.assertIn("`kernel/src/f4.rs`", warning)
        self.assertNotIn("`kernel/src/f5.rs`", warning)
        self.assertIn("and 1 more", warning)
        self.assertIn("Rebase onto `main` and run `/review`", warning)

    def test_handles_300_file_compare_cap_disjoint_and_overlapping(self) -> None:
        # GIVEN: Compare returns 300 disjoint files, and separately 300 files with an overlap.
        disjoint = [{"filename": f"other/file_{i}.rs"} for i in range(300)]
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            reduced = stale_base.detect_stale_base_overlap(
                _metadata(),
                REPO,
                _diff("kernel/src/a.rs"),
                Mock(return_value={"status": "diverged", "ahead_by": 50, "files": disjoint}),
            )
        self.assertIn("::warning::", stderr.getvalue())
        self.assertIn("50 commits behind `main`", reduced)
        self.assertIn("300+ files", reduced)
        self.assertIn("overlap may be incomplete", reduced)

        with_overlap = [{"filename": "kernel/src/a.rs"}, *disjoint[:299]]
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            note = stale_base.detect_stale_base_overlap(
                _metadata(),
                REPO,
                _diff("kernel/src/a.rs"),
                Mock(return_value={"status": "diverged", "ahead_by": 50, "files": with_overlap}),
            )
        self.assertIn("`kernel/src/a.rs`", note)
        self.assertIn("300-file Compare cap", note)
        self.assertIn("overlap may be incomplete", note)
        self.assertNotIn("300+ files", note)

    def test_sanitizes_base_ref_and_file_paths(self) -> None:
        # GIVEN: unsafe base ref, path with backtick/newline, and blank-only path list.
        warning = stale_base.format_stale_base_warning(
            ahead_by=1,
            base_ref="main\n[bad](https://evil)",
            base_sha=BASE_SHA,
            overlapping_files=["   ", "kernel/src/`bad\nfile`.rs"],
        )

        # THEN: unsafe chars are stripped, singular grammar is used, and blank-only returns empty.
        self.assertIn("1 commit behind the base branch", warning)
        self.assertIn("modified an overlapping file", warning)
        self.assertIn("`kernel/src/badfile.rs`", warning)
        self.assertNotIn("https://evil", warning)
        self.assertEqual(
            stale_base.format_stale_base_warning(
                ahead_by=2, base_ref="main", base_sha=BASE_SHA, overlapping_files=["  \t "]
            ),
            "",
        )

    def test_cli_fails_open_on_github_api_error_and_non_dict_metadata(self) -> None:
        # GIVEN: CLI runs against a transient API error and against non-object `[]` metadata.
        for case_name, meta_text, api_side_effect in (
            ("api_error", json.dumps(_metadata()), subprocess.CalledProcessError(1, ["gh", "api"])),
            ("list_metadata", "[]", None),
        ):
            with self.subTest(case=case_name), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                meta_path = root / "meta.json"
                patch_path = root / "pr.diff"
                out_path = root / "warning.txt"
                meta_path.write_text(meta_text, encoding="utf-8")
                patch_path.write_text(_diff("kernel/src/a.rs"), encoding="utf-8")
                argv = [
                    "stale_base.py",
                    "--metadata", str(meta_path),
                    "--patch", str(patch_path),
                    "--repository", REPO,
                    "--output", str(out_path),
                ]
                stderr = io.StringIO()
                with patch.object(sys, "argv", argv), patch.object(
                    stale_base, "_github_json", side_effect=api_side_effect
                ), contextlib.redirect_stderr(stderr):
                    stale_base.main()

                # THEN: CLI exits cleanly, logs a warning, and writes an empty output file.
                self.assertEqual(out_path.read_text(encoding="utf-8"), "")
                self.assertIn("::warning::Stale-base overlap check skipped:", stderr.getvalue())

    def test_summary_renders_warning_without_polluting_strip_review_body(self) -> None:
        # GIVEN: a stale-base warning passed to format_review_summary.
        warning = stale_base.format_stale_base_warning(
            ahead_by=3,
            base_ref="main",
            base_sha=BASE_SHA,
            overlapping_files=["kernel/src/a.rs"],
        )

        # WHEN: formatting the main comment and extracting assessment via strip_review_body.
        comment = format_review_summary(
            overview="Looks clean.",
            head_sha=HEAD_SHA,
            findings=[],
            run_url=f"https://github.com/{REPO}/actions/runs/1",
            stale_base_warning=warning,
        )

        # THEN: warning appears above Overall assessment and strip_review_body ignores it.
        self.assertIn(warning, comment)
        self.assertLess(
            comment.index(warning),
            comment.index("<details><summary>Overall assessment"),
        )
        self.assertEqual(strip_review_body(comment), "Looks clean.")

    def test_workflow_runs_stale_base_check_and_passes_output_to_publication(self) -> None:
        workflow = yaml.safe_load(
            (Path(__file__).parents[2] / "workflows" / "ai-review.yml").read_text()
        )
        steps = workflow["jobs"]["review"]["steps"]
        names = [step.get("name") for step in steps]
        check_idx = names.index("Check for stale-base file overlap")
        pub_idx = names.index("Publish review findings and summary")
        self.assertLess(check_idx, pub_idx)
        check_step = steps[check_idx]
        self.assertEqual(check_step["if"], "steps.review.outputs.ready == 'true'")
        self.assertTrue(check_step.get("continue-on-error"))
        self.assertIn("GH_TOKEN", check_step["env"])
        self.assertIn("stale_base.py", check_step["run"])
        self.assertIn("--metadata /tmp/pr_meta.json", check_step["run"])
        self.assertIn("--patch /tmp/pr_diff.txt", check_step["run"])
        self.assertIn("--output /tmp/stale_base_warning.txt", check_step["run"])
        self.assertIn("--stale-base-warning /tmp/stale_base_warning.txt", steps[pub_idx]["run"])


if __name__ == "__main__":
    unittest.main()
