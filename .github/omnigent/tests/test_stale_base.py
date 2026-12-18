"""Tests for stale-base overlapping-file detection and summary warning rendering."""

from __future__ import annotations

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
    def test_returns_empty_when_up_to_date_or_no_overlap(self) -> None:
        # GIVEN: PR modifies kernel/src/a.rs, while main either has no new commits or touches b.rs.
        cases = (
            ("identical", {"status": "identical", "ahead_by": 0, "files": []}),
            ("behind", {"status": "behind", "ahead_by": 0, "files": []}),
            (
                "disjoint_files",
                {"status": "ahead", "ahead_by": 12, "files": [{"filename": "kernel/src/b.rs"}]},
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
        self.assertEqual(stale_base.detect_stale_base_overlap(_metadata(), REPO, "", unused_api), "")
        unused_api.assert_not_called()

    def test_github_json_jq_projection_extracts_required_fields(self) -> None:
        # GIVEN: a realistic GitHub compare API payload.
        raw_payload = {
            "status": "ahead",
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
            "status": "ahead",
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
            result = stale_base._github_json(f"repos/{REPO}/compare/{HEAD_SHA}...{BASE_SHA}")
        self.assertEqual(result, expected)
        jq_expr = check_output.call_args.args[0][4]
        projected = subprocess.check_output(
            ["jq", jq_expr], input=json.dumps(raw_payload), text=True
        )
        # THEN: the real jq binary produces the exact expected structure.
        self.assertEqual(json.loads(projected), expected)

    def test_detects_direct_and_renamed_file_overlap_and_caps_listed_files(self) -> None:
        # GIVEN: main is 7 commits ahead and modified 6 overlapping files (including a rename).
        pr_paths = [f"kernel/src/f{i}.rs" for i in range(6)]
        response = {
            "status": "ahead",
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

    def test_singular_grammar_and_sanitizes_unsafe_base_ref(self) -> None:
        # GIVEN: 1 commit behind, 1 overlapping file, and a base ref with unsafe markdown chars.
        get_json = Mock(
            return_value={
                "status": "ahead",
                "ahead_by": 1,
                "files": [{"filename": "kernel/src/only.rs"}],
            }
        )

        # WHEN: detecting stale-base overlap.
        warning = stale_base.detect_stale_base_overlap(
            _metadata(base_ref="main\n[bad](https://evil)"),
            REPO,
            _diff("kernel/src/only.rs"),
            get_json,
        )

        # THEN: unsafe ref falls back to generic label and singular grammar is used.
        self.assertIn("1 commit behind the base branch", warning)
        self.assertIn("modified an overlapping file", warning)
        self.assertNotIn("https://evil", warning)

    def test_cli_fails_open_on_github_api_error(self) -> None:
        # GIVEN: valid metadata and patch files, but GitHub compare fails transiently.
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            meta_path = root / "meta.json"
            patch_path = root / "pr.diff"
            out_path = root / "warning.txt"
            meta_path.write_text(json.dumps(_metadata()), encoding="utf-8")
            patch_path.write_text(_diff("kernel/src/a.rs"), encoding="utf-8")
            argv = [
                "stale_base.py",
                "--metadata", str(meta_path),
                "--patch", str(patch_path),
                "--repository", REPO,
                "--output", str(out_path),
            ]

            # WHEN: running CLI while _github_json raises CalledProcessError.
            with patch.object(sys, "argv", argv), patch.object(
                stale_base,
                "_github_json",
                side_effect=subprocess.CalledProcessError(1, ["gh", "api"]),
            ):
                stale_base.main()

            # THEN: CLI exits cleanly and writes an empty warning file.
            self.assertEqual(out_path.read_text(encoding="utf-8"), "")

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

        # THEN: warning appears prominently above Overall assessment and strip_review_body ignores it.
        self.assertIn(warning, comment)
        self.assertLess(comment.index(warning), comment.index("<details><summary>Overall assessment"))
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
        self.assertTrue(check_step.get("continue-on-error"))
        self.assertIn("stale_base.py", check_step["run"])
        self.assertIn("--output /tmp/stale_base_warning.txt", check_step["run"])
        self.assertIn("--stale-base-warning /tmp/stale_base_warning.txt", steps[pub_idx]["run"])


if __name__ == "__main__":
    unittest.main()
