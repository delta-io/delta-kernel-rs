"""Offline behavioral replay tests for frozen verdict cases and workflow isolation."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

OMNIGENT = Path(__file__).resolve().parents[1]
WORKFLOWS = OMNIGENT.parent / "workflows"
sys.path.insert(0, str(OMNIGENT))

import verdict_eval


def _no_request(cid: str) -> dict[str, str]:
    return {
        "id": cid, "status": "no_request", "source": "none",
        "quote": "", "evidence_comment_id": "", "reason": "",
    }


def _fake_claude_for(case_id: str):
    """Return a deterministic claude CLI responder matching each frozen verdict case."""

    def respond(command, **kwargs):
        payload = json.loads(kwargs["input"])
        by_id = {c["id"]: c for c in payload["comments"]}
        decisions = [
            _no_request(cid) for cid in by_id if cid.startswith(("conversation-", "review-"))
        ]
        if case_id == "fixed":
            decisions.append({
                "id": "inline-201", "status": "fixed", "source": "source",
                "quote": '    value.ok_or("missing count")', "evidence_comment_id": "",
                "reason": "",
            })
        elif case_id == "unsubstantiated":
            decisions.extend([
                {"id": "inline-201", "status": "blocked", "source": "none", "quote": "",
                 "evidence_comment_id": "",
                 "reason": "unwrap() is still present in read_count."},
                _no_request("inline-202"),
            ])
        elif case_id == "mixed":
            decisions.extend([
                {"id": "inline-201", "status": "fixed", "source": "source",
                 "quote": "pub const MAX_RETRIES: u8 = 3;", "evidence_comment_id": "",
                 "reason": ""},
                {"id": "inline-202", "status": "blocked", "source": "none", "quote": "",
                 "evidence_comment_id": "",
                 "reason": "parse_limit still calls unwrap()."},
            ])
        elif case_id == "nit_declined_and_withdrawn":
            decisions.extend([
                {"id": "inline-201", "status": "nit_declined", "source": "none", "quote": "",
                 "evidence_comment_id": "inline-202", "reason": ""},
                _no_request("inline-202"),
                {"id": "inline-203", "status": "withdrawn", "source": "none", "quote": "",
                 "evidence_comment_id": "inline-204", "reason": ""},
                _no_request("inline-204"),
            ])
        elif case_id == "out_of_scope_isolation":
            # Confirm out-of-scope text was stripped before the model saw the trusted review.
            assert "legacy_unwrap" not in by_id["conversation-100"]["body"]
        else:
            raise AssertionError(f"unexpected claude invocation for {case_id}")
        stdout = json.dumps({"is_error": False, "structured_output": {"decisions": decisions}})
        return subprocess.CompletedProcess(command, 0, stdout=stdout, stderr="")

    return respond


class VerdictEvalTest(unittest.TestCase):
    def test_verdict_eval_runs_without_installed_packages(self):
        result = subprocess.run(
            [sys.executable, "-E", "-S", "-c", "import verdict_eval; "
             "assert verdict_eval.discover_cases()"],
            cwd=OMNIGENT, capture_output=True, text=True, timeout=30, check=False,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_corpus_labels_match_frozen_input_digests(self):
        cases = verdict_eval.discover_cases()
        self.assertEqual(cases, [
            "fixed", "mixed", "nit_declined_and_withdrawn",
            "out_of_scope_isolation", "pre_llm_unresolved_thread", "unsubstantiated",
        ])
        for name in cases:
            with self.subTest(case=name):
                inp = json.loads((verdict_eval.VERDICT_CORPUS / f"{name}.input.json").read_text())
                lbl = json.loads((verdict_eval.VERDICT_CORPUS / f"{name}.labels.json").read_text())
                self.assertEqual(inp["id"], name)
                self.assertEqual(lbl["case_id"], name)
                self.assertEqual(lbl["input_digest"], verdict_eval.digest(inp))
                review_ids = {r["id"] for r in inp.get("reviews", [])}
                for comment in inp.get("review_comments", []):
                    self.assertIn(comment.get("pull_request_review_id"), review_ids)

    def test_all_frozen_cases_score_pass_with_real_verdict_logic(self):
        for name in verdict_eval.discover_cases():
            with self.subTest(case=name), tempfile.TemporaryDirectory() as directory:
                inp = json.loads((verdict_eval.VERDICT_CORPUS / f"{name}.input.json").read_text())
                lbl = json.loads((verdict_eval.VERDICT_CORPUS / f"{name}.labels.json").read_text())
                with mock.patch("verdict.subprocess.run", side_effect=_fake_claude_for(name)):
                    record = verdict_eval.run_case(
                        inp, output=Path(directory) / name, model="test-model",
                        runtime="test-runtime", labels=lbl,
                    )
                self.assertEqual(record["status"], "complete", record.get("error"))
                self.assertTrue(record["score"]["passed"], record["score"])

    def test_empty_decisions_fail_scoring_even_when_withhold_mentions_comment(self):
        inp = json.loads((verdict_eval.VERDICT_CORPUS / "unsubstantiated.input.json").read_text())
        lbl = json.loads((verdict_eval.VERDICT_CORPUS / "unsubstantiated.labels.json").read_text())

        def empty_model(command, **kwargs):
            out = json.dumps({"is_error": False, "structured_output": {"decisions": []}})
            return subprocess.CompletedProcess(command, 0, stdout=out, stderr="")

        with tempfile.TemporaryDirectory() as directory, mock.patch(
            "verdict.subprocess.run", side_effect=empty_model
        ):
            record = verdict_eval.run_case(
                inp, output=Path(directory) / "run", model="test-model",
                runtime="test-runtime", labels=lbl,
            )
        self.assertEqual(record["outcome"], "withheld")
        self.assertFalse(record["score"]["passed"])
        self.assertTrue(record["score"]["malformed_problems"])
        self.assertTrue(record["score"]["decision_mismatches"])

    def test_unsubstantiated_false_fixed_quote_is_withheld_and_fails_decision_score(self):
        inp = json.loads((verdict_eval.VERDICT_CORPUS / "unsubstantiated.input.json").read_text())
        lbl = json.loads((verdict_eval.VERDICT_CORPUS / "unsubstantiated.labels.json").read_text())

        def lying_model(command, **kwargs):
            decisions = [
                _no_request("conversation-100"),
                _no_request("review-301"),
                {"id": "inline-201", "status": "fixed", "source": "source",
                 "quote": '    value.ok_or("missing count")', "evidence_comment_id": "",
                 "reason": ""},
                _no_request("review-302"),
                _no_request("inline-202"),
            ]
            out = json.dumps({"is_error": False, "structured_output": {"decisions": decisions}})
            return subprocess.CompletedProcess(command, 0, stdout=out, stderr="")

        with tempfile.TemporaryDirectory() as directory, mock.patch(
            "verdict.subprocess.run", side_effect=lying_model
        ):
            record = verdict_eval.run_case(
                inp, output=Path(directory) / "run", model="test-model",
                runtime="test-runtime", labels=lbl,
            )
        self.assertEqual(record["outcome"], "withheld")
        self.assertIn("quote did not match pinned evidence", record["withhold_body"])
        self.assertFalse(record["score"]["passed"])
        self.assertIn("inline-201", record["score"]["decision_mismatches"][0])

    def test_cli_check_labels_fails_when_label_file_is_missing(self):
        inp_src = verdict_eval.VERDICT_CORPUS / "pre_llm_unresolved_thread.input.json"
        with tempfile.TemporaryDirectory() as directory:
            copied = Path(directory) / "orphan.input.json"
            copied.write_text(inp_src.read_text())
            result = subprocess.run(
                [sys.executable, "-E", "-S", str(OMNIGENT / "verdict_eval.py"),
                 "run", str(copied), "--output", str(Path(directory) / "out"),
                 "--model", "test-model", "--runtime", "local", "--check-labels"],
                cwd=OMNIGENT, capture_output=True, text=True, timeout=30, check=False,
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("missing labels file", result.stderr)

    def test_frozen_github_forbids_writes_and_source_tree_rejects_escape(self):
        inp = json.loads((verdict_eval.VERDICT_CORPUS / "fixed.input.json").read_text())
        fake = verdict_eval.FrozenGitHub(inp)
        with self.assertRaises(RuntimeError):
            fake.write("POST", "repos/o/r/pulls/7/reviews", {"event": "APPROVE"})
        with tempfile.TemporaryDirectory() as directory:
            for bad in ("../escape", "/tmp/escape", ".git/HEAD"):
                with self.subTest(path=bad), self.assertRaises(ValueError):
                    verdict_eval.source_tree(Path(directory), {bad: "x"})

    def test_verify_artifacts_withholds_credentials(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "run.json"
            for text in ("secret-sentinel", "Authorization: Bearer abc", "token=abc"):
                path.write_text(text)
                with self.assertRaisesRegex(ValueError, "withheld"):
                    verdict_eval.verify_artifacts(Path(directory), "secret-sentinel")
            path.write_text('{"status": "complete"}')
            verdict_eval.verify_artifacts(Path(directory), "secret-sentinel")

    def test_verdict_workflow_evaluation_and_dry_run_isolation(self):
        import yaml

        workflow = yaml.safe_load((WORKFLOWS / "ai-verdict.yml").read_text())
        inputs = workflow[True]["workflow_dispatch"]["inputs"]
        self.assertEqual(
            set(inputs["evaluation_case"]["options"]),
            {"", "all", *verdict_eval.discover_cases()},
        )
        verify_if = workflow["jobs"]["verify"]["if"]
        self.assertIn("inputs.dry_run || inputs.evaluation_case != ''", verify_if)
        verify_steps = {s["name"]: s for s in workflow["jobs"]["verify"]["steps"] if "name" in s}
        self.assertEqual(
            verify_steps["Run verdict behavioral replay"]["if"],
            "inputs.evaluation_case != ''",
        )
        for live_step in (
            "Collect the live PR revision",
            "Materialize PR source reference",
            "Verify resolved feedback against the reviewed commit",
        ):
            self.assertEqual(verify_steps[live_step]["if"], "inputs.evaluation_case == ''")
        self.assertEqual(
            verify_steps["Verify resolved feedback against the reviewed commit"]["env"][
                "VERDICT_DRY_RUN"
            ],
            "${{ inputs.dry_run }}",
        )
        trigger_step = next(
            s for s in workflow["jobs"]["authorize"]["steps"] if s.get("id") == "trigger"
        )
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "out"
            both = subprocess.run(
                ["bash", "-c", trigger_step["run"]], capture_output=True, text=True,
                env={**os.environ, "EVENT_NAME": "workflow_dispatch", "DISPATCH_PR": "7",
                     "DISPATCH_EVAL_CASE": "fixed", "GITHUB_OUTPUT": str(output)},
            )
            self.assertNotEqual(both.returncode, 0)
            eval_only = subprocess.run(
                ["bash", "-c", trigger_step["run"]], capture_output=True, text=True,
                env={**os.environ, "EVENT_NAME": "workflow_dispatch", "DISPATCH_PR": "",
                     "DISPATCH_EVAL_CASE": "fixed", "GITHUB_OUTPUT": str(output)},
            )
            self.assertEqual(eval_only.returncode, 0, eval_only.stderr)


if __name__ == "__main__":
    unittest.main()
