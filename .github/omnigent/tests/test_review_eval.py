"""Behavioral replay mechanics and scoring, without paid model calls."""

from __future__ import annotations

import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).parents[1]))
from prepare_reviewer import expand_instructions, prepare_bundle as expand_bundle
from review_eval import (
    MARKER,
    ROOT,
    case_context,
    digest,
    prepare_bundle,
    run_case,
    score,
    source_tree,
    validate_trace,
)
from review_eval_trace import record_events

MODELS = {
    name: "test-model" for name in ("default", "maintainer-claude", "maintainer-codex", "disprove")
}


class ReviewEvalTest(unittest.TestCase):
    def case(self):
        return json.loads((ROOT / "evaluations/panic.input.json").read_text())

    def test_input_is_frozen_and_labels_are_not_reviewer_context(self):
        case = self.case()
        case["labels"] = "DO NOT LEAK THIS ANSWER"
        context, diff = case_context(case)
        self.assertNotIn("DO NOT LEAK", context)
        self.assertIn("Review mode: full", context)
        self.assertIn("-    value.ok_or", diff)
        self.assertIn("+    Ok(value.unwrap())", diff)
        changed = dict(case, after={"x.rs": "other source"})
        self.assertNotEqual(digest(case), digest(changed))

    def test_snapshot_without_final_newline_has_valid_diff_positions(self):
        from inline_review import diff_positions

        case = dict(self.case(), before={"a.rs": "old"}, after={"a.rs": "new"})
        _, diff = case_context(case)
        self.assertIn("-old\n\\ No newline at end of file\n+new\n", diff)
        self.assertIn(("a.rs", 1, "RIGHT"), diff_positions(diff))

    def test_source_tree_rejects_escaping_and_history_paths(self):
        with tempfile.TemporaryDirectory() as directory:
            for path in ("../answer", "/tmp/answer", ".git/config"):
                with self.subTest(path=path), self.assertRaises(ValueError):
                    source_tree(Path(directory), {path: "bad"})

    def test_bundle_preserves_prompts_and_isolates_context_and_model_resolution(self):
        import yaml
        from child_task import append_child_task_body

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "context").write_text("## PR data\n")
            (root / "guidance").write_text("## Root AGENTS.md\n")
            (root / "scope.json").write_text(json.dumps({"mode": "full"}))
            (root / "diff.txt").write_text("diff --git a/a.rs b/a.rs\n")
            local_digest = prepare_bundle(
                root / "bundle",
                root / "context",
                root / "guidance",
                root / "scope.json",
                root / "diff.txt",
                root / "trace",
                MODELS,
            )
            config = yaml.safe_load((root / "bundle/config.yaml").read_text())
            self.assertEqual(config["executor"]["model"], "test-model")
            policy_names = list(config["guardrails"]["policies"])
            self.assertLess(
                policy_names.index("evaluation_trace_results"),
                policy_names.index("validate_reviewer_result"),
            )
            self.assertGreater(
                policy_names.index("evaluation_trace_calls"),
                policy_names.index("append_child_task_body"),
            )
            args = config["guardrails"]["policies"]["append_child_task_body"]["function"][
                "arguments"
            ]
            self.assertEqual(args["pr_data_path"], str(root / "context"))
            self.assertEqual(args["root_guidance_path"], str(root / "guidance"))
            self.assertEqual(args["scope_path"], str(root / "scope.json"))
            self.assertEqual(args["full_diff_path"], str(root / "diff.txt"))
            hook = append_child_task_body(**args)
            decision = hook(
                {
                    "type": "tool_call",
                    "data": {
                        "name": "sys_session_send",
                        "arguments": {
                            "agent": "maintainer-claude-reviewer",
                            "args": {"input": "Review this change."},
                        },
                    },
                }
            )
            self.assertEqual(decision["result"], "ALLOW")
            ci_source = root / "ci-reviewer"
            expand_bundle(ci_source)
            for path in ci_source.rglob("config.yaml"):
                config = yaml.safe_load(path.read_text())
                config["skills"] = "none"
                path.write_text(yaml.safe_dump(config, sort_keys=False))
            ci_digest = prepare_bundle(
                root / "ci-bundle",
                root / "context",
                root / "guidance",
                root / "scope.json",
                root / "diff.txt",
                root / "trace",
                MODELS,
                source=ci_source,
            )
            self.assertEqual(local_digest, ci_digest)
            for source in (ROOT / "reviewer").rglob("REVIEW.md"):
                expanded = root / "bundle" / source.relative_to(ROOT / "reviewer")
                self.assertEqual(
                    expanded.read_text(),
                    expand_instructions(source.read_text(), ROOT / "reviewer/shared"),
                )
            self.assertTrue(
                (root / "bundle/agents/disprove-reviewer/tools/python/read_source_file.py").exists()
            )

    def test_trace_preserves_raw_calls_and_results_without_changing_verdict(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "events.jsonl"
            record = record_events(path=str(path))
            events = [
                {
                    "type": "tool_call",
                    "data": {"name": "sys_session_send", "arguments": {"input": "candidate"}},
                },
                {"type": "PHASE_TOOL_RESULT", "data": {"result": "CONTESTED"}},
            ]
            for event in events:
                self.assertEqual(record(dict(event, llm_client=object())), {"result": "ALLOW"})
            self.assertEqual([json.loads(line) for line in path.read_text().splitlines()], events)

    def run_fake(self, root, script, *, mode="gate", timeout=5):
        command = root / "runtime.py"
        command.write_text(script)
        return run_case(
            self.case(),
            mode=mode,
            output=root / "output",
            command=[sys.executable, str(command)],
            models=MODELS,
            runtime="test-runtime",
            timeout=timeout,
        )

    def test_gate_replay_records_raw_evidence_and_runtime_failure(self):
        for script, expected in [
            (
                "print('**Verdict**: CONFIRMED\\n**Scope**: in scope\\n"
                "**Evidence**: unwrap(None) panics')",
                "complete",
            ),
            ("print('**Verdict**: CONFIRMED\\n**Evidence**: missing scope')", "failed"),
            ("print('**Verdict**: CONFIRMED\\n**Scope**:\\n**Evidence**: empty scope')", "failed"),
            (
                "print('**Verdict**: CONFIRMED\\n**Scope**: banana\\n**Evidence**: bad scope')",
                "failed",
            ),
            (
                "print('**Verdict**: CONFIRMED\\n**Scope**: in scope-invalid\\n"
                "**Evidence**: bad suffix')",
                "failed",
            ),
            ("print('**Verdict**: CONFIRMED\\n**Scope**: in scope\\n**Evidence**:\\n')", "failed"),
            ("raise SystemExit(9)", "failed"),
        ]:
            with self.subTest(expected=expected), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                result = self.run_fake(root, script)
                self.assertEqual(result["status"], expected)
                self.assertEqual(json.loads((root / "output/run.json").read_text()), result)
                self.assertIsNone(result["cost_usd"])

    def test_replay_exposes_pr_patch_file_to_source_tools(self):
        script = (
            "import os, sys; sys.path.insert(0, os.environ['PYTHONPATH']); "
            "from source_context import read_source_file; "
            "text = read_source_file('patch', 'pr_diff.txt'); "
            "assert 'value.unwrap()' in text, text; "
            "print('**Verdict**: CONFIRMED\\n**Scope**: in_scope\\n**Evidence**: patch ok')"
        )
        with tempfile.TemporaryDirectory() as directory:
            result = self.run_fake(Path(directory), script, mode="gate")
            self.assertEqual(result["status"], "complete", result.get("error"))

    def test_pipeline_uses_publication_parser_and_requires_trace(self):
        finding = {
            "id": "Blocker1",
            "body": "Missing counts panic on unwrap.",
            "path": "kernel/src/count.rs",
            "line": 2,
            "side": "RIGHT",
        }
        report = json.dumps({
            "assessment": "Missing counts panic on unwrap.",
            "findings": [finding],
            "out_of_scope": [],
        })
        raw = (
            f"<!-- AI_REVIEW_START_{MARKER} -->\n{report}\n"
            f"<!-- AI_REVIEW_END_{MARKER} -->"
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            result = self.run_fake(root, f"print({raw!r})", mode="pipeline")
            self.assertEqual(result["status"], "failed")
            self.assertIn("trace", result["error"])
            publication = json.loads((root / "output/publication.json").read_text())
            self.assertTrue(publication["complete"])
            self.assertEqual(publication["findings"][0]["placement"], "inline")
            self.assertEqual(
                publication["requests"][1]["payload"]["body"].count(finding["body"]), 1
            )
        oversized = (
            f"<!-- AI_REVIEW_START_{MARKER} -->\n"
            + json.dumps({"assessment": "x" * 60_005, "findings": [], "out_of_scope": []})
            + f"\n<!-- AI_REVIEW_END_{MARKER} -->"
        )
        with tempfile.TemporaryDirectory() as directory:
            result = self.run_fake(Path(directory), f"print({oversized!r})", mode="pipeline")
            self.assertEqual(result["status"], "failed")
            self.assertIn("60000", result["error"])
        ctrl = (
            f"<!-- AI_REVIEW_START_{MARKER} -->\n"
            + json.dumps({"assessment": "bad\x07char", "findings": [], "out_of_scope": []})
            + f"\n<!-- AI_REVIEW_END_{MARKER} -->"
        )
        with tempfile.TemporaryDirectory() as directory:
            result = self.run_fake(Path(directory), f"print({ctrl!r})", mode="pipeline")
            self.assertEqual(result["status"], "failed")
            self.assertIn("control", result["error"].lower())

    def test_trace_rejects_dispatches_without_returned_evidence(self):
        clean_json = '{"findings":[],"coverage_gaps":[]}'
        events = []
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "events.jsonl"
            for name in (
                "maintainer-codex-reviewer",
                "error-validity-reviewer",
                "disprove-reviewer",
            ):
                events.append(
                    {
                        "type": "tool_call",
                        "data": {"name": "sys_session_send", "arguments": {"agent": name}},
                    }
                )
                if name != "disprove-reviewer":
                    events.append(
                        {
                            "type": "tool_result",
                            "data": {"result": clean_json},
                            "request_data": {
                                "name": "sys_session_send",
                                "args": {"agent": name, "status": "completed"},
                            },
                        }
                    )
            path.write_text("\n".join(json.dumps(event) for event in events))
            with self.assertRaisesRegex(ValueError, "disprove"):
                validate_trace(path)
            events.append(
                {
                    "type": "tool_result",
                    "data": {"result": "CONTESTED"},
                    "request_data": {
                        "name": "sys_session_send",
                        "args": {"agent": "disprove-reviewer", "status": "completed"},
                    },
                }
            )
            path.write_text("\n".join(json.dumps(event) for event in events))
            validate_trace(path)
            # Failed, missing-status, or malformed-JSON replies must not satisfy quorum.
            for bad_args, bad_result in (
                ({"agent": "error-validity-reviewer", "status": "failed"}, clean_json),
                ({"agent": "error-validity-reviewer"}, clean_json),
                ({"agent": "error-validity-reviewer", "status": 1}, clean_json),
                ({"agent": "error-validity-reviewer", "status": "completed"}, "not JSON"),
            ):
                bad_events = [
                    {
                        "type": "tool_call",
                        "data": {"name": "sys_session_send", "arguments": {"agent": name}},
                    }
                    for name in ("maintainer-codex-reviewer", "error-validity-reviewer")
                ] + [
                    {
                        "type": "tool_result",
                        "data": {"result": clean_json},
                        "request_data": {
                            "name": "sys_session_send",
                            "args": {
                                "agent": "maintainer-codex-reviewer",
                                "status": "completed",
                            },
                        },
                    },
                    {
                        "type": "tool_result",
                        "data": {"result": bad_result},
                        "request_data": {"name": "sys_session_send", "args": bad_args},
                    },
                ]
                path.write_text("\n".join(json.dumps(e) for e in bad_events))
                with self.assertRaisesRegex(ValueError, "quorum"):
                    validate_trace(path)
            # Two completed maintainers satisfy production quorum.
            two_maintainers = [
                {
                    "type": "tool_call",
                    "data": {"name": "sys_session_send", "arguments": {"agent": name}},
                }
                for name in ("maintainer-claude-reviewer", "maintainer-codex-reviewer")
            ] + [
                {
                    "type": "tool_result",
                    "data": {"result": clean_json},
                    "request_data": {
                        "name": "sys_session_send",
                        "args": {"agent": name, "status": "completed"},
                    },
                }
                for name in ("maintainer-claude-reviewer", "maintainer-codex-reviewer")
            ]
            path.write_text("\n".join(json.dumps(e) for e in two_maintainers))
            validate_trace(path)

    def test_dispatch_evaluation_isolated_from_pr_publication(self):
        import ast
        import re
        import yaml

        workflow = yaml.safe_load((ROOT.parent / "workflows/ai-review.yml").read_text())
        steps = workflow["jobs"]["review"]["steps"]
        named = {step["name"]: step for step in steps if "name" in step}
        self.assertLess(
            steps.index(named["Run behavioral replay pilot"]),
            steps.index(named["Materialize reviewer model config"]),
        )
        for name in (
            "Materialize reviewer model config",
            "Collect PR data and build reviewer tasks",
            "Materialize PR source reference",
            "Run AI review",
            "Publish non-blocking PR check",
            "Summarize AI review inputs",
        ):
            self.assertIn("inputs.evaluation_mode != 'gate'", named[name]["if"])
            self.assertIn("inputs.evaluation_mode != 'pipeline'", named[name]["if"])
        script = named["Run behavioral replay pilot"]["run"]
        self.assertIn('command=["omnigent"]', script)
        self.assertIn('result["status"] == "complete"', script)
        self.assertNotIn("OPENAI_BASE_URL", script)
        self.assertIn("eval-", workflow["concurrency"]["group"])
        self.assertIn("ai-review-job-eval-", workflow["jobs"]["review"]["concurrency"]["group"])
        self.assertIn(
            "Behavioral replay requires LLM_API_KEY",
            named["Check LLM credentials available"]["run"],
        )
        self.assertFalse(workflow[True]["workflow_dispatch"]["inputs"]["pr"]["required"])
        for source in re.findall(r"python3[^\n]*<<'PYEOF'\n(.*?)\nPYEOF", script, re.S):
            ast.parse(source)
        self.assertIn("always()", named["Upload behavioral replay evidence"]["if"])
        self.assertIn(
            "steps.evaluation_artifacts.outcome == 'success'",
            named["Upload behavioral replay evidence"]["if"],
        )

    def test_artifact_upload_withholds_credentials_without_rewriting_evidence(self):
        from review_eval import verify_artifacts

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "stdout.txt"
            for text in (
                "fake-eval-sentinel",
                "Authorization: Bearer fake-value",
                "token=fake-value",
            ):
                path.write_text(text)
                with self.assertRaisesRegex(ValueError, "withheld"):
                    verify_artifacts(Path(directory), "fake-eval-sentinel")
                self.assertEqual(path.read_text(), text)
            path.write_text("**Verdict**: CONFIRMED")
            verify_artifacts(Path(directory), "fake-eval-sentinel")

    def test_trace_handles_transformed_dispatch_arguments_from_omnigent_082(self):
        events = []
        agents = ("maintainer-codex-reviewer", "docs-reviewer", "disprove-reviewer")
        for agent in agents:
            events.extend(
                [
                    {
                        "type": "tool_call",
                        "target": "sys_session_send",
                        "data": {"agent": agent, "args": {"input": "canonical context"}},
                    },
                    {
                        "type": "tool_result",
                        "target": "sys_session_send",
                        "request_data": {"name": "sys_session_send", "arguments": {"agent": agent}},
                        "data": {"result": json.dumps({"agent": agent, "status": "launching"})},
                    },
                ]
            )
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "events.jsonl"
            path.write_text("\n".join(json.dumps(e) for e in events))
            with self.assertRaisesRegex(ValueError, "quorum"):
                validate_trace(path)
            for agent in agents:
                result_text = (
                    "CONTESTED"
                    if agent == "disprove-reviewer"
                    else '{"findings":[],"coverage_gaps":[]}'
                )
                events.append(
                    {
                        "type": "tool_result",
                        "target": "sys_session_send",
                        "request_data": {
                            "name": "sys_session_send",
                            "args": {"agent": agent, "status": "completed"},
                        },
                        "data": {"result": result_text},
                    }
                )
            path.write_text("\n".join(json.dumps(e) for e in events))
            validate_trace(path)

    def test_timeout_is_a_failed_run_not_a_clean_review(self):
        with tempfile.TemporaryDirectory() as directory:
            result = self.run_fake(Path(directory), "import time; time.sleep(2)", timeout=1)
            self.assertEqual(result["status"], "failed")

    def test_score_credits_new_true_findings_and_separates_gate_from_pipeline(self):
        labels = {"input_digest": "frozen", "issues": [{"id": "C1", "truth": "true"}]}
        run = {
            "input_digest": "frozen",
            "status": "complete",
            "mode": "pipeline",
            "seconds": 1,
            "cost_usd": None,
        }
        row = {
            "issue_id": "C1",
            "discovered": True,
            "published": True,
            "truth": "true",
            "harmful_fix": False,
            "expected_scope": "in",
            "reported_scope": "in",
            "kind": "runtime",
            "gate_verdict": "CONFIRMED",
            "evidence": "source + gate + final references",
        }
        adjudication = {
            "input_digest": "frozen",
            "run_digest": digest(run),
            "findings": [row, dict(row, issue_id=None)],
        }
        result = score(labels, adjudication, run)
        self.assertEqual(result["discovery_recall"], 1)
        self.assertEqual(result["new_valid_published"], 1)
        self.assertEqual(result["false_published"], 0)
        adjudication["findings"] = [dict(row, truth="false")]
        self.assertEqual(score(labels, adjudication, run)["discovery_recall"], 0)
        adjudication["findings"] = [row]

        run["mode"] = "gate"
        adjudication["run_digest"] = digest(run)
        with self.assertRaises(ValueError):
            score(labels, adjudication, run)
        adjudication["findings"] = [dict(row, discovered=False, published=False)]
        self.assertIsNone(score(labels, adjudication, run)["discovery_recall"])
        run["status"] = "failed"
        with self.assertRaises(ValueError):
            score(labels, adjudication, run)


if __name__ == "__main__":
    unittest.main()
