"""Exercise the publication workflow step through its CLI and authenticated transport boundary."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).parents[1]))
try:
    import review_metrics
finally:
    sys.path.pop(0)


def _install_fake_github(root: Path) -> Path:
    """Capture comment and Check Run writes, rejecting inline comments with HTTP 422."""
    state = root / "state.json"
    state.write_text("[]")
    gh = root / "gh"
    gh.write_text(
        "#!/usr/bin/env python3\n"
        "import json, os, pathlib, sys\n"
        "state = pathlib.Path(os.environ['FAKE_STATE'])\n"
        "rows = json.loads(state.read_text())\n"
        "i = sys.argv.index('--method')\n"
        "method, path = sys.argv[i + 1:i + 3]\n"
        "if method == 'GET':\n"
        "    if '/issues/comments/' in path:\n"
        "        result = next(r for r in rows if str(r['id']) == path.rsplit('/', 1)[1])\n"
        "    else:\n"
        "        result = rows if '/issues/' in path else []\n"
        "elif '/pulls/' in path:\n"
        "    print('HTTP 422', file=sys.stderr)\n"
        "    sys.exit(1)\n"
        "else:\n"
        "    source = sys.argv[sys.argv.index('--input') + 1]\n"
        "    payload = (json.load(sys.stdin) if source == '-' else\n"
        "               json.loads(pathlib.Path(source).read_text()))\n"
        "    if method == 'PATCH':\n"
        "        result = next(r for r in rows if str(r['id']) == path.rsplit('/', 1)[1])\n"
        "        result.update(payload)\n"
        "    else:\n"
        "        n = len(rows) + 1\n"
        "        result = dict(payload, id=n, user={'login':'github-actions[bot]', 'type':'Bot'},\n"
        "            html_url=f'https://github.com/example/project/pull/1#issuecomment-{n}')\n"
        "        rows.append(result)\n"
        "    state.write_text(json.dumps(rows))\n"
        "print(json.dumps(result))\n"
    )
    gh.chmod(0o755)
    return state


class PublicationWorkflowTest(unittest.TestCase):
    def test_check_uses_validation_output_with_or_without_comment_publication(self):
        repository = Path(__file__).resolve().parents[3]
        workflow = yaml.safe_load((repository / ".github/workflows/ai-review.yml").read_text())
        steps = {step.get("name"): step for step in workflow["jobs"]["review"]["steps"]}
        for name in ("Mint App token", "Publish review findings and summary"):
            self.assertIn("steps.review.outputs.ready == 'true'", steps[name]["if"])
        cleanup = "Summarize AI review inputs"
        for name in ("Validate review output", cleanup):
            self.assertEqual(steps[name]["env"]["REVIEW_RESULTS"],
                             "${{ steps.run_review.outputs.review_results }}")
        check = "Publish non-blocking PR check"
        self.assertIn("steps.review.outputs.ready == 'true'", steps[check]["env"]["REVIEW_READY"])

        with tempfile.TemporaryDirectory() as directory:
            # GIVEN: The stream replays a prefix of a report with one finding and a separate note.
            root = Path(directory)
            state = _install_fake_github(root)
            marker = "c" * 32
            start = f"<!-- AI_REVIEW_START_{marker} -->\n"
            end = f"\n<!-- AI_REVIEW_END_{marker} -->"
            claim = "Replay drops the replacement Add."
            attribution = "maintainer-claude-reviewer, delta-protocol-reviewer"
            rule = "LATEST_ACTION_PER_LOGICAL_FILE"
            note = "The helper drops a read error on the base too."
            report = json.dumps({
                "assessment": "Replay can lose a live file.",
                "findings": [{
                    "id": "ShouldFix1", "path": "file.rs", "line": 1, "side": "RIGHT",
                    "body": f"{claim}\n\nExplanation: A path-only key hides an Add with a new DV."
                            "\nSuggested fix: Include the DV identity.",
                    "sources": [
                        {"reviewer": "maintainer-claude-reviewer", "rule_id": None},
                        {"reviewer": "delta-protocol-reviewer", "rule_id": rule},
                    ],
                }],
                "out_of_scope": [{
                    "id": "OutOfScope1", "severity": "Should Fix", "body": note,
                    "sources": [{"reviewer": "docs-reviewer", "rule_id": None}],
                }],
            })
            (root / "review_scope.json").write_text('{"mode":"full"}')
            diff = (
                "diff --git a/file.rs b/file.rs\n--- a/file.rs\n+++ b/file.rs\n"
                "@@ -1 +1 @@\n-old\n+new\n"
            )
            for name in ("pr_diff.txt", "github_pr_diff.txt"):
                (root / name).write_text(diff)
            (root / "trusted_bot_logins.json").write_text('["github-actions"]')
            output = root / "output"
            events = root / "events"
            evidence = json.dumps({
                "event": "result", "valid": True, "role": "delta-protocol-reviewer",
                "attempt": "d" * 64, "rules": {rule: 1},
            }) + "\n"
            events.write_text(evidence)
            results = root / "results"
            raw = root / "review_raw_output.txt"

            def run_step(name):
                return subprocess.run(
                    ["bash", "-c", steps[name]["run"].replace("/tmp/", f"{root}/")],
                    cwd=repository, capture_output=True, text=True,
                    env={
                        "PATH": f"{root}:{os.environ['PATH']}", "FAKE_STATE": str(state),
                        "HEAD_SHA": "a" * 40, "GITHUB_BASE_SHA": "b" * 40, "GITHUB_SHA": "e" * 40,
                        "REVIEW_BASE_SHA": "b" * 40, "PR_NUMBER": "1", "REPO": "example/project",
                        "RUN_URL": "https://github.com/example/project/actions/runs/1",
                        "REVIEW_MARKER": marker, "GITHUB_OUTPUT": str(output),
                        "REVIEW_STATUS": "0", "LLM_API_KEY": "", "REVIEW_METRICS": str(events),
                        "REVIEW_RESULTS": str(results), "GITHUB_STEP_SUMMARY": str(root / "summary"),
                        "BOT_TOKEN": "", "GH_TOKEN": "test-token", "REVIEW_READY": "true",
                        "JOB_CANCELLED": "false",
                    },
                )

            # WHEN: A malformed tail prevents publication, then a complete report passes.
            raw.write_text(start + report + " extra" + end)
            rejected = run_step("Validate review output")
            self.assertNotEqual(rejected.returncode, 0)
            self.assertIn("Expected a single JSON object with unique keys", rejected.stdout)
            self.assertNotIn(claim, rejected.stdout + rejected.stderr)
            self.assertFalse(output.exists())
            self.assertFalse((root / "review_report.json").exists())

            # WHEN: A valid report has only metrics, validation warns and keeps the finding.
            raw.write_text(start + report + end)
            missing = run_step("Validate review output")
            self.assertEqual(missing.returncode, 0, missing.stdout + missing.stderr)
            self.assertIn("::warning::", missing.stdout)
            self.assertIn("rule links", missing.stdout)
            check_body = (root / "review_output.txt").read_text()
            self.assertIn(claim, check_body)
            self.assertNotIn(rule, check_body)

            # WHEN: The result log corroborates the same finding on a subsequent run.
            output.unlink()
            results.write_text(evidence)
            events.write_text(evidence)
            raw.write_text(start + report[:40] + start + report + end)
            result = run_step("Validate review output")
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertEqual(output.read_text(), "ready=true\n")

            # THEN: The Check can publish before any comment step has run.
            result = run_step(check)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            summary = json.loads(state.read_text())[-1]["output"]["summary"]
            self.assertIn(note, summary)

            # WHEN: GitHub rejects the inline comment and the publisher retries in Conversation.
            result = run_step("Publish review findings and summary")
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            record = json.loads((root / "publication_record.json").read_text())
            self.assertTrue(record["complete"], record["errors"])
            self.assertEqual(record["findings"][0]["placement"], "conversation")

            # THEN: The Check is unchanged and both views identify the rejected inline location.
            result = run_step(check)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            _, main, finding, repeated = json.loads(state.read_text())
            self.assertEqual(repeated["output"]["summary"], summary)
            self.assertIn(note, main["body"])
            self.assertIn(claim, main["body"])
            self.assertIn(finding["html_url"], main["body"])
            self.assertIn("ai-review-revision", main["body"])
            self.assertNotIn(note, finding["body"])
            link = (f"[{rule}](https://github.com/example/project/blob/{'e' * 40}/"
                    ".agents/rules/rule_latest_action_per_logical_file.md)")
            for body in (summary, finding["body"], main["body"]):
                self.assertEqual(body.count(link), 1)
            for body in (summary, finding["body"]):
                for value in (claim, attribution, "`file.rs:1` (head)"):
                    self.assertIn(value, body)
                self.assertNotIn(marker, body)
                self.assertNotIn('"findings":', body)
            observed = list(map(json.loads, events.read_text().splitlines()))
            self.assertEqual(observed[1], dict(event="report", length=len(report), replays=1,
                                               findings=1, notes=1))
            self.assertEqual(observed[3], dict(event="publication", complete=True))
            self.assertEqual(observed[-1], dict(event="check", length=len(summary)))
            self.assertNotIn(claim, events.read_text())
            metrics = review_metrics.summary(observed)
            self.assertIn(
                f"Validated report chars {len(report)} | Truncated stream copies 1 | "
                "In scope 1 | Out of scope 1", metrics,
            )
            self.assertIn(
                f"Check summary chars {len(summary)} | Comment publication complete true", metrics,
            )

            result = run_step(cleanup)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertFalse(results.exists())
            self.assertFalse(events.exists())

    def test_missing_publication_events_leave_counts_and_completion_unknown(self):
        metrics = review_metrics.summary([])
        self.assertIn(
            "Validated report chars unknown | Truncated stream copies unknown | "
            "In scope unknown | Out of scope unknown", metrics,
        )
        self.assertIn("Check summary chars unknown | Comment publication complete unknown", metrics)

    def test_preparation_failure_reason_reaches_the_pr_comment_and_check(self):
        # GIVEN: task preparation failed before model execution could start.
        repository = Path(__file__).resolve().parents[3]
        workflow = yaml.safe_load((repository / ".github/workflows/ai-review.yml").read_text())
        steps = [step for job in workflow["jobs"].values() for step in job.get("steps", [])]
        check = next(step for step in steps if step.get("name") == "Publish non-blocking PR check")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            state = _install_fake_github(root)
            reason = "AI review could not start: review scope preparation failed."
            (root / "check-summary.txt").write_text(reason + "\n")
            (root / "review_output.txt").write_text("Validated assessment.\n")
            env = {
                **os.environ, "PATH": f"{root}:{os.environ['PATH']}", "FAKE_STATE": str(state),
                "HEAD_SHA": "a" * 40, "PR_NUMBER": "1", "REPO": "example/project",
                "RUN_URL": "https://github.com/example/project/actions/runs/1",
                "BOT_TOKEN": "", "GH_TOKEN": "test-token", "REVIEW_READY": "false",
            }

            cases = (
                ("false", "false", 1),
                ("true", "false", 0),
                ("false", "true", 0),
            )
            for ready, cancelled, expected_comments in cases:
                with self.subTest(ready=ready, cancelled=cancelled):
                    state.write_text("[]")
                    # WHEN: the final status publisher handles this run's completion state.
                    result = subprocess.run(
                        ["bash", "-c", check["run"].replace("/tmp/", f"{root}/")],
                        cwd=repository, capture_output=True, text=True,
                        env={
                            **env,
                            "REVIEW_READY": ready, "JOB_CANCELLED": cancelled,
                        },
                    )
                    # THEN: Only unavailable reviews use the diagnostic file.
                    self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                    rows = json.loads(state.read_text())
                    report = next(row for row in rows if row.get("name") == "AI Review Summary")
                    self.assertEqual(report["conclusion"], "neutral")
                    expected = "Validated assessment." if ready == "true" else reason
                    self.assertIn(expected, report["output"]["summary"])
                    comments = [row for row in rows if "body" in row]
                    self.assertEqual(len(comments), expected_comments)
                    if comments:
                        self.assertIn(reason, comments[0]["body"])
                        self.assertIn(env["RUN_URL"], comments[0]["body"])
            self.assertEqual(check["env"]["JOB_CANCELLED"], "${{ job.status == 'cancelled' }}")


if __name__ == "__main__":
    unittest.main()
