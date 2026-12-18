import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import merge_report
import verdict
import verdict_state as state

REPO, HEAD, BASE, DIGEST = "o/r", "a" * 40, "b" * 40, "c" * 64


def record(run, status="passed", head=HEAD, base=BASE, digest=DIGEST, author="kaptain[bot]", user_type="Bot"):
    data = {"created_at": f"2026-01-{run:02}T00:00:00Z", "run_id": run, "attempt": 1,
            "head": head, "base": base, "fingerprint": digest, "status": status}
    return {"id": run, "html_url": f"https://github.com/{REPO}/pull/7#issuecomment-{run}",
            "user": {"type": user_type, "login": author},
            "body": state.MARKER + "\n<!-- " + json.dumps(data) + " -->\n\nVerdict"}


class VerdictStateTest(unittest.TestCase):
    def setUp(self):
        self.github = Mock()

    def test_latest_trusted_attempt_distinguishes_fresh_stale_and_missing(self):
        self.github.pages.return_value = [[]]
        self.assertEqual(state.latest(self.github, REPO, 7, "kaptain", HEAD, BASE, DIGEST)["status"], "missing")
        for outcome in ("passed", "failed"):
            with self.subTest(outcome=outcome):
                self.github.pages.return_value = [[record(1, outcome)]]
                result = state.latest(self.github, REPO, 7, "kaptain", HEAD, BASE, DIGEST)
                self.assertTrue(result["fresh"])
                self.assertEqual(result["status"], outcome)
                self.assertIn("issuecomment-1", result["url"])
                self.assertFalse(state.latest(self.github, REPO, 7, "kaptain", HEAD, "d" * 40, DIGEST)["fresh"])
                self.assertFalse(state.latest(self.github, REPO, 7, "kaptain", HEAD, BASE, "e" * 64)["fresh"])
        for outcome in ("pending", "unavailable", "stale"):
            with self.subTest(outcome=outcome):
                self.github.pages.return_value = [[record(1, outcome)]]
                result = state.latest(self.github, REPO, 7, "kaptain", HEAD, BASE, DIGEST)
                self.assertFalse(result["fresh"])
                self.assertEqual(result["status"], outcome)
                self.assertEqual(state.latest(self.github, REPO, 7, "kaptain", HEAD, "d" * 40, DIGEST)["status"], "stale")

    def test_newer_request_wins_even_if_older_attempt_finishes_later(self):
        older = record(1, "passed")
        older["id"] = 999
        newer = record(2, "failed")
        self.github.pages.return_value = [[newer], [older, record(3, author="impostor[bot]"),
                                                        record(4, user_type="User")]]
        result = state.latest(self.github, REPO, 7, "kaptain", HEAD, BASE, DIGEST)
        self.assertEqual(result["status"], "failed")
        self.assertIn("issuecomment-2", result["url"])
        malformed = record(5)
        malformed["body"] = state.MARKER + "\ninvalid"
        self.github.pages.return_value = [[older, malformed]]
        self.assertFalse(state.latest(self.github, REPO, 7, "kaptain", HEAD, BASE, DIGEST)["fresh"])

    def test_verifier_errors_are_unavailable_not_reusable_rejections(self):
        result = verdict.withhold(HEAD, verdict.VerifierUnavailable("the verifier model timed out."))
        self.assertEqual(result["withhold_unavailable"], "true")
        self.github.pages.return_value = [[record(1, "unavailable")]]
        self.assertFalse(state.latest(self.github, REPO, 7, "kaptain", HEAD, BASE, DIGEST)["fresh"])

    def test_parent_state_and_substantive_feedback_change_freshness(self):
        pr = {"head": {"sha": HEAD}, "base": {"sha": BASE}, "title": "title",
              "body": "stack", "state": "open", "draft": False}
        parent = {"merged_at": None, "head": {"sha": "d" * 40}}
        self.github.read.side_effect = [pr, parent, pr, {**parent, "merged_at": "2026-01-01"}]
        with patch.object(state, "trusted_logins", return_value={"bot"}), \
             patch.object(state, "read_comments", return_value=[]), \
             patch.object(state, "unresolved_threads", return_value=[]), \
             patch.object(state, "declared_parent_number", return_value=1):
            original = state.capture(self.github, REPO, 7, HEAD, BASE)
            changed = state.capture(self.github, REPO, 7, HEAD, BASE)
        self.assertNotEqual(original, changed)

    def test_only_exact_commands_and_trusted_automation_are_excluded(self):
        def comment(number, body, login="human", user_type="User"):
            return {"id": number, "body": body, "user": {"login": login, "type": user_type},
                    "created_at": "2026-01-01T00:00:00Z"}
        conversations = [comment(1, "/merge"), comment(2, "/verdict"), comment(3, "/review full"),
                         comment(4, "/merge\nPlease fix this."),
                         comment(5, '<!-- ai-verdict-state -->\nstate', "kaptain[bot]", "Bot"),
                         comment(6, '<!-- merge-command-result -->\nresult', "github-actions[bot]", "Bot"),
                         comment(7, '<!-- ai-verdict-state -->\nspoof', "human", "User")]
        approval = comment(8, "Verified the resolved review feedback against `" + HEAD + "`. "
                           "[AI PR Verdict](https://github.com/o/r/actions/runs/123).",
                           "kaptain[bot]", "Bot")
        self.github.pages.side_effect = [[conversations], [[approval]], [[]]]
        with patch.dict(os.environ, FINAL_REVIEW_APP_LOGIN="kaptain"):
            result = verdict.read_comments(self.github, REPO, 7, {"github-actions"})
        self.assertEqual([item["id"] for item in result], ["conversation-4", "conversation-7"])

    def test_finish_only_caches_a_result_for_unchanged_reviewed_discussion(self):
        pending = record(1, "pending", digest="")
        self.github.read.return_value = pending
        environment = {"REPO": REPO, "PR_NUMBER": "7", "FINAL_REVIEW_APP_LOGIN": "kaptain",
                       "STATE_COMMENT_ID": "1", "GITHUB_RUN_ID": "1", "VERDICT_HEAD": HEAD,
                       "VERDICT_BASE": BASE, "VERDICT_INPUT": DIGEST, "VERDICT_APPROVED": "true",
                       "VERDICT_WITHHELD": "false", "RUN_URL": "https://github.com/o/r/actions/runs/1"}
        for captured, needed, expected in ((DIGEST, False, "passed"), ("d" * 64, False, "stale"),
                                            (DIGEST, True, "stale")):
            with self.subTest(captured=captured, needed=needed), tempfile.TemporaryDirectory() as directory, \
                 patch.dict(os.environ, {**environment, "GITHUB_OUTPUT": str(Path(directory) / "out")}), \
                 patch.object(sys, "argv", ["", "finish"]), patch.object(state, "GitHub", return_value=self.github), \
                 patch.object(state, "context", return_value=(REPO, "7", HEAD, BASE)), \
                 patch.object(state, "capture", return_value=captured), \
                 patch.object(state, "review_needed", return_value=needed), \
                 patch.object(state, "write_record", return_value={"html_url": pending["html_url"]}) as write:
                state.main()
                self.assertEqual(write.call_args.args[3]["status"], expected)
                self.assertIn(f"status={expected}", (Path(directory) / "out").read_text())

    def test_finish_rejects_foreign_status_records_and_classifies_missing_outcomes(self):
        env = {"REPO": REPO, "PR_NUMBER": "7", "FINAL_REVIEW_APP_LOGIN": "kaptain",
               "STATE_COMMENT_ID": "1", "GITHUB_RUN_ID": "1", "VERDICT_HEAD": HEAD,
               "VERDICT_BASE": BASE, "VERDICT_INPUT": DIGEST, "RUN_URL": "https://github.com/o/r/actions/runs/1"}
        for item in (record(1, user_type="User"), record(1, author="impostor[bot]"), record(2)):
            with self.subTest(item=item), patch.dict(os.environ, env), \
                 patch.object(sys, "argv", ["", "finish"]), patch.object(state, "GitHub", return_value=self.github), \
                 patch.object(state, "context", return_value=(REPO, "7", HEAD, BASE)), \
                 patch.object(state, "write_record") as write:
                self.github.read.return_value = item
                with self.assertRaises(ValueError):
                    state.main()
                write.assert_not_called()
        for changes, expected in (({"VERDICT_INPUT": ""}, "unavailable"),
                                  ({"VERDICT_HEAD": "f" * 40}, "stale"), ({}, "unavailable")):
            with self.subTest(changes=changes), tempfile.TemporaryDirectory() as directory, \
                 patch.dict(os.environ, {**env, **changes, "GITHUB_OUTPUT": str(Path(directory) / "out")}, clear=True), \
                 patch.object(sys, "argv", ["", "finish"]), patch.object(state, "GitHub", return_value=self.github), \
                 patch.object(state, "context", return_value=(REPO, "7", HEAD, BASE)), \
                 patch.object(state, "capture", return_value=DIGEST), \
                 patch.object(state, "review_needed", return_value=False), \
                 patch.object(state, "write_record", return_value={"html_url": record(1)["html_url"]}) as write:
                self.github.read.return_value = record(1, "pending")
                state.main()
                self.assertEqual(write.call_args.args[3]["status"], expected)

    def test_inspection_forces_explicit_verdict_and_refreshes_missing_or_stale(self):
        for force, fresh, missing, expected, needs_review in (
                ("true", True, False, "true", "false"),
                ("false", True, False, "false", "false"),
                ("false", False, False, "true", "false"),
                ("false", False, True, "true", "true"),
                ("false", True, True, "true", "true")):
            with self.subTest(force=force, fresh=fresh, missing=missing), tempfile.TemporaryDirectory() as directory, \
                 patch.dict(os.environ, {"FINAL_REVIEW_APP_LOGIN": "kaptain", "FORCE_VERDICT": force,
                                         "GITHUB_OUTPUT": str(Path(directory) / "out")}), \
                 patch.object(sys, "argv", ["", "inspect"]), patch.object(state, "GitHub", return_value=self.github), \
                 patch.object(state, "context", return_value=(REPO, "7", HEAD, BASE)), \
                 patch.object(state, "capture", return_value=DIGEST), \
                 patch.object(state, "latest", return_value={"fresh": fresh, "status": "passed", "url": ""}), \
                 patch.object(state, "review_needed", return_value=missing):
                state.main()
                output=(Path(directory) / "out").read_text()
                self.assertIn(f"needed={expected}\n", output)
                self.assertIn(f"review_needed={needs_review}\n", output)

    def test_fresh_withheld_and_unavailable_results_are_recorded_differently(self):
        pending = record(1, "pending", digest="")
        self.github.read.return_value = pending
        common = {"REPO": REPO, "PR_NUMBER": "7", "FINAL_REVIEW_APP_LOGIN": "kaptain",
                  "STATE_COMMENT_ID": "1", "GITHUB_RUN_ID": "1", "VERDICT_HEAD": HEAD,
                  "VERDICT_BASE": BASE, "VERDICT_INPUT": DIGEST, "VERDICT_APPROVED": "false",
                  "VERDICT_WITHHELD": "true", "RUN_URL": "https://github.com/o/r/actions/runs/1"}
        for unavailable, expected in (("false", "failed"), ("true", "unavailable")):
            with self.subTest(unavailable=unavailable), tempfile.TemporaryDirectory() as directory, \
                 patch.dict(os.environ, {**common, "VERDICT_UNAVAILABLE": unavailable,
                                         "GITHUB_OUTPUT": str(Path(directory) / "out")}), \
                 patch.object(sys, "argv", ["", "finish"]), patch.object(state, "GitHub", return_value=self.github), \
                 patch.object(state, "context", return_value=(REPO, "7", HEAD, BASE)), \
                 patch.object(state, "capture", return_value=DIGEST), \
                 patch.object(state, "review_needed", return_value=False), \
                 patch.object(state, "write_record", return_value={"html_url": pending["html_url"]}) as write:
                state.main()
                self.assertEqual(write.call_args.args[3]["status"], expected)

    def test_review_reusable_call_checks_original_event_and_pr(self):
        root = Path(__file__).resolve().parents[2] / "workflows"
        workflow = yaml.safe_load((root / "ai-review.yml").read_text())
        step = next(item for item in workflow["jobs"]["authorize"]["steps"] if item.get("id") == "trigger")
        for event, body, issue, dispatched, ok in (
                ("issue_comment", "/verdict", "7", "", True),
                ("issue_comment", "/merge", "7", "", True),
                ("issue_comment", "/verdict now", "7", "", False),
                ("issue_comment", "/verdict", "8", "", False),
                ("workflow_dispatch", "", "", "7", True),
                ("workflow_dispatch", "", "", "8", False)):
            with self.subTest(event=event, body=body, issue=issue, dispatched=dispatched), \
                 tempfile.TemporaryDirectory() as directory:
                result = subprocess.run(["bash", "-c", step["run"]], capture_output=True, text=True,
                                        env={**os.environ, "GITHUB_OUTPUT": str(Path(directory) / "out"),
                                             "ACTOR": "alice", "COMMENT_BODY": body, "EVENT_NAME": event,
                                             "ISSUE_NUMBER": issue, "VERDICT_PR": "7", "DISPATCH_PR": "",
                                             "DISPATCH_FULL": "", "CALLER_DISPATCH_PR": dispatched})
                self.assertEqual(result.returncode == 0, ok, result.stderr)
                if ok:
                    self.assertIn("auth_subject=alice", (Path(directory) / "out").read_text())

    def test_standalone_verdict_and_merge_share_review_refresh_without_queue_dependency(self):
        root = Path(__file__).resolve().parents[2] / "workflows"
        workflow = yaml.safe_load((root / "ai-verdict.yml").read_text())
        self.assertEqual(workflow["jobs"]["review"]["uses"], "./.github/workflows/ai-review.yml")
        self.assertIn("needs.inspect.outputs.review_needed", workflow["jobs"]["review"]["if"])
        self.assertIn("!cancelled()", workflow["jobs"]["review"]["if"])
        self.assertIn("!cancelled()", workflow["jobs"]["approve"]["if"])
        self.assertIn("needs.verify.result == 'success'", workflow["jobs"]["approve"]["if"])
        for fragment in ("needs.review.outputs.published", "needs.review.outputs.head_sha",
                         "needs.review.outputs.base_sha"):
            self.assertIn(fragment, workflow["jobs"]["verify"]["if"])
        self.assertIn("needs.start.outputs.comment_id != ''", workflow["jobs"]["finish"]["if"])
        review_workflow = yaml.safe_load((root / "ai-review.yml").read_text())
        self.assertIn("inputs.verdict_pr", review_workflow["concurrency"]["group"])
        self.assertNotIn("needs.start.result", workflow["jobs"]["review"]["if"])
        self.assertNotIn("needs.start.result", workflow["jobs"]["verify"]["if"])
        self.assertEqual(workflow["jobs"]["inspect"]["steps"][-1]["env"]["FORCE_VERDICT"],
                         "${{ inputs.merge_pr == '' }}")
        merge = yaml.safe_load((root / "merge-command.yml").read_text())
        self.assertEqual(merge["jobs"]["verdict"]["needs"], "human")
        self.assertEqual(merge["jobs"]["enqueue"]["needs"], "prepare")
        self.assertEqual(set(merge["jobs"]["report-verdict"]["needs"]), {"human", "report", "verdict"})

    def test_standalone_verdict_allowlist_does_not_require_merge_approvals(self):
        root = Path(__file__).resolve().parents[2] / "workflows"
        workflow = yaml.safe_load((root / "ai-verdict.yml").read_text())
        authorize = workflow["jobs"]["authorize"]
        self.assertNotIn("needs", authorize)
        step = next(item for item in authorize["steps"] if item.get("id") == "access")
        for event, expected in (("issue_comment", "true"), ("workflow_dispatch", "false")):
            with self.subTest(event=event), tempfile.TemporaryDirectory() as directory:
                output = Path(directory) / "out"
                result = subprocess.run(
                    ["bash", "-c", step["run"]], capture_output=True, text=True,
                    env={**os.environ, "GITHUB_OUTPUT": str(output), "AUTH_SUBJECT": "ALICE",
                         "EVENT_NAME": event, "HAS_WRITE": "false", "AI_REVIEW_ALLOWLIST": '["alice"]'})
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn(f"allowed={expected}", output.read_text())


class MergeReportTest(unittest.TestCase):
    def test_create_reports_queue_outcomes(self):
        for result, outcome, title in (("success", "queued", "Added to the merge queue"),
                                       ("success", "already_queued", "Already in the merge queue"),
                                       ("failure", "queued", "Merge request stopped"),
                                       ("success", "", "Merge request stopped")):
            with self.subTest(result=result, outcome=outcome), tempfile.TemporaryDirectory() as directory:
                github = Mock()
                github.write.return_value = {"id": 4, "user": {"login": "kaptain[bot]"}}
                env = {"REPO": REPO, "PR_NUMBER": "7", "APP_SLUG": "kaptain", "RUN_URL": "url",
                       "HUMAN_RESULT": "success", "PREPARE_RESULT": "success", "ENQUEUE_RESULT": result,
                       "ENQUEUE_AUTH": "Passed", "ENQUEUE_HUMAN": "Passed", "ENQUEUE_CI": "Passed",
                       "QUEUE_OUTCOME": outcome, "GITHUB_OUTPUT": str(Path(directory) / "out")}
                with patch.dict(os.environ, env), patch.object(sys, "argv", ["", "create"]), \
                     patch.object(merge_report, "GitHub", return_value=github):
                    merge_report.main()
                self.assertIn(title, github.write.call_args.args[2]["body"])

    def test_create_rejects_an_unexpected_comment_author(self):
        github = Mock()
        github.write.return_value = {"id": 4, "user": {"login": "impostor[bot]"}}
        env = {"REPO": REPO, "PR_NUMBER": "7", "APP_SLUG": "kaptain", "RUN_URL": "url"}
        with patch.dict(os.environ, env), patch.object(sys, "argv", ["", "create"]), \
             patch.object(merge_report, "GitHub", return_value=github), \
             self.assertRaisesRegex(ValueError, "unexpected merge result author"):
            merge_report.main()

    def test_current_verdict_errors_and_link_validation(self):
        github = Mock()
        with patch.object(merge_report, "context", side_effect=ValueError("unavailable")):
            self.assertEqual(merge_report.current_verdict(github, REPO, 7, "kaptain")["status"], "unavailable")
        self.assertEqual(merge_report.verdict_row("Passed", "https://example.org/pull/7#x", REPO), "Passed")

    def test_format_is_minimal_and_queue_headline_is_truthful(self):
        body = merge_report.format_result("queued", "Passed", "Passed", "Passed", "Pending", REPO, 7,
                                          "https://github.com/o/r/actions/runs/1")
        self.assertIn("🚢 Added to the merge queue.", body)
        self.assertNotIn("Merged.", body)
        self.assertEqual([line.split("|")[1].strip() for line in body.splitlines()
                          if line.startswith("| ")][2:],
                         ["Merge Authorization", "Human approvals", "CI", "AI verdict"])
        self.assertNotIn("[🤖 + 🧑]", body)
        self.assertNotIn("reviewer", body)
        self.assertIn("❌ Merge request stopped.", merge_report.format_result(
            "", "Failed", "Not checked", "Not checked", "Not checked", REPO, 7, "url"))

    def test_create_posts_one_comment_without_reviewer_identity(self):
        github = Mock()
        github.write.return_value = {"id": 4, "user": {"login": "kaptain[bot]"}}
        env = {"REPO": REPO, "PR_NUMBER": "7", "APP_SLUG": "kaptain",
               "RUN_URL": "https://github.com/o/r/actions/runs/1", "HUMAN_RESULT": "success",
               "PREPARE_RESULT": "failure", "ENQUEUE_RESULT": "skipped",
               "PREPARE_AUTH": "Passed", "PREPARE_HUMAN": "Passed", "PREPARE_CI": "Failed"}
        with tempfile.TemporaryDirectory() as directory, \
             patch.dict(os.environ, {**env, "GITHUB_OUTPUT": str(Path(directory) / "out")}), \
             patch.object(sys, "argv", ["", "create"]), \
             patch.object(merge_report, "GitHub", return_value=github):
            merge_report.main()
            self.assertIn("comment_id=4", (Path(directory) / "out").read_text())
        body = github.write.call_args.args[2]["body"]
        self.assertIn("❌ Merge request stopped.", body)
        self.assertIn("| CI | Failed · [CI]", body)
        self.assertIn("| AI verdict | Pending |", body)
        self.assertNotIn("reviewer", body)

    def test_failed_human_gate_reports_ai_not_checked(self):
        github = Mock()
        github.write.return_value = {"id": 4, "user": {"login": "kaptain[bot]"}}
        env = {"REPO": REPO, "PR_NUMBER": "7", "APP_SLUG": "kaptain",
               "RUN_URL": "https://github.com/o/r/actions/runs/1", "HUMAN_RESULT": "failure",
               "PREPARE_RESULT": "skipped", "ENQUEUE_RESULT": "skipped",
               "HUMAN_AUTH": "Failed", "HUMAN_HUMAN": "Failed"}
        with tempfile.TemporaryDirectory() as directory, \
             patch.dict(os.environ, {**env, "GITHUB_OUTPUT": str(Path(directory) / "out")}), \
             patch.object(sys, "argv", ["", "create"]), \
             patch.object(merge_report, "GitHub", return_value=github):
            merge_report.main()
        body = github.write.call_args.args[2]["body"]
        self.assertIn("| CI | Not checked |", body)
        self.assertIn("| AI verdict | Not checked |", body)

    def test_result_update_edits_only_ai_row_with_trusted_link(self):
        body = merge_report.format_result("queued", "Passed", "Passed", "Passed", "Pending", REPO, 7,
                                          "https://github.com/o/r/actions/runs/1")
        github = Mock()
        github.read.return_value = {"body": body, "user": {"login": "kaptain[bot]", "type": "Bot"}}
        environment = {"REPO": REPO, "PR_NUMBER": "7", "COMMENT_ID": "4", "APP_SLUG": "kaptain",
                       "AI_RESULT": "success", "AI_STATUS": "failed",
                       "AI_URL": "https://github.com/o/r/pull/7#issuecomment-8"}
        with patch.dict(os.environ, environment), patch.object(sys, "argv", ["", "update"]), \
             patch.object(merge_report, "GitHub", return_value=github), \
             patch.object(merge_report, "current_verdict", return_value={
                 "status": "failed", "url": environment["AI_URL"]}):
            merge_report.main()
        updated = github.write.call_args.args[2]["body"]
        self.assertEqual(updated.replace("Failed · [Last verdict](https://github.com/o/r/pull/7#issuecomment-8)",
                                         "Pending"), body)
        github.read.return_value["user"]["type"] = "User"
        with patch.dict(os.environ, environment), patch.object(sys, "argv", ["", "update"]), \
             patch.object(merge_report, "GitHub", return_value=github), \
             self.assertRaisesRegex(ValueError, "not trusted"):
            merge_report.main()

        github.read.return_value = {"body": body, "user": {"login": "kaptain[bot]", "type": "Bot"}}
        with patch.dict(os.environ, {**environment, "AI_RESULT": "skipped"}), \
             patch.object(sys, "argv", ["", "update"]), patch.object(merge_report, "GitHub", return_value=github), \
             patch.object(merge_report, "current_verdict") as current:
            merge_report.main()
            current.assert_not_called()
            self.assertIn("| AI verdict | Not checked", github.write.call_args.args[2]["body"])
        github.read.return_value["body"] += "\n| AI verdict | Pending |"
        with patch.dict(os.environ, environment), patch.object(sys, "argv", ["", "update"]), \
             patch.object(merge_report, "GitHub", return_value=github), \
             patch.object(merge_report, "current_verdict", return_value={"status": "unavailable", "url": ""}), \
             self.assertRaisesRegex(ValueError, "unique AI verdict"):
            merge_report.main()


if __name__ == "__main__":
    unittest.main()
