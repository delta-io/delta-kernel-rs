import copy
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from subprocess import CompletedProcess
from unittest.mock import Mock, patch

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import merge_command as merge
import verdict_state as state
import test_verdict

HEAD, BASE, MERGE = "a" * 40, "b" * 40, "c" * 40
REPO = "delta-io/delta-kernel-rs"


def review(number, login, state="APPROVED", user_type="User", user_id=None):
    return {"id": number, "user": {"id": user_id or number, "login": login, "type": user_type},
            "state": state, "submitted_at": f"2026-01-{number:02}T00:00:00Z",
            "commit_id": "old revision"}


class MergeCommandTest(unittest.TestCase):
    def setUp(self):
        self.github = Mock()
        self.github.read.return_value = {"permission": "write"}

    def test_authorization_requires_write_or_well_formed_allowlist(self):
        for role, entries, expected in (
            ("write", "", True), ("maintain", "", True), ("admin", "", True),
            ("read", '["Alice"]', True), ("triage", '["someone"]', False),
            ("read", '["Alice", 1]', False), ("read", '["Alice"] []', False),
            ("read", '{"alice": true}', False), ("read", "", False),
        ):
            with self.subTest(role=role, entries=entries):
                self.github.read.return_value = {"permission": role}
                self.assertEqual(merge.authorized(self.github, REPO, "alice", entries), expected)
        self.github.read.side_effect = RuntimeError("API unavailable")
        with self.assertRaises(RuntimeError):
            merge.authorized(self.github, REPO, "alice", '["alice"]')

    def test_active_human_reviews_are_counted_once_without_head_matching(self):
        # Given older approvals, repeated and comment-only reviews, bots and the PR author.
        reviews = [review(1, "a", user_id=11), review(2, "b", user_id=12),
                   review(3, "a", "COMMENTED", user_id=11), review(4, "a", user_id=11),
                   review(5, "bot", user_type="Bot"), review(6, "author", user_id=99),
                   review(7, "no-access", user_id=13)]
        self.github.pages.return_value = [reviews[:3], reviews[3:]]
        self.github.read.side_effect = lambda path: {"permission": "read" if "no-access" in path else "write"}
        # When collecting all pages, only distinct active write-access humans count.
        self.assertEqual(merge.human_approvals(self.github, REPO, 7, 99), 2)
        for state in ("CHANGES_REQUESTED", "DISMISSED"):
            with self.subTest(state=state):
                self.github.pages.return_value = [reviews, [review(8, "a", state, user_id=11)]]
                self.assertEqual(merge.human_approvals(self.github, REPO, 7, 99), 1)
        self.github.pages.side_effect = RuntimeError("pagination failed")
        with self.assertRaises(RuntimeError):
            merge.human_approvals(self.github, REPO, 7, 99)

    def test_required_checks_need_complete_configured_passing_results(self):
        config = '[{"workflow":"build","name":"format"}]'
        check = {"workflow": "build", "name": "format", "bucket": "pass"}
        for checks, status, expected in (([check], 0, None), ([], 0, "Unavailable"),
                                   ([dict(check, bucket="fail")], 0, "Failed"),
                                   ([dict(check, bucket="pending")], 8, "Pending"),
                                   ([check, check], 0, "Unavailable"), ([check], 1, "Unavailable")):
            with self.subTest(checks=checks, status=status), patch.object(
                    merge.subprocess, "run", return_value=CompletedProcess([], status, json.dumps(checks), "")):
                if expected is None:
                    merge.required_checks(REPO, 7, config)
                else:
                    with self.assertRaises(merge.CIError) as error:
                        merge.required_checks(REPO, 7, config)
                    self.assertEqual(error.exception.status, expected)
        for bad in ("", "[]", '[{"workflow":"build"}]', config[:-1] + ',' + config[1:]):
            with self.subTest(config=bad), self.assertRaises(ValueError):
                merge.required_checks(REPO, 7, bad)

    def test_pr_test_merge_must_match_head_even_if_ci_used_an_older_base(self):
        pr = {"state": "open", "draft": False, "mergeable": True, "head": {"sha": HEAD},
              "base": {"sha": BASE}, "merge_commit_sha": MERGE}
        self.github.read.side_effect = [pr, {"parents": [{"sha": BASE}, {"sha": HEAD}]}]
        self.assertEqual(merge.pr_revision(self.github, REPO, 7), (pr, HEAD, BASE))
        self.github.read.side_effect = [pr, {"parents": [{"sha": "d" * 40}, {"sha": HEAD}]}]
        self.assertEqual(merge.pr_revision(self.github, REPO, 7), (pr, HEAD, BASE))
        self.github.read.side_effect = [pr, {"parents": [{"sha": BASE}, {"sha": "d" * 40}]}]
        with self.assertRaisesRegex(ValueError, "test merge"):
            merge.pr_revision(self.github, REPO, 7)

        # Given PR states that cannot be safely matched to a test merge.
        for change in ({"state": "closed"}, {"draft": True}, {"draft": None},
                       {"mergeable": None}, {"merge_commit_sha": None}):
            with self.subTest(change=change):
                self.github.read.reset_mock(side_effect=True)
                self.github.read.return_value = {**pr, **change}
                with self.assertRaises(ValueError):
                    merge.pr_revision(self.github, REPO, 7)
                self.assertEqual(self.github.read.call_count, 1)

    def test_prepare_and_enqueue_reject_revision_changes_and_report_ci_errors(self):
        environment = {"REPO": REPO, "PR_NUMBER": "7", "ACTOR": "alice", "COMMENT_BODY": "/merge",
                       "HUMAN_HEAD": HEAD, "HUMAN_BASE": BASE, "EXPECTED_HEAD": HEAD,
                       "EXPECTED_BASE": BASE}
        for mode in ("prepare", "enqueue"):
            for revision in ((HEAD, BASE), ("f" * 40, BASE), (HEAD, "f" * 40)):
                with self.subTest(mode=mode, revision=revision), tempfile.TemporaryDirectory() as directory, \
                     patch.dict(os.environ, {**environment, "GITHUB_OUTPUT": str(Path(directory) / "out")}), \
                     patch.object(sys, "argv", ["", mode]), \
                     patch.object(merge, "prerequisites", return_value=revision), \
                     patch.object(merge, "queue_state", return_value={"id": "PR", "mergeQueueEntry": None}) as queue, \
                     patch.object(merge, "enqueue"):
                    if revision == (HEAD, BASE):
                        merge.main()
                    else:
                        with self.assertRaisesRegex(ValueError, "revision changed"):
                            merge.main()
                        self.assertIn("ci=Unavailable", (Path(directory) / "out").read_text())
                        queue.assert_not_called()
        with tempfile.TemporaryDirectory() as directory, \
             patch.dict(os.environ, {**environment, "GITHUB_OUTPUT": str(Path(directory) / "out")}), \
             patch.object(sys, "argv", ["", "prepare"]), \
             patch.object(merge, "prerequisites", side_effect=merge.CIError("failed", "Failed")):
            with self.assertRaises(merge.CIError):
                merge.main()
            result = (Path(directory) / "out").read_text()
            self.assertIn("authorization=Passed", result)
            self.assertIn("ci=Failed", result)

    def test_review_reuse_requires_trusted_complete_review_for_current_head_and_base(self):
        for item, expected in ((test_verdict.FinalReviewTest.ai_review(head=HEAD, base=BASE), False),
                               (test_verdict.FinalReviewTest.ai_review(head="f" * 40, base=BASE), True),
                               (test_verdict.FinalReviewTest.ai_review(head=HEAD, base="f" * 40), True),
                               (test_verdict.FinalReviewTest.ai_review(head=HEAD, base=BASE, tail="Publication incomplete:"), True),
                               (None, True)):
            with self.subTest(item=item), \
                 patch.object(state, "read_comments", return_value=[item] if item else []), \
                 patch.object(state, "trusted_logins", return_value={"github-actions"}):
                self.assertEqual(state.review_needed(self.github, REPO, 7, HEAD, BASE), expected)

    def test_enqueue_rechecks_revision_and_is_idempotent(self):
        environment = {"REPO": REPO, "PR_NUMBER": "7", "ACTOR": "alice", "COMMENT_BODY": "/merge",
                       "EXPECTED_HEAD": HEAD, "EXPECTED_BASE": BASE}
        with patch.dict(os.environ, environment), patch.object(sys, "argv", ["", "enqueue"]), \
             patch.object(merge, "prerequisites", return_value=(HEAD, BASE)), \
             patch.object(merge, "queue_state", return_value={"id": "PR", "mergeQueueEntry": None}), \
             patch.object(merge, "enqueue") as enqueue:
            merge.main()
            enqueue.assert_called_once_with(unittest.mock.ANY, "PR", HEAD)
        with patch.dict(os.environ, {**environment, "EXPECTED_HEAD": "f" * 40}), \
             patch.object(sys, "argv", ["", "enqueue"]), \
             patch.object(merge, "prerequisites", return_value=(HEAD, BASE)), \
             patch.object(merge, "enqueue") as enqueue:
            with self.assertRaisesRegex(ValueError, "revision changed"):
                merge.main()
            enqueue.assert_not_called()
        with patch.dict(os.environ, environment), patch.object(sys, "argv", ["", "enqueue"]), \
             patch.object(merge, "prerequisites", return_value=(HEAD, BASE)), \
             patch.object(merge, "queue_state", return_value={"id": "PR", "mergeQueueEntry": {"id": "Q"}}), \
             patch.object(merge, "enqueue") as enqueue:
            merge.main()
            enqueue.assert_not_called()

    def test_commands_with_options_are_rejected_before_api_access(self):
        env = {"REPO": REPO, "PR_NUMBER": "7", "ACTOR": "alice", "COMMENT_BODY": "/merge --force"}
        with patch.dict(os.environ, env), patch.object(sys, "argv", ["", "human"]), \
             patch.object(merge, "GitHub") as github, self.assertRaisesRegex(ValueError, "without options"):
            merge.main()
        github.assert_not_called()

    def test_allowlisted_actor_without_human_approvals_fails_the_gate(self):
        environment = {"REPO": REPO, "PR_NUMBER": "7", "ACTOR": "alice", "COMMENT_BODY": "/merge",
                       "AI_REVIEW_ALLOWLIST": '["alice"]'}
        with tempfile.TemporaryDirectory() as directory, \
             patch.dict(os.environ, {**environment, "GITHUB_OUTPUT": str(Path(directory) / "out")}), \
             patch.object(sys, "argv", ["", "human"]), \
             patch.object(merge, "GitHub", return_value=self.github), \
             patch.object(merge, "permission", return_value=False), \
             patch.object(merge, "pr_identity", return_value=({"user": {"id": 99}}, HEAD, BASE)), \
             patch.object(merge, "human_approvals", return_value=1):
            with self.assertRaisesRegex(ValueError, "Two distinct"):
                merge.main()
            output = (Path(directory) / "out").read_text()
            self.assertIn("authorization=Failed", output)
            self.assertIn("human=Failed", output)

    def test_gate_failures_stop_before_ci_or_verdict_work(self):
        pr = {"state": "open", "draft": False, "head": {"sha": HEAD},
              "base": {"sha": BASE}, "user": {"id": 99}}
        approved = [review(1, "bob", user_id=11), review(2, "carol", user_id=12)]
        dismissed = [review(1, "bob", user_id=11), review(2, "carol", user_id=12),
                     review(3, "carol", "DISMISSED", user_id=12)]
        cases = (("unauthorized", "read", "[]", approved, False),
                 ("insufficient", "read", '["ALICE"]', approved[:1], False),
                 ("dismissed", "write", "[]", dismissed, False),
                 ("permission error", None, "[]", approved, False),
                 ("two humans", "read", '["ALICE"]', approved, True))
        for name, actor_permission, allowlist, reviews, passes in cases:
            with self.subTest(name=name), tempfile.TemporaryDirectory() as directory:
                github = Mock()
                def read(path):
                    if path.endswith("/collaborators/alice/permission"):
                        if actor_permission is None:
                            raise RuntimeError("permission unavailable")
                        return {"permission": actor_permission}
                    if "/collaborators/" in path:
                        return {"permission": "write"}
                    if path == f"repos/{REPO}/pulls/7":
                        return pr
                    raise AssertionError(f"Unexpected downstream read: {path}")
                github.read.side_effect = read
                github.pages.return_value = [reviews]
                env = {"REPO": REPO, "PR_NUMBER": "7", "ACTOR": "alice", "COMMENT_BODY": "/merge",
                       "AI_REVIEW_ALLOWLIST": allowlist, "GITHUB_OUTPUT": str(Path(directory) / "out")}
                with patch.dict(os.environ, env), patch.object(sys, "argv", ["", "human"]), \
                     patch.object(merge, "GitHub", return_value=github), \
                     patch.object(merge, "required_checks") as ci, \
                     patch.object(state, "capture") as verdict:
                    if passes:
                        merge.main()
                    else:
                        with self.assertRaises((ValueError, RuntimeError)):
                            merge.main()
                    ci.assert_not_called()
                    verdict.assert_not_called()
                if passes:
                    output = (Path(directory) / "out").read_text()
                    self.assertIn("authorization=Passed", output)
                    self.assertIn("human=Passed", output)
                elif name in {"unauthorized", "dismissed"}:
                    output = (Path(directory) / "out").read_text()
                    self.assertIn("authorization=" + ("Failed" if name == "unauthorized" else "Passed"), output)
                    self.assertIn("human=" + ("Not checked" if name == "unauthorized" else "Failed"), output)

    def test_graphql_enqueue_binds_expected_head_and_rejects_errors(self):
        self.github.write.return_value = {"data": {"enqueuePullRequest": {
            "mergeQueueEntry": {"id": "Q"}}}}
        merge.enqueue(self.github, "PR", HEAD)
        self.assertEqual(self.github.write.call_args.args[2]["variables"], {"id": "PR", "head": HEAD})
        self.github.write.return_value = {"errors": [{"message": "head changed"}]}
        with self.assertRaisesRegex(ValueError, "rejected"):
            merge.enqueue(self.github, "PR", HEAD)

    def test_pr_revision_changing_during_checks_fails_closed(self):
        pr = {"user": {"id": 5}}
        with patch.object(merge, "authorized", return_value=True), \
             patch.object(merge, "pr_revision", side_effect=[(pr, HEAD, BASE),
                                                             (pr, "f" * 40, BASE)]), \
             patch.object(merge, "human_approvals", return_value=2), \
             patch.object(merge, "required_checks"), \
             self.assertRaisesRegex(ValueError, "changed while checking CI"):
            merge.prerequisites(self.github, REPO, 7, "alice", "[]", "[]")

    def test_workflow_keeps_queue_independent_of_the_advisory_verdict(self):
        root = Path(__file__).resolve().parents[2] / "workflows"
        workflow = yaml.safe_load((root / "merge-command.yml").read_text())
        jobs = workflow["jobs"]
        self.assertEqual(jobs["prepare"]["needs"], "human")
        self.assertEqual(jobs["enqueue"]["needs"], "prepare")
        self.assertNotIn("verdict", jobs["enqueue"]["if"])
        self.assertEqual(jobs["verdict"]["needs"], "human")
        self.assertIn("needs.human.result == 'success'", jobs["verdict"]["if"])
        self.assertIn("needs.human.result == 'success'", jobs["report-verdict"]["if"])
        enqueue = jobs["enqueue"]
        self.assertEqual(enqueue["environment"], "final-review")
        self.assertIn("github.event.repository.default_branch", enqueue["if"])
        self.assertNotIn("FINAL_REVIEW_APP_KEY", json.dumps({
            name: job for name, job in jobs.items() if name not in {"enqueue", "report", "report-verdict"}}))
        token = next(step for step in enqueue["steps"] if step.get("id") == "app")
        self.assertEqual(token["with"], {
            "client-id": "${{ vars.FINAL_REVIEW_APP_ID }}",
            "private-key": "${{ secrets.FINAL_REVIEW_APP_KEY }}",
            "permission-actions": "read",
            "permission-checks": "read",
            "permission-contents": "write",
            "permission-pull-requests": "write",
            "permission-statuses": "read",
        })
        self.assertEqual(enqueue["steps"][0]["with"]["ref"], "${{ github.sha }}")
        self.assertFalse(enqueue["steps"][0]["with"]["persist-credentials"])
        self.assertIn("expectedHeadOid", merge.ENQUEUE)
        self.assertFalse(workflow["concurrency"]["cancel-in-progress"])
        self.assertIn("github.run_id", workflow["concurrency"]["group"])
        self.assertIn("github.event.issue.number", enqueue["concurrency"]["group"])
        self.assertFalse(enqueue["concurrency"]["cancel-in-progress"])


if __name__ == "__main__":
    unittest.main()
