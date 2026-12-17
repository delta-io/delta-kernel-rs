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
        for checks, status, ok in (([check], 0, True), ([], 0, False),
                                   ([dict(check, bucket="fail")], 0, False),
                                   ([dict(check, bucket="pending")], 8, False),
                                   ([check, check], 0, False), ([check], 1, False)):
            with self.subTest(checks=checks, status=status), patch.object(
                    merge.subprocess, "run", return_value=CompletedProcess([], status, json.dumps(checks), "")):
                if ok:
                    merge.required_checks(REPO, 7, config)
                else:
                    with self.assertRaises(ValueError):
                        merge.required_checks(REPO, 7, config)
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

    def test_review_reuse_requires_trusted_complete_review_for_current_head_and_base(self):
        item = {"body": "trusted"}
        with patch.object(merge, "read_comments", return_value=[item]), \
             patch.object(merge, "trusted_logins", return_value={"bot"}), \
             patch.object(merge, "newest_review", return_value=item), \
             patch.object(merge, "_complete_for", return_value=True), \
             patch.object(merge, "_review_parts", return_value=("", {}, [(BASE, HEAD)])):
            self.assertFalse(merge.review_needed(self.github, REPO, 7, HEAD, BASE))
            self.assertTrue(merge.review_needed(self.github, REPO, 7, HEAD, "f" * 40))
        with patch.object(merge, "read_comments", return_value=[]), \
             patch.object(merge, "trusted_logins", return_value={"bot"}), \
             patch.object(merge, "newest_review", return_value=None):
            self.assertTrue(merge.review_needed(self.github, REPO, 7, HEAD, BASE))

    def test_enqueue_rechecks_discussion_and_uses_expected_head(self):
        discussion = {"title": "title", "body": "body", "comments": [{"id": "conversation-1"}]}
        bot_review = {"id": "review-9", "author_type": "Bot"}
        environment = {"REPO": REPO, "PR_NUMBER": "7", "ACTOR": "alice", "COMMENT_BODY": "/merge",
                       "EXPECTED_HEAD": HEAD, "EXPECTED_BASE": BASE, "NEW_REVIEW_ID": "9",
                       "VERDICT_FINGERPRINT": merge.fingerprint(discussion)}
        after_approval = {**discussion, "comments": discussion["comments"] + [bot_review]}
        with patch.dict(os.environ, environment), patch.object(sys, "argv", ["", "enqueue"]), \
             patch.object(merge, "prerequisites", return_value=(HEAD, BASE)), \
             patch.object(merge, "snapshot", side_effect=lambda *args: copy.deepcopy(after_approval)), \
             patch.object(merge, "queue_state", return_value={"id": "PR", "mergeQueueEntry": None}), \
             patch.object(merge, "enqueue") as enqueue:
            merge.main()
            enqueue.assert_called_once_with(unittest.mock.ANY, "PR", HEAD)
        with patch.dict(os.environ, {**environment, "EXPECTED_HEAD": "f" * 40}), \
             patch.object(sys, "argv", ["", "enqueue"]), \
             patch.object(merge, "prerequisites", return_value=(HEAD, BASE)), \
             patch.object(merge, "enqueue") as enqueue, self.assertRaisesRegex(ValueError, "revision changed"):
            merge.main()
            enqueue.assert_not_called()
        with patch.dict(os.environ, environment), patch.object(sys, "argv", ["", "enqueue"]), \
             patch.object(merge, "prerequisites", return_value=(HEAD, BASE)), \
             patch.object(merge, "snapshot", return_value={**discussion, "comments": [bot_review]}), \
             patch.object(merge, "enqueue") as enqueue, self.assertRaisesRegex(ValueError, "discussion changed"):
            merge.main()
            enqueue.assert_not_called()
        with patch.dict(os.environ, environment), patch.object(sys, "argv", ["", "enqueue"]), \
             patch.object(merge, "prerequisites", return_value=(HEAD, BASE)), \
             patch.object(merge, "snapshot", side_effect=lambda *args: copy.deepcopy(after_approval)), \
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

    def test_workflow_requires_successful_human_and_verified_verdict(self):
        root = Path(__file__).resolve().parents[2] / "workflows"
        workflow = yaml.safe_load((root / "merge-command.yml").read_text())
        jobs = workflow["jobs"]
        self.assertEqual(jobs["prepare"]["needs"], "human")
        self.assertIn("needs.verdict.outputs.approved == 'true'", jobs["enqueue"]["if"])
        self.assertIn("needs.verdict.outputs.fingerprint != ''", jobs["enqueue"]["if"])
        enqueue = jobs["enqueue"]
        self.assertEqual(enqueue["environment"], "final-review")
        self.assertIn("github.event.repository.default_branch", enqueue["if"])
        self.assertNotIn("FINAL_REVIEW_APP_KEY", json.dumps({
            name: job for name, job in jobs.items() if name != "enqueue"}))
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


if __name__ == "__main__":
    unittest.main()
