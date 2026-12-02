import contextlib
import io
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import final_review as gate


class FinalReviewTest(unittest.TestCase):
    def setUp(self):
        self.comments = [{"id": "review-1", "author": "maintainer", "body": "Return an error."}]
        self.env = patch.dict(os.environ, {
            "REPO": "delta-io/delta-kernel-rs", "PR_NUMBER": "7", "HEAD_SHA": "a" * 40,
            "BASE_SHA": "b" * 40, "APP_SLUG": "kernel-stamp", "RUN_URL": "https://example/run",
            "VERIFIED_DISCUSSION": gate.fingerprint(self.comments),
        })
        self.env.start()
        self.addCleanup(self.env.stop)

    def test_each_comment_requires_a_decision_and_fixes_require_current_patch_evidence(self):
        decision = {"id": "review-1", "status": "fixed", "quote": "+return Err(error);"}
        patch_text = "-panic!()\n+return Err(error);"
        self.assertTrue(gate.verified(self.comments, [patch_text], [decision]))
        for decisions in ([], [decision, decision], [dict(decision, quote="done")],
                          [dict(decision, quote="")], [dict(decision, status="blocked")]):
            with self.subTest(decisions=decisions):
                self.assertFalse(gate.verified(self.comments, [patch_text], decisions))

    def test_unresolved_thread_on_later_page_blocks_even_if_outdated(self):
        # GIVEN: The first page is resolved and a later page still has an open thread.
        pr = {"state": "open", "draft": False, "head": {"sha": "head"}, "base": {"sha": "base"}}
        def thread_page(resolved):
            return {"data": {"repository": {"pullRequest": {"reviewThreads": {
                "nodes": [{"id": "thread", "isResolved": resolved}]}}}}}
        with patch.object(gate.GitHub, "read", return_value=pr), patch.object(
            gate, "pages", side_effect=lambda path, *args: [thread_page(True), thread_page(False)]
            if path == "graphql" else [[]]
        ):
            # WHEN: The gate reads all pages for the final revision.
            result = gate.snapshot("owner/repo", "7", "head", "base")
            # THEN: The later unresolved thread prevents certification.
            self.assertIsNone(result)

    def test_publishes_pinned_approval_only_for_unchanged_feedback(self):
        # GIVEN: Feedback either still matches the verification or has changed.
        for snapshot, count in ((self.comments, 1), (None, 0),
                                ([dict(self.comments[0], body="one more request")], 0)):
            with self.subTest(snapshot=snapshot), patch.object(gate, "snapshot", return_value=snapshot), \
                 patch.object(gate.GitHub, "write") as write, patch.object(sys, "argv", ["", "approve"]):
                # WHEN: The App attempts to publish its verified approval.
                with contextlib.redirect_stdout(io.StringIO()):
                    gate.main()
                # THEN: Only the matching snapshot produces an approval for this exact SHA.
                self.assertEqual(write.call_count, count)
                if count:
                    self.assertEqual(write.call_args.args[2]["commit_id"], "a" * 40)
                    self.assertEqual(write.call_args.args[2]["event"], "APPROVE")

    def test_duplicate_approval_from_same_app_and_commit(self):
        self.comments.append({"id": "review-22", "author": "kernel-stamp[bot]", "state": "APPROVED",
                              "commit_id": "a" * 40})
        with patch.dict(os.environ, VERIFIED_DISCUSSION=gate.fingerprint(self.comments)), \
             patch.object(gate, "snapshot", return_value=self.comments), \
             patch.object(gate.GitHub, "write") as write, patch.object(sys, "argv", ["", "approve"]):
            gate.main()
            write.assert_not_called()

    def test_only_complete_clean_full_review_can_enable_publication(self):
        # GIVEN: A publication can be incomplete, stale, truncated, incremental, or have findings.
        record = {"complete": True, "head_sha": "a" * 40, "findings": []}
        scope = {"truncated": False, "incremental": False}
        for update, mode, verified in (({}, {}, True), ({"complete": False}, {}, False),
                                       ({"head_sha": "stale"}, {}, False),
                                       ({"findings": ["new finding"]}, {}, False),
                                       ({}, {"truncated": True}, False),
                                       ({}, {"incremental": True}, False)):
            contents = {"/tmp/publication_record.json": json.dumps(record | update),
                        "/tmp/review_scope.json": json.dumps(scope | mode),
                        "/tmp/github_pr_diff.txt": "+return Err(error);"}
            with self.subTest(update=update, mode=mode), tempfile.TemporaryDirectory() as directory:
                output = Path(directory) / "output"
                with patch.object(Path, "read_text", lambda path: contents[str(path)]), \
                     patch.dict(os.environ, GITHUB_OUTPUT=str(output)), \
                     patch.object(gate, "snapshot", return_value=self.comments), \
                     patch.object(gate, "threads_resolved", return_value=True), \
                     patch.object(gate, "assess", return_value=True) as assess, \
                     patch.object(sys, "argv", ["", "verify"]), contextlib.redirect_stdout(io.StringIO()):
                    # WHEN: Verification starts from the published AI result.
                    gate.main()
                # THEN: Only the complete clean result can authorize the approval step.
                self.assertEqual(assess.called, verified)
                self.assertEqual(output.exists(), verified)

    def test_reverted_file_absent_from_final_diff_has_pinned_source_evidence(self):
        # GIVEN: Restoring a reviewed file to the base version removes it from the final diff.
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, PR_SOURCE_ROOT=directory):
            Path(directory, "lib.rs").write_text("pub const RETRIES: u8 = 3;\n")
            comments = [dict(self.comments[0], path="lib.rs", original_line=1)]
            # WHEN: The verifier gathers current source for the original inline comment.
            excerpts = gate.source_excerpts(comments)
            decision = {"id": "review-1", "status": "fixed", "quote": "pub const RETRIES: u8 = 3;"}
            # THEN: The unchanged file supplies evidence even though the final diff is empty.
            self.assertTrue(gate.verified(comments, ["", *excerpts.values()], [decision]))

    def test_retry_only_latest_trusted_waiting_check_after_threads_resolve(self):
        # GIVEN: An eligible review was waiting and another App can publish a lookalike check.
        waiting = {"id": 1, "app": {"slug": "github-actions"},
                   "external_id": "final-review:7:123:waiting"}
        forged = {"id": 3, "app": {"slug": "unknown"}, "external_id": "final-review:7:999:waiting"}
        finished = dict(waiting, id=2, external_id="final-review:7:123:finished")
        pr = {"number": 7, "draft": False, "head": {"sha": "abc"}}
        run = {"path": ".github/workflows/ai-review.yml", "status": "completed"}
        for checks, resolved, count in (([waiting, forged], True, 1), ([waiting], False, 0),
                                        ([waiting, finished], True, 0)):
            with self.subTest(checks=checks, resolved=resolved), \
                 patch.object(gate, "pages", side_effect=[[[pr]], [
                     {"check_runs": [forged]}, {"check_runs": checks}]]), \
                 patch.object(gate.GitHub, "read", return_value=run), \
                 patch.object(gate, "threads_resolved", return_value=resolved), \
                 patch.object(gate.subprocess, "run") as rerun:
                rerun.return_value.returncode = 0
                # WHEN: The scheduled workflow reconciles the current PR head.
                gate.retry_resolved("owner/repo")
                # THEN: Only the original waiting run can be retried after resolution.
                self.assertEqual(rerun.call_count, count)
                if count:
                    self.assertEqual(rerun.call_args.args[0][-1], "repos/owner/repo/actions/runs/123/rerun")
