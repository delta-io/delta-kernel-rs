import contextlib
import io
import json
import os
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from subprocess import CompletedProcess
from unittest.mock import patch

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import verdict as gate
from review_publish import format_review_summary

WORKFLOWS = Path(__file__).resolve().parents[2] / "workflows"
HEAD, BASE = "a" * 40, "b" * 40
CURRENT = object()


class FinalReviewTest(unittest.TestCase):
    def setUp(self):
        self.comments = [{"id": "review-1", "author": "maintainer", "body": "Return an error."}]
        self.discussion = {"title": "fix: return errors", "body": "Retries are now bounded.",
                           "comments": self.comments}
        self.env = patch.dict(os.environ, {
            "REPO": "delta-io/delta-kernel-rs", "PR_NUMBER": "7", "HEAD_SHA": HEAD,
            "BASE_SHA": BASE, "APP_SLUG": "kernel-stamp", "RUN_URL": "https://example/run",
            "VERIFIED_DISCUSSION": gate.fingerprint(self.discussion),
            "OMNIGENT_BOT_APP_ID": "", "OMNIGENT_BOT_LOGIN": "",
        })
        self.env.start()
        self.addCleanup(self.env.stop)

    def run_main(self, mode):
        with patch.object(sys, "argv", ["", mode]), \
             contextlib.redirect_stdout(io.StringIO()) as out:
            gate.main()
        self.printed = out.getvalue()

    # === Decisions and evidence ===

    PATCH_TEXT = "@@ -1 +1 @@\n+return Err(error);"
    EVIDENCE = {"patch": "@@ -1,3 +1,3 @@\n-panic!()\n+return Err(error);\n+}",
                "source": ["7\tlet x = 1;\n8\t}"], "title": "fix: return errors", "description": "Retries are now bounded.\nDone."}

    def verdict(self, quote, source="patch", status="fixed"):
        decision = {"id": "review-1", "status": status, "source": source, "quote": quote}
        return gate.verified(self.comments, self.EVIDENCE, [decision])

    def test_each_comment_requires_a_decision_and_fixes_require_current_patch_evidence(self):
        decision = {"id": "review-1", "status": "fixed", "source": "patch",
                    "quote": "+return Err(error);"}
        self.assertTrue(gate.verified(self.comments, self.EVIDENCE, [decision]))
        for decisions in ([], [decision, decision], [dict(decision, quote="done")],
                          [dict(decision, quote="")], [dict(decision, status="blocked")],
                          [dict(decision, source="none")]):
            with self.subTest(decisions=decisions):
                self.assertFalse(gate.verified(self.comments, self.EVIDENCE, decisions))
        self.assertTrue(self.verdict("", "none", "no_request"))

    def test_trivial_and_partial_line_quotes_are_rejected(self):
        for quote in ("r", "+", "}", "+}", "-", "\n"):
            with self.subTest(quote=quote):
                self.assertFalse(self.verdict(quote))
        # A fragment of a line is not a whole line, even when it is long enough.
        self.assertFalse(self.verdict("return Err(error)"))
        self.assertFalse(self.verdict("Err(error);"))
        self.assertTrue(self.verdict("+return Err(error);\n"))
        self.assertTrue(self.verdict("-panic!()\r\n+return Err(error);"))
        self.assertTrue(self.verdict("+return Err(error);\r\n"))

    def test_diff_headers_do_not_count_as_quote_content(self):
        evidence = dict(self.EVIDENCE, patch="diff --git a/lib.rs b/lib.rs\n--- a/lib.rs\n"
                        "+++ b/lib.rs\n+++ /dev/null\n@@ -1,3 +1,4 @@\n+return Err(error);\n"
                        "--- comment line here")
        for quote, expected in (("+++ b/lib.rs", False), ("@@ -1,3 +1,4 @@", False),
                                ("diff --git a/lib.rs b/lib.rs", False),
                                ("--- a/lib.rs", False), ("+++ /dev/null", False),
                                ("--- comment line here", True),
                                ("@@ -1,3 +1,4 @@\n+return Err(error);", False)):
            with self.subTest(quote=quote):
                decision = {"id": "review-1", "status": "fixed", "source": "patch",
                            "quote": quote}
                self.assertEqual(gate.verified(self.comments, evidence, [decision]), expected)

    def test_quotes_are_checked_only_against_the_named_evidence(self):
        for quote, source, expected in (
                ("Retries are now bounded.", "description", True),
                ("Retries are now bounded.", "patch", False),
                ("Retries are now bounded.", "title", False),
                ("fix: return errors", "title", True),
                ("fix: return errors", "description", False),
                ("+return Err(error);", "description", False),
                ("let x = 1;", "source", True), ("7\tlet x = 1;", "source", True),
                ("let x = 1;", "patch", False), ("+return Err(error);", "source", False)):
            with self.subTest(quote=quote, source=source):
                self.assertEqual(self.verdict(quote, source), expected)

    def test_short_title_is_valid_only_when_it_is_the_whole_title(self):
        evidence = dict(self.EVIDENCE, title="fix: x")
        decision = {"id": "review-1", "status": "fixed", "source": "title", "quote": "fix: x"}
        self.assertTrue(gate.verified(self.comments, evidence, [decision]))

    def test_reverted_file_absent_from_final_diff_has_pinned_source_evidence(self):
        # GIVEN: Restoring a reviewed file to the base version removes it from the final diff.
        with tempfile.TemporaryDirectory() as directory, \
             patch.dict(os.environ, PR_SOURCE_ROOT=directory):
            Path(directory, "lib.rs").write_text("pub const RETRIES: u8 = 3;\n")
            comments = [dict(self.comments[0], path="lib.rs", original_line=1)]
            # WHEN: The verifier gathers current source for the original inline comment.
            excerpts = gate.source_excerpts(comments)
            decision = {"id": "review-1", "status": "fixed", "source": "source",
                        "quote": "pub const RETRIES: u8 = 3;"}
            evidence = {"patch": "", "title": "", "description": "",
                        "source": list(excerpts.values())}
            # THEN: The unchanged file supplies evidence even though the final diff is empty.
            self.assertTrue(gate.verified(comments, evidence, [decision]))
            self.assertEqual(excerpts, {"lib.rs:1": "1\tpub const RETRIES: u8 = 3;"})

    LIB_PATCH = "diff --git a/lib.rs b/lib.rs\n--- a/lib.rs\n+++ b/lib.rs\n@@ -1 +1 @@\n+x"

    def test_base_side_comments_on_modified_files_get_no_head_source_excerpt(self):
        with tempfile.TemporaryDirectory() as directory, \
             patch.dict(os.environ, PR_SOURCE_ROOT=directory):
            Path(directory, "lib.rs").write_text("pub const RETRIES: u8 = 3;\n")
            comment = dict(self.comments[0], path="lib.rs", line=1)
            right = gate.source_excerpts([dict(comment, side="RIGHT")], self.LIB_PATCH)
            self.assertEqual(list(right), ["lib.rs:1"])
            left = [dict(comment, side="LEFT")]
            self.assertEqual(gate.source_excerpts(left, self.LIB_PATCH), {})

    def test_base_side_comment_on_a_reverted_file_has_pinned_source_evidence(self):
        with tempfile.TemporaryDirectory() as directory, \
             patch.dict(os.environ, PR_SOURCE_ROOT=directory):
            Path(directory, "lib.rs").write_text("pub const RETRIES: u8 = 3;\n")
            comments = [dict(self.comments[0], path="lib.rs", original_line=1, side="LEFT")]
            excerpts = gate.source_excerpts(comments, "")
            self.assertEqual(excerpts, {"lib.rs:1": "1\tpub const RETRIES: u8 = 3;"})
            other = gate.source_excerpts(comments, "diff --git a/other.rs b/other.rs\n")
            self.assertEqual(list(other), ["lib.rs:1"])

    def test_a_deleted_new_file_yields_confirmed_absence_but_unsafe_paths_are_skipped(self):
        with tempfile.TemporaryDirectory() as directory, \
             patch.dict(os.environ, PR_SOURCE_ROOT=directory):
            Path(directory, "loop").symlink_to("loop")
            comments = [dict(self.comments[0], path=path, line=1)
                        for path in ("gone.rs", "../outside.rs", "loop")]
            self.assertEqual(gate.source_excerpts(comments), {
                "gone.rs:1": "0\t<file absent at reviewed head: gone.rs>"})

    # === snapshot ===

    OPEN_THREAD = {"url": "https://github.com/o/r/pull/7#discussion_r1", "path": "lib.rs",
                   "line": 3}

    def snapshot_with(self, pr_update=None, resolved=True, pages=None):
        pr = {"state": "open", "draft": False, "head": {"sha": HEAD}, "base": {"sha": BASE},
              "title": "fix: title", "body": None} | (pr_update or {})
        with patch.object(gate.GitHub, "read", return_value=pr), \
             patch.object(gate.GitHub, "pages", return_value=pages or [[]]), \
             patch.object(gate, "unresolved_threads",
                          return_value=[] if resolved else [self.OPEN_THREAD]):
            return gate.snapshot("owner/repo", "7", HEAD, BASE)

    def test_snapshot_is_withheld_unless_the_pr_is_open_ready_and_unchanged(self):
        self.assertEqual(self.snapshot_with(), {"title": "fix: title", "body": "", "comments": []})
        for name, update, resolved in (
                ("closed", {"state": "closed"}, True), ("draft", {"draft": True}, True),
                ("head changed", {"head": {"sha": "c" * 40}}, True),
                ("base changed", {"base": {"sha": "c" * 40}}, True),
                ("unresolved thread", {}, False)):
            with self.subTest(name):
                self.assertIsNone(self.snapshot_with(update, resolved))

    @staticmethod
    def issue_comment(number, login, body):
        return {"id": number, "user": {"login": login, "type": "Bot"}, "body": body,
                "html_url": f"https://github.com/o/r/pull/7#issuecomment-{number}"}

    def test_snapshot_ignores_only_trusted_withhold_notices(self):
        notice = gate.WITHHOLD_MARKER + "\n## Final review approval withheld"
        page = [self.issue_comment(1, "github-actions[bot]", notice),
                self.issue_comment(2, "mallory", notice),
                self.issue_comment(3, "maintainer", "Please fix.")]
        comments = self.snapshot_with(pages=[page])["comments"]
        # The same page is read for conversation, review and inline kinds.
        self.assertEqual([c["id"] for c in comments if c["id"].startswith("conversation-")],
                         ["conversation-2", "conversation-3"])
        conversation = [c for c in comments if c["id"].startswith("conversation-")]
        self.assertEqual(conversation[0]["url"], "https://github.com/o/r/pull/7#issuecomment-2")
        with patch.dict(os.environ, OMNIGENT_BOT_APP_ID="1", OMNIGENT_BOT_LOGIN="Omnigent[bot]"):
            page = [self.issue_comment(4, "omnigent[bot]", notice)]
            self.assertEqual(self.snapshot_with(pages=[page])["comments"][0]["id"],
                             "review-4")

    def test_unresolved_threads_lists_every_open_thread_on_every_page(self):
        def thread_page(resolved, url):
            return {"data": {"repository": {"pullRequest": {"reviewThreads": {"nodes": [{
                "id": "t", "isResolved": resolved,
                "comments": {"nodes": [{"url": url, "path": "a.rs", "line": None,
                                        "originalLine": 9}]}}]}}}}}
        with patch.object(gate.GitHub, "pages", return_value=[
                thread_page(True, "https://github.com/o/r/1"),
                thread_page(False, "https://github.com/o/r/2")]):
            self.assertEqual(gate.unresolved_threads("o/r", "7"), [
                {"url": "https://github.com/o/r/2", "path": "a.rs", "line": 9}])

    # === approve ===

    def test_publishes_pinned_approval_only_for_unchanged_discussion(self):
        changed_comment = dict(self.discussion, comments=[dict(self.comments[0], body="more")])
        with patch.object(gate, "snapshot", return_value=self.discussion), \
             patch.object(gate.GitHub, "read", return_value={"head": {"sha": HEAD}}), \
             patch.object(gate.GitHub, "write", return_value={"id": 55}) as write:
            self.run_main("approve")
        self.assertEqual(write.call_args.args[2]["commit_id"], HEAD)
        self.assertEqual(write.call_args.args[2]["event"], "APPROVE")
        self.assertIn("Rechecking PR #7 (aaaaaaaa)", self.printed)
        for name, snapshot in (
                ("closed or moved", None), ("comment edited", changed_comment),
                ("title edited", dict(self.discussion, title="fix: other")),
                ("description edited", dict(self.discussion, body="Nothing changed."))):
            with self.subTest(name), patch.object(gate, "snapshot", return_value=snapshot), \
                 patch.object(gate.GitHub, "write") as write, \
                 self.assertRaisesRegex(SystemExit, "Approval failed: the PR or its discussion"):
                self.run_main("approve")
            write.assert_not_called()

    def test_approve_dismisses_its_own_review_if_head_moved_or_recheck_fails(self):
        # GIVEN: PR head advances or the post-POST head recheck raises PublicationError.
        moved = "c" * 40
        for name, read_side_effect in (
                ("head moved", lambda _path: {"head": {"sha": moved}}),
                ("recheck error", gate.PublicationError("transient read failure"))):
            with self.subTest(name):
                # WHEN / THEN: approve() self-dismisses the review it just created and exits non-zero.
                with patch.object(gate, "snapshot", return_value=self.discussion), \
                     patch.object(gate.GitHub, "read", side_effect=read_side_effect), \
                     patch.object(gate.GitHub, "write", return_value={"id": 88}) as write, \
                     self.assertRaisesRegex(SystemExit, "head changed or could not be rechecked"):
                    self.run_main("approve")
                self.assertEqual(
                    [(call.args[0], call.args[1]) for call in write.call_args_list],
                    [("POST", "repos/delta-io/delta-kernel-rs/pulls/7/reviews"),
                     ("PUT", "repos/delta-io/delta-kernel-rs/pulls/7/reviews/88/dismissals")],
                )

        # GIVEN: An ambiguous POST failure where GitHub actually accepted the approval before head moved.
        calls = []

        def ambiguous_write(method, path, payload):
            calls.append((method, path))
            if method == "POST":
                raise gate.PublicationError("response lost")
            return {}

        accepted = [[{"id": 91, "state": "APPROVED", "commit_id": HEAD,
                      "user": {"login": "kernel-stamp[bot]", "type": "Bot"}}]]
        with patch.object(gate, "snapshot", return_value=self.discussion), \
             patch.object(gate.GitHub, "read", return_value={"head": {"sha": moved}}), \
             patch.object(gate.GitHub, "pages", return_value=accepted), \
             patch.object(gate.GitHub, "write", side_effect=ambiguous_write), \
             self.assertRaisesRegex(gate.PublicationError, "response lost"):
            self.run_main("approve")
        self.assertEqual(
            calls,
            [("POST", "repos/delta-io/delta-kernel-rs/pulls/7/reviews"),
             ("PUT", "repos/delta-io/delta-kernel-rs/pulls/7/reviews/91/dismissals")],
        )

        # GIVEN: Definite POST rejection (ambiguous=False) skips recheck and self-dismissal.
        with self.subTest("definite rejection"), \
             patch.object(gate, "snapshot", return_value=self.discussion), \
             patch.object(gate.GitHub, "read") as read, \
             patch.object(gate.GitHub, "pages") as pages, \
             patch.object(gate.GitHub, "write",
                          side_effect=gate.PublicationError("422", ambiguous=False)), \
             self.assertRaisesRegex(gate.PublicationError, "422"):
            self.run_main("approve")
        read.assert_not_called()
        pages.assert_not_called()

        # GIVEN: Missing review id falls back to listing reviews; failed PUT reports unresolved.
        with self.subTest("missing id"), \
             patch.object(gate, "snapshot", return_value=self.discussion), \
             patch.object(gate.GitHub, "read", return_value={"head": {"sha": moved}}), \
             patch.object(gate.GitHub, "pages", return_value=accepted), \
             patch.object(gate.GitHub, "write", return_value={}) as write, \
             self.assertRaisesRegex(SystemExit, "head changed or could not be rechecked"):
            self.run_main("approve")
        self.assertEqual(
            [(call.args[0], call.args[1]) for call in write.call_args_list],
            [("POST", "repos/delta-io/delta-kernel-rs/pulls/7/reviews"),
             ("PUT", "repos/delta-io/delta-kernel-rs/pulls/7/reviews/91/dismissals")],
        )
        with self.subTest("dismiss put fails"), \
             patch.object(gate, "snapshot", return_value=self.discussion), \
             patch.object(gate.GitHub, "read", return_value={"head": {"sha": moved}}), \
             patch.object(gate.GitHub, "write",
                          side_effect=lambda m, *_a: (_ for _ in ()).throw(
                              gate.PublicationError("403")) if m == "PUT" else {"id": 92}), \
             self.assertRaisesRegex(SystemExit, "may still be active; dismiss it manually"):
            self.run_main("approve")

    def test_duplicate_approval_from_same_app_and_commit(self):
        # GIVEN / WHEN / THEN: Existing Bot approval skips POST; User with same login does not.
        bot_discussion = dict(self.discussion, comments=[*self.comments, {
            "id": "review-22", "author": "kernel-stamp[bot]", "author_type": "Bot",
            "state": "APPROVED", "commit_id": HEAD}])
        with patch.dict(os.environ, VERIFIED_DISCUSSION=gate.fingerprint(bot_discussion)), \
             patch.object(gate, "snapshot", return_value=bot_discussion), \
             patch.object(gate.GitHub, "write") as write:
            self.run_main("approve")
            write.assert_not_called()
        user_discussion = dict(self.discussion, comments=[*self.comments, {
            "id": "review-23", "author": "kernel-stamp[bot]", "author_type": "User",
            "state": "APPROVED", "commit_id": HEAD}])
        with patch.dict(os.environ, VERIFIED_DISCUSSION=gate.fingerprint(user_discussion)), \
             patch.object(gate, "snapshot", return_value=user_discussion), \
             patch.object(gate.GitHub, "read", return_value={"head": {"sha": HEAD}}), \
             patch.object(gate.GitHub, "write", return_value={"id": 24}) as write:
            self.run_main("approve")
            write.assert_called_once()

    def test_unknown_mode_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "expected verify, approve or dismiss"):
            self.run_main("publish")

    # === dismiss ===

    def test_dismiss_clears_only_stale_approvals_from_the_verdict_app(self):
        # GIVEN: Paginated reviews mixing stale/current App approvals, other bots, and humans,
        # without HEAD_SHA or BASE_SHA in the environment (matching the production dismiss step).
        old = "c" * 40
        reviews = [
            [{"id": 10, "state": "APPROVED", "commit_id": old,
              "user": {"login": "kernel-stamp[bot]", "type": "Bot"}},
             {"id": 11, "state": "APPROVED", "commit_id": HEAD,
              "user": {"login": "kernel-stamp[bot]", "type": "Bot"}},
             {"id": 12, "state": "DISMISSED", "commit_id": old,
              "user": {"login": "kernel-stamp[bot]", "type": "Bot"}},
             {"id": 13, "state": "COMMENTED", "commit_id": old,
              "user": {"login": "kernel-stamp[bot]", "type": "Bot"}}],
            [{"id": 14, "state": "APPROVED", "commit_id": old,
              "user": {"login": "kernel-stamp[bot]", "type": "Bot"}},
             {"id": 15, "state": "APPROVED", "commit_id": old,
              "user": {"login": "other-bot[bot]", "type": "Bot"}},
             {"id": 16, "state": "APPROVED", "commit_id": old,
              "user": {"login": "maintainer", "type": "User"}},
             {"id": 17, "state": "APPROVED", "commit_id": old,
              "user": {"login": "kernel-stamp[bot]", "type": "User"}}],
        ]
        pr = {"state": "open", "head": {"sha": HEAD}}
        env = {k: v for k, v in os.environ.items() if k not in ("HEAD_SHA", "BASE_SHA")}
        # WHEN: verdict.py dismiss runs against the live PR head.
        with patch.dict(os.environ, env, clear=True), \
             patch.object(gate.GitHub, "read", return_value=pr), \
             patch.object(gate.GitHub, "pages", return_value=reviews), \
             patch.object(gate.GitHub, "write") as write:
            self.run_main("dismiss")
        # THEN: Only stale APPROVED reviews by the verdict App bot are dismissed.
        self.assertEqual(
            [(call.args[0], call.args[1]) for call in write.call_args_list],
            [("PUT", "repos/delta-io/delta-kernel-rs/pulls/7/reviews/10/dismissals"),
             ("PUT", "repos/delta-io/delta-kernel-rs/pulls/7/reviews/14/dismissals")],
        )
        self.assertIn(HEAD[:8], write.call_args_list[0].args[2]["message"])
        self.assertIn("Dismissed 2 stale approvals from kernel-stamp[bot]", self.printed)

    def test_dismiss_continues_after_one_failure_and_raises_at_end(self):
        # GIVEN: Two stale bot approvals where the first dismissal fails with PublicationError.
        old = "c" * 40
        reviews = [
            [{"id": 10, "state": "APPROVED", "commit_id": old,
              "user": {"login": "kernel-stamp[bot]", "type": "Bot"}},
             {"id": 14, "state": "APPROVED", "commit_id": old,
              "user": {"login": "kernel-stamp[bot]", "type": "Bot"}}],
        ]
        pr = {"state": "open", "head": {"sha": HEAD}}
        calls = []

        def fake_write(method, path, payload):
            calls.append(path)
            if "/10/" in path:
                raise gate.PublicationError("already dismissed")
            return {}

        # WHEN / THEN: Both dismissals are attempted and RuntimeError reports the failed ID.
        with patch.object(gate.GitHub, "read", return_value=pr), \
             patch.object(gate.GitHub, "pages", return_value=reviews), \
             patch.object(gate.GitHub, "write", side_effect=fake_write), \
             self.assertRaisesRegex(RuntimeError, "10"):
            self.run_main("dismiss")
        self.assertEqual(len(calls), 2)

    def test_dismiss_lists_reviews_before_reading_head_so_new_head_approval_is_kept(self):
        # GIVEN: Reviews are snapshotted before the live PR head is read, so an approval for the
        # latest head B observed in the review list matches the subsequently read live head B.
        order = []
        old = "c" * 40

        def fake_pages(_path):
            order.append("pages")
            return [[{"id": 10, "state": "APPROVED", "commit_id": old,
                      "user": {"login": "kernel-stamp[bot]", "type": "Bot"}},
                     {"id": 11, "state": "APPROVED", "commit_id": HEAD,
                      "user": {"login": "kernel-stamp[bot]", "type": "Bot"}}]]

        def fake_read(_path):
            order.append("read")
            return {"state": "open", "head": {"sha": HEAD}}

        # WHEN: verdict.py dismiss runs.
        with patch.object(gate.GitHub, "pages", side_effect=fake_pages), \
             patch.object(gate.GitHub, "read", side_effect=fake_read), \
             patch.object(gate.GitHub, "write") as write:
            self.run_main("dismiss")
        # THEN: Reviews are listed before reading live head, and only the stale review is dismissed.
        self.assertEqual(order[0], "pages")
        self.assertEqual(order[1], "read")
        self.assertEqual(
            [(call.args[0], call.args[1]) for call in write.call_args_list],
            [("PUT", "repos/delta-io/delta-kernel-rs/pulls/7/reviews/10/dismissals")],
        )

        # GIVEN: Head moves back to a candidate's commit between two dismissals.
        other = "d" * 40
        heads = iter([{"state": "open", "head": {"sha": HEAD}},
                      {"state": "open", "head": {"sha": old}}])
        reviews = [[{"id": 10, "state": "APPROVED", "commit_id": other,
                     "user": {"login": "kernel-stamp[bot]", "type": "Bot"}},
                    {"id": 11, "state": "APPROVED", "commit_id": old,
                     "user": {"login": "kernel-stamp[bot]", "type": "Bot"}}]]
        # WHEN / THEN: Review 10 is dismissed, then review 11 is spared because old is now current.
        with patch.object(gate.GitHub, "pages", return_value=reviews), \
             patch.object(gate.GitHub, "read", side_effect=lambda _p: next(heads)), \
             patch.object(gate.GitHub, "write") as write:
            self.run_main("dismiss")
        self.assertEqual(
            [(call.args[0], call.args[1]) for call in write.call_args_list],
            [("PUT", "repos/delta-io/delta-kernel-rs/pulls/7/reviews/10/dismissals")],
        )

    def test_dismiss_skips_closed_prs_and_rejects_empty_app_slug(self):
        # GIVEN: A closed PR that still has a stale verdict-App approval.
        stale = [[{"id": 10, "state": "APPROVED", "commit_id": "c" * 40,
                   "user": {"login": "kernel-stamp[bot]", "type": "Bot"}}]]
        with patch.object(gate.GitHub, "pages", return_value=stale), \
             patch.object(gate.GitHub, "read",
                          return_value={"state": "closed", "head": {"sha": HEAD}}), \
             patch.object(gate.GitHub, "write") as write:
            self.run_main("dismiss")
            write.assert_not_called()
        with patch.dict(os.environ, APP_SLUG="  "), \
             self.assertRaisesRegex(ValueError, "APP_SLUG"):
            self.run_main("dismiss")

    # === verify ===

    @staticmethod
    def ai_review(number=100, head=HEAD, base=BASE, counts=(0, 0, 2), author="github-actions[bot]",
                  marker=True, tail="", main_head=None):
        blockers, should_fix, nits = counts
        headline = (f"**\U0001F6D1 {blockers} Blocker{'s' * (blockers != 1)} \u00b7 "
                    f"\U0001F527 {should_fix} Should Fix \u00b7 "
                    f"\U0001F4A1 {nits} Nit{'s' * (nits != 1)}**")
        main = json.dumps({"head_sha": main_head or head, "run_url": "https://example/run"})
        body = (f"<!-- ai-review-bot -->\n<!-- ai-review-main {main} -->\n## AI Review\n\n"
                f"{headline}\n\n{tail}")
        if marker:
            body += f"\n\n<!-- ai-review-revision base={base} head={head} -->"
        return {"id": f"conversation-{number}", "author": author, "author_type": "Bot",
                "body": body,
                "url": f"https://github.com/o/r/pull/7#issuecomment-{number}"}

    def check_review(self, *comments, trusted=("github-actions",)):
        return gate.latest_ai_review_check(list(comments), HEAD, BASE, set(trusted))

    def test_completed_review_with_no_blockers_or_should_fixes_passes_even_with_nits(self):
        for counts in ((0, 0, 0), (0, 0, 2)):
            with self.subTest(counts=counts):
                self.assertIsNone(self.check_review(self.ai_review(counts=counts)))

    def test_review_check_reports_open_findings_with_a_link(self):
        for counts, text in (((1, 0, 0), "1 Blocker and 0 Should Fix"),
                             ((0, 1, 0), "0 Blockers and 1 Should Fix")):
            with self.subTest(counts=counts):
                reason, bullets = self.check_review(self.ai_review(counts=counts))
                self.assertIn(text, reason)
                self.assertIn("(https://github.com/o/r/pull/7#issuecomment-100)", reason)
                self.assertIn("/review", reason)
        reason, _ = self.check_review(self.ai_review(tail="no headline").copy() | {
            "body": "<!-- ai-review-bot -->\n<!-- ai-review-main {\"head_sha\": \"%s\"} -->\n"
                    "<!-- ai-review-revision base=%s head=%s -->" % (HEAD, BASE, HEAD)})
        self.assertIn("unreadable finding counts", reason)

    def test_review_check_requires_a_completed_review_of_this_head(self):
        other = "c" * 40
        for name, comments in (
                ("none", []),
                ("different head", [self.ai_review(head=other)]),
                ("main marker head differs", [self.ai_review(main_head=other)]),
                ("no revision marker", [self.ai_review(marker=False)]),
                ("duplicate revision marker", [self.ai_review(
                    tail=f"<!-- ai-review-revision base={BASE} head={HEAD} -->")]),
                ("publication incomplete", [self.ai_review(
                    tail="Publication incomplete: write failed.")]),
                ("counts unavailable", [self.ai_review(tail="Finding counts unavailable.")]),
                ("newest review is stale", [self.ai_review(100), self.ai_review(101, head=other)]),
                ("untrusted spoof only", [self.ai_review(author="mallory")])):
            with self.subTest(name):
                reason, bullets = self.check_review(*comments)
                self.assertIn("No completed AI review exists for `aaaaaaaa`", reason)
                self.assertIn("`/review` first", reason)

    def test_review_check_uses_the_newest_trusted_review_and_ignores_spoofs(self):
        self.assertIsNone(self.check_review(
            self.ai_review(100, counts=(1, 0, 0)), self.ai_review(101),
            self.ai_review(102, counts=(5, 5, 0), author="mallory")))
        with patch.dict(os.environ, OMNIGENT_BOT_APP_ID="1", OMNIGENT_BOT_LOGIN="Omnigent[bot]"):
            self.assertIsNone(self.check_review(
                self.ai_review(author="omnigent[bot]"), trusted=gate.trusted_logins()))

    def test_human_with_the_bots_login_cannot_forge_a_review_or_hide_comments(self):
        human = dict(self.ai_review(), author_type="User")
        self.assertIn("No completed AI review", self.check_review(human)[0])
        notice = gate.WITHHOLD_MARKER + "\nhidden"
        page = [dict(self.issue_comment(1, "github-actions", notice),
                     user={"login": "github-actions", "type": "User"})]
        ids = [c["id"] for c in self.snapshot_with(pages=[page])["comments"]]
        self.assertIn("conversation-1", ids)

    def test_safe_text_defangs_urls(self):
        self.assertNotIn("://", gate.safe_text("see https://evil.example/phish now"))
        self.assertIn("https[:]//evil.example/phish", gate.safe_text("https://evil.example/phish"))

    def test_a_later_comment_quoting_the_main_marker_cannot_replace_the_review(self):
        main = self.ai_review(100, counts=(1, 0, 0))
        quoting = dict(self.ai_review(101), body="<!-- ai-review-bot -->\n## Finding\n"
                       + self.ai_review(101)["body"].split("\n", 1)[1])
        reason, _ = self.check_review(main, quoting)
        self.assertIn("1 Blocker", reason)

    def test_headline_parser_reads_the_counts_review_publish_renders(self):
        for counts in ((0, 0, 0), (1, 0, 0), (0, 1, 0), (2, 3, 1)):
            findings = [
                {"id": f"{kind.replace(' ', '')}{n}", "severity": kind, "body": "claim",
                 "url": "https://github.com/o/r/1"}
                for kind, count in zip(("Blocker", "Should Fix", "Nit"), counts)
                for n in range(1, count + 1)]
            body = format_review_summary(overview="ok", head_sha=HEAD, findings=findings,
                                         run_url="https://example/run")
            with self.subTest(counts=counts):
                self.assertEqual(tuple(map(int, gate.HEADLINE.search(body).groups())), counts)

    def test_review_check_withholds_when_the_base_moved_since_the_review(self):
        reason, _ = self.check_review(self.ai_review(base="d" * 40))
        self.assertIn("The reviewed base (`dddddddd`) differs from the PR base (`bbbbbbbb`)",
                      reason)

    STACK_BODY = ("## Stacked PRs\n"
                  "- [parent](https://github.com/delta-io/delta-kernel-rs/pull/6)\n"
                  "  - [child](https://github.com/delta-io/delta-kernel-rs/pull/7)\n")

    def test_open_stacked_parent_withholds_whether_the_child_targets_main_or_the_parent(self):
        parent_head = "c" * 40
        for name, update, parent, ok in (
                ("targets main", {}, {"merged_at": None}, False),
                ("targets the parent's branch", {"base": {"sha": parent_head}},
                 {"merged_at": None, "head": {"sha": parent_head}}, False),
                ("merged parent", {}, {"merged_at": "2026-01-01T00:00:00Z"}, True)):
            review_base = update.get("base", {}).get("sha", BASE)
            with self.subTest(name), patch.dict(os.environ, BASE_SHA=review_base):
                outputs, _, assess = self.verify_with(
                    pr_update=dict(update, body=self.STACK_BODY), parent=parent,
                    comments=[self.ai_review(base=review_base)], assessed=None)
                self.assertEqual("fingerprint" in outputs, ok)
                if not ok:
                    self.assertIn("stacked parent PR #6 is not merged",
                                  json.loads(outputs["withhold_body"]))
                    assess.assert_not_called()

    def test_omnigent_app_without_login_fails_verification(self):
        with patch.dict(os.environ, OMNIGENT_BOT_APP_ID="1234"), \
             self.assertRaisesRegex(RuntimeError, "OMNIGENT_BOT_LOGIN"):
            gate.verify("o/r", "7", HEAD, BASE)

    def verify_with(self, pr_update=None, comments=CURRENT, threads=(), assessed=None,
                    parent=None):
        pr = {"state": "open", "draft": False, "head": {"sha": HEAD}, "base": {"sha": BASE},
              "title": "fix: title", "body": "body"} | (pr_update or {})
        pulls = {"repos/delta-io/delta-kernel-rs/pulls/7": pr,
                 "repos/delta-io/delta-kernel-rs/pulls/6": parent}
        comments = [self.ai_review()] if comments is CURRENT else comments
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "output"
            with patch.object(Path, "read_text", lambda path: self.PATCH_TEXT), \
                 patch.dict(os.environ, GITHUB_OUTPUT=str(output)), \
                 patch.object(gate.GitHub, "read", side_effect=lambda path: pulls[path]), \
                 patch.object(gate, "read_comments", return_value=comments), \
                 patch.object(gate, "unresolved_threads", return_value=list(threads)), \
                 patch.object(gate.GitHub, "write") as write, \
                 patch.object(gate, "assess", return_value=assessed) as assess:
                self.run_main("verify")
            lines = output.read_text().splitlines() if output.exists() else []
            return dict(line.split("=", 1) for line in lines), write, assess

    def posted(self, outputs, write):
        """Return the withhold comment body; verification itself never writes to GitHub."""
        write.assert_not_called()
        self.assertEqual(list(outputs), ["withhold_body"])
        self.assertNotIn("\n", outputs["withhold_body"])
        return json.loads(outputs["withhold_body"])

    def test_clean_review_resolved_threads_and_verified_fixes_enable_approval(self):
        outputs, write, assess = self.verify_with()
        assess.assert_called_once()
        write.assert_not_called()
        self.assertEqual(list(outputs), ["fingerprint"])

    def test_every_withheld_outcome_posts_one_explained_comment_and_no_fingerprint(self):
        for name, kwargs, text, assessed in (
                ("closed", {"pr_update": {"state": "closed"}}, "closed or a draft", False),
                ("draft", {"pr_update": {"draft": True}}, "closed or a draft", False),
                ("moved", {"pr_update": {"head": {"sha": "c" * 40}}}, "changed during", False),
                ("no review", {"comments": []}, "No completed AI review", False),
                ("base moved", {"comments": [self.ai_review(base="d" * 40)]},
                 "differs from the PR base", False),
                ("open parent", {"pr_update": {"body": self.STACK_BODY},
                                 "parent": {"merged_at": None}},
                 "stacked parent PR #6 is not merged", False),
                ("unusable stack", {"pr_update": {"body": "## Stacked PRs\n- [x](bad)"}},
                 "stack description is unusable", False),
                ("blocker", {"comments": [self.ai_review(counts=(1, 0, 0))]}, "1 Blocker",
                 False),
                ("threads", {"threads": [self.OPEN_THREAD]}, "esolve all review threads",
                 False),
                ("unsubstantiated", {"assessed": ("the verifier model timed out.", [])},
                 "The verifier model timed out.", True)):
            with self.subTest(name):
                outputs, write, assess = self.verify_with(**kwargs)
                self.assertNotIn("fingerprint", outputs)
                self.assertEqual(assess.called, assessed)
                body = self.posted(outputs, write)
                self.assertTrue(body.startswith(
                    f"<!-- ai-verdict-withheld -->\n{gate.NOT_APPROVED_HEADING}"))
                self.assertIn("`aaaaaaaa`", body)
                self.assertIn("[Workflow run](https://example/run)", body)
                self.assertIn(text, body)
                self.assertIn(text.lower()[:12], self.printed.lower())

    def test_withheld_comment_links_every_open_thread(self):
        threads = [self.OPEN_THREAD, dict(self.OPEN_THREAD, url="https://github.com/o/r/2",
                                          path="b.rs", line=None)]
        outputs, write, assess = self.verify_with(threads=threads)
        assess.assert_not_called()
        body = self.posted(outputs, write)
        self.assertIn("- [lib.rs:3](https://github.com/o/r/pull/7#discussion_r1)", body)
        self.assertIn("- [b.rs](https://github.com/o/r/2)", body)
        self.assertIn("/verdict", self.printed)

    def test_withhold_comment_has_the_polished_format(self):
        with contextlib.redirect_stdout(io.StringIO()):
            outputs = gate.withhold(HEAD, "no review.", ["[a.rs:1](https://github.com/o/r/1): x"])
        self.assertEqual(json.loads(outputs["withhold_body"]), "\n".join([
            "<!-- ai-verdict-withheld -->", gate.NOT_APPROVED_HEADING, "",
            "No review.", "", "- [a.rs:1](https://github.com/o/r/1): x", "",
            gate.NOT_APPROVED_NOTE, "", "---",
            "<sub>Reviewed `aaaaaaaa` \u00b7 [Workflow run](https://example/run)</sub>",
            gate.EXPERIMENTAL_FOOTER]))

    def test_verify_logs_progress_without_workflow_commands(self):
        outputs, _, _ = self.verify_with()
        for line in ("Verifying PR #7 (aaaaaaaa onto bbbbbbbb).",
                     "Found completed AI review for aaaaaaaa (0 Blockers, 0 Should Fix, 2 Nits).",
                     "All review threads are resolved.", "Verification passed; fingerprint "):
            self.assertIn(line, self.printed)
        self.assertFalse([l for l in self.printed.splitlines() if l.startswith("::")])

    def test_both_withhold_markers_from_trusted_bots_are_ignored(self):
        for marker in ("<!-- ai-verdict-withheld -->", "<!-- final-review-withheld -->"):
            page = [self.issue_comment(1, "github-actions[bot]", marker + "\nold")]
            ids = [c["id"] for c in self.snapshot_with(pages=[page])["comments"]]
            self.assertNotIn("conversation-1", ids)

    def test_withhold_body_is_one_bounded_json_line(self):
        with contextlib.redirect_stdout(io.StringIO()):
            outputs = gate.withhold(HEAD, "because.", ["x" * 40_000])
        body = json.loads(outputs["withhold_body"])
        self.assertLess(len(body), 31_000)
        self.assertTrue(body.endswith("[Truncated.]"))
        self.assertNotIn("\n", outputs["withhold_body"])

    # === Collected verification problems ===

    def test_all_problem_comments_are_collected_with_links_and_sanitized_reasons(self):
        comments = [
            {"id": "inline-1", "path": "a.rs", "line": 4, "url": "https://github.com/o/r/1"},
            {"id": "inline-2", "path": "b.rs", "line": 5, "url": "https://github.com/o/r/2"},
            {"id": "review-3", "url": "https://github.com/o/r/3"},
            {"id": "review-4", "url": "https://github.com/o/r/4"},
            {"id": "review-5", "url": "https://github.com/o/r/5"}]
        hostile = "@bot [click](http://x)\n::add-mask::x " + "y" * 400
        decisions = [
            {"id": "inline-1", "status": "blocked", "source": "none", "quote": "",
             "reason": hostile},
            {"id": "inline-2", "status": "fixed", "source": "patch", "quote": "not in patch"},
            {"id": "review-4", "status": "no_request", "source": "none", "quote": ""},
            {"id": "review-5", "status": "fixed", "source": "patch",
             "quote": "+return Err(error);"},
            {"id": "review-5", "status": "fixed", "source": "patch",
             "quote": "+return Err(error);"}]
        problems = gate.verification_problems(comments, self.EVIDENCE, decisions)
        self.assertEqual(len(problems), 4)
        self.assertTrue(problems[0].startswith("[a.rs:4](https://github.com/o/r/1): "))
        self.assertNotIn("\n", problems[0])
        self.assertNotIn("@bot", problems[0])
        self.assertNotIn("[click]", problems[0])
        self.assertLess(len(problems[0]), 300)
        self.assertEqual(problems[1], "[b.rs:5](https://github.com/o/r/2): claimed fixed in "
                         "patch, but quote did not match pinned evidence")
        self.assertEqual(problems[2], "[comment](https://github.com/o/r/3): missing or "
                         "malformed verifier decision")
        self.assertIn("review-5".replace("review-5", "[comment](https://github.com/o/r/5)"),
                      problems[3])
        self.assertEqual(gate.verification_problems(comments[:1], self.EVIDENCE, [
            decisions[0], {"id": "other", "status": "no_request"}])[-1],
            "The verifier returned a decision for an unknown entry.")

    def test_assess_returns_all_problems_and_the_withhold_comment_lists_them(self):
        discussion = dict(self.discussion, comments=[
            {"id": "review-1", "url": "https://github.com/o/r/1"},
            {"id": "review-2", "url": "https://github.com/o/r/2"}])
        output = {"is_error": False, "structured_output": {"decisions": [
            {"id": "review-1", "status": "blocked", "source": "none", "quote": "",
             "reason": "Still panics."}]}}
        completed = CompletedProcess([], 0, json.dumps(output), "")
        with patch.dict(os.environ, {"MODEL": "m"}), \
             patch.object(gate.subprocess, "run", return_value=completed), \
             contextlib.redirect_stdout(io.StringIO()):
            reason, bullets = gate.assess(discussion, self.PATCH_TEXT)
        self.assertIn("did not substantiate", reason)
        self.assertEqual(bullets, ["[comment](https://github.com/o/r/1): Still panics.",
                                   "[comment](https://github.com/o/r/2): missing or malformed "
                                   "verifier decision"])

    # === assess ===

    def run_assess(self, model_output):
        completed = CompletedProcess([], 0, json.dumps(model_output), "")
        with patch.dict(os.environ, {"MODEL": "m", "GH_TOKEN": "secret", "AWS_SECRET": "other",
                                     "ANTHROPIC_AUTH_TOKEN": "gateway", "PATH": "/bin"}), \
             patch.object(gate.subprocess, "run", return_value=completed) as run, \
             contextlib.redirect_stdout(io.StringIO()):
            result = gate.assess(self.discussion, self.PATCH_TEXT)
        return result, run

    @staticmethod
    def fixed(quote, source="patch"):
        return {"is_error": False, "structured_output": {"decisions": [
            {"id": "review-1", "status": "fixed", "source": source, "quote": quote}]}}

    def test_assess_requires_a_clean_structured_answer_with_matching_evidence(self):
        for name, output, expected in (
                ("valid", self.fixed("+return Err(error);"), True),
                ("error flag", self.fixed("+return Err(error);") | {"is_error": True}, False),
                ("null structured output", {"is_error": False, "structured_output": None}, False),
                ("no structured output", {"is_error": False}, False)):
            with self.subTest(name):
                self.assertEqual(self.run_assess(output)[0] is None, expected)

    def assess_outcome(self, run_effect):
        """Run assess with a canned subprocess result or exception and capture what it prints."""
        kwargs = ({"side_effect": run_effect} if isinstance(run_effect, Exception)
                  else {"return_value": run_effect})
        with patch.dict(os.environ, {"MODEL": "m"}), \
             patch.object(gate.subprocess, "run", **kwargs), \
             contextlib.redirect_stdout(io.StringIO()) as out:
            return gate.assess(self.discussion, self.PATCH_TEXT), out.getvalue()

    def test_assess_reports_distinct_reasons_when_the_verifier_cannot_answer(self):
        valid = json.dumps(self.fixed("+return Err(error);"))
        unsubstantiated = json.dumps(self.fixed("+return Err(other);"))
        for name, effect, message, detail in (
                ("timeout", subprocess.TimeoutExpired(["claude"], 300, output=b"partial out",
                                                      stderr=b"slow gateway"),
                 "the verifier model timed out.", "slow gateway"),
                ("exit code", CompletedProcess([], 2, "", "gateway refused"),
                 "the verifier model failed (exit 2).", "gateway refused"),
                ("invalid json", CompletedProcess([], 0, "not json", ""),
                 "returned an error or invalid output.", "not json"),
                ("is_error", CompletedProcess([], 0, json.dumps(
                    {"is_error": True, "result": "overloaded"}), ""),
                 "returned an error or invalid output.", "overloaded"),
                ("null structured output", CompletedProcess([], 0, json.dumps(
                    {"is_error": False, "structured_output": None}), ""),
                 "returned an error or invalid output.", "structured_output"),
                ("unsubstantiated", CompletedProcess([], 0, unsubstantiated, ""),
                 "did not substantiate all requested fixes.", "")):
            with self.subTest(name):
                result, out = self.assess_outcome(effect)
                self.assertIn(message, result[0])
                self.assertIn(detail, out)
        result, out = self.assess_outcome(CompletedProcess([], 0, valid, ""))
        self.assertIsNone(result)
        self.assertIn("Verifier completed in", out)
        self.assertNotIn("Verifier output tail", out)

    def test_assess_neutralizes_workflow_commands_and_decodes_bytes(self):
        injected = "::set-output name=fingerprint::abc\n::add-mask::x"
        timeout = subprocess.TimeoutExpired(["claude"], 300, output=b"partial out",
                                            stderr=b"partial err")
        for effect in (CompletedProcess([], 1, injected, injected), timeout):
            with self.subTest(effect=type(effect).__name__):
                _, out = self.assess_outcome(effect)
                self.assertFalse([line for line in out.splitlines() if line.startswith("::")])
                self.assertNotIn("b'", out)
        self.assertIn("partial out", out)
        self.assertIn("partial err", out)
        _, out = self.assess_outcome(CompletedProcess([], 1, injected, ""))
        self.assertIn("::set-output", out)

    def test_assess_bounds_the_diagnostic_output(self):
        _, out = self.assess_outcome(CompletedProcess([], 1, "", "x" * 5000))
        self.assertLess(len(out), 700)

    def test_assess_runs_the_verifier_isolated_from_tools_settings_and_the_repo(self):
        result, run = self.run_assess(self.fixed("+return Err(error);"))
        command = run.call_args.args[0]
        for flag, value in (("--tools", ""), ("--setting-sources", ""),
                            ("--mcp-config", '{"mcpServers":{}}')):
            self.assertEqual(command[command.index(flag) + 1], value)
        self.assertIn("--strict-mcp-config", command)
        self.assertIn("--no-session-persistence", command)
        cwd = Path(run.call_args.kwargs["cwd"])
        self.assertNotEqual(cwd.resolve(), Path.cwd().resolve())
        self.assertFalse(cwd.exists())  # a temporary directory removed after the call

    def test_assess_sends_title_and_body_and_withholds_credentials(self):
        self.discussion["comments"] = [dict(
            self.comments[0], body="Document the retry bound in the PR description.")]
        result, run = self.run_assess(self.fixed("Retries are now bounded.", "description"))
        self.assertIsNone(result)
        sent = json.loads(run.call_args.kwargs["input"])
        self.assertEqual((sent["pr_title"], sent["pr_body"]),
                         (self.discussion["title"], self.discussion["body"]))
        env = run.call_args.kwargs["env"]
        self.assertEqual(env["ANTHROPIC_AUTH_TOKEN"], "gateway")
        self.assertFalse({"GH_TOKEN", "AWS_SECRET", "MODEL"} & set(env))
        self.assertEqual(env["CLAUDE_CODE_DISABLE_EXPERIMENTAL_BETAS"], "1")
        self.assertEqual(env["DISABLE_PROMPT_CACHING"], "1")

    def test_source_excerpts_merges_overlapping_windows_and_deduplicates_absent_files(self):
        # GIVEN: Comments with overlapping and distant lines in one file plus two comments on a
        # deleted file.
        with tempfile.TemporaryDirectory() as directory, \
             patch.dict(os.environ, PR_SOURCE_ROOT=directory):
            Path(directory, "big.rs").write_text(
                "".join(f"line_{n}();\n" for n in range(1, 121)))
            comments = [
                dict(self.comments[0], path="big.rs", line=10),
                dict(self.comments[0], path="big.rs", line=25),
                dict(self.comments[0], path="big.rs", line=110),
                dict(self.comments[0], path="gone.rs", line=5),
                dict(self.comments[0], path="gone.rs", line=60),
            ]
            # WHEN: Gathering pinned source excerpts.
            excerpts = gate.source_excerpts(comments)
            # THEN: Overlapping lines 10 and 25 merge into one excerpt, distant line 110 stays
            # separate, and the absent file gets one absence marker.
            self.assertEqual(list(excerpts), ["big.rs:10", "big.rs:110", "gone.rs:5"])
            self.assertIn("1\tline_1();", excerpts["big.rs:10"])
            self.assertIn("50\tline_50();", excerpts["big.rs:10"])
            self.assertIn("110\tline_110();", excerpts["big.rs:110"])
            self.assertEqual(excerpts["gone.rs:5"], "0\t<file absent at reviewed head: gone.rs>")

            # GIVEN: Dense comments spanning > 1,000 lines AND wide 1,000-char lines hitting the
            # 40,000-char cap in read_source_lines.
            Path(directory, "huge.rs").write_text(
                "".join(f"huge_{n}();\n" for n in range(1, 1301)))
            dense = [dict(self.comments[0], path="huge.rs", line=line)
                     for line in range(50, 1251, 50)]
            dense_excerpts = gate.source_excerpts(dense)
            self.assertGreater(len(dense_excerpts), 1)
            all_text = "\n".join(dense_excerpts.values())
            self.assertIn("50\thuge_50();", all_text)
            self.assertIn("1250\thuge_1250();", all_text)

            Path(directory, "wide.rs").write_text(
                "".join(f"wide_{n}_" + ("x" * 980) + "\n" for n in range(1, 151)))
            wide = [dict(self.comments[0], path="wide.rs", line=line) for line in (50, 100, 125)]
            wide_text = "\n".join(gate.source_excerpts(wide).values())
            for line in (50, 100, 125):
                self.assertIn(f"{line}\twide_{line}_", wide_text)

    def test_assess_skips_empty_commented_review_wrappers_and_batches_large_discussions(self):
        # GIVEN: Empty COMMENTED review wrappers plus multiple inline threads (including a
        # Nit + reply thread) and a conversation comment, with a small per-batch cap.
        comments = [
            {"id": "review-1", "state": "COMMENTED", "body": "", "author": "github-actions[bot]",
             "timestamp": "2026-01-01T00:00:00Z"},
            {"id": "conversation-2", "body": "Looks good overall.", "author": "reviewer",
             "timestamp": "2026-01-01T00:01:00Z"},
            {"id": "inline-10", "path": "lib.rs", "line": 1, "side": "RIGHT",
             "body": "Please return Err.", "author": "reviewer",
             "timestamp": "2026-01-01T00:02:00Z"},
            {"id": "inline-20", "path": "other.rs", "line": 1, "side": "RIGHT",
             "diff_hunk": "\n".join(f"+hunk_line_{n}" for n in range(1, 21)),
             "body": "**[Nit 1]** Consider renaming.", "author": "github-actions[bot]",
             "timestamp": "2026-01-01T00:03:00Z"},
            {"id": "inline-21", "path": "other.rs", "line": 1, "side": "RIGHT",
             "diff_hunk": "\n".join(f"+hunk_line_{n}" for n in range(1, 21)),
             "in_reply_to_id": 20, "author": "author",
             "body": "Keeping the existing name for consistency with nearby callers.",
             "timestamp": "2026-01-01T00:04:00Z"},
        ]
        discussion = dict(self.discussion, comments=comments)
        seen_batches = []
        seen_comments = {}

        def fake_run(_cmd, **kwargs):
            payload = json.loads(kwargs["input"])
            ids = [c["id"] for c in payload["comments"]]
            for c in payload["comments"]:
                seen_comments[c["id"]] = c
            seen_batches.append((ids, payload["final_patch"]))
            by_id = {
                "conversation-2": {"id": "conversation-2", "status": "no_request", "source": "none",
                                   "quote": "", "evidence_comment_id": "", "reason": ""},
                "inline-10": {"id": "inline-10", "status": "fixed", "source": "patch",
                              "quote": "+return Err(error);", "evidence_comment_id": "", "reason": ""},
                "inline-20": {"id": "inline-20", "status": "nit_declined", "source": "none",
                              "quote": "", "evidence_comment_id": "inline-21", "reason": ""},
                "inline-21": {"id": "inline-21", "status": "no_request", "source": "none",
                              "quote": "", "evidence_comment_id": "", "reason": ""},
            }
            return CompletedProcess([], 0, json.dumps({
                "is_error": False,
                "structured_output": {"decisions": [by_id[i] for i in ids]},
            }), "")

        # WHEN: assess runs with MAX_VERIFIER_BATCH_COMMENTS=2 so batches must split.
        with patch.dict(os.environ, {"MODEL": "m"}), \
             patch.object(gate, "MAX_VERIFIER_BATCH_COMMENTS", 2), \
             patch.object(gate.subprocess, "run", side_effect=fake_run), \
             contextlib.redirect_stdout(io.StringIO()):
            result = gate.assess(discussion, self.PATCH)
        # THEN: Empty wrapper review-1 is skipped without LLM call, thread 20+21 stays together in
        # one batch, and all comments verify cleanly across batches.
        self.assertIsNone(result)
        self.assertEqual(
            [ids for ids, _ in seen_batches],
            [["conversation-2"], ["inline-10"], ["inline-20", "inline-21"]],
        )
        # Replies drop diff_hunk; root inline comments keep only trailing MAX_DIFF_HUNK_LINES.
        self.assertNotIn("diff_hunk", seen_comments["inline-21"])
        self.assertEqual(len(seen_comments["inline-20"]["diff_hunk"].splitlines()),
                         gate.MAX_DIFF_HUNK_LINES)
        self.assertIn("+hunk_line_20", seen_comments["inline-20"]["diff_hunk"])
        self.assertNotIn("+hunk_line_1\n", seen_comments["inline-20"]["diff_hunk"])

    def test_assess_slices_patch_when_full_patch_exceeds_byte_budget_and_rejects_cross_batch_ids(self):
        # GIVEN: Two inline threads on different files with a byte budget smaller than the full
        # multi-file patch, and a model response returning an ID from another batch.
        comments = [
            {"id": "inline-10", "path": "lib.rs", "line": 1, "side": "RIGHT", "body": "Fix lib."},
            {"id": "inline-20", "path": "other.rs", "line": 1, "side": "RIGHT", "body": "Fix other."},
        ]
        big_patch = (
            "diff --git a/lib.rs b/lib.rs\n--- a/lib.rs\n+++ b/lib.rs\n@@ -1 +1 @@\n+return Err(error);\n"
            "diff --git a/other.rs b/other.rs\n--- a/other.rs\n+++ b/other.rs\n@@ -1 +1 @@\n"
            + "+" + ("y" * 600) + "\n"
        )
        batches = gate._comment_batches(comments, "t", "b", big_patch, max_bytes=450, max_comments=40)
        # THEN: Inline batch for lib.rs gets only lib.rs's diff section when full patch overflows.
        self.assertEqual(len(batches), 2)
        first_payload = json.loads(batches[0][1])
        self.assertIn("diff --git a/lib.rs b/lib.rs", first_payload["final_patch"])
        self.assertNotIn("diff --git a/other.rs b/other.rs", first_payload["final_patch"])

        # WHEN: A sliced batch quotes a line from an omitted file's diff.
        def unseen_quote_run(_cmd, **kwargs):
            ids = [c["id"] for c in json.loads(kwargs["input"])["comments"]]
            decisions = [
                {"id": i, "status": "fixed", "source": "patch",
                 "quote": "+" + ("y" * 600), "evidence_comment_id": "", "reason": ""}
                for i in ids
            ]
            return CompletedProcess([], 0, json.dumps({
                "is_error": False, "structured_output": {"decisions": decisions}}), "")

        # THEN: Per-batch evidence validation rejects the quote that was never sent to lib.rs's batch.
        with patch.dict(os.environ, {"MODEL": "m"}), \
             patch.object(gate, "MAX_VERIFIER_PROMPT_BYTES", 450), \
             patch.object(gate.subprocess, "run", side_effect=unseen_quote_run), \
             contextlib.redirect_stdout(io.StringIO()):
            result = gate.assess(dict(self.discussion, comments=comments), big_patch)
        self.assertIsNotNone(result)
        self.assertIn("did not substantiate", result[0])

        # WHEN: An indivisible batch still exceeds MAX_INDIVISIBLE_PROMPT_BYTES.
        # THEN: assess fails closed without invoking the model.
        with patch.dict(os.environ, {"MODEL": "m"}), \
             patch.object(gate, "MAX_INDIVISIBLE_PROMPT_BYTES", 100), \
             patch.object(gate.subprocess, "run") as run, \
             contextlib.redirect_stdout(io.StringIO()):
            result = gate.assess(dict(self.discussion, comments=comments), big_patch)
        self.assertIn("exceeded the prompt size limit", result[0])
        run.assert_not_called()

        # WHEN: A batch returns a decision for an ID belonging to a different batch.
        bad_output = CompletedProcess([], 0, json.dumps({
            "is_error": False,
            "structured_output": {"decisions": [
                {"id": "inline-20", "status": "no_request", "source": "none",
                 "quote": "", "evidence_comment_id": "", "reason": ""}]},
        }), "")
        # THEN: assess rejects the malformed batch output immediately.
        with patch.dict(os.environ, {"MODEL": "m"}), \
             patch.object(gate, "MAX_VERIFIER_BATCH_COMMENTS", 1), \
             patch.object(gate.subprocess, "run", return_value=bad_output), \
             contextlib.redirect_stdout(io.StringIO()):
            result = gate.assess(dict(self.discussion, comments=comments), big_patch)
        self.assertIn("invalid output", result[0])

    PATCH = ("diff --git a/lib.rs b/lib.rs\n--- a/lib.rs\n+++ b/lib.rs\n@@ -1,4 +1,4 @@\n"
             " fn run() {\n-    panic!();\n+    return Err(error);\n }\n"
             "diff --git a/other.rs b/other.rs\nnew file mode 100644\n--- /dev/null\n"
             "+++ b/other.rs\n"
             "+let value = compute();\n\\ No newline at end of file\n"
             "diff --git a/o.rs b/o.rs\nsimilarity index 100%\nrename from o.rs\n"
             "old mode 100644\n@@ -1 +1 @@\n+x = 1; // moved")

    def test_patch_quotes_match_whole_current_lines_without_diff_markup(self):
        for name, quote, expected in (
                ("no marker or indent", "return Err(error);", True),
                ("context then added line across a deleted line",
                 "fn run() {\n    return Err(error);", True),
                ("added line then context", "    return Err(error);\n}", True),
                ("partial line", "return Err(err", False),
                ("deleted line without marker", "panic!();", False),
                ("span across a deleted line's content", "fn run() {\n    panic!();", False),
                ("diff file header", "+++ b/lib.rs", False),
                ("hunk header", "@@ -1,4 +1,4 @@", False),
                ("span across files", "}\ndiff --git a/other.rs b/other.rs", False),
                ("span across hunk header", "}\n+++ b/other.rs\n+let value = compute();", False),
                ("sentinel", "return Err(error);\x00", False),
                ("new file mode", "new file mode 100644", False),
                ("no newline marker", "\\ No newline at end of file", False),
                ("similarity index", "similarity index 100%", False),
                ("rename from", "rename from o.rs", False),
                ("old mode", "old mode 100644", False),
                ("header outside a hunk", "let value = compute();", False),
                ("verbatim deleted line", "-    panic!();", True)):
            with self.subTest(name):
                self.assertEqual(gate.quoted(quote, self.PATCH, "patch"), expected)

    def test_source_quotes_may_trim_indentation(self):
        text = "7\tfn run() {\n8\t    return Err(error);\n9\t}"
        self.assertTrue(gate.quoted("return Err(error);", text, "source"))
        self.assertTrue(gate.quoted("    return Err(error);", text, "source"))
        self.assertFalse(gate.quoted("return Err(", text, "source"))

    def test_title_fix_is_valid_evidence_and_unquoted_text_is_not(self):
        for quote, source, expected in (("fix: return errors", "title", True),
                                        ("fix: panics", "title", False),
                                        ("fix: return errors", "patch", False)):
            with self.subTest(quote=quote, source=source):
                self.assertEqual(self.run_assess(self.fixed(quote, source))[0] is None, expected)

    # === Deterministic resolution checks ===

    @staticmethod
    def entry(number, kind="review", author="reviewer", body="Please change this.", **extra):
        return {"id": f"{kind}-{number}", "author": author, "body": body, **extra}

    def problems(self, comments, *decisions):
        base = {"source": "none", "quote": "", "evidence_comment_id": "", "reason": ""}
        return gate.verification_problems(
            comments, self.EVIDENCE, [base | decision for decision in decisions])

    def test_inline_file_feedback_cannot_be_fixed_by_title_or_description(self):
        inline = self.entry(1, "inline", path="lib.rs", line=3)
        review = self.entry(2)
        for source, quote in (("title", "fix: return errors"),
                              ("description", "Retries are now bounded.")):
            with self.subTest(source=source):
                found = self.problems([inline, review],
                                      {"id": "inline-1", "status": "fixed", "source": source,
                                       "quote": quote},
                                      {"id": "review-2", "status": "fixed", "source": source,
                                       "quote": quote})
                self.assertEqual(len(found), 1)
                self.assertIn("inline file feedback requires code evidence", found[0])
        self.assertEqual(self.problems([inline], {
            "id": "inline-1", "status": "fixed", "source": "patch",
            "quote": "+return Err(error);"}), [])

    def test_withdrawal_requires_a_later_comment_by_the_same_reviewer_in_the_same_thread(self):
        request = self.entry(1, "inline", path="a.rs", line=1)
        def withdrawn(*comments, cited="inline-3"):
            return self.problems(list(comments), {
                "id": "inline-1", "status": "withdrawn", "evidence_comment_id": cited},
                *({"id": c["id"], "status": "no_request"}
                  for c in comments if c["id"] != "inline-1"))
        reply = self.entry(3, "inline", body="Never mind.", in_reply_to_id=1)
        self.assertEqual(withdrawn(request, reply), [])
        cases = (
            ("different reviewer", [request, dict(reply, author="someone")], "inline-3"),
            ("earlier comment", [reply, request], "inline-3"),
            ("different thread", [request, dict(reply, in_reply_to_id=99)], "inline-3"),
            ("unknown comment", [request, reply], "inline-404"),
            ("itself", [request, reply], "inline-1"))
        for name, comments, cited in cases:
            with self.subTest(name):
                found = withdrawn(*comments, cited=cited)
                self.assertEqual(len(found), 1, found)
        later_conversation = self.entry(4, "conversation", body="Withdrawn.")
        self.assertEqual(self.problems([request, later_conversation], {
            "id": "inline-1", "status": "withdrawn", "evidence_comment_id": "conversation-4"},
            {"id": "conversation-4", "status": "no_request"}), [])

    def test_declined_nit_requires_a_nit_and_a_later_substantive_reply(self):
        nit = self.entry(1, "inline", path="a.rs", line=1, body="**[Nit 2]** rename this")
        reply = self.entry(2, "inline", author="author", in_reply_to_id=1,
                           body="Keeping the name because it matches the Java connector API.")
        def declined(comments):
            return self.problems(comments, {
                "id": "inline-1", "status": "nit_declined", "evidence_comment_id": "inline-2"},
                {"id": "inline-2", "status": "no_request"})
        self.assertEqual(declined([nit, reply]), [])
        for name, comments, text in (
                ("should fix", [dict(nit, body="**[Should Fix 2]** change this"), reply],
                 "only a Nit"),
                ("bare resolved", [nit, dict(reply, body="Resolved.")], "no substantive reason"),
                ("bare done", [nit, dict(reply, body="done!!!")], "no substantive reason"),
                ("short non-reason", [nit, dict(reply, body="resolved this now!!")],
                 "no substantive reason"),
                ("blocker saying not a nit",
                 [dict(nit, body="**[Blocker 1]** This is not a nit: data loss."), reply],
                 "only a Nit"),
                ("blocker marker", [dict(nit, body='<!-- ai-review-finding {"id": "Blocker1"} -->'
                                                   "\nnit: no"), reply], "only a Nit"),
                ("reply is earlier", [reply, nit], "not later"),
                ("other thread", [nit, dict(reply, in_reply_to_id=77)], "different thread")):
            with self.subTest(name):
                found = declined(comments)
                self.assertEqual(len(found), 1, found)
                self.assertIn(text, found[0])
        for body in ("nit: rename x", "**Nit:** rename", "(nit) rename",
                     '<!-- ai-review-finding {"id": "Nit3"} -->\nrename'):
            with self.subTest(body=body):
                self.assertEqual(declined([dict(nit, body=body), reply]), [])

    def test_a_later_reviewer_request_is_not_cleared_by_an_earlier_withdrawal(self):
        # GIVEN: Reviews and conversation comments are read in chronological order.
        def page(kind, items):
            return [{"id": number, "user": {"login": login, "type": "User"}, "body": body,
                     "html_url": f"https://github.com/o/r/{kind}/{number}", **times}
                    for number, login, body, times in items]
        pages = {
            "issues": page("c", [(10, "reviewer", "Withdrawn.", {"created_at": "2026-01-02"}),
                                 (11, "reviewer", "Withdrawn later.",
                                  {"created_at": "2026-01-04"})]),
            "reviews": page("r", [(20, "reviewer", "Please fix X.",
                                   {"submitted_at": "2026-01-03"}),
                                  (21, "reviewer", "Please fix Y.",
                                   {"submitted_at": "2026-01-01"})]),
            "comments": [{"id": 30, "user": {"login": "reviewer", "type": "User"},
                          "body": "inline", "pull_request_review_id": 20,
                          "created_at": "2026-01-09", "html_url": "https://github.com/o/r/i/30"}]}
        def fake_pages(_, path):
            key = ("issues" if "/issues/" in path
                   else "reviews" if "/reviews" in path else "comments")
            return [pages[key]]
        with patch.object(gate.GitHub, "pages", autospec=True, side_effect=fake_pages):
            comments = gate.read_comments(gate.GitHub(), "o/r", "7", {"github-actions"})
        self.assertEqual([c["id"] for c in comments],
                         ["review-21", "conversation-10", "review-20", "inline-30",
                          "conversation-11"])
        self.assertEqual(comments[3]["timestamp"], "2026-01-03")
        # The earlier conversation withdrawal cannot clear the later review request.
        found = self.problems(comments, *({"id": c["id"], "status": "no_request"}
                                          for c in comments if c["id"] != "review-20"),
                              {"id": "review-20", "status": "withdrawn",
                               "evidence_comment_id": "conversation-10"})
        self.assertEqual(len(found), 1)
        self.assertIn("not later", found[0])
        # A later conversation withdrawal by the same reviewer clears the earlier request.
        found = self.problems(comments, *({"id": c["id"], "status": "no_request"}
                                          for c in comments if c["id"] != "review-20"),
                              {"id": "review-20", "status": "withdrawn",
                               "evidence_comment_id": "conversation-11"})
        self.assertEqual(found, [])

    def test_out_of_scope_notes_in_the_ai_summary_are_not_sent_to_the_verifier(self):
        summary = self.ai_review(tail="## Out of scope / existing issues\n\n### [Blocker 9] Old\n"
                                       "Pre-existing panic.\n")
        assert "Pre-existing panic." in summary["body"]
        sent = []
        def capture(disc, patch_text):
            sent.append(disc)
        with patch.object(gate, "assess", side_effect=capture), \
             patch.object(gate, "read_comments", return_value=[summary]), \
             patch.object(gate, "unresolved_threads", return_value=[]), \
             patch.object(gate.GitHub, "read", return_value={
                 "state": "open", "draft": False, "head": {"sha": HEAD}, "base": {"sha": BASE},
                 "title": "t", "body": "b"}), \
             patch.object(Path, "read_text", lambda path: self.PATCH_TEXT), \
             contextlib.redirect_stdout(io.StringIO()):
            gate.verify("o/r", "7", HEAD, BASE)
        self.assertNotIn("Pre-existing panic.", sent[0]["comments"][0]["body"])
        self.assertIn("Pre-existing panic.", summary["body"])
        self.assertEqual(sent[0]["comments"][0]["id"], summary["id"])

    # === Same-head metadata-only reviews ===

    def metadata_review(self, number, **kwargs):
        review = self.ai_review(number, **kwargs)
        review["body"] = review["body"].replace(
            '"run_url"', '"metadata_only": true, "run_url"')
        return review

    def code_finding(self, number, finding_id="Blocker1", head=HEAD):
        marker = json.dumps({"head_sha": head, "id": finding_id})
        return {"id": f"inline-{number}", "author": "github-actions[bot]",
                "author_type": "Bot", "body": f"<!-- ai-review-bot -->\n"
                f"<!-- ai-review-finding {marker} -->\nbody"}

    def test_metadata_only_review_cannot_clear_earlier_findings_on_the_same_head(self):
        before = self.ai_review(100, counts=(1, 0, 0))
        clean_code = self.ai_review(100, counts=(0, 0, 2))
        full_clean = self.ai_review(102)
        metadata = self.metadata_review(101, counts=(0, 0, 0))
        for name, comments, expected in (
                ("inline code blocker then metadata-only 0/0/0",
                 [before, self.code_finding(5), metadata], "cannot clear"),
                ("PR-wide conversation blocker then metadata-only 0/0/0",
                 [before, metadata], "cannot clear"),
                ("clean code review with nits then metadata-only 0/0/0",
                 [clean_code, metadata], None),
                ("blocker then full 0/0/0",
                 [before, self.code_finding(5), full_clean], None),
                ("only a metadata-only review", [metadata], "Only a metadata-only AI review")):
            with self.subTest(name):
                result = self.check_review(*comments)
                if expected is None:
                    self.assertIsNone(result)
                else:
                    self.assertIn(expected, result[0])

    def test_reused_inline_blocker_from_an_earlier_commit_blocks_a_metadata_only_review(self):
        link = "https://github.com/o/r/pull/7#discussion_r55"
        before = self.ai_review(100, counts=(1, 0, 0), tail=f"- [claim]({link})")
        reused = self.code_finding(5, head="c" * 40)
        metadata = self.metadata_review(101, counts=(0, 0, 0))
        reason, _ = self.check_review(before, reused, metadata)
        self.assertIn("cannot clear", reason)

    def test_metadata_only_review_itself_must_have_no_blockers_or_should_fixes(self):
        reason, _ = self.check_review(self.ai_review(100),
                                      self.metadata_review(101, counts=(0, 1, 0)))
        self.assertIn("1 Should Fix finding", reason)

    # === Workflow contracts ===

    @staticmethod
    def workflow(name="ai-verdict.yml"):
        return yaml.safe_load((WORKFLOWS / name).read_text())

    def test_verdict_imports_without_installed_packages(self):
        subprocess.run([sys.executable, "-E", "-S", "-c", "import verdict"],
                       cwd=Path(gate.__file__).parent, check=True)

    def test_verdict_runs_only_on_its_command_dispatch_call_or_synchronize(self):
        workflow = self.workflow()
        self.assertEqual(set(workflow[True]),
                         {"issue_comment", "pull_request_target", "workflow_call",
                          "workflow_dispatch"})
        pr = workflow[True]["workflow_dispatch"]["inputs"]["pr"]
        self.assertEqual((pr["required"], pr["type"]), (True, "string"))
        call_inputs = workflow[True]["workflow_call"]["inputs"]
        self.assertEqual((call_inputs["pr"]["required"], call_inputs["pr"]["type"]),
                         (True, "string"))
        self.assertEqual((call_inputs["called_from_review"]["type"],
                          call_inputs["called_from_review"]["default"]), ("boolean", False))
        self.assertEqual((call_inputs["post_failure_comment"]["type"],
                          call_inputs["post_failure_comment"]["default"]), ("boolean", True))
        self.assertEqual(workflow["permissions"], {"contents": "read"})
        self.assertEqual(workflow["concurrency"]["group"], "ai-verdict-${{ github.run_id }}")
        self.assertEqual(
            list(workflow["jobs"]),
            ["authorize", "verify", "report", "approve", "check-stale-approval", "dismiss"],
        )
        condition = workflow["jobs"]["authorize"]["if"]
        self.assertIn("contains(github.event.comment.body, '/verdict')", condition)
        self.assertIn("!endsWith(github.actor, '[bot]')", condition)

    def resolve_trigger(self, event, **env):
        step = next(step for step in self.workflow()["jobs"]["authorize"]["steps"]
                    if step.get("id") == "trigger")
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "output"
            result = subprocess.run(
                ["bash", "-c", step["run"]], capture_output=True, text=True,
                env={**os.environ, "EVENT_NAME": event, "ISSUE_NUMBER": "1",
                     "DISPATCH_PR": "1", "GITHUB_OUTPUT": str(output)} | env)
            parsed = dict(line.split("=", 1) for line in output.read_text().splitlines()) \
                if output.exists() else {}
        return result, parsed

    def test_verdict_command_requires_the_final_review_app_and_exact_syntax(self):
        for event, env, configured, ok, skip in (
                ("issue_comment", {"COMMENT_BODY": "/verdict"}, "1234", True, "false"),
                ("issue_comment", {"COMMENT_BODY": "  /verdict  \r\n"}, "1234", True, "false"),
                ("issue_comment", {"COMMENT_BODY": "text\n/verdict\nmore"}, "1234", True,
                 "false"),
                ("issue_comment", {"COMMENT_BODY": "/verdict"}, "", False, None),
                ("workflow_dispatch", {}, "1234", True, "false"),
                ("workflow_dispatch", {}, "", False, None),
                ("workflow_dispatch", {"DISPATCH_PR": "abc"}, "1234", False, None),
                ("issue_comment", {"COMMENT_BODY": "/verdict now"}, "1234", False, None),
                ("issue_comment", {"COMMENT_BODY": "see /verdicts"}, "1234", True, "true"),
                ("issue_comment", {"COMMENT_BODY": "about the /verdict flow"}, "", True,
                 "true")):
            with self.subTest(event=event, env=env, configured=configured):
                result, parsed = self.resolve_trigger(
                    event, FINAL_REVIEW_APP_ID=configured, **env)
                self.assertEqual(result.returncode == 0, ok, result.stderr)
                if ok:
                    self.assertEqual((parsed["skip"], parsed["pr_number"]), (skip, "1"))

    def test_verify_job_is_read_only_pinned_and_egress_restricted(self):
        jobs = self.workflow()["jobs"]
        verify = jobs["verify"]
        self.assertEqual(verify["needs"], "authorize")
        for part in ("needs.authorize.outputs.allowed == 'true'",
                     "vars.FINAL_REVIEW_APP_ID != ''",
                     "github.ref == format('refs/heads/{0}', "
                     "github.event.repository.default_branch)"):
            self.assertIn(part, verify["if"])
        self.assertEqual(verify["permissions"], {"contents": "read", "pull-requests": "read"})
        self.assertEqual(verify["concurrency"], {
            "group": "ai-verdict-pr-${{ needs.authorize.outputs.pr_number }}",
            "cancel-in-progress": True})
        self.assertEqual(set(verify["outputs"]),
                         {"base_sha", "head_sha", "verified_discussion", "withhold_body"})
        harden = next(step for step in verify["steps"] if "harden-runner" in step.get("uses", ""))
        self.assertEqual(harden["with"]["egress-policy"], "block")
        endpoints = harden["with"]["allowed-endpoints"]
        for host in ("${{ vars.GATEWAY_HOST }}:443", "raw.githubusercontent.com:443",
                     "objects.githubusercontent.com:443",
                     "release-assets.githubusercontent.com:443",
                     "api.github.com:443", "codeload.github.com:443", "github.com:443",
                     "nodejs.org:443", "registry.npmjs.org:443"):
            self.assertIn(host, endpoints)
        self.assertIn("GATEWAY_HOST", json.dumps(verify["steps"][0]))
        for step in verify["steps"]:
            if "uses" in step:
                self.assertRegex(step["uses"].split()[0], r"@[0-9a-f]{40}$")
        run = next(step for step in verify["steps"] if step.get("id") == "final-review")
        self.assertNotIn("continue-on-error", run)
        self.assertIn("python3 .github/omnigent/verdict.py verify", run["run"])
        for name in ("OMNIGENT_BOT_APP_ID", "OMNIGENT_BOT_LOGIN", "RUN_URL", "HEAD_SHA",
                     "BASE_SHA", "PR_SOURCE_ROOT", "MODEL"):
            self.assertIn(name, run["env"])
        live = next(step for step in verify["steps"] if step.get("id") == "live_pr")
        self.assertIn("/compare/${base_sha}...${head_sha}", live["run"])
        self.assertIn("npm ci", json.dumps(verify["steps"]))

    def test_report_job_posts_the_failure_comment_with_no_secrets_or_checkout(self):
        report = self.workflow()["jobs"]["report"]
        self.assertEqual(report["needs"], ["authorize", "verify"])
        self.assertEqual(report["permissions"], {"pull-requests": "write"})
        for part in ("!cancelled()", "needs.authorize.outputs.allowed == 'true'",
                     "needs.verify.result == 'failure'",
                     "needs.verify.outputs.withhold_body != ''"):
            self.assertIn(part, report["if"])
        text = json.dumps(report)
        for forbidden in ("FINAL_REVIEW_APP_KEY", "LLM_API_KEY", "checkout", "secrets."):
            self.assertNotIn(forbidden, text)
        self.assertEqual(len(report["steps"]), 1)
        env = report["steps"][0]["env"]
        self.assertEqual(env["WITHHOLD_BODY"], "${{ needs.verify.outputs.withhold_body }}")
        self.assertIn("RUN_URL", env)
        self.assertIn("issues/${PR_NUMBER}/comments", report["steps"][0]["run"])

    def run_report(self, withhold_body):
        """Run the report step with a fake `gh` and return the comment payload it posted."""
        step = self.workflow()["jobs"]["report"]["steps"][0]
        with tempfile.TemporaryDirectory() as directory:
            fake = Path(directory, "gh")
            fake.write_text(f"#!/bin/sh\ncat > {directory}/posted.json\n")
            fake.chmod(0o755)
            result = subprocess.run(
                ["bash", "-c", step["run"]], capture_output=True, text=True,
                env={**os.environ, "PATH": f"{directory}:{os.environ['PATH']}",
                     "REPO": "o/r", "PR_NUMBER": "7", "RUN_URL": "https://example/run",
                     "WITHHOLD_BODY": withhold_body})
            posted = Path(directory, "posted.json")
            body = json.loads(posted.read_text())["body"] if posted.exists() else None
        return result, body

    def test_report_posts_the_verifier_body_or_a_fallback_when_verify_failed(self):
        result, body = self.run_report(json.dumps("<!-- ai-verdict-withheld -->\nreason"))
        self.assertEqual((result.returncode, body), (0, "<!-- ai-verdict-withheld -->\nreason"))
        result, body = self.run_report("")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(body.startswith(
            f"<!-- ai-verdict-withheld -->\n{gate.NOT_APPROVED_HEADING}"))
        self.assertIn("[Workflow run](https://example/run)", body)
        self.assertIn(gate.NOT_APPROVED_NOTE, body)
        self.assertIn(gate.EXPERIMENTAL_FOOTER, body)
        result, body = self.run_report("{}")
        self.assertNotEqual(result.returncode, 0)
        self.assertIsNone(body)

    def test_only_environment_gated_jobs_can_use_the_app_key(self):
        jobs = self.workflow()["jobs"]
        self.assertNotIn("FINAL_REVIEW_APP_KEY", json.dumps({
            name: job for name, job in jobs.items() if name not in ("approve", "dismiss")}))
        approve = jobs["approve"]
        self.assertEqual(approve["environment"], "final-review")
        self.assertEqual(approve["permissions"], {"contents": "read"})
        self.assertEqual(approve["concurrency"], {
            "group": "ai-verdict-approve-${{ needs.authorize.outputs.pr_number }}",
            "cancel-in-progress": False})
        self.assertEqual(set(approve["needs"]), {"authorize", "verify"})
        for part in ("vars.FINAL_REVIEW_APP_ID != ''",
                     "needs.verify.outputs.verified_discussion != ''",
                     "github.ref == format('refs/heads/{0}', "
                     "github.event.repository.default_branch)"):
            self.assertIn(part, approve["if"])
        for step in approve["steps"]:
            if "uses" in step:
                self.assertRegex(step["uses"].split()[0], r"@[0-9a-f]{40}$")
        self.assertIn("FINAL_REVIEW_APP_KEY", json.dumps(approve))
        final = approve["steps"][-1]
        self.assertEqual(final["run"], "python3 .github/omnigent/verdict.py approve")
        self.assertEqual(final["env"]["OMNIGENT_BOT_LOGIN"], "${{ vars.OMNIGENT_BOT_LOGIN }}")
        self.assertEqual(final["env"]["HEAD_SHA"], "${{ needs.verify.outputs.head_sha }}")

    def run_check_stale(self, reviews_pages, live_head=HEAD):
        step = self.workflow()["jobs"]["check-stale-approval"]["steps"][0]
        with tempfile.TemporaryDirectory() as directory:
            fake_gh = Path(directory, "gh")
            fake_gh.write_text(
                "#!/bin/sh\n"
                "case \"$*\" in\n"
                "  *'--paginate --slurp'*'/reviews?per_page=100'*) "
                f"printf '%s' {json.dumps(json.dumps(reviews_pages))} ;;\n"
                "  *'pulls/7'*'--jq .head.sha'*) "
                f"printf '%s\\n' {json.dumps(live_head)} ;;\n"
                "  *) echo \"unexpected gh args: $*\" >&2; exit 2 ;;\n"
                "esac\n"
            )
            fake_gh.chmod(0o755)
            output = Path(directory, "output")
            result = subprocess.run(
                ["bash", "-c", step["run"]], capture_output=True, text=True,
                env={**os.environ, "PATH": f"{directory}:{os.environ['PATH']}",
                     "REPO": "o/r", "PR_NUMBER": "7", "GITHUB_OUTPUT": str(output)})
            parsed = dict(line.split("=", 1) for line in output.read_text().splitlines())
        return result, parsed

    def test_synchronize_dismisses_only_stale_bot_approvals_with_least_privilege(self):
        workflow = self.workflow()
        self.assertEqual(workflow[True]["pull_request_target"]["types"], ["synchronize"])
        jobs = workflow["jobs"]
        self.assertNotIn("pull_request_target", jobs["authorize"]["if"])

        check = jobs["check-stale-approval"]
        self.assertEqual(check["permissions"], {"contents": "read", "pull-requests": "read"})
        self.assertEqual(check["concurrency"], {
            "group": "ai-verdict-dismiss-${{ github.event.pull_request.number }}",
            "cancel-in-progress": False})
        self.assertNotIn("environment", check)
        self.assertNotIn("secrets.", json.dumps(check))
        for part in ("github.event_name == 'pull_request_target'",
                     "github.event.action == 'synchronize'",
                     "vars.FINAL_REVIEW_APP_ID != ''",
                     "github.ref == format('refs/heads/{0}', "
                     "github.event.repository.default_branch)"):
            self.assertIn(part, check["if"])

        old = "c" * 40
        for name, pages, expected in (
                ("stale bot approval",
                 [[{"state": "APPROVED", "commit_id": old, "user": {"type": "Bot"}}]], "true"),
                ("stale bot approval on page 2 with null user on page 1",
                 [[{"state": "APPROVED", "commit_id": old, "user": None}],
                  [{"state": "APPROVED", "commit_id": old, "user": {"type": "Bot"}}]], "true"),
                ("bot approval on current head",
                 [[{"state": "APPROVED", "commit_id": HEAD, "user": {"type": "Bot"}}]], "false"),
                ("human approval on old head",
                 [[{"state": "APPROVED", "commit_id": old, "user": {"type": "User"}}]], "false"),
                ("null user only",
                 [[{"state": "APPROVED", "commit_id": old, "user": None}]], "false"),
                ("dismissed bot approval only",
                 [[{"state": "DISMISSED", "commit_id": old, "user": {"type": "Bot"}}]], "false"),
                ("no reviews", [[]], "false")):
            with self.subTest(name):
                res, parsed = self.run_check_stale(pages)
                self.assertEqual(res.returncode, 0, res.stderr)
                self.assertEqual(parsed["has_stale_bot_approval"], expected)

        dismiss_job = jobs["dismiss"]
        self.assertEqual(dismiss_job["needs"], "check-stale-approval")
        self.assertEqual(dismiss_job["environment"], "final-review")
        self.assertEqual(dismiss_job["permissions"],
                         {"contents": "read", "pull-requests": "write"})
        self.assertEqual(dismiss_job["concurrency"], {
            "group": "ai-verdict-dismiss-${{ github.event.pull_request.number }}",
            "cancel-in-progress": False})
        for part in ("needs.check-stale-approval.outputs.has_stale_bot_approval == 'true'",
                     "vars.FINAL_REVIEW_APP_ID != ''",
                     "github.ref == format('refs/heads/{0}', "
                     "github.event.repository.default_branch)"):
            self.assertIn(part, dismiss_job["if"])
        for step in dismiss_job["steps"]:
            if "uses" in step:
                self.assertRegex(step["uses"].split()[0], r"@[0-9a-f]{40}$")
        token_step = next(s for s in dismiss_job["steps"] if s.get("id") == "final-app")
        self.assertEqual(token_step["with"]["permission-pull-requests"], "read")
        run_step = dismiss_job["steps"][-1]
        self.assertEqual(run_step["run"], "python3 .github/omnigent/verdict.py dismiss")
        self.assertEqual(run_step["env"], {
            "GH_TOKEN": "${{ github.token }}",
            "APP_SLUG": "${{ steps.final-app.outputs.app-slug }}",
            "REPO": "${{ github.repository }}",
            "PR_NUMBER": "${{ github.event.pull_request.number }}",
        })

    def test_ai_review_calls_ai_verdict_silently_only_after_a_clean_review(self):
        review_workflow = self.workflow("ai-review.yml")
        text = (WORKFLOWS / "ai-review.yml").read_text()
        for secret_or_script in ("FINAL_REVIEW_APP_KEY", "verdict.py"):
            self.assertNotIn(secret_or_script, text)
        review_job = review_workflow["jobs"]["review"]
        self.assertIn("steps.context.outputs.unchanged_clean == 'true'",
                      review_job["outputs"]["clean_review"])
        self.assertIn("steps.publish.outputs.clean_review == 'true'",
                      review_job["outputs"]["clean_review"])
        publish_step = next(s for s in review_job["steps"] if s.get("id") == "publish")
        self.assertIn("clean_review", publish_step["run"])
        self.assertIn("--metadata-hash", publish_step["run"])
        for step_name in ("Materialize PR source reference", "Run AI review",
                          "Publish non-blocking PR check", "Summarize AI review inputs"):
            step = next(s for s in review_job["steps"] if s.get("name") == step_name)
            self.assertIn("steps.context.outputs.skip_review != 'true'", step["if"])
        notify_step = next(s for s in review_job["steps"]
                           if s.get("name") == "Notify skipped unchanged review")
        self.assertIn("steps.context.outputs.skip_review == 'true'", notify_step["if"])
        self.assertIn("steps.context.outputs.unchanged_clean != 'true'", notify_step["if"])
        self.assertIn("/review full", notify_step["run"])

        # Exercise the exact clean_review jq expression against publication_record.json shapes.
        jq_expr = re.search(r"jq -r '([^']+)'", publish_step["run"])[1]
        for name, record, expected in (
                ("0/0/0 complete", {"complete": True, "findings": [], "errors": []}, "true"),
                ("0/0/1 nit only", {"complete": True, "findings": [{"severity": "Nit"}],
                                    "errors": []}, "true"),
                ("1 blocker", {"complete": True, "findings": [{"severity": "Blocker"}],
                               "errors": []}, "false"),
                ("1 should fix", {"complete": True, "findings": [{"severity": "Should Fix"}],
                                  "errors": []}, "false"),
                ("incomplete", {"complete": False, "findings": [], "errors": []}, "false"),
                ("with error", {"complete": True, "findings": [], "errors": ["boom"]}, "false")):
            with self.subTest(clean_review_case=name):
                res = subprocess.run(["jq", "-r", jq_expr], input=json.dumps(record),
                                     capture_output=True, text=True, check=True)
                self.assertEqual(res.stdout.strip(), expected)

        verdict_caller = review_workflow["jobs"]["verdict"]
        self.assertEqual(set(verdict_caller["needs"]), {"authorize", "review"})
        self.assertEqual(verdict_caller["uses"], "./.github/workflows/ai-verdict.yml")
        self.assertEqual(verdict_caller["secrets"], "inherit")
        self.assertEqual(verdict_caller["with"], {
            "pr": "${{ needs.authorize.outputs.pr_number }}",
            "called_from_review": True,
            "post_failure_comment": False,
        })
        for part in ("vars.FINAL_REVIEW_APP_ID != ''",
                     "needs.review.outputs.clean_review == 'true'",
                     "github.ref == format('refs/heads/{0}', "
                     "github.event.repository.default_branch)"):
            self.assertIn(part, verdict_caller["if"])

        # Verify workflow_call behavior inside ai-verdict.yml: resolves PR even when the caller
        # event was issue_comment ("/review") or pull_request_target, and suppresses report when
        # post_failure_comment is false.
        for caller_event, extra in (("issue_comment", {"COMMENT_BODY": "/review"}),
                                    ("pull_request_target", {})):
            with self.subTest(caller_event=caller_event):
                result, parsed = self.resolve_trigger(
                    caller_event, CALLED_FROM_REVIEW="true", DISPATCH_PR="42",
                    FINAL_REVIEW_APP_ID="1234", **extra)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual((parsed["skip"], parsed["pr_number"]), ("false", "42"))
        jobs = self.workflow()["jobs"]
        self.assertIn("inputs.called_from_review == true", jobs["authorize"]["if"])
        self.assertIn("format('{0}', inputs.post_failure_comment) != 'false'",
                      jobs["report"]["if"])
        self.assertIn("inputs.called_from_review != true",
                      jobs["check-stale-approval"]["if"])


if __name__ == "__main__":
    unittest.main()
