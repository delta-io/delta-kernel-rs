import contextlib
import io
import json
import os
import re
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from subprocess import CompletedProcess
from unittest.mock import patch

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import final_review as gate
from finding_publication import PublicationError

WORKFLOWS = Path(__file__).resolve().parents[2] / "workflows"
HEAD, BASE = "a" * 40, "b" * 40
CURRENT = object()


def api_error(status):
    return PublicationError("GitHub request failed", ambiguous=False, status=status)


class FinalReviewTest(unittest.TestCase):
    def setUp(self):
        self.comments = [{"id": "review-1", "author": "maintainer", "body": "Return an error."}]
        self.discussion = {"title": "fix: return errors", "body": "Retries are now bounded.",
                           "comments": self.comments}
        self.env = patch.dict(os.environ, {
            "REPO": "delta-io/delta-kernel-rs", "PR_NUMBER": "7", "HEAD_SHA": HEAD,
            "BASE_SHA": BASE, "APP_SLUG": "kernel-stamp", "RUN_URL": "https://example/run",
            "GITHUB_RUN_ID": "99", "OMNIGENT_BOT_APP_ID": "", "OMNIGENT_BOT_LOGIN": "",
            "VERIFIED_DISCUSSION": gate.fingerprint(self.discussion),
        })
        self.env.start()
        self.addCleanup(self.env.stop)

    def run_main(self, mode):
        with patch.object(sys, "argv", ["", mode]), contextlib.redirect_stdout(io.StringIO()):
            gate.main()

    # === Decisions and evidence ===

    EVIDENCE = {"patch": "-panic!()\n+return Err(error);\n+}", "source": ["7\tlet x = 1;\n8\t}"],
                "title": "fix: return errors", "description": "Retries are now bounded.\nDone."}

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
        self.assertTrue(self.verdict("", "none", "informational"))

    def test_trivial_and_partial_line_quotes_are_rejected(self):
        for quote in ("r", "+", "}", "+}", "-", "\n"):
            with self.subTest(quote=quote):
                self.assertFalse(self.verdict(quote))
        # A fragment of a line is not a whole line, even when it is long enough.
        self.assertFalse(self.verdict("return Err(error)"))
        self.assertFalse(self.verdict("Err(error);"))
        self.assertTrue(self.verdict("+return Err(error);\n"))
        self.assertTrue(self.verdict("-panic!()\r\n+return Err(error);"))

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

    def test_base_side_comments_get_no_head_source_excerpt(self):
        with tempfile.TemporaryDirectory() as directory, \
             patch.dict(os.environ, PR_SOURCE_ROOT=directory):
            Path(directory, "lib.rs").write_text("pub const RETRIES: u8 = 3;\n")
            comment = dict(self.comments[0], path="lib.rs", line=1)
            right = gate.source_excerpts([dict(comment, side="RIGHT")])
            self.assertEqual(list(right), ["lib.rs:1"])
            self.assertEqual(gate.source_excerpts([dict(comment, side="LEFT")]), {})

    def test_unreadable_inline_source_is_skipped(self):
        with tempfile.TemporaryDirectory() as directory, \
             patch.dict(os.environ, PR_SOURCE_ROOT=directory):
            comments = [dict(self.comments[0], path=path, line=1)
                        for path in ("missing.rs", "../outside.rs")]
            self.assertEqual(gate.source_excerpts(comments), {})

    # === snapshot ===

    def snapshot_with(self, pr_update=None, resolved=True):
        pr = {"state": "open", "draft": False, "head": {"sha": HEAD}, "base": {"sha": BASE},
              "title": "fix: title", "body": None} | (pr_update or {})
        with patch.object(gate.GitHub, "read", return_value=pr), \
             patch.object(gate.GitHub, "pages", return_value=[[]]), \
             patch.object(gate, "threads_resolved", return_value=resolved):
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

    def test_unresolved_thread_on_later_page_blocks_even_if_outdated(self):
        # GIVEN: The first page is resolved and a later page still has an open thread.
        def thread_page(resolved):
            return {"data": {"repository": {"pullRequest": {"reviewThreads": {
                "nodes": [{"id": "thread", "isResolved": resolved}]}}}}}
        pr = {"state": "open", "draft": False, "head": {"sha": "head"}, "base": {"sha": "base"},
              "title": "t", "body": ""}
        with patch.object(gate.GitHub, "pages",
                          side_effect=lambda path, *args: [thread_page(True), thread_page(False)]
                          if path == "graphql" else [[]]), \
             patch.object(gate.GitHub, "read", return_value=pr):
            # WHEN: The gate reads all pages for the final revision.
            result = gate.snapshot("owner/repo", "7", "head", "base")
            # THEN: The later unresolved thread prevents certification.
            self.assertIsNone(result)

    # === approve ===

    def test_publishes_pinned_approval_only_for_unchanged_discussion(self):
        # GIVEN: The discussion, title or description either match the verification or changed.
        changed_comment = dict(self.discussion, comments=[dict(self.comments[0], body="more")])
        for name, snapshot, count in (
                ("unchanged", self.discussion, 1), ("closed or moved", None, 0),
                ("comment edited", changed_comment, 0),
                ("title edited", dict(self.discussion, title="fix: other"), 0),
                ("description edited", dict(self.discussion, body="Nothing changed."), 0)):
            with self.subTest(name), patch.object(gate, "snapshot", return_value=snapshot), \
                 patch.object(gate.GitHub, "write") as write:
                # WHEN: The App attempts to publish its verified approval.
                self.run_main("approve")
                # THEN: Only the matching snapshot produces an approval for this exact SHA.
                self.assertEqual(write.call_count, count)
                if count:
                    self.assertEqual(write.call_args.args[2]["commit_id"], HEAD)
                    self.assertEqual(write.call_args.args[2]["event"], "APPROVE")

    def test_duplicate_approval_from_same_app_and_commit(self):
        discussion = dict(self.discussion, comments=[*self.comments, {
            "id": "review-22", "author": "kernel-stamp[bot]", "state": "APPROVED",
            "commit_id": HEAD}])
        with patch.dict(os.environ, VERIFIED_DISCUSSION=gate.fingerprint(discussion)), \
             patch.object(gate, "snapshot", return_value=discussion), \
             patch.object(gate.GitHub, "write") as write:
            self.run_main("approve")
            write.assert_not_called()

    def test_unknown_mode_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "expected verify, approve or retry-resolved"):
            self.run_main("publish")

    # === verify ===

    def verify_with(self, record=None, scope=None, resolved=True, snapshot=CURRENT):
        record = {"complete": True, "head_sha": HEAD, "findings": []} | (record or {})
        scope = {"incremental": False, "review_base_sha": BASE} | (scope or {})
        contents = {"/tmp/publication_record.json": json.dumps(record),
                    "/tmp/review_scope.json": json.dumps(scope),
                    "/tmp/github_pr_diff.txt": "+return Err(error);"}
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "output"
            with patch.object(Path, "read_text", lambda path: contents[str(path)]), \
                 patch.dict(os.environ, GITHUB_OUTPUT=str(output)), \
                 patch.object(gate, "snapshot",
                              return_value=self.discussion if snapshot is CURRENT else snapshot
                              ) as snap, \
                 patch.object(gate, "threads_resolved", return_value=resolved), \
                 patch.object(gate, "assess", return_value=True) as assess:
                self.run_main("verify")
            outputs = dict(line.split("=", 1) for line in output.read_text().splitlines())
            return outputs, snap, assess

    def test_only_complete_clean_full_review_can_enable_publication(self):
        # GIVEN: A publication can be incomplete, stale, incremental, stacked or have findings.
        for name, record, scope, enabled in (
                ("clean", {}, {}, True), ("incomplete", {"complete": False}, {}, False),
                ("stale head", {"head_sha": "stale"}, {}, False),
                ("finding", {"findings": ["new finding"]}, {}, False),
                ("incremental", {}, {"incremental": True}, False),
                ("stacked child", {}, {"review_base_sha": "c" * 40}, False),
                ("unknown review base", {}, {"review_base_sha": None}, False)):
            with self.subTest(name):
                # WHEN: Verification starts from the published AI result.
                outputs, _, assess = self.verify_with(record, scope)
                # THEN: Only the complete clean result can authorize the approval step.
                self.assertEqual(assess.called, enabled)
                self.assertEqual("fingerprint" in outputs, enabled)
                self.assertEqual(outputs["external_id"], "final-review:7:99:finished")

    def test_changed_pr_during_verification_withholds_the_stamp(self):
        outputs, _, assess = self.verify_with(snapshot=None)
        self.assertNotIn("fingerprint", outputs)
        assess.assert_not_called()

    def test_unresolved_threads_wait_without_reading_the_discussion_or_calling_the_model(self):
        outputs, snapshot, assess = self.verify_with(resolved=False)
        self.assertEqual(outputs, {"waiting": "true", "external_id": "final-review:7:99:waiting"})
        snapshot.assert_not_called()
        assess.assert_not_called()

    def test_omnigent_app_without_login_fails_verification_and_retry(self):
        with patch.dict(os.environ, OMNIGENT_BOT_APP_ID="1234"):
            for call in (lambda: gate.verify("o/r", "7", HEAD, BASE),
                         lambda: gate.retry_resolved("o/r")):
                with self.assertRaisesRegex(RuntimeError, "OMNIGENT_BOT_LOGIN"):
                    call()
            with patch.dict(os.environ, OMNIGENT_BOT_LOGIN="Omnigent[bot]"):
                self.assertEqual(gate.trusted_logins(), {"github-actions", "omnigent"})

    # === assess ===

    def run_assess(self, model_output):
        completed = CompletedProcess([], 0, json.dumps(model_output), "")
        with patch.dict(os.environ, {"MODEL": "m", "GH_TOKEN": "secret", "AWS_SECRET": "other",
                                     "ANTHROPIC_AUTH_TOKEN": "gateway", "PATH": "/bin"}), \
             patch.object(gate.subprocess, "run", return_value=completed) as run:
            result = gate.assess(self.discussion, "+return Err(error);")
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
                self.assertEqual(self.run_assess(output)[0], expected)

    def test_assess_sends_title_and_body_and_withholds_credentials(self):
        result, run = self.run_assess(self.fixed("Retries are now bounded.", "description"))
        self.assertTrue(result)
        sent = json.loads(run.call_args.kwargs["input"])
        self.assertEqual((sent["pr_title"], sent["pr_body"]),
                         (self.discussion["title"], self.discussion["body"]))
        env = run.call_args.kwargs["env"]
        self.assertEqual(env["ANTHROPIC_AUTH_TOKEN"], "gateway")
        self.assertFalse({"GH_TOKEN", "AWS_SECRET", "MODEL"} & set(env))

    def test_title_fix_is_valid_evidence_and_unquoted_text_is_not(self):
        for quote, source, expected in (("fix: return errors", "title", True),
                                        ("fix: panics", "title", False),
                                        ("fix: return errors", "patch", False)):
            with self.subTest(quote=quote, source=source):
                self.assertEqual(self.run_assess(self.fixed(quote, source))[0], expected)

    # === retry_resolved ===

    def retry(self, runs, resolved=True, extra_checks=(), rerun=None):
        """Retry PRs 7 and 8, whose waiting checks name runs 123 and 124."""
        prs = [{"number": n, "draft": False, "head": {"sha": f"sha{n}"}} for n in (7, 8)]
        checks = {f"sha{n}": [{"id": n, "app": {"slug": "github-actions"},
                               "external_id": f"final-review:{n}:{116 + n}:waiting"}]
                  for n in (7, 8)}

        def pages(self_, path, *args):
            if "/pulls?" in path:
                return [prs]
            head = path.split("/commits/")[1].split("/")[0]
            return [{"check_runs": checks[head] + list(extra_checks)}]

        def read(self_, path):
            result = runs[path.rsplit("/", 1)[1]]
            if isinstance(result, Exception):
                raise result
            return result

        error = None
        resolution = ({"side_effect": resolved} if isinstance(resolved, list)
                      else {"return_value": resolved})
        with patch.object(gate.GitHub, "pages", autospec=True, side_effect=pages), \
             patch.object(gate.GitHub, "read", autospec=True, side_effect=read), \
             patch.object(gate, "threads_resolved", **resolution), \
             patch.object(gate.GitHub, "post_empty", side_effect=rerun) as post, \
             contextlib.redirect_stdout(io.StringIO()) as out:
            try:
                gate.retry_resolved("owner/repo")
            except Exception as raised:
                error = raised
        return [call.args[0] for call in post.call_args_list], out.getvalue(), error

    @staticmethod
    def run_record(**update):
        created = (datetime.now(timezone.utc) - timedelta(days=1)).isoformat()
        return {"path": ".github/workflows/ai-review.yml", "status": "completed",
                "created_at": created} | update

    def test_retry_only_latest_trusted_waiting_check_after_threads_resolve(self):
        # GIVEN: Two reviews were waiting, another App can publish a lookalike check and a
        # newer finished check supersedes PR 8's waiting check.
        forged = {"id": 30, "app": {"slug": "unknown"}, "external_id": "final-review:7:999:waiting"}
        finished = {"id": 31, "app": {"slug": "github-actions"},
                    "external_id": "final-review:8:124:finished"}
        runs = {"123": self.run_record(), "124": self.run_record()}
        # WHEN/THEN: Only the original waiting run is retried, and only once threads resolve.
        calls, _, error = self.retry(runs, extra_checks=[forged, finished])
        self.assertIsNone(error)
        self.assertEqual(calls, ["repos/owner/repo/actions/runs/123/rerun"])
        self.assertEqual(self.retry(runs, resolved=False)[0], [])

    def test_retry_trusts_the_configured_omnigent_app(self):
        omnigent = {"id": 40, "app": {"slug": "omnigent"},
                    "external_id": "final-review:7:555:waiting"}
        runs = {"555": self.run_record(), "123": self.run_record(), "124": self.run_record()}
        with patch.dict(os.environ, OMNIGENT_BOT_APP_ID="1", OMNIGENT_BOT_LOGIN="Omnigent[bot]"):
            calls, _, _ = self.retry(runs, extra_checks=[omnigent])
        self.assertEqual(calls, ["repos/owner/repo/actions/runs/555/rerun",
                                 "repos/owner/repo/actions/runs/124/rerun"])

    def test_retry_skips_other_workflows_and_runs_that_are_not_completed(self):
        for update in ({"path": ".github/workflows/other.yml"}, {"status": "in_progress"}):
            with self.subTest(update=update):
                runs = {"123": self.run_record(**update), "124": self.run_record(**update)}
                self.assertEqual(self.retry(runs)[0], [])

    def test_retry_skips_runs_past_the_rerun_window_and_recommends_review_full(self):
        old = (datetime.now(timezone.utc) - timedelta(days=31)).strftime("%Y-%m-%dT%H:%M:%SZ")
        calls, out, error = self.retry({"123": self.run_record(created_at=old),
                                        "124": self.run_record()})
        self.assertIsNone(error)
        self.assertEqual(calls, ["repos/owner/repo/actions/runs/124/rerun"])
        self.assertIn("/review full", out)

    def test_retry_continues_after_a_deleted_run(self):
        calls, out, error = self.retry({"123": api_error(404), "124": self.run_record()})
        self.assertIsNone(error)
        self.assertEqual(calls, ["repos/owner/repo/actions/runs/124/rerun"])
        self.assertIn("/review full", out)

    def test_retry_aborts_immediately_on_auth_errors(self):
        runs = {"123": api_error(401), "124": self.run_record()}
        for status in (401, 403):
            with self.subTest(status=status):
                calls, _, error = self.retry(dict(runs, **{"123": api_error(status)}))
                self.assertIsInstance(error, PublicationError)
                self.assertEqual(calls, [])
        runs = {"123": self.run_record(), "124": self.run_record()}
        calls, _, error = self.retry(runs, rerun=[api_error(403), None])
        self.assertIsInstance(error, PublicationError)
        self.assertEqual(len(calls), 1)

    def test_retry_records_a_failed_pr_and_still_retries_the_rest(self):
        runs = {"123": api_error(500), "124": self.run_record()}
        calls, _, error = self.retry(runs)
        self.assertEqual(calls, ["repos/owner/repo/actions/runs/124/rerun"])
        self.assertRegex(str(error), r"retries for PRs 7$")
        runs = {"123": self.run_record(), "124": self.run_record()}
        calls, _, error = self.retry(runs, rerun=[api_error(502), None])
        self.assertEqual(len(calls), 2)
        self.assertRegex(str(error), r"retries for PRs 7$")
        calls, out, error = self.retry(runs, rerun=[api_error(404), None])
        self.assertIsNone(error)
        self.assertIn("/review full", out)

    def test_retry_isolates_a_graphql_failure_to_its_pr(self):
        runs = {"123": self.run_record(), "124": self.run_record()}
        resolved = [api_error(502), True]
        calls, _, error = self.retry(runs, resolved=resolved)
        self.assertEqual(calls, ["repos/owner/repo/actions/runs/124/rerun"])
        self.assertRegex(str(error), r"retries for PRs 7$")

    def test_newer_failed_check_without_external_id_stops_retrying_a_waiting_check(self):
        failed = {"id": 50, "app": {"slug": "github-actions"}, "external_id": None}
        other_pr = {"id": 51, "app": {"slug": "github-actions"},
                    "external_id": "final-review:9:1:finished"}
        runs = {"123": self.run_record(), "124": self.run_record()}
        self.assertEqual(self.retry(runs, extra_checks=[failed])[0], [])
        # Checks that belong to another PR on the same commit do not supersede.
        failed_empty = dict(failed, external_id="")
        self.assertEqual(self.retry(runs, extra_checks=[other_pr])[0], [
            "repos/owner/repo/actions/runs/123/rerun", "repos/owner/repo/actions/runs/124/rerun"])
        self.assertEqual(self.retry(runs, extra_checks=[failed_empty])[0], [])

    # === external_id ===

    def test_external_id_round_trips_and_rejects_other_prs_and_states(self):
        waiting = gate.format_external_id(7, 123, "waiting")
        self.assertEqual(gate.parse_external_id(waiting), ("7", "123", "waiting"))
        self.assertEqual(gate.parse_waiting_external_id(7, waiting), "123")
        for pr, external_id in ((8, waiting), (7, gate.format_external_id(7, 123, "finished")),
                                (7, "final-review:7:x:waiting"), (7, None), (7, "")):
            with self.subTest(external_id=external_id):
                self.assertIsNone(gate.parse_waiting_external_id(pr, external_id))

    # === Workflow contracts ===

    @staticmethod
    def workflow(name):
        return yaml.safe_load((WORKFLOWS / name).read_text())

    def test_workflow_passes_the_verifier_external_id_through_unchanged(self):
        steps = self.workflow("ai-review.yml")["jobs"]["review"]["steps"]
        verify = next(step for step in steps if step.get("id") == "final-review")
        publish = next(step for step in steps
                       if step.get("name") == "Publish non-blocking PR check")
        # The verifier emits the `external_id` output in the format the retry job parses.
        self.assertIn("final_review.py verify", verify["run"])
        outputs, _, _ = self.verify_with(resolved=False)
        self.assertEqual(gate.parse_waiting_external_id(7, outputs["external_id"]), "99")
        # The check step only forwards it, and omits the field if verification did not run.
        # A run whose verification failed or was skipped still marks itself finished.
        external_id = publish["env"]["FINAL_REVIEW_EXTERNAL_ID"]
        self.assertTrue(external_id.startswith("${{ steps.final-review.outputs.external_id ||"))
        self.assertIn("format('final-review:{0}:{1}:finished'", external_id)
        self.assertTrue(verify["continue-on-error"])
        self.assertIn('--arg external_id "${FINAL_REVIEW_EXTERNAL_ID:-}"', publish["run"])
        self.assertIn('if $external_id == "" then {} else {external_id: $external_id} end',
                      publish["run"])
        self.assertNotIn("final-review:", publish["run"])

    def test_only_the_environment_gated_approve_job_can_use_the_app_key(self):
        jobs = self.workflow("ai-review.yml")["jobs"]
        self.assertNotIn("FINAL_REVIEW_APP_KEY", json.dumps(jobs["review"]))
        approve = jobs["approve"]
        self.assertEqual(approve["environment"], "final-review")
        self.assertEqual(approve["permissions"], {"contents": "read"})
        self.assertEqual(set(approve["needs"]), {"authorize", "review"})
        for part in ("vars.FINAL_REVIEW_APP_ID != ''",
                     "needs.review.outputs.verified_discussion != ''",
                     "github.ref == format('refs/heads/{0}', "
                     "github.event.repository.default_branch)"):
            self.assertIn(part, approve["if"])
        for step in approve["steps"]:
            if "uses" in step:
                self.assertRegex(step["uses"].split()[0], r"@[0-9a-f]{40}$")
        self.assertEqual(set(jobs["review"]["outputs"]),
                         {"base_sha", "head_sha", "verified_discussion"})

    def test_workflows_pass_the_omnigent_app_and_login_to_the_final_review_script(self):
        verify = next(step for step in self.workflow("ai-review.yml")["jobs"]["review"]["steps"]
                      if step.get("id") == "final-review")
        retry = self.workflow("retry-final-review.yml")["jobs"]["retry"]["steps"][-1]
        for step in (verify, retry):
            self.assertEqual(step["env"]["OMNIGENT_BOT_APP_ID"], "${{ vars.OMNIGENT_BOT_APP_ID }}")
            self.assertEqual(step["env"]["OMNIGENT_BOT_LOGIN"], "${{ vars.OMNIGENT_BOT_LOGIN }}")


if __name__ == "__main__":
    unittest.main()
