"""Run the assessor with fixed evidence, model replies and history. No GitHub writes."""

from contextlib import redirect_stdout
from io import StringIO
import json
import os
import subprocess
from unittest.mock import patch

from classifier_answers import PATH, answer
from classifier_fixture import REPO, WORKFLOW, AssessmentTestCase, comment
from classifier import assess
from verdict import run_model
from classifier.record import new_record, read_assessment
from finding_publication import GitHub, PublicationError


class AssessmentTest(AssessmentTestCase):
    def test_only_write_maintain_and_admin_qualify_for_zero(self):
        for role in ("admin", "maintain", "write", "triage", "read", "none"):
            with self.subTest(role=role):
                self.github.permission["permission"] = role
                self.assertEqual(self.assess()["reviewer_count"],
                                 0 if role in ("admin", "maintain", "write") else 1)

    def test_unverified_permission_requires_at_least_one_reviewer(self):
        for response in [PublicationError("permission unavailable"), None, {},
                         {"permission": "write", "user": {"id": 99}},
                         {"permission": "unknown", "user": {"id": 42}}]:
            with self.subTest(response=response):
                self.github.permission = response
                record = self.assess()
                self.assertIsNone(record["author_write_access"])
                self.assertEqual(record["reviewer_count"], 1)
        self.github.pr["user"] = None
        self.github.permission_requests.clear()
        self.assertEqual(self.assess()["reviewer_count"], 1)
        self.assertFalse(self.github.permission_requests)

    def test_cached_change_rechecks_access_on_loss_and_restoration_without_model_calls(self):
        # GIVEN: A writer's PR qualifies for zero reviewers.
        old = self.assess()
        self.remember(old)

        # WHEN: The author loses and regains write access without changing the PR.
        for number, role, count in [(13, "read", 1), (14, "maintain", 0)]:
            os.environ.update(GITHUB_RUN_NUMBER=str(number), GITHUB_RUN_ID=str(number + 200))
            self.github.permission["permission"] = role
            self.github.pr["author_association"] = "CONTRIBUTOR" if count else "COLLABORATOR"
            with patch("classifier.record._download", return_value=(old, WORKFLOW)):
                current = self.assess()

            # THEN: Each verdict applies the current author minimum to the same judgment.
            self.assertEqual((current["reuse"], current["model_calls"]), ("full", 0))
            self.assertEqual(current["reviewer_count"], count)
            self.remember(current)
            old = current
        self.assertEqual(len(self.github.permission_requests), 3)
        self.assertEqual(self.model.call_count, 1)

    def test_input_limits_and_invalid_replies_stop_at_the_expected_model_call(self):
        # GIVEN: The first ten fragments fill one batch with a valid summary available.
        batch = [(f"tests/{i}.snap", 1, 1) for i in range(10)]
        findings = [dict(id=str(i), change="mechanical", summary="Updates expected output.",
                         test_cases=[], limitations=[], before_lines=None, after_lines=None)
                    for i in range(len(batch))]
        for tail, padding, reason, calls in (
            ([("next.snap", 1, 1), ("long.snap", 1, 1)], 60_001, "evidence", 0),
            ([(PATH, 1, 1)], assess.MAX_PACKET_BYTES, "evidence", 1),
            ([("next.snap", 1, 1)], 0, "invalid", 2),
        ):
            with self.subTest(tail=tail):
                self.github.set_files(batch + tail)
                self.github.diff = self.github.diff.rstrip("\n") + "x" * padding + "\n"
                self.model.side_effect = [self.response({"findings": findings}), self.response({})]

                # WHEN: The next batch or final packet is oversized, or the next reply is empty.
                record = self.assess()

                # THEN: Invalid fragments stop before any call. A large packet stops after one.
                self.assertEqual(record["status"], "unavailable")
                self.assertEqual(record["reason"], reason)
                self.assertEqual(record["model_calls"], calls)
                self.assertIsNone(record["reviewer_count"])

    def test_size_includes_all_files_before_golden_summaries(self):
        # GIVEN: The implementation is tiny. The full comparison crosses 600 lines.
        self.github.set_files([(PATH, 1, 1), ("tests/case.rs", 100, 100),
                               ("tests/golden/out.rs", 90, 110), ("README.md", 50, 49),
                               ("kernel/src/generated.rs", 50, 50)])
        findings = [dict(id=str(i), change="mechanical", summary="Updates expected output.",
                         test_cases=[], limitations=[], before_lines=None, after_lines=None)
                    for i in range(2)]
        self.model.side_effect = [self.response({"findings": findings}), self.response(answer())]

        # WHEN: The final model call receives summaries in place of the test patches.
        record = self.assess()
        self.assertEqual(record["model_calls"], 2)
        self.assertEqual(len(self.model.call_args.args[1]["files"]), 3)

        # THEN: The policy and the artifact still see every original changed line.
        self.assertEqual(record["sources"]["line_counts"],
                         dict(other=2, tests=200, goldens=200, docs=99, generated=100))
        self.assertEqual(record["reviewer_count"], 2)

    def test_cached_judgments_use_current_size_limits(self):
        # GIVEN: A cached decision used a more permissive size limit.
        self.github.set_files([(PATH, 200, 101)])
        old = self.assess()
        self.remember(old)
        old["policy"]["max_lines_for_zero"] = 400
        old["minimums"]["size"] = 0
        old.update(reviewer_count=0, size_raised_count=False)

        # WHEN: A verdict reuses the judgments without any new code or feedback.
        os.environ.update(GITHUB_RUN_NUMBER="13", GITHUB_RUN_ID="456")
        with patch("classifier.record._download", return_value=(old, WORKFLOW)):
            current = self.assess()

        # THEN: The current policy raises the recommendation without calling the model.
        self.assertEqual((current["reuse"], current["model_calls"]), ("full", 0))
        self.assertEqual(current["reviewer_count"], 1)
        self.assertTrue(current["size_raised_count"])

    def test_edited_feedback_changes_judgments_even_when_source_urls_match(self):
        # GIVEN: A reviewer edits an existing comment, keeping its URL and the patch unchanged.
        self.github.comments = [comment(5, "Check the error text.", "reviewer")]
        old = self.assess()
        self.remember(old)
        self.github.comments[0]["body"] = "Is this error part of the public API? Is it sensitive?"

        # WHEN: A new verdict assesses the revised feedback.
        os.environ.update(GITHUB_RUN_NUMBER="13", GITHUB_RUN_ID="456")
        with patch("classifier.record._download", return_value=(old, WORKFLOW)):
            updated = self.assess(answer(public_api="breaking", security="uncertain"))

        # THEN: The changed discussion alone refreshes the API, security and work judgments.
        self.assertEqual(updated["sources"], old["sources"])
        self.assertEqual(updated["change"]["public_api"], "breaking")
        self.assertNotIn("security", updated["change"])
        self.assertEqual(updated["remaining_work"]["security"]["status"], "uncertain")
        self.assertEqual(updated["minimums"]["security"], 1)
        self.assertEqual(updated["remaining_work"]["rating"], 3)
        self.assertEqual(updated["reviewer_count"], 2)

    def test_fork_access_uses_the_author_in_the_target_repository(self):
        self.github.pr["head"]["repo"] = {"full_name": "author/delta-kernel-rs"}
        self.github.pr["author_association"] = "MEMBER"
        self.github.permission["permission"] = "read"
        os.environ.update(GITHUB_ACTOR="maintainer", AI_REVIEW_ALLOWLIST='["author"]')
        record = self.assess()
        self.assertEqual(self.github.permission_requests,
                         [f"repos/{REPO}/collaborators/author/permission"])
        self.assertNotIn("author_write_access", json.dumps(self.model.call_args.args))
        self.assertEqual(record["minimums"]["author"], 1)

    def test_model_launcher_honors_the_remaining_budget_and_verdict_default(self):
        with patch("verdict.subprocess.run") as run:
            run_model("prompt", {}, {}, timeout=3.5)
            self.assertEqual(run.call_args.kwargs["timeout"], 3.5)
            run_model("prompt", {}, {})
            self.assertEqual(run.call_args.kwargs["timeout"], 300)

    def test_github_requests_share_the_deadline_and_stop_during_optional_history(self):
        # GIVEN: Reading the PR leaves ten seconds for every subsequent request.
        with patch("classifier.assess.monotonic", return_value=0) as clock, \
                patch.object(assess, "GitHub", GitHub), \
                patch("classifier.evidence._raw_diff", return_value=self.github.diff) as diff:
            requests = []

            def request(command, *, timeout, **kwargs):
                endpoint = command[-1]
                requests.append((endpoint, timeout))
                if endpoint.endswith("/pulls/7"):
                    clock.return_value = assess.ASSESSMENT_SECONDS - 10
                if "pulls?state=closed" in endpoint:
                    clock.return_value = assess.ASSESSMENT_SECONDS
                read = self.github.pages if "--paginate" in command else self.github.read
                return subprocess.CompletedProcess(command, 0, json.dumps(read(endpoint)))

            # WHEN: The first optional read spends the remaining time.
            with patch("finding_publication.subprocess.run", side_effect=request):
                record = self.assess()

        # THEN: Even paginated reads and the diff were capped. Checks and model calls never start.
        self.assertEqual(requests[0][1], 60)
        self.assertIn((f"repos/{REPO}/issues/7/comments?per_page=100", 10), requests)
        self.assertTrue(all(timeout == 10 for _, timeout in requests[1:]))
        self.assertEqual(diff.call_args.kwargs["timeout"], 10)
        self.assertIn("pulls?state=closed", requests[-1][0])
        self.assertEqual(record["reason"], "deadline")
        self.model.assert_not_called()

    def test_cache_hit_at_deadline_cannot_save_a_count(self):
        old = self.assess()
        self.remember(old)
        self.model.reset_mock()
        with patch("classifier.assess.monotonic", return_value=0) as clock:
            def download(*args):
                clock.return_value = assess.ASSESSMENT_SECONDS
                return old, WORKFLOW

            with patch("classifier.record._download", side_effect=download) as history, \
                    patch("classifier.assess.add_context") as context:
                record = self.assess()

        history.assert_called_once()
        context.assert_not_called()
        self.model.assert_not_called()
        self.assertEqual((record["reason"], record["reviewer_count"]), ("deadline", None))
        self.assertEqual(read_assessment(new_record()), record)

    def test_failed_calls_save_only_the_failure_category(self):
        raw = "sensitive output"
        for reply, reason in (
            (subprocess.CompletedProcess([], 1, raw, raw), "model"),
            (subprocess.TimeoutExpired([], 300, output=raw), "model"),
            (subprocess.CompletedProcess([], 0, raw), "invalid"),
            (subprocess.CompletedProcess([], 0, json.dumps({"is_error": True})), "invalid"),
            (self.response({"change": {}}), "invalid"),
        ):
            with self.subTest(reply=reply):
                self.model.side_effect = [reply]
                record = self.assess()
                self.assertEqual((record["status"], record["reason"], record["model_calls"]),
                                 ("unavailable", reason, 1))
                self.assertIsNone(record["reviewer_count"])
                self.assertEqual(read_assessment(new_record()), record)
                self.assertNotIn(raw, self.path.read_text() + self.summary.read_text())

    def test_invalid_source_logs_the_field_and_rule_without_model_text(self):
        # GIVEN: Both calls reference an unknown source. The second fails in a different field.
        first, second = answer(), answer()
        first["evidence"]["risk"]["source"] = 0
        second["remaining_work"]["evidence"][0].update(source=999, reason="sensitive output")
        self.model.side_effect = [self.response(first), self.response(second)]

        # WHEN: The assessor exhausts its single correction.
        with redirect_stdout(StringIO()) as log:
            result = self.assess()

        # THEN: Maintainers can diagnose both failures without exposing a rejected response.
        self.assertEqual((result["reason"], result["model_calls"]), ("invalid", 2))
        self.assertIsNone(result["reviewer_count"])
        self.assertIn("evidence.risk.source: unknown source ID", log.getvalue())
        self.assertIn("remaining_work.evidence[0].source: unknown source ID", log.getvalue())
        self.assertNotIn("sensitive output",
                         log.getvalue() + self.path.read_text() + self.summary.read_text())

    def test_retry_conflict_is_unavailable_even_if_the_second_answer_allows_zero(self):
        first = answer(persisted_data=True)
        first["remaining_work"]["confidence"] = "low"
        self.model.side_effect = [self.response(first), self.response(answer())]
        record = self.assess()
        self.assertEqual((record["reason"], record["model_calls"]), ("conflict", 2))
        self.assertIn("retry disagreed on a reviewer-count input", self.summary.read_text())
        self.assertIsNone(record["reviewer_count"])
        self.assertEqual(read_assessment(new_record()), record)

    def test_golden_batches_assessment_and_retry_share_one_deadline(self):
        # GIVEN: Two batches and an assessment use most or all of the step budget.
        self.github.set_files([(PATH, 1, 1)] + [(f"tests/{i}.snap", 1, 1) for i in range(11)])
        first = answer()
        first["remaining_work"]["confidence"] = "low"
        for elapsed in (770, 780):
            clock = [0]
            limits = []

            def run(prompt, data, schema, *, timeout):
                limits.append(timeout)
                if "fragments" in data:
                    clock[0] += 300
                    return self.response({"findings": [
                        dict(id=f["id"], change="mechanical", summary="New output.",
                             test_cases=[], limitations=[], before_lines=None, after_lines=None)
                        for f in data["fragments"]]})
                if len(limits) == 3:
                    clock[0] = elapsed
                    return self.response(first)
                return self.response(answer())

            # WHEN: The model needs to clarify readiness.
            self.model.side_effect = run
            with self.subTest(elapsed=elapsed), patch("classifier.assess.monotonic",
                                                       side_effect=lambda: clock[0]):
                record = self.assess()

                # THEN: Only remaining time can fund the retry. Both outcomes survive validation.
                if elapsed == 770:
                    self.assertEqual(limits, [300, 300, 180, 10])
                    self.assertEqual(record["reviewer_count"], 0)
                else:
                    self.assertEqual(limits, [300, 300, 180])
                    self.assertEqual(record["reason"], "deadline")
                    self.assertIsNone(record["reviewer_count"])
                self.assertEqual(record["model_calls"], len(limits))
                self.assertEqual(read_assessment(new_record()), record)

    def test_correction_replaces_the_entire_answer_and_reuses_it_on_repeat(self):
        # GIVEN: A reviewer points out a change to a persisted value without a push.
        old = self.assess()
        self.remember(old)
        self.github.comments.append(comment(5, "This value is written to disk.", "reviewer"))
        corrected = answer(persisted_data=True)
        corrected["evidence"]["persisted_data"]["reason"] = "The stored value changes."

        # WHEN: The next assessment includes that comment and a repeat sees the same inputs.
        os.environ.update(GITHUB_RUN_NUMBER="13", GITHUB_RUN_ID="456")
        with patch("classifier.record._download", return_value=(old, WORKFLOW)):
            updated = self.assess(corrected)
        self.remember(updated)
        os.environ.update(GITHUB_RUN_NUMBER="14", GITHUB_RUN_ID="789")
        with patch("classifier.record._download", return_value=(updated, WORKFLOW)):
            replay = self.assess()

        # THEN: Both decisions include the correction and its citation. Only the first ran a model.
        self.assertEqual((updated["reuse"], updated["model_calls"]), ("none", 1))
        self.assertEqual((replay["reuse"], replay["model_calls"]), ("full", 0))
        for record in (updated, replay):
            self.assertEqual(record["reviewer_count"], 2)
            citation = record["evidence"]["persisted_data"]
            self.assertEqual(citation["reason"], "The stored value changes.")
            self.assertEqual(citation["url"], record["sources"]["files"][PATH])
        self.assertEqual(updated["evidence"], replay["evidence"])
