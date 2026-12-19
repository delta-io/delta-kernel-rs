"""Replay verdicts, pushes and partial writes with fixed replies and in-memory GitHub state.

    Fixed replies -> assess -> assessment.json -> publish -> comment and labels
                      ^                                         |
                      +------------- next verdict --------------+
"""

from dataclasses import asdict
from itertools import permutations
import json
import os
import subprocess
from unittest.mock import patch

from classifier_answers import PATH, answer
from classifier_fixture import BASE, HEAD, PATCH, REPO, WORKFLOW, AssessmentTestCase, comment
from classifier import assess, publish as publisher
from classifier.policy import Policy
from classifier.record import MAX_RECORD_BYTES, RUN_MARKER, report
from finding_publication import PublicationError


class PublicationTest(AssessmentTestCase):
    def setUp(self):
        super().setUp()
        self.enterContext(patch.object(publisher, "GitHub", return_value=self.github))

    def publish(self):
        publisher.main()
        self.assertEqual(len(self.github.reports), 1)
        return self.github.reports[0]["body"]

    def test_maintainer_verdict_on_a_fork_checks_the_author_in_the_target_repo(self):
        self.github.pr["head"]["repo"] = {"full_name": "author/delta-kernel-rs"}
        self.github.pr["author_association"] = "MEMBER"
        self.github.permission["permission"] = "read"
        os.environ.update(GITHUB_ACTOR="maintainer", AUTH_SUBJECT="maintainer")
        for allowlist in ('["author"]', "[]"):
            with self.subTest(allowlist=allowlist):
                self.github.permission_requests.clear()
                os.environ["AI_REVIEW_ALLOWLIST"] = allowlist
                record = self.assess()
                body = self.publish()
                self.assertEqual(self.github.permission_requests,
                                 [f"repos/{REPO}/collaborators/author/permission"])
                self.assertEqual(record["model_calls"], 1)
                self.assertNotIn("author_write_access", json.dumps(self.model.call_args.args))
                self.assertEqual(record["minimums"]["author"], 1)
                self.assertEqual(self.github.labels, {"unrelated", "human-reviewers: 1"})
                self.assertIn("1 human reviewer required", body)
                self.assertIn("change alone qualifies for zero reviewers", body)
                self.assertIn("author lacks repository write access", body)
                self.assertIn("| **Author write access** | **No** | **1** |", body)

    def test_unverified_permission_keeps_a_count_and_explains_the_uncertainty(self):
        for response in [PublicationError("permission unavailable"), None, {},
                         {"permission": "write", "user": {"id": 99}},
                         {"permission": "unknown", "user": {"id": 42}}]:
            with self.subTest(response=response):
                self.github.permission = response
                record = self.assess()
                self.assertIsNone(record["author_write_access"])
                self.assertEqual(record["reviewer_count"], 1)
                body = self.publish()
                self.assertIn("could not be verified", body)
                self.assertIn("| **Author write access** | **Unverified** | **1** |", body)
        self.github.pr["user"] = None
        self.github.permission_requests.clear()
        self.assertEqual(self.assess()["reviewer_count"], 1)
        self.assertFalse(self.github.permission_requests)
        self.assertIn("could not be verified", self.publish())

    def overlapping_assessment(self, permission):
        """Finish the first publication after the second run has already assessed the PR."""
        first = self.assess()
        later = {"GITHUB_RUN_NUMBER": "13", "GITHUB_RUN_ID": "456"}
        with patch.dict(os.environ, later):
            self.github.permission = permission
            second = self.assess()
        self.path.write_text(json.dumps(first))
        self.publish()
        os.environ.update(later)
        return second

    def test_overlapping_verdicts_with_different_author_access_are_distinct(self):
        second = self.overlapping_assessment(PublicationError("No response"))
        self.path.write_text(json.dumps(second))

        # THEN: Run 13 replaces the report for the old head.
        self.assertIn("changed from 0 to 1", self.publish())
        self.assertEqual(self.github.labels, {"unrelated", "human-reviewers: 1"})

    def test_missing_author_in_overlapping_artifact_clears_the_count(self):
        second = self.overlapping_assessment(self.github.permission)
        del second["sources"]["author"]
        self.path.write_text(json.dumps(second))
        self.assertIn("Reviewer count unavailable", self.publish())
        self.assertEqual(self.github.labels, {"unrelated"})

    def test_stack_scope_excludes_inherited_files(self):
        # GIVEN: The PR has a parent and includes its changes in GitHub's cumulative count.
        parent = "f" * 40
        self.github.pr.update(changed_files=4)
        # WHEN: Assessment and publication resolve the same parent.
        with patch("classifier.evidence.resolve_review_base", return_value=parent), \
                patch("classifier.evidence._raw_diff", return_value=self.github.diff) as diff:
            record = self.assess()
            self.publish()

        # THEN: Both jobs fetch the full child range rather than the inherited files.
        self.assertEqual(record["revision"]["scoped_base"], parent)
        self.assertEqual(record["sources"]["line_counts"]["other"], 2)
        self.assertEqual([call.args[0] for call in diff.call_args_list],
                         [f"repos/{REPO}/compare/{parent}...{HEAD}"] * 2)

    def test_split_change_reduces_size_floor_and_updates_the_same_report(self):
        # GIVEN: Additions and deletions together cross the two-reviewer limit.
        self.github.set_files([(PATH, 300, 301)])
        first = self.assess()
        self.assertTrue(first["size_raised_count"])
        self.assertIn("601 changed lines, above the [limit of 600]", self.publish())
        self.assertIn("Size raised the count: **yes**", self.summary.read_text())

        # WHEN: Two pushes split work out of the PR, reaching each inclusive boundary.
        for run, lines, old, count in [(13, 600, 2, 1), (14, 300, 1, 0)]:
            head = f"{run:040x}"
            os.environ.update(GITHUB_RUN_NUMBER=str(run), GITHUB_RUN_ID=str(run + 200),
                              HEAD_SHA=head)
            self.github.pr["head"]["sha"] = head
            self.github.set_files([(PATH, lines // 2, lines // 2)])
            result = self.assess()
            body = self.publish()

            # THEN: Each label and the linked explanation describe the current scoped diff.
            self.assertEqual(result["reviewer_count"], count)
            self.assertIn(f"{lines} changed lines", body)
            self.assertIn(f"changed from {old} to {count}", body)
            self.assertIn("[limit of 300]", body)
            self.assertEqual(self.github.labels, {"unrelated", f"human-reviewers: {count}"})

    def test_security_alone_requires_one_reviewer_and_cites_the_changed_file(self):
        for status in ("sensitive", "uncertain"):
            with self.subTest(status=status):
                self.github.reports.clear()
                self.github.labels = {"unrelated"}
                reply = answer(security=status)
                reply["kaizen"]["security"]["evidence"][0]["reason"] = "Checks [access]."
                record = self.assess(reply)
                body = self.publish()
                url = record["sources"]["files"][PATH]
                self.assertIn("1 human reviewer required", body)
                self.assertIn(f"[Checks &#91;access&#93;](<{url}>) (security concerns).", body)
                self.assertIn(f"| **Security concerns** | **{status.title()}** | **1** |", body)
                self.assertEqual(self.github.labels, {"unrelated", "human-reviewers: 1"})

    def test_size_tied_with_author_access_explains_the_change(self):
        self.github.permission["permission"] = "read"
        self.github.set_files([(PATH, 200, 101)])
        record = self.assess()
        self.assertFalse(record["size_raised_count"])
        body = self.publish()
        self.assertIn("301 changed lines, above the [limit of 300]", body)
        self.assertIn("| **Change size** | **301 changed lines** | **1** |", body)
        self.assertIn("| **Author write access** | **No** | **1** |", body)

    def test_handoff_updates_one_report_preserves_labels_and_drops_split_work(self):
        # GIVEN: A first verdict suggests one reviewer. No change to the GitHub approval rules.
        self.assess(answer(public_api="additive"))
        first = self.publish()
        self.assertIn("1 human reviewer required", first)
        self.assertNotIn("changed from", first)
        self.assertEqual(self.github.labels, {"unrelated", "human-reviewers: 1"})

        # WHEN: The change grows, then the author splits the complex behavior out.
        for number, score, old, count in ((13, 4, 1, 2), (14, 1, 2, 1)):
            os.environ.update(GITHUB_RUN_NUMBER=str(number), GITHUB_RUN_ID=str(number + 200))
            self.github.diff += f"\n context {number}"
            value = answer(complexity=score, public_api="additive")
            value["evidence"]["public_api"]["reason"] = "Adds a public method."
            self.assess(value)
            body = self.publish()

            # THEN: The same comment explains the change. Only the classifier label moves.
            self.assertIn(f"changed from {old} to {count}", body)
            self.assertEqual(self.github.labels, {"unrelated", f"human-reviewers: {count}"})
            self.assertIn(f"**Highest applicable count** | **{count}**", body)
        self.assertIn("[Adds a public method]", body)
        self.assertIn("additive public API, changed from 2 to 1", body)
        self.assertEqual(sum(method == "PATCH" for method, _ in self.github.writes), 2)

    def test_collapsed_report_ties_and_escaped_text(self):
        value = answer(complexity=5, risk=4, public_api="breaking")
        value["evidence"]["complexity"]["reason"] = "[x](https://example.org)\n@user </details>"
        record = self.assess(value)
        body = self.publish()
        self.assertTrue(body.startswith("<!-- ai-reviewer-suggestion:v1 -->\n## [Experimental]"))
        self.assertIn("<details>\n<summary>Show evaluation</summary>\n\n", body)
        self.assertNotIn("<details open", body)
        self.assertEqual(body.count("</details>"), 1)
        self.assertNotIn("@user", body)
        self.assertNotIn("https://example.org", body)
        policy = f"/blob/{WORKFLOW}/.github/omnigent/reviewer/README.md#classification-policy"
        self.assertIn(policy, body)
        self.assertIn(f"/commit/{HEAD}", body)
        rows = [line for line in body.splitlines() if line.startswith("|")]
        self.assertEqual(len(rows), 12)
        self.assertIn("| Change size | 2 changed lines | 0 |", rows)
        self.assertIn("| Author write access | Yes | 0 |", rows)
        self.assertTrue(all(row.count("|") == 4 for row in rows))
        self.assertEqual(sum(row.endswith("**2** |") for row in rows), 4)
        self.assertEqual(record["reviewer_count"], 2)

    def test_punctuation_only_first_sentence_uses_the_criterion_as_link_text(self):
        # The complete reason passes validation, but the first sentence has no letters or digits.
        value = answer(complexity=5)
        value["evidence"]["complexity"]["reason"] = "... This spans components."
        record = self.assess(value)
        body = self.publish()
        url = record["sources"]["files"][PATH]
        self.assertIn(f"[Complexity](<{url}>) (complexity 5/5).", body)
        self.assertNotIn("[](<", body)

    def test_unchanged_verdict_reapplies_current_policy_without_a_model_call(self):
        # GIVEN: The first run assessed the change under a different complexity cutoff.
        old = self.assess(answer(complexity=4))
        self.publish()
        old.update(policy=asdict(Policy(complexity_for_two=5)), reviewer_count=1)
        old["minimums"]["complexity"] = 1

        # WHEN: Only a command and a bot comment have arrived since the previous verdict.
        self.github.comments = [comment(5, "/verdict"), comment(6, "Done", "other[bot]")]
        os.environ.update(GITHUB_RUN_NUMBER="13", GITHUB_RUN_ID="456")
        with patch("classifier.record._download", return_value=(old, WORKFLOW)):
            replay = self.assess()

        # THEN: The new run applies the current cutoff to the original judgment.
        self.assertEqual((replay["reuse"], replay["model_calls"], replay["reviewer_count"]),
                         ("full", 0, 2))
        self.assertEqual(replay["reused_from"]["id"], 123)
        self.assertEqual(replay["revision"]["run"]["id"], 456)
        self.assertIn("/actions/runs/456/attempts/1", self.publish())

    def test_human_correction_replaces_the_whole_assessment_and_is_reused_on_repeat(self):
        # GIVEN: The first assessment missed a change to a persisted field.
        patch_text = "@@ -1 +1 @@\n-save(code);\n+save(text);"
        self.github.diff = self.github.diff.replace(PATCH, patch_text)
        old = self.assess()
        self.publish()
        self.assertEqual(self.github.labels, {"unrelated", "human-reviewers: 0"})

        # WHEN: A reviewer points out the stored value without a new commit.
        self.github.comments.append(comment(5, "This value is written to disk.", "reviewer"))
        corrected = answer(persisted_data=True)
        corrected["evidence"]["persisted_data"]["reason"] = "The stored value changes."
        os.environ.update(GITHUB_RUN_NUMBER="13", GITHUB_RUN_ID="456")
        with patch("classifier.record._download", return_value=(old, WORKFLOW)):
            updated = self.assess(corrected)

        # THEN: The report explains the new minimum with the fresh citation.
        self.assertEqual((updated["reuse"], updated["model_calls"]), ("none", 1))
        self.assertNotIn("reused_from", updated)
        self.assertTrue(updated["change"]["persisted_data"])
        body = self.publish()
        self.assertIn("[The stored value changes]", body)
        self.assertIn("persisted data changes, changed from 0 to 2", body)
        self.assertEqual(self.github.labels, {"unrelated", "human-reviewers: 2"})

        # WHEN: Another verdict sees the same discussion.
        os.environ.update(GITHUB_RUN_NUMBER="14", GITHUB_RUN_ID="789")
        with patch("classifier.record._download", return_value=(updated, WORKFLOW)):
            replay = self.assess()

        # THEN: The correction survives without another call.
        self.assertEqual((replay["reuse"], replay["model_calls"], replay["reviewer_count"]),
                         ("full", 0, 2))
        self.assertEqual(self.model.call_count, 2)

    def test_older_run_or_attempt_never_overwrites_a_newer_report(self):
        # GIVEN: A rerun has already published its assessment.
        os.environ.update(GITHUB_RUN_ATTEMPT="2", ASSESSMENT_ATTEMPT="2")
        self.assess()
        self.publish()
        self.github.writes.clear()

        # WHEN: The original attempt and attempt 99 of an older run finish late.
        for number, attempt in [(12, 1), (11, 99)]:
            os.environ.update(GITHUB_RUN_NUMBER=str(number), ASSESSMENT_ATTEMPT=str(attempt))
            publisher.main()
            assess.main()

        # THEN: Run number takes precedence over attempt, even before the model call.
        self.assertEqual(self.github.writes, [])
        self.assertEqual(self.model.call_count, 1)
        self.assertIn("Skipped", self.summary.read_text())

    def test_overlapping_verdicts_keep_the_first_complete_publication(self):
        # GIVEN: Both requests see an empty history. The model disagrees with itself.
        first = self.assess(answer(complexity=4))
        later = {"GITHUB_RUN_NUMBER": "13", "GITHUB_RUN_ID": "456"}
        with patch.dict(os.environ, later):
            self.github.comments.append(comment(1, "/verdict"))
            second = self.assess()

        # WHEN: The first result reaches GitHub while the other verdict is still running.
        self.path.write_text(json.dumps(first))
        body = self.publish()
        self.github.writes.clear()
        self.path.write_text(json.dumps(second))
        os.environ.update(later)
        publisher.main()

        # THEN: Only the ordering marker advances. The first answer still supplies the count.
        self.assertEqual(self.github.writes, [("PATCH", f"repos/{REPO}/issues/comments/100")])
        retained = self.github.reports[0]["body"]
        self.assertEqual(retained.partition(RUN_MARKER)[0], body.partition(RUN_MARKER)[0])
        _, previous = report(self.github, second["revision"])
        self.assertEqual(previous["source"], first["revision"]["run"])
        self.assertEqual(previous["run"], second["revision"]["run"])
        self.github.writes.clear()
        self.assertEqual(self.publish(), retained)
        self.assertFalse(self.github.writes)
        self.assertEqual(self.github.labels, {"unrelated", "human-reviewers: 2"})

        # WHEN: Someone removes the label, the retry needs its own validated answer for repair.
        self.github.labels.remove("human-reviewers: 2")
        # THEN: The retry publishes its own count instead of copying the comment.
        self.assertIn("0 human reviewers required", self.publish())
        self.assertEqual(self.github.labels, {"unrelated", "human-reviewers: 0"})

    def test_intervening_report_on_a_different_head_does_not_block_a_new_result(self):
        # GIVEN: The two runs assess different heads before either report appears.
        first = self.assess()
        later = {"GITHUB_RUN_NUMBER": "13", "GITHUB_RUN_ID": "456", "HEAD_SHA": "d" * 40}
        with patch.dict(os.environ, later), patch.dict(self.github.pr["head"], sha="d" * 40):
            second = self.assess(answer(public_api="additive"))

        # WHEN: Run 12 publishes and the PR moves to the head assessed by run 13.
        self.path.write_text(json.dumps(first))
        self.publish()
        os.environ.update(later)
        self.github.pr["head"]["sha"] = later["HEAD_SHA"]
        self.path.write_text(json.dumps(second))

        # THEN: Run 13 replaces the report for the old head.
        self.assertIn("changed from 0 to 1", self.publish())

    def test_publisher_only_retry_uses_the_attempt_that_assessed_the_change(self):
        self.assess(answer(public_api="additive"))
        first = self.publish()
        os.environ.update(GITHUB_RUN_ATTEMPT="2", ASSESSMENT_ATTEMPT="1")
        self.assertEqual(self.publish(), first)
        self.assertEqual(self.github.labels, {"unrelated", "human-reviewers: 1"})
        self.assertEqual(self.model.call_count, 1)
        self.assertEqual(len(self.github.permission_requests), 1)

    def test_changed_pr_evidence_discards_result_before_writing(self):
        # GIVEN: The assessment is ready but has not yet been published.
        self.assess()

        # WHEN: The PR changes state, revision, description or discussion.
        for update in ({"draft": True}, {"state": "closed"}, {"head": {"sha": BASE}},
                       {"base": {"sha": HEAD}}, {"body": "New evidence"}):
            with self.subTest(update=update), patch.dict(self.github.pr, update):
                publisher.main()
                self.assertFalse(self.github.writes)
        self.github.comments.append(comment(55, "Please reconsider."))
        publisher.main()

        # THEN: No stale result reaches the comment or labels.
        self.assertFalse(self.github.writes)

    def test_pushes_between_verdicts_and_late_publication_keep_the_last_assessed_head(self):
        # GIVEN: A verdict at A recommended one reviewer. B finishes assessing before another push.
        self.assess(answer(public_api="additive"))
        first = self.publish()
        middle, latest = "d" * 40, "e" * 40
        self.github.pr["head"]["sha"] = middle
        os.environ.update(HEAD_SHA=middle, GITHUB_RUN_NUMBER="13", GITHUB_RUN_ID="456")
        self.github.diff += "\n interacting changes"
        self.assess(answer(complexity=5))

        # WHEN: The author pushes twice and asks for a new review before B can publish.
        self.github.writes.clear()
        self.github.pr["head"]["sha"] = "f" * 40
        self.github.comments.append(comment(45, "/review"))
        self.github.pr["head"]["sha"] = latest
        self.github.diff += "\n API removed"
        publisher.main()
        self.assertFalse(self.github.writes)
        self.assertEqual(self.github.reports[0]["body"], first)
        self.assertEqual(self.github.labels, {"unrelated", "human-reviewers: 1"})

        # THEN: The next verdict compares against A. B never appeared on the PR.
        os.environ.update(HEAD_SHA=latest, GITHUB_RUN_NUMBER="14", GITHUB_RUN_ID="789")
        self.assess()
        body = self.publish()
        self.assertIn(f"/commit/{latest}", body)
        self.assertIn("(additive public API, all criteria qualify for zero, changed from 1 to 0).",
                      body)
        self.assertEqual(self.github.labels, {"unrelated", "human-reviewers: 0"})

    def test_publish_only_the_corrected_citation_for_a_high_risk_change(self):
        # GIVEN: The model cites an unknown source and then fixes the ID without changing risk.
        first, second = answer(risk=4), answer(risk=4)
        first["evidence"]["risk"].update(source=99, reason="Rejected reason")
        second["evidence"]["risk"]["reason"] = "A filter may omit matching rows."
        self.model.side_effect = [self.response(first), self.response(second)]

        # WHEN: The publisher reads the saved correction.
        result = self.assess()
        body = self.publish()

        # THEN: Only the accepted explanation and its verified link reach the PR.
        self.assertEqual((result["model_calls"], result["reviewer_count"]), (2, 2))
        self.assertIn(f"[A filter may omit matching rows](<https://github.com/{REPO}/blob/"
                      f"{HEAD}/{PATH}>)", body)
        self.assertNotIn("Rejected reason", body)
        self.assertEqual(self.github.labels, {"unrelated", "human-reviewers: 2"})

    def test_amendment_with_identical_patch_uses_fresh_scores_and_citations(self):
        # GIVEN: The previous assessment cites the original commit.
        old = self.assess(answer(complexity=4))
        self.assertEqual(old["reviewer_count"], 2)
        self.assertIn(f"/blob/{HEAD}/{PATH}", self.publish())

        # WHEN: Amending the commit changes its SHA but leaves the patch intact.
        amended = "d" * 40
        self.github.pr["head"]["sha"] = amended
        os.environ.update(HEAD_SHA=amended, GITHUB_RUN_NUMBER="13", GITHUB_RUN_ID="456")
        with patch("classifier.record._download", return_value=(old, WORKFLOW)):
            new = self.assess()

        # THEN: The count and explanation both come from the assessment of the new head.
        self.assertEqual((new["reuse"], new["model_calls"], new["reviewer_count"]), ("none", 1, 0))
        body = self.publish()
        self.assertIn(f"/blob/{amended}/{PATH}", body)
        self.assertNotIn(f"/blob/{HEAD}/", body)

    def test_reply_during_duplicate_label_lookup_supersedes_the_assessment(self):
        # GIVEN: Identical assessments overlap and the first publishes successfully.
        second = self.overlapping_assessment(self.github.permission)
        self.path.write_text(json.dumps(second))
        self.github.writes.clear()
        pages = self.github.pages

        def reply(endpoint, *args):
            if "/labels?" in endpoint:
                self.github.comments.append(comment(99, "Please check the public contract."))
            return pages(endpoint, *args)

        # WHEN: A human replies as the duplicate checks whether the first result is complete.
        with patch.object(self.github, "pages", side_effect=reply):
            publisher.main()
        # THEN: The discussion has changed, so even the ordering marker stays put.
        self.assertFalse(self.github.writes)

    def test_parent_diverges_after_assessment_preserves_last_report(self):
        self.assess()
        first = self.publish()
        self.github.writes.clear()
        with patch("classifier.evidence.resolve_review_base", side_effect=ValueError("diverged")):
            publisher.main()
        self.assertFalse(self.github.writes)
        self.assertEqual(self.github.reports[0]["body"], first)

    def test_empty_thread_during_publication_clears_a_previous_zero(self):
        # GIVEN: A human has replied inline since the previous verdict.
        self.assess()
        self.publish()
        self.assertEqual(self.github.labels, {"unrelated", "human-reviewers: 0"})
        self.github.inline = [dict(comment(12, "Question"), in_reply_to_id=3300000012)]
        os.environ.update(GITHUB_RUN_NUMBER="13", GITHUB_RUN_ID="456")
        self.assertEqual(self.assess()["status"], "ok")

        # WHEN: The publisher cannot identify the root comment in the live thread.
        self.github.thread_comments.clear()
        body = self.publish()

        # THEN: The report explains the missing evidence and the old zero disappears.
        self.assertIn("Reviewer count unavailable", body)
        self.assertIn("full change or human discussion", body)
        self.assertEqual(self.github.labels, {"unrelated"})

    def test_live_read_failure_clears_count_after_success_or_model_timeout(self):
        # GIVEN: A published count and a later assessment with evidence to recheck.
        self.assess(answer(complexity=4))
        self.publish()
        self.assertEqual(self.github.labels, {"unrelated", "human-reviewers: 2"})
        os.environ.update(GITHUB_RUN_NUMBER="13", GITHUB_RUN_ID="456")
        read = self.github.read

        def fail_compare(endpoint):
            if "/compare/" in endpoint:
                raise PublicationError("Comparison unavailable")
            return read(endpoint)

        truncated = self.github.diff.rsplit("\n", 1)[0]
        for status in ("ok", "unavailable"):
            if status == "unavailable":
                self.model.side_effect = subprocess.TimeoutExpired(["model"], 300)
            record = self.assess()
            self.assertEqual(record["status"], status)
            self.assertIn("digests", record)

            # WHEN: Only the comparison fails. Both PR revision checks can still succeed.
            for failure, fault in [
                ("compare", patch.object(self.github, "read", side_effect=fail_compare)),
                ("missing section", patch.object(self.github, "diff", "")),
                ("truncated", patch.object(self.github, "diff", truncated)),
                ("timeout", patch("classifier.evidence._raw_diff",
                                  side_effect=subprocess.TimeoutExpired(["gh"], 60))),
                ("exit", patch("classifier.evidence._raw_diff",
                               side_effect=subprocess.CalledProcessError(1, ["gh"]))),
            ]:
                with self.subTest(status=status, failure=failure), fault, \
                        patch.dict(self.github.reports[0]), \
                        patch.object(self.github, "labels", self.github.labels.copy()):
                    body = self.publish()

                    # THEN: The live read failure takes precedence over the model outcome.
                    self.assertIn("Reviewer count unavailable", body)
                    self.assertIn("full change or human discussion", body)
                    self.assertEqual(self.github.labels, {"unrelated"})

    def test_valid_artifact_disagreeing_with_live_evidence_clears_the_count(self):
        # GIVEN: The assessment matches a known version of the repository guidance.
        root = self.path.parent
        guide = root / "AGENTS.md"
        self.enterContext(patch("classifier.evidence.ROOT", root))
        discovery = self.enterContext(patch("classifier.evidence.discover_guidance"))
        discovery.return_value.guides, discovery.return_value.gaps = {}, []
        guide.write_text("Original guidance")
        original = self.assess()
        sources = original["sources"]
        counts = sources["line_counts"]
        for change, saved, guidance in [
            ("author", dict(sources, author={"id": 99, "login": "other"}), "Original guidance"),
            ("size", dict(sources, line_counts=dict(counts, other=3)), "Original guidance"),
            ("guidance", sources, "Revised guidance"),
        ]:
            with self.subTest(change=change):
                # WHEN: Either the saved sources or the live guide changes independently.
                self.github.labels.add("human-reviewers: 2")
                self.path.write_text(json.dumps(dict(original, sources=saved)))
                guide.write_text(guidance)
                body = self.publish()

                # THEN: Neither input can be blamed for the disagreement.
                self.assertIn("Reviewer count unavailable", body)
                self.assertIn("The assessment did not match the current PR evidence.", body)
                self.assertEqual(self.github.labels, {"unrelated"})

    def test_missing_or_invalid_artifact_clears_only_classifier_labels(self):
        # GIVEN: A valid assessment supplies the expected revision, policy and sources.
        original = self.assess()
        counts = original["sources"]["line_counts"]
        for update in (None, {"schema_version": 2}, {"reviewer_count": False},
                       {"author_write_access": 1}, {"author_write_access": False},
                       {"minimums": dict(original["minimums"], author=1)},
                       {"minimums": dict(original["minimums"], size=1)},
                       {"size_raised_count": True},
                       {"sources": dict(original["sources"], line_counts=dict(counts, docs=True))},
                       {"revision": dict(original["revision"], scoped_base=None)},
                       {"digests": dict(original["digests"], discussion="invalid")},
                       {"minimums": dict(original["minimums"], risk=True)},
                       {"revision": dict(original["revision"], pr_number=9)},
                       {"policy": dict(original["policy"], risk_for_two=1)}):
            with self.subTest(update=update):
                # WHEN: The publisher finds a missing or inconsistent assessment.
                self.github.labels.add("human-reviewers: 2")
                if update is None:
                    self.path.unlink()
                else:
                    self.path.write_text(json.dumps(original | update))
                body = self.publish()

                # THEN: No count survives and the PR's unrelated labels stay intact.
                self.assertEqual(self.github.labels, {"unrelated"})
                self.assertIn("Reviewer count unavailable", body)
                self.assertIn("The assessment artifact was missing or invalid.", body)

    def test_pr_description_changed_during_collection_skips_publication(self):
        self.assess()
        initial = self.github.pr
        revisions = [initial, dict(initial, body="Edit")]
        with patch.object(publisher, "current_pr", side_effect=revisions):
            publisher.main()
        self.assertFalse(self.github.writes)

    def test_label_write_without_the_requested_label_fails_publication(self):
        self.assess()
        with patch.object(self.github, "write", return_value=[]) as write, \
                self.assertRaisesRegex(SystemExit, "Classification publication failed"):
            publisher.main()
        issue = f"repos/{REPO}/issues/7"
        self.assertEqual([call.args[:2] for call in write.call_args_list], [
            ("POST", f"{issue}/comments"),
            ("POST", f"{issue}/labels"),
            ("POST", f"{issue}/labels"),
        ])
        self.assertEqual(self.github.labels, {"unrelated"})
        self.assertIn("Publication failed", self.summary.read_text())

    def test_report_precedes_label_writes_and_blocks_an_older_retry_after_failed_cleanup(self):
        # GIVEN: The first publisher records its run before adding the count label.
        first = self.assess(answer(public_api="breaking"))
        self.publish()
        self.assertEqual(self.github.writes, [
            ("POST", f"repos/{REPO}/issues/7/comments"),
            ("POST", f"repos/{REPO}/issues/7/labels"),
        ])
        write = self.github.write

        def fail_delete(method, endpoint, payload):
            if method == "DELETE":
                raise PublicationError("Delete failed")
            return write(method, endpoint, payload)

        # WHEN: The next publisher adds the new count but both deletes fail.
        later = {"GITHUB_RUN_NUMBER": "13", "GITHUB_RUN_ID": "456"}
        with patch.dict(os.environ, later):
            second = self.assess()
            with patch.object(self.github, "write", side_effect=fail_delete) as spy, \
                    self.assertRaises(SystemExit):
                publisher.main()

            # THEN: The newer marker survives the partial update.
            self.assertEqual([call.args[0] for call in spy.call_args_list],
                             ["PATCH", "POST", "DELETE", "DELETE"])
            original = self.github.reports[0]["body"]
            self.assertIn("breaking public API, all criteria qualify for zero, changed from 2 to 0",
                          original)
            _, previous = report(self.github, second["revision"])
            self.assertEqual(previous["run"], second["revision"]["run"])
            self.assertEqual(self.github.labels,
                             {"unrelated", "human-reviewers: 0", "human-reviewers: 2"})

        # WHEN: The older publisher retries with its original artifact.
        self.github.writes.clear()
        self.path.write_text(json.dumps(first))
        publisher.main()

        # THEN: Only the newer publisher can repair the labels.
        self.assertEqual(self.github.writes, [])
        self.assertIn("Skipped", self.summary.read_text())
        os.environ.update(later, GITHUB_RUN_ATTEMPT="2")
        self.path.write_text(json.dumps(second))
        self.assertEqual(self.publish(), original)
        self.assertEqual(self.github.labels, {"unrelated", "human-reviewers: 0"})

    def test_recover_after_only_the_new_label_was_added(self):
        # GIVEN: The previous verdict left a count of two.
        self.github.labels.add("human-reviewers: 2")
        write = self.github.write
        failed = False

        def interrupt_delete(method, endpoint, payload):
            nonlocal failed
            if method == "DELETE" and not failed:
                failed = True
                raise PublicationError("Connection lost before removing the old label")
            return write(method, endpoint, payload)

        # WHEN: The first delete fails after the publisher adds the zero label.
        self.assess()
        with patch.object(self.github, "write", side_effect=interrupt_delete):
            self.publish()

        # THEN: The retry removes the old count without posting the new one twice.
        self.assertEqual(self.github.labels, {"unrelated", "human-reviewers: 0"})
        self.assertEqual(self.github.writes.count(("POST", f"repos/{REPO}/issues/7/labels")), 1)

    def test_unchanged_and_manually_edited_labels(self):
        # GIVEN: The current report and count label agree.
        self.assess()
        self.publish()
        self.github.writes.clear()

        # WHEN: The publisher retries the same assessment.
        body = self.publish()

        # THEN: Neither the complete report nor the matching label needs a write.
        self.assertNotIn("changed from", body)
        self.assertEqual(self.github.writes, [])

        # WHEN: A maintainer replaces the correct label with two conflicting counts.
        self.github.labels = {"unrelated", "human-reviewers: 1", "human-reviewers: 2"}
        self.publish()

        # THEN: The publisher restores exactly the assessed count.
        self.assertEqual(self.github.labels, {"unrelated", "human-reviewers: 0"})

        # WHEN: The marker survives an edit to the visible comment.
        self.github.reports[0]["body"] = body.replace("0 human reviewers", "2 human reviewers")

        # THEN: The same attempt repairs the comment from its validated artifact.
        self.assertEqual(self.publish(), body)

    def test_timeout_and_publication_failure_are_reported_without_raw_evidence(self):
        self.model.side_effect = subprocess.TimeoutExpired(["claude"], 300, output=b"raw payload")
        self.assertEqual(self.assess()["status"], "unavailable")
        self.assertIn("timed out", self.publish())
        with patch.object(self.github, "write", side_effect=RuntimeError("raw payload")), \
                self.assertRaises(SystemExit):
            publisher.main()
        self.assertIn("Publication failed", self.summary.read_text())
        self.assertNotIn("raw payload", self.summary.read_text())

    def test_all_completion_orders_keep_the_latest_access_decision(self):
        # GIVEN: Runs 12 and 14 see read access. Only 13 sees write access or times out.
        self.github.permission["permission"] = "read"
        runs = {}
        for number in (12, 13, 14):
            env = dict(GITHUB_RUN_NUMBER=str(number), GITHUB_RUN_ID=str(number + 200))
            with patch.dict(os.environ, env):
                self.github.permission["permission"] = "write" if number == 13 else "read"
                runs[number] = (env, self.assess())
                if number == 13:
                    with patch.object(assess, "run_model", side_effect=subprocess.TimeoutExpired(
                            ["model"], 300)):
                        timeout = self.assess()

        for order in permutations(runs):
            for middle in (runs[13][1], timeout):
                with self.subTest(order=order, middle=middle["status"]):
                    self.github.reports.clear()
                    self.github.labels = {"unrelated"}

                    # WHEN: The queue serializes publication in assessment completion order.
                    latest = 0
                    for number in order:
                        env, record = runs[number]
                        self.path.write_text(json.dumps(middle if number == 13 else record))
                        self.github.writes.clear()
                        with patch.dict(os.environ, env):
                            publisher.main()
                        if number < latest:
                            self.assertFalse(self.github.writes)
                        latest = max(latest, number)

                    # THEN: Only 12,14,13 retains the earlier complete result behind run 14.
                    body = self.github.reports[0]["body"]
                    _, state = report(self.github, runs[14][1]["revision"])
                    source = 12 if order == (12, 14, 13) else 14
                    self.assertEqual(state["run"], runs[14][1]["revision"]["run"])
                    self.assertEqual(state["source"], runs[source][1]["revision"]["run"])
                    self.assertIn(f"/actions/runs/{source + 200}/attempts/1", body)
                    self.assertEqual(state["count"], 1)
                    self.assertIn("1 human reviewer required", body)
                    self.assertEqual(self.github.labels, {"unrelated", "human-reviewers: 1"})

    def test_manual_label_edit_during_recheck_cannot_survive_publication(self):
        # GIVEN: The labels initially match the expected result, including no count on failure.
        collect = publisher.collect

        def edit(*args, **kwargs):
            self.github.labels = {"unrelated", "human-reviewers: 2"}
            return collect(*args, **kwargs)

        for reply, expected in ((answer(), {"human-reviewers: 0"}), ({}, set())):
            with self.subTest(expected=expected):
                self.github.reports.clear()
                self.github.labels = {"unrelated"} | expected
                self.assess(reply)
                # WHEN: A manual edit replaces the labels during evidence collection.
                with patch.object(publisher, "collect", side_effect=edit):
                    body = self.publish()

                # THEN: Only the confirmed count, if any, survives alongside unrelated labels.
                self.assertEqual(self.github.labels, {"unrelated"} | expected)
                self.assertIn("0 human reviewers required" if expected else "unavailable", body)

    def test_unreadable_order_preserves_the_report_and_labels(self):
        self.assess()
        body = self.publish().partition(RUN_MARKER)[0]
        self.github.reports[0]["body"] = body
        self.github.writes.clear()
        with self.assertRaisesRegex(SystemExit, "ordering"):
            publisher.main()
        self.assertFalse(self.github.writes)
        self.assertIn("publication order", self.summary.read_text())
        self.assertEqual(self.github.reports[0]["body"], body)
        self.assertEqual(self.github.labels, {"unrelated", "human-reviewers: 0"})

    def test_unavailable_outcomes_explain_why_and_clear_the_count(self):
        oversized = answer()
        oversized["kaizen"]["summary"] = "x" * MAX_RECORD_BYTES
        first = answer(persisted_data=True)
        first["kaizen"]["confidence"] = "low"
        for replies, message in [
            ([self.response(oversized)], "saved record size limit"),
            ([self.response(first), self.response(answer())], "retry disagreed"),
            ([subprocess.CompletedProcess([], 1, "raw payload")], "failed or timed out"),
            ([subprocess.CompletedProcess([], 0, "raw payload")], "failed validation"),
            ([subprocess.CompletedProcess([], 0, '{"is_error":true}')], "failed validation"),
        ]:
            with self.subTest(message=message):
                self.github.labels.add("human-reviewers: 0")
                self.model.side_effect = replies
                self.assess()
                body = self.publish()
                self.assertIn(message, body)
                self.assertNotIn("raw payload", body)
                self.assertEqual(self.github.labels, {"unrelated"})

    def test_rebase_with_the_same_patch_refreshes_the_report(self):
        # GIVEN: The branch forked before the target acquired a new caller.
        self.github.merge_base = "e" * 40
        old = self.assess()
        self.publish()

        # WHEN: Rebasing changes the comparison base and the effect on that caller.
        self.github.merge_base = BASE
        self.github.pr["head"]["sha"] = "d" * 40
        os.environ.update(HEAD_SHA="d" * 40, GITHUB_RUN_NUMBER="13", GITHUB_RUN_ID="456")
        with patch("classifier.record._download", return_value=(old, WORKFLOW)):
            new = self.assess(answer(public_api="breaking"))

        # THEN: The new revision gets a fresh assessment even though the patch text is identical.
        self.assertEqual((new["reuse"], new["reviewer_count"]), ("none", 2))
        self.assertIn("breaking public API, changed from 0 to 2", self.publish())

    def test_duplicate_repairs_a_missing_explanation_from_its_own_assessment(self):
        # GIVEN: Two verdicts overlap and the first report loses its visible content.
        first = self.assess(answer(risk=4))
        os.environ.update(GITHUB_RUN_NUMBER="13", GITHUB_RUN_ID="456")
        second = self.assess()
        with patch.dict(os.environ, GITHUB_RUN_NUMBER="12", GITHUB_RUN_ID="123"):
            self.path.write_text(json.dumps(first))
            body = self.publish()
        lines = body.splitlines()
        self.github.reports[0]["body"] = lines[0] + "\n" + lines[-1]

        # WHEN: The second publisher sees an intact marker and label but no visible report.
        self.path.write_text(json.dumps(second))
        body = self.publish()

        # THEN: The validated second assessment supplies both the explanation and the label.
        self.assertIn("0 human reviewers required", body)
        self.assertIn("/actions/runs/456/attempts/1", body)
        self.assertEqual(self.github.labels, {"unrelated", "human-reviewers: 0"})
