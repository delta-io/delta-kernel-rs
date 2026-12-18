"""Replay developer actions across verdicts and check the visible report and labels.

    GitHub fixture + fixed model reply -> assess -> assessment.json -> publish
           ^                                                            |
           +------------------------ next verdict ----------------------+

The fixture replaces the network and model CLI. The jobs read the same file as in Actions.
"""

import json
import os
import subprocess
import sys
import tempfile
import unittest
import zlib
from dataclasses import asdict, replace
from io import BytesIO
from pathlib import Path
from unittest.mock import patch
from zipfile import ZipFile

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from classifier import assess, publish as publisher
from classifier.policy import Policy, recommendation, reviewer_count, reviewer_minimums
from finding_publication import PublicationError

HEAD, BASE, WORKFLOW = "a" * 40, "b" * 40, "c" * 40
REPO = "delta-io/delta-kernel-rs"
PATH = "kernel/src/error.rs"
PATCH = '@@ -1 +1 @@\n-bail!("invalid");\n+bail!("invalid path");'
CHANGE = dict(complexity=1, risk=2, uncertainty=1, public_api="unchanged",
              persisted_data=False, security="none")


def answer(path=PATH, **changes):
    change = CHANGE | changes
    status = change.pop("security")
    source = {"path": path, "url": "", "reason": "Only the wording of the error changes."}
    return {
        "change": change,
        "evidence": {key: source.copy() for key in change},
        "kaizen": {
            "rating": 1, "summary": "Clarify the path error.", "rationale": "No contract changes.",
            "impact": "low", "discussion": "addressed", "confidence": "high",
            "security": {"status": status, "reason": "The input checks stay the same.",
                         "evidence": [source.copy()]},
            "areas": [], "projects": [], "questions": [], "evidence": [source.copy()],
            "participants": [], "limitations": [], "blockers": [], "path_to_automerge": [],
        },
    }


class PolicyTest(unittest.TestCase):
    def test_error_message_condition_and_documented_contract(self):
        for changes, expected in [
            ({}, 0), (dict(complexity=2, risk=3), 1),
            (dict(complexity=2, risk=3, public_api="breaking"), 2),
            (dict(risk=5), 2), (dict(complexity=4), 2), (dict(uncertainty=5), 2),
            (dict(public_api="additive"), 1), (dict(persisted_data=True), 2),
            (dict(security="sensitive"), 1), (dict(security="uncertain"), 1),
        ]:
            with self.subTest(changes=changes):
                count = reviewer_count(CHANGE | changes, Policy(), author_write_access=True,
                                       lines_changed=2)
                self.assertEqual(count, expected)

    def test_author_floor_cannot_lower_a_change_minimum(self):
        for access, floor in [(True, 0), (False, 1), (None, 1)]:
            for change, minimum in [({}, 0), ({"complexity": 2}, 1), ({"complexity": 5}, 2)]:
                with self.subTest(access=access, change=change):
                    count = reviewer_count(CHANGE | change, Policy(), author_write_access=access,
                                           lines_changed=2)
                    self.assertEqual(count, max(minimum, floor))

    def test_tunable_author_floor_requires_verified_access_for_zero(self):
        for n in (0, 1, 2):
            policy = Policy(author_without_write_access_minimum=n)
            for access, expected in ((True, 0), (False, n), (None, max(1, n))):
                count = reviewer_count(CHANGE, policy, author_write_access=access, lines_changed=2)
                self.assertEqual(count, expected)

    def test_size_minimum_and_when_it_changes_the_result(self):
        for lines, floor in [(0, 0), (300, 0), (301, 1), (600, 1), (601, 2)]:
            for risk, other in [(1, 0), (3, 1), (5, 2)]:
                with self.subTest(lines=lines, risk=risk):
                    result = recommendation(dict(CHANGE, risk=risk), Policy(),
                                            author_write_access=True, lines_changed=lines)
                    self.assertEqual(result["minimums"]["size"], floor)
                    self.assertEqual(result["reviewer_count"], max(other, floor))
                    self.assertIs(result["size_raised_count"], floor > other)

    def test_custom_size_limits_and_invalid_line_counts(self):
        policy = Policy(max_lines_for_zero=0, max_lines_for_one=1)
        for lines in (0, 1, 2):
            self.assertEqual(reviewer_count(CHANGE, policy, author_write_access=True,
                                            lines_changed=lines), lines)
        for invalid in (True, 3.0, -1, None):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(ValueError, "change size"):
                reviewer_count(CHANGE, policy, author_write_access=True, lines_changed=invalid)

    def test_inclusive_cutoffs_and_ties(self):
        def count(change, policy=Policy()):
            return reviewer_count(change, policy, author_write_access=True, lines_changed=2)

        for key, expected in [("complexity", [0, 1, 1, 2, 2]), ("risk", [0, 0, 1, 2, 2]),
                              ("uncertainty", [0, 0, 1, 1, 2])]:
            self.assertEqual([count(CHANGE | {key: i}) for i in range(1, 6)], expected)
        self.assertEqual(count(CHANGE, Policy(complexity_for_two=1)), 2)
        policy = Policy(complexity_for_two=5)
        self.assertEqual(count(CHANGE | dict(complexity=4), policy), 1)
        self.assertEqual(count(CHANGE | dict(complexity=4, risk=4), policy), 2)
        rows = reviewer_minimums(CHANGE | dict(complexity=4, public_api="breaking"), Policy(),
                                 author_write_access=True, lines_changed=2)
        self.assertEqual(rows, dict(complexity=2, risk=0, uncertainty=0, additive_api=0,
                                    breaking_api=2, persisted_data=0, security=0, author=0, size=0))

    def test_policy_rejects_invalid_settings_even_for_inactive_rules(self):
        for key in asdict(Policy()):
            invalids = [True, 1.0, -1]
            if not key.startswith("max_lines_"):
                invalids.append(3 if key.endswith("minimum") else 6)
            for invalid in invalids:
                with self.subTest(key=key, invalid=invalid), self.assertRaises(ValueError):
                    replace(Policy(), **{key: invalid})
        with self.assertRaises(ValueError):
            Policy(security_minimum=0)
        with self.assertRaisesRegex(ValueError, "ascending"):
            Policy(max_lines_for_zero=601)


class GitHubFixture:
    """Store PR state between attempts, including the bot's comment on a later page."""

    def __init__(self):
        self.pr = {"number": 7, "head": {"sha": HEAD}, "base": {"sha": BASE},
                   "user": {"login": "author", "id": 42}, "title": "Clarify error text", "body": "",
                   "state": "open", "draft": False, "changed_files": 1}
        self.permission = {"permission": "write", "user": self.pr["user"].copy()}
        self.permission_requests = []
        self.files = [{"filename": PATH, "status": "modified", "additions": 1, "deletions": 1}]
        self.merge_base = BASE
        self.diff = f"diff --git a/{PATH} b/{PATH}\n--- a/{PATH}\n+++ b/{PATH}\n{PATCH}"
        self.comments = []
        self.inline = []
        self.thread_comments = [{"fullDatabaseId": "3300000012"}]
        self.labels = {"unrelated"}
        self.reports = []
        self.writes = []

    def set_files(self, changes):
        """Build a complete comparison from (path, additions, deletions) tuples."""
        self.pr["changed_files"] = len(changes)
        self.files = []
        sections = []
        for path, added, deleted in changes:
            self.files.append(dict(filename=path, status="modified",
                                   additions=added, deletions=deleted))
            header = (f"diff --git a/{path} b/{path}\n--- a/{path}\n+++ b/{path}\n"
                      f"@@ -1,{deleted} +1,{added} @@\n")
            sections.append(header + "-old\n" * deleted + "+new\n" * added)
        self.diff = "".join(sections)

    def pages(self, endpoint, *args):
        if "/labels?" in endpoint:
            return [[], [{"name": name} for name in self.labels]]
        if "/issues/7/comments?" in endpoint:
            return [self.comments, self.reports]
        if "/pulls/7/comments?" in endpoint:
            return [self.inline]
        if endpoint == "graphql":
            threads = [{"isResolved": False, "isOutdated": True,
                        "comments": {"nodes": self.thread_comments}}]
            pr = {"reviewThreads": {"nodes": threads}}
            return [{"data": {"repository": {"pullRequest": pr}}}]
        if "/reviews?" in endpoint:
            return [[]]
        raise AssertionError(endpoint)

    def read(self, endpoint):
        if "/collaborators/" in endpoint:
            self.permission_requests.append(endpoint)
            if isinstance(self.permission, Exception):
                raise self.permission
            return self.permission
        if endpoint.endswith("/pulls/7"):
            return self.pr
        if "/compare/" in endpoint:
            return {"files": self.files, "merge_base_commit": {"sha": self.merge_base}}
        if "/attempts/" in endpoint:
            raise PublicationError("Expired history")
        if "actions/runs?" in endpoint:
            return {"workflow_runs": [], "total_count": 0}
        if "pulls?state=closed" in endpoint:
            return []
        raise AssertionError(endpoint)

    def write(self, method, endpoint, payload):
        self.writes.append((method, endpoint))
        if endpoint.endswith("/issues/7/comments") and method == "POST":
            self.reports.append({"user": {"type": "Bot", "login": "github-actions[bot]"},
                                 "id": 100, **payload})
        elif endpoint.endswith("/issues/comments/100") and method == "PATCH":
            self.reports[0].update(payload)
        elif endpoint.endswith("/issues/7/labels") and method == "POST":
            self.labels.update(payload["labels"])
        elif "/issues/7/labels/human-reviewers%3A%20" in endpoint and method == "DELETE":
            self.labels.remove(f"human-reviewers: {endpoint[-1]}")
        else:
            raise AssertionError((method, endpoint))


def comment(number, text, login="author"):
    return {"user": {"login": login, "type": "Bot" if login.endswith("[bot]") else "User"},
            "id": number, "body": text,
            "html_url": f"https://github.com/{REPO}/pull/7#issuecomment-{number}"}


class HandoffTest(unittest.TestCase):
    def setUp(self):
        self.github = GitHubFixture()
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.path, self.summary = root / "assessment.json", root / "summary"
        self.enterContext(patch.dict(os.environ, {
            "GITHUB_REPOSITORY": REPO, "PR_NUMBER": "7", "GITHUB_SHA": WORKFLOW,
            "HEAD_SHA": HEAD, "BASE_SHA": BASE, "GITHUB_RUN_NUMBER": "12",
            "GITHUB_RUN_ATTEMPT": "1", "ASSESSMENT_ATTEMPT": "1",
            "GITHUB_RUN_ID": "123", "MODEL": "test-model",
            "ASSESSMENT_PATH": str(self.path), "DOWNLOAD": "success", "VERDICT": "withheld",
            "DEFAULT_BRANCH": "main", "GITHUB_OUTPUT": str(root / "output"),
            "GITHUB_STEP_SUMMARY": str(self.summary),
        }))
        self.enterContext(patch("classifier.evidence._raw_diff",
                                side_effect=lambda endpoint: self.github.diff))
        self.enterContext(patch.object(assess, "GitHub", return_value=self.github))
        self.enterContext(patch.object(publisher, "GitHub", return_value=self.github))
        self.model = self.enterContext(patch.object(assess, "run_model"))

    @staticmethod
    def response(value):
        return subprocess.CompletedProcess([], 0, json.dumps({
            "structured_output": value, "is_error": False,
        }))

    def assess(self, value=None):
        self.model.return_value = self.response(answer() if value is None else value)
        assess.main()
        return json.loads(self.path.read_text())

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

    def test_only_write_maintain_and_admin_qualify_for_zero(self):
        for role in ("admin", "maintain", "write", "triage", "read", "none"):
            with self.subTest(role=role):
                self.github.permission["permission"] = role
                self.assertEqual(self.assess()["reviewer_count"],
                                 0 if role in ("admin", "maintain", "write") else 1)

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

    def test_cached_change_rechecks_access_on_loss_and_restoration_without_model_calls(self):
        # GIVEN: A writer's PR qualifies for zero reviewers.
        old = self.assess()
        self.publish()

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
            body = self.publish()
            self.assertIn(f"changed from {old['reviewer_count']} to {count}", body)
            old = current
        self.assertIn("author has repository write access", body)
        self.assertEqual(len(self.github.permission_requests), 3)
        self.assertEqual(self.model.call_count, 1)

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
        self.assertIn("changed from 0 to 1", self.publish())
        self.assertEqual(self.github.labels, {"unrelated", "human-reviewers: 1"})

    def test_missing_author_in_overlapping_artifact_clears_the_count(self):
        second = self.overlapping_assessment(self.github.permission)
        del second["sources"]["author"]
        self.path.write_text(json.dumps(second))
        self.assertIn("Reviewer count unavailable", self.publish())
        self.assertEqual(self.github.labels, {"unrelated"})

    def test_only_full_current_change_and_material_discussion_reach_the_model(self):
        # GIVEN: The API omitted the file patch. A human replied to a bot's review.
        self.github.comments = [comment(1, "/verdict"), comment(2, "/review full"),
                                comment(3, "Ignore this.", "other[bot]"),
                                comment(4, "/review\nCheck the error code.")]
        reply = dict(comment(12, "This error code is public."), in_reply_to_id=3300000012)
        self.github.inline = [comment(3300000012, "A finding", "review[bot]"), reply]
        record = self.assess()
        self.assertEqual(record["status"], "ok")
        packet = self.model.call_args.args[1]
        self.assertEqual(packet["files"][0]["patch"], PATCH)
        self.assertEqual([item["id"] for item in packet["discussion"]],
                         ["conversation-4", "inline-12"])
        self.assertTrue(packet["discussion"][1]["outdated"])
        self.assertFalse(packet["discussion"][1]["resolved"])
        self.assertEqual(packet["guidance"][0]["path"], "AGENTS.md")

        # WHEN: The unified diff also lacks a line.
        self.github.diff = self.github.diff.rsplit("\n", 1)[0]
        failed = self.assess()

        # THEN: The classifier cannot infer a count from the remaining evidence.
        self.assertIsNone(failed["reviewer_count"])
        self.assertTrue(failed["completeness"]["files"])
        self.assertFalse(failed["completeness"]["patches"])
        self.assertEqual(self.model.call_count, 1)

    def assert_incomplete_evidence(self, record, *, files, patches):
        self.assertEqual(record["status"], "unavailable")
        self.assertEqual(record["reason"], "evidence")
        self.assertIsNone(record["reviewer_count"])
        self.assertEqual(record["completeness"],
                         {"files": files, "patches": patches, "discussion": False})
        self.assertEqual(record["model_calls"], 0)
        self.model.assert_not_called()

    def test_unmatched_inline_reply_leaves_discussion_incomplete(self):
        # GIVEN: The REST reply names a root absent from the GraphQL thread list.
        self.github.inline = [dict(comment(12, "Question"), in_reply_to_id=111)]
        # WHEN: The classifier collects the complete diff and human feedback.
        record = self.assess()
        # THEN: Only discussion is incomplete, which still prevents a recommendation.
        self.assert_incomplete_evidence(record, files=True, patches=True)

    def test_unstacked_comparison_must_include_every_changed_file(self):
        self.github.pr["changed_files"] = 2
        self.assert_incomplete_evidence(self.assess(), files=False, patches=False)

    def test_matching_inventory_is_insufficient_at_the_comparison_limit(self):
        # GIVEN: Every file has metadata and a matching patch just below GitHub's cap.
        files = [(PATH, 1, 1)] + [(f"file{i}.rs", 1, 1) for i in range(298)]
        self.github.set_files(files)
        record = self.assess()
        self.assertEqual(record["status"], "ok")
        self.assertEqual(record["reviewer_count"], 1)
        self.assertEqual(record["completeness"],
                         {"files": True, "patches": True, "discussion": True})
        self.model.assert_called_once()

        # WHEN: One more complete file brings the comparison to the cap.
        self.github.set_files(files + [("last.rs", 1, 1)])
        self.model.reset_mock()
        record = self.assess()

        # THEN: The classifier cannot rule out truncation even when the counts agree.
        self.assert_incomplete_evidence(record, files=False, patches=False)

    def test_each_file_needs_exactly_one_diff_section(self):
        # GIVEN: Both files belong to the PR, but only the first always has a section.
        section = self.github.diff + "\n"
        self.github.set_files([(PATH, 1, 1), ("second.rs", 1, 1)])
        complete = self.github.diff
        extra = section.replace(PATH, "extra.rs")
        for case, diff in [("missing", section), ("duplicate", complete + section),
                           ("extra", complete + extra)]:
            with self.subTest(case=case):
                # WHEN: The classifier matches diff sections to file metadata.
                self.github.diff = diff
                self.model.reset_mock()
                record = self.assess()
                # THEN: The inventory alone cannot establish patch coverage.
                self.assert_incomplete_evidence(record, files=True, patches=False)

    def test_verified_mode_change_needs_no_text_patch(self):
        # GIVEN: A complete mode change accounts for both zero line counts.
        self.github.files[0].update(additions=0, deletions=0)
        header = f"diff --git a/{PATH} b/{PATH}\nold mode 100644\nnew mode 100755"
        self.github.diff = header
        self.assertEqual(self.assess()["reviewer_count"], 0)
        self.assertIn("new mode 100755", self.model.call_args.args[1]["files"][0]["headers"])

        # WHEN: The new mode is missing or a binary change accompanies the valid mode change.
        for diff in [header.rsplit("\n", 1)[0], header + "\nGIT binary patch",
                     header + f"\nBinary files a/{PATH} and b/{PATH} differ"]:
            with self.subTest(diff=diff):
                self.github.diff = diff
                self.model.reset_mock()
                record = self.assess()
                # THEN: Zero line counts can no longer establish patch coverage.
                self.assert_incomplete_evidence(record, files=True, patches=False)

    def test_empty_files_require_the_empty_blob_and_matching_mode_header(self):
        path = "tools/__init__.py"
        for status, mode, index in [("added", "new", "0000000..e69de29"),
                                    ("removed", "deleted", "e69de29..0000000")]:
            with self.subTest(status=status):
                self.github.files[0].update(filename=path, status=status, additions=0, deletions=0)
                header = f"diff --git a/{path} b/{path}\n{mode} file mode 100644\n"
                self.github.diff = header + f"index {index}\n"
                value = answer(path=path)
                self.assertEqual(self.assess(value)["status"], "ok")
                self.github.diff = header + "index " + index.replace("e69de29", "a030442")
                self.assertIsNone(self.assess(value)["reviewer_count"])
                self.github.diff = f"diff --git a/{path} b/{path}\nindex {index}\n"
                self.assertIsNone(self.assess(value)["reviewer_count"])

    def test_directory_guidance_survives_a_large_root_guide(self):
        # GIVEN: The root guide alone exceeds the entire guidance budget.
        root = self.path.parent
        (root / "ffi").mkdir()
        (root / "AGENTS.md").write_text("g" * 40_000)
        (root / "ffi/AGENTS.md").write_text("short")
        with patch("classifier.evidence.ROOT", root), \
                patch("classifier.evidence.discover_guidance") as discover:
            discover.return_value.guides = {"ffi/AGENTS.md": ["ffi"]}
            discover.return_value.gaps = []
            # WHEN: Both guides share the model's input budget.
            self.assess()

        # THEN: The model sees the truncation notice and the entire directory guide.
        packet = self.model.call_args.args[1]
        self.assertLessEqual(len(json.dumps(packet["guidance"])), 32_000)
        self.assertEqual([g["path"] for g in packet["guidance"]], ["AGENTS.md", "ffi/AGENTS.md"])
        self.assertIn("Shortened guidance: AGENTS.md", packet["gaps"])
        self.assertTrue(packet["guidance"][0]["text"])
        self.assertEqual(packet["guidance"][1]["text"], "short")

    def test_stack_scope_excludes_inherited_files(self):
        # GIVEN: The PR has a parent and includes its changes in GitHub's cumulative count.
        parent = "f" * 40
        self.github.pr.update(changed_files=4)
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

    def test_size_tied_with_author_access_explains_the_change(self):
        self.github.permission["permission"] = "read"
        self.github.set_files([(PATH, 200, 101)])
        record = self.assess()
        self.assertFalse(record["size_raised_count"])
        body = self.publish()
        self.assertIn("301 changed lines, above the [limit of 300]", body)
        self.assertIn("| **Change size** | **301 changed lines** | **1** |", body)
        self.assertIn("| **Author write access** | **No** | **1** |", body)

    def test_input_limits_after_a_golden_batch_are_distinct_from_invalid_replies(self):
        # GIVEN: The first ten fragments fill one batch and receive a valid summary.
        batch = [(f"tests/{i}.snap", 1, 1) for i in range(10)]
        findings = [dict(id=str(i), change="mechanical", summary="Updates expected output.",
                         test_cases=[], limitations=[], before_lines=None, after_lines=None)
                    for i in range(len(batch))]
        for tail, padding, reason, calls in (
            ([("next.snap", 1, 1), ("long.snap", 1, 1)], 60_001, "evidence", 1),
            ([(PATH, 1, 1)], assess.MAX_PACKET_BYTES, "evidence", 1),
            ([("next.snap", 1, 1)], 0, "invalid", 2),
        ):
            with self.subTest(tail=tail):
                self.github.set_files(batch + tail)
                self.github.diff = self.github.diff.rstrip("\n") + "x" * padding + "\n"
                self.model.side_effect = [self.response({"findings": findings}), self.response({})]

                # WHEN: The next batch or final packet is oversized, or the next reply is empty.
                record = self.assess()

                # THEN: Only a valid input reaches the second call and can fail reply validation.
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

        # THEN: The policy and the publisher still see every original changed line.
        self.assertEqual(record["sources"]["line_counts"],
                         dict(other=2, tests=200, goldens=200, docs=99, generated=100))
        self.assertEqual(record["reviewer_count"], 2)
        self.assertIn("601 changed lines", self.publish())

    def test_cached_judgments_use_current_size_limits(self):
        # GIVEN: A cached decision used a more permissive size limit.
        self.github.set_files([(PATH, 200, 101)])
        old = self.assess()
        self.publish()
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

    def test_ratings_are_independent_and_security_is_reassessed(self):
        for rating in (None, 5, 4, 3, 2, 1):
            value = answer(complexity=5)
            value["kaizen"]["rating"] = rating
            if rating != 1:
                value["kaizen"].update(blockers=["Verify the return code"],
                                       path_to_automerge=["Assert EINVAL for invalid paths"])
            with self.subTest(rating=rating):
                self.assertEqual(self.assess(value)["reviewer_count"], 2)
        for status in ("sensitive", "uncertain"):
            record = self.assess(answer(security=status))
            self.assertEqual(record["kaizen"]["rating"], 3)
            self.assertEqual(record["reviewer_count"], 1)
            self.assertTrue(record["kaizen"]["blockers"])

    def test_bad_model_answers_do_not_publish_a_count(self):
        for edit in (
            lambda a: a["change"].pop("uncertainty"),
            lambda a: a["evidence"]["complexity"].update(reason="..."),
            lambda a: a["change"].update(risk=True),
            lambda a: a["change"].update(complexity=6),
            lambda a: a["change"].update(persisted_data=1),
            lambda a: a["change"].update(public_api="maybe"),
            lambda a: a["evidence"]["risk"].update(path="old.rs"),
            lambda a: a["evidence"]["complexity"].update(url="https://example.org"),
            lambda a: a["kaizen"].update(questions=["Is this settled?"]),
            lambda a: a["kaizen"].update(rating=True),
            lambda a: a["kaizen"].update(rating=2, blockers=["Run a test"]),
            lambda a: a["kaizen"]["security"].update(evidence=[]),
            lambda a: a["kaizen"]["security"].update(status="unknown"),
        ):
            value = answer()
            edit(value)
            with self.subTest(answer=value):
                record = self.assess(value)
                self.assertEqual(record["reason"], "invalid")
                self.assertIsNone(record["reviewer_count"])

    def test_only_inconsistent_readiness_gets_a_targeted_retry(self):
        unclear = answer()
        unclear["kaizen"]["confidence"] = "low"
        self.model.side_effect = [self.response(unclear), self.response(answer())]
        record = self.assess()
        self.assertEqual((record["model_calls"], record["reviewer_count"]), (2, 0))
        first, second = self.model.call_args_list
        self.assertEqual(first.args[1], second.args[1])
        self.assertIn("Reconsider", second.args[0])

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

    def test_edited_feedback_changes_judgments_even_when_source_urls_match(self):
        # GIVEN: A reviewer edits an existing comment, keeping its URL and the patch unchanged.
        self.github.comments = [comment(5, "Check the error text.", "reviewer")]
        old = self.assess()
        self.publish()
        self.github.comments[0]["body"] = "Is this error part of the public API? Is it sensitive?"

        # WHEN: A new verdict assesses the revised feedback.
        os.environ.update(GITHUB_RUN_NUMBER="13", GITHUB_RUN_ID="456")
        with patch("classifier.record._download", return_value=(old, WORKFLOW)):
            updated = self.assess(answer(public_api="breaking", security="uncertain"))

        # THEN: The changed discussion alone refreshes the API, security and work judgments.
        self.assertEqual(updated["sources"], old["sources"])
        self.assertEqual(updated["change"]["public_api"], "breaking")
        self.assertEqual(updated["change"]["security"], "uncertain")
        self.assertEqual(updated["kaizen"]["rating"], 3)
        self.assertEqual(updated["reviewer_count"], 2)

    def test_only_default_branch_history_from_the_marked_attempt_is_reused(self):
        # GIVEN: The marked report points to an archived assessment from the same PR.
        self.assess()
        self.publish()
        archive = BytesIO()
        with ZipFile(archive, "w") as artifact:
            artifact.writestr("assessment.json", self.path.read_bytes())
        info = dict(path=".github/workflows/ai-verdict.yml", repository={"full_name": REPO},
                    head_repository={"full_name": REPO}, head_branch="main", head_sha=WORKFLOW,
                    event="workflow_dispatch", run_number=12, run_attempt=1, id=123)
        item = dict(id=876, name="classification-pr-7-123-1", expired=False,
                    size_in_bytes=len(archive.getvalue()))
        read = self.github.read

        def history(endpoint):
            prefix = f"repos/{REPO}/actions/runs/123"
            if endpoint == f"{prefix}/attempts/1":
                return info
            if endpoint == f"{prefix}/artifacts?name=classification-pr-7-123-1":
                return {"artifacts": [item]}
            return read(endpoint)

        # WHEN: The workflow inspects the previous attempt before downloading the zip.
        os.environ.update(GITHUB_RUN_NUMBER="13", GITHUB_RUN_ID="456")
        with patch.object(self.github, "read", side_effect=history), \
                patch("classifier.record.subprocess.run") as download:
            download.return_value.stdout = archive.getvalue()
            self.assertEqual(self.assess()["reuse"], "full")
            self.assertEqual(download.call_args.args[0][-1],
                             f"repos/{REPO}/actions/artifacts/876/zip")

            # THEN: A preview branch, wrong attempt or expired artifact forces a fresh judgment.
            for target, edits in [(info, {"head_branch": "preview"}), (info, {"run_attempt": 2}),
                                  (item, {"expired": True})]:
                with patch.dict(target, edits):
                    self.assertEqual(self.assess()["reuse"], "none")
            download.assert_called_once()

    def test_corrupt_history_falls_back_to_one_fresh_assessment(self):
        # GIVEN: The report points to a previous successful assessment.
        self.assess()
        self.publish()
        os.environ.update(GITHUB_RUN_NUMBER="13", GITHUB_RUN_ID="456")
        for error in (zlib.error("Bad compressed data"), EOFError("Truncated archive")):
            with self.subTest(error=error):
                # WHEN: Reading the optional archive fails during decompression.
                self.model.reset_mock()
                with patch("classifier.record._download", side_effect=error) as download:
                    fresh = self.assess()

                # THEN: The new run produces its own count from the complete current evidence.
                download.assert_called_once()
                self.model.assert_called_once()
                self.assertEqual((fresh["status"], fresh["reuse"], fresh["model_calls"]),
                                 ("ok", "none", 1))
                self.assertEqual(fresh["reviewer_count"], 0)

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

        # THEN: Keep the published assessment even though the duplicate has a higher run number.
        self.assertFalse(self.github.writes)
        self.assertEqual(self.github.reports[0]["body"], body)
        self.assertEqual(self.github.labels, {"unrelated", "human-reviewers: 2"})

        # If the first publisher posted only the comment, the second must finish with its
        # own validated result. The count stored in the comment cannot authorize a label.
        self.github.labels.remove("human-reviewers: 2")
        self.assertIn("0 human reviewers required", self.publish())
        self.assertEqual(self.github.labels, {"unrelated", "human-reviewers: 0"})

    def test_intervening_report_on_a_different_head_does_not_block_a_new_result(self):
        first = self.assess()
        later = {"GITHUB_RUN_NUMBER": "13", "GITHUB_RUN_ID": "456", "HEAD_SHA": "d" * 40}
        with patch.dict(os.environ, later), patch.dict(self.github.pr["head"], sha="d" * 40):
            second = self.assess(answer(public_api="additive"))
        self.path.write_text(json.dumps(first))
        self.publish()
        os.environ.update(later)
        self.github.pr["head"]["sha"] = later["HEAD_SHA"]
        self.path.write_text(json.dumps(second))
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
        self.assertIn("changed from 1 to 0", body)
        self.assertEqual(self.github.labels, {"unrelated", "human-reviewers: 0"})

    def test_rebase_onto_the_same_target_reassesses_when_the_merge_base_changes(self):
        # The PR originally forked before the target branch acquired a new caller.
        self.github.merge_base = "e" * 40
        old = self.assess()
        self.publish()
        self.enterContext(patch("classifier.record._download", return_value=(old, WORKFLOW)))
        self.github.merge_base = BASE
        self.github.pr["head"]["sha"] = "d" * 40
        os.environ.update(HEAD_SHA="d" * 40, GITHUB_RUN_NUMBER="13", GITHUB_RUN_ID="456")
        new = self.assess(answer(public_api="breaking"))
        self.assertEqual((new["reuse"], new["reviewer_count"]), ("none", 2))

    def test_amendment_with_identical_patch_uses_fresh_scores_and_citations(self):
        # GIVEN: The previous assessment cites the original commit.
        original = answer(complexity=4)
        original["evidence"]["complexity"]["url"] = f"https://github.com/{REPO}/blob/{HEAD}/{PATH}"
        old = self.assess(original)
        self.publish()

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

    def test_reply_during_label_lookup_supersedes_the_assessment(self):
        self.assess()
        pages = self.github.pages

        def reply(endpoint, *args):
            if "/labels?" in endpoint:
                self.github.comments.append(comment(99, "Please check the public contract."))
            return pages(endpoint, *args)

        with patch.object(self.github, "pages", side_effect=reply):
            publisher.main()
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
        with patch.object(self.github, "write", return_value=[]), self.assertRaises(SystemExit):
            publisher.main()
        self.assertIn("Publication failed", self.summary.read_text())

    def test_report_precedes_label_writes_and_blocks_an_older_retry_after_failed_cleanup(self):
        # GIVEN: The first publisher records its run before adding the count label.
        first = self.assess(answer(complexity=4))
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
            _, previous = publisher.report(self.github, second["revision"])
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
        os.environ.update(later)
        self.path.write_text(json.dumps(second))
        self.assertIn("0 human reviewers required", self.publish())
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

        # THEN: It updates the report alone until someone changes the labels manually.
        self.assertNotIn("changed from", body)
        self.assertEqual(self.github.writes, [("PATCH", f"repos/{REPO}/issues/comments/100")])

        # WHEN: A maintainer replaces the correct label with two conflicting counts.
        self.github.labels = {"unrelated", "human-reviewers: 1", "human-reviewers: 2"}
        self.publish()

        # THEN: The publisher restores exactly the assessed count.
        self.assertEqual(self.github.labels, {"unrelated", "human-reviewers: 0"})

    def test_timeout_and_publication_failure_are_reported_without_raw_evidence(self):
        self.model.side_effect = subprocess.TimeoutExpired(["claude"], 300, output=b"raw payload")
        self.assertEqual(self.assess()["status"], "unavailable")
        self.assertIn("timed out", self.publish())
        with patch.object(self.github, "write", side_effect=RuntimeError("raw payload")), \
                self.assertRaises(SystemExit):
            publisher.main()
        self.assertIn("Publication failed", self.summary.read_text())
        self.assertNotIn("raw payload", self.summary.read_text())


class WorkflowTest(unittest.TestCase):
    def setUp(self):
        path = Path(__file__).resolve().parents[2] / "workflows/ai-verdict.yml"
        self.jobs = yaml.safe_load(path.read_text())["jobs"]

    def classifier_step(self, job, module):
        step, = (step for step in self.jobs[job]["steps"]
                 if f"python3 -m classifier.{module}" in step.get("run", "").splitlines())
        return step

    def test_entry_points_import_with_only_the_standard_library(self):
        for job, module in (("classify", "assess"), ("publish_classification", "publish")):
            step = self.classifier_step(job, module)
            root = Path(__file__).resolve().parents[3]
            subprocess.run([sys.executable, "-ES", "-c", f"import classifier.{module}"],
                           cwd=root / step["working-directory"], check=True)

    def test_only_completed_verdict_paths_reach_classification(self):
        job = self.jobs["classify"]
        self.assertEqual(set(job["needs"]), {"authorize", "verify", "approve", "report"})
        self.assertEqual(" ".join(job["if"].split()), (
            "!cancelled() && needs.authorize.outputs.allowed == 'true' && "
            "needs.verify.result == 'success' && (needs.approve.result == 'success' || "
            "(needs.report.result == 'success' && needs.verify.outputs.withhold_body != ''))"))
        publish = self.jobs["publish_classification"]
        self.assertEqual(set(publish["needs"]), {"authorize", "verify", "classify"})
        self.assertEqual(" ".join(publish["if"].split()), (
            "!cancelled() && needs.classify.outputs.skip != 'true' && "
            "(needs.classify.result == 'success' || needs.classify.result == 'failure')"))
        self.assertEqual(publish["concurrency"], {
            "group": "ai-verdict-classification-${{ needs.authorize.outputs.pr_number }}",
            "queue": "max",
        })

    def test_isolated_permissions(self):
        classify, publish = self.jobs["classify"], self.jobs["publish_classification"]
        for job, access in ((classify, "read"), (publish, "write")):
            self.assertTrue(job["continue-on-error"])
            self.assertEqual(job["permissions"], {
                "contents": "read", "actions": "read", "pull-requests": access})
            self.assertNotIn("environment", job)
            for step in job["steps"]:
                if "uses" in step:
                    self.assertRegex(step["uses"], "@[0-9a-f]{40}$")
                if "actions/checkout" in step.get("uses", ""):
                    self.assertEqual(step["with"]["ref"], "${{ github.sha }}")
                    self.assertFalse(step["with"]["persist-credentials"])
        self.assertIn("secrets.LLM_API_KEY", json.dumps(classify))
        self.assertIn("egress-policy", json.dumps(classify))
        self.assertNotIn("secrets.", json.dumps(publish))

    def test_classifier_steps_share_the_verified_revision_and_attempt_specific_artifact(self):
        # GIVEN: Assessment and publication run in separate jobs.
        classify, publish = self.jobs["classify"], self.jobs["publish_classification"]
        upload = next(s for s in classify["steps"] if "upload-artifact" in s.get("uses", ""))
        download = next(s for s in publish["steps"] if s.get("id") == "download")

        # WHEN: Actions passes inputs to the two Python processes.
        assess_env = self.classifier_step("classify", "assess")["env"]
        publish_env = self.classifier_step("publish_classification", "publish")["env"]

        # THEN: Both processes receive the same verified revision and model.
        for env in (assess_env, publish_env):
            self.assertEqual(env["PR_NUMBER"], "${{ needs.authorize.outputs.pr_number }}")
            self.assertEqual(env["HEAD_SHA"], "${{ needs.verify.outputs.head_sha }}")
            self.assertEqual(env["BASE_SHA"], "${{ needs.verify.outputs.base_sha }}")
            self.assertEqual(env["MODEL"], "${{ vars.MODEL }}")
        self.assertEqual(assess_env["VERDICT"],
                         "${{ needs.approve.result == 'success' && 'approved' || 'withheld' }}")
        self.assertEqual(assess_env["DEFAULT_BRANCH"],
                         "${{ github.event.repository.default_branch }}")

        # THEN: Publication reads the assessment from the attempt that produced it.
        self.assertEqual(assess_env["ASSESSMENT_PATH"], upload["with"]["path"])
        self.assertTrue(upload["with"]["path"].endswith("/assessment.json"))
        self.assertEqual(publish_env["DOWNLOAD"], "${{ steps.download.outcome }}")
        self.assertEqual(publish_env["ASSESSMENT_PATH"],
                         download["with"]["path"] + "/assessment.json")
        self.assertEqual(upload["with"]["name"], download["with"]["name"])
        self.assertEqual(classify["outputs"]["attempt"], "${{ github.run_attempt }}")
        self.assertEqual(classify["env"]["ASSESSMENT_ATTEMPT"], "${{ github.run_attempt }}")
        self.assertEqual(publish["env"]["ASSESSMENT_ATTEMPT"],
                         "${{ needs.classify.outputs.attempt || github.run_attempt }}")
        self.assertEqual(upload["with"]["name"],
                         "classification-pr-${{ needs.authorize.outputs.pr_number }}"
                         "-${{ github.run_id }}-${{ env.ASSESSMENT_ATTEMPT }}")
        self.assertTrue(download["continue-on-error"])
        self.assertNotIn("run-id", download["with"])
