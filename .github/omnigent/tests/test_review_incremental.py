"""Check incremental review decisions and baseline publication without live services.

Fixtures model GitHub PR metadata, GraphQL bot history and comparison responses with fixed commit
IDs. An injected comparison records requests, so assertions check both the selected patch and
which ancestry/diff lookups occurred. Mutated fixtures cover missing or untrusted baselines,
changed bases, rebases, incomplete ancestry and broad or contract-changing updates; uncertainty
must select the complete patch.

The in-memory GitHub publisher checks that only complete, validated reviews advance a baseline
and that PR text and previous-head deletions stay in Conversation. Workflow checks
exercise command parsing and task construction using synthetic inputs. These regressions verify
selection and delivery contracts, not model review quality or live GitHub behavior.

Run from the repository root: python3.12 -m unittest discover -s .github/omnigent/tests
"""

from __future__ import annotations

import copy
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1]))
from review_incremental import (
    latest_reviewed_revision,
    publication_findings,
    revision_marker,
    select_review_diff,
    stamp_complete_review,
)
from review_publish import BOT_MARKER, strip_review_body
from test_finding_publication import FakeGitHub, finding, publish

BASE, OLD, HEAD = "a" * 40, "b" * 40, "c" * 40


def history(*, login="github-actions", author_type="Bot", marker=True, commit=OLD):
    return {
        "data": {
            "repository": {
                "pullRequest": {
                    "reviews": {
                        "nodes": [
                            {
                                "author": {"login": login, "__typename": author_type},
                                "body": BOT_MARKER
                                + (revision_marker(BASE, OLD) if marker else "legacy review"),
                                "submittedAt": "2026-11-13T01:00:00Z",
                                "commit": {"oid": commit},
                            }
                        ]
                    }
                }
            }
        }
    }


class IncrementalReviewTest(unittest.TestCase):
    def setUp(self):
        self.metadata = {
            "base": {"sha": BASE, "repo": {"full_name": "delta-io/delta-kernel-rs"}},
            "head": {"sha": HEAD},
        }
        self.comparison = {
            "status": "ahead",
            "merge_base_commit": {"sha": OLD},
            "base_commit": {"sha": OLD},
            "files": [{"filename": "a.rs"}],
            "total_commits": 1,
            "commits": [{"parents": [{"sha": OLD}]}],
        }
        self.calls = []

    def compare(self, repository, base, head, diff):
        self.calls.append((repository, base, head, diff))
        return "incremental diff" if diff else self.comparison

    def select(self, document=None):
        return select_review_diff(
            metadata=self.metadata,
            history=history() if document is None else document,
            full_diff="complete PR diff",
            compare=self.compare,
        )

    def assertFull(self, document=None):
        selection = self.select(document)
        self.assertEqual(selection.diff, "complete PR diff")
        self.assertEqual(selection.mode, "full")
        self.assertIsNone(selection.files)
        self.assertIn("Full PR review", selection.scope)
        return selection

    def test_verified_ancestor_uses_incremental_range(self):
        selection = self.select()
        self.assertEqual(selection.mode, "incremental")
        self.assertEqual(selection.diff, "incremental diff")
        self.assertEqual(selection.files, self.comparison["files"])
        self.assertIn(OLD + ".." + HEAD, selection.scope)
        self.assertEqual([c[1:] for c in self.calls], [(OLD, HEAD, False), (OLD, HEAD, True)])

    def test_same_head_reviews_description_without_comparison(self):
        self.metadata["head"]["sha"] = OLD
        selection = self.select()
        self.assertEqual(selection.diff, "")
        self.assertEqual(selection.mode, "metadata_only")
        self.assertIn("description", selection.scope)
        self.assertEqual(self.calls, [])

    def test_empty_update_on_new_head_still_requires_code_review(self):
        self.comparison["files"] = []
        self.compare = lambda *args: "" if args[-1] else self.comparison
        self.assertEqual(self.select().mode, "incremental")

    def test_declaration_matches_in_small_updates(self):
        for path, line in (("README.md", "+Note: small"), ("code.rs", "-Self::run();")):
            with self.subTest(path=path):
                self.comparison["files"] = [{"filename": path}]
                self.compare = lambda *args: line if args[-1] else self.comparison
                self.assertEqual(self.select().reason, "rust_declaration")

    def test_base_change_requires_full_review(self):
        self.metadata["base"]["sha"] = "d" * 40
        self.assertFull()
        self.assertEqual(self.calls, [])

    def test_untrusted_or_legacy_baselines_require_full_review(self):
        for document in (
            {},
            history(login="another-bot"),
            history(author_type="User"),
            history(marker=False),
            history(commit=HEAD),
        ):
            with self.subTest(document=document):
                self.assertFull(document)
        self.assertEqual(self.calls, [])

    def test_newest_incomplete_review_does_not_reuse_older_baseline(self):
        document = history()
        nodes = document["data"]["repository"]["pullRequest"]["reviews"]["nodes"]
        newest = copy.deepcopy(nodes[0])
        newest.update(body=BOT_MARKER + "legacy review", submittedAt="2026-11-13T02:00:00Z")
        nodes.append(newest)
        self.assertFull(document)

    def test_ambiguous_marker_requires_full_review(self):
        document = history()
        node = document["data"]["repository"]["pullRequest"]["reviews"]["nodes"][0]
        node["body"] += revision_marker(BASE, HEAD)
        self.assertIsNone(latest_reviewed_revision(document))

    def test_rebase_and_malformed_comparisons_require_full_review(self):
        for update, reason in (
            ({"status": "diverged"}, "unverified_ancestry"),
            ({"merge_base_commit": {"sha": BASE}}, "unverified_ancestry"),
            ({"merge_base_commit": None}, "unverified_ancestry"),
            ({"base_commit": "bad"}, "comparison_unavailable"),
            ({"files": None}, "incomplete_files"),
            ({"files": [{}] * 300}, "incomplete_files"),
            ({"files": [{}] * 101}, "missing_metadata"),
            ({"files": [{"status": "modified"}]}, "missing_metadata"),
        ):
            with self.subTest(update=update):
                previous = self.comparison.copy()
                self.comparison.update(update)
                self.assertEqual(self.assertFull().reason, reason)
                self.comparison = previous

    def test_api_failure_and_empty_diff_require_full_review(self):
        def unavailable(*args):
            raise OSError("unavailable")

        self.compare = unavailable
        self.assertEqual(self.assertFull().reason, "comparison_unavailable")
        self.compare = lambda *args: "" if args[-1] else self.comparison
        self.assertEqual(self.assertFull().reason, "missing_diff")

    def test_previous_head_deleted_lines_cannot_be_published_inline(self):
        findings = [{"id": "Blocker1", "side": "LEFT"}, {"id": "Blocker2", "side": "RIGHT"}]
        converted = publication_findings(findings, "incremental")
        self.assertEqual(len(converted), 2)
        self.assertEqual(converted[0], {
            "id": "Blocker1", "path": None, "line": None, "side": None,
        })
        self.assertEqual(converted[1], findings[1])
        github = FakeGitHub()
        record = publish(github, publication_findings([{**finding(), "side": "LEFT"}], "incremental"))
        self.assertTrue(record["complete"], record["errors"])
        self.assertEqual(record["findings"][0]["placement"], "conversation")
        self.assertIn("A retained claim.", github.issues[1]["body"])
        self.assertEqual(publication_findings(findings, "full"), findings)

    def test_pr_text_findings_stay_in_conversation_even_on_changed_lines(self):
        # Both placement patches replace file.rs:1, so either side would accept an inline comment.
        for side in ("LEFT", "RIGHT"):
            with self.subTest(side=side):
                github = FakeGitHub()
                findings = publication_findings([{**finding(), "side": side}], "metadata_only")
                record = publish(github, findings)
                self.assertTrue(record["complete"], record["errors"])
                self.assertEqual(record["findings"][0]["placement"], "conversation")
                self.assertFalse(github.inline)

    def test_workflow_marker_does_not_change_duplicate_body(self):
        body = BOT_MARKER + "\nReview text\n\n" + revision_marker(BASE, HEAD)
        self.assertEqual(strip_review_body(body), "Review text")

    def test_major_rework_requires_full_review(self):
        from review_incremental import major_change_reason

        for files, diff, reason in [
            ([{"filename": "Cargo.toml"}], "+dependency = '2'", "structural_change"),
            ([{"filename": "kernel/api.rs"}], "+pub fn changed() {}", "rust_declaration"),
            ([{"filename": "kernel/api.rs"}], "+    value: Option<i64>,", "rust_declaration"),
            ([{"filename": "kernel/api.rs"}], "+) -> Result<i64> {", "rust_declaration"),
            ([{"filename": "kernel/api.rs", "status": "renamed"}], "+code", "structural_change"),
            ([{"filename": "a.rs"}], "\n".join(["+changed"] * 201), "line_limit"),
            ([{"filename": f"{i}.rs"} for i in range(21)], "+code", "file_limit"),
        ]:
            with self.subTest(files=files):
                self.assertEqual(major_change_reason(files, diff), reason)
        self.assertIsNone(major_change_reason([{"filename": "a.rs"}], "+    return Err(error);"))
        self.compare = lambda *args: "+pub fn changed() {}" if args[-1] else self.comparison
        self.assertFull()

    def test_explicit_full_review_overrides_even_unchanged_head(self):
        self.metadata["head"]["sha"] = OLD
        selection = select_review_diff(
            metadata=self.metadata,
            history=history(),
            full_diff="whole PR",
            force_full=True,
            compare=self.compare,
        )
        self.assertEqual(selection.diff, "whole PR")
        self.assertEqual(selection.mode, "full")
        self.assertIn("explicit", selection.scope)
        self.assertEqual(self.calls, [])

    def test_clean_main_comments_advance_baseline_for_each_revision(self):
        github = FakeGitHub()
        current = "No blocking issues\n" + revision_marker(BASE, HEAD)
        for commit in (OLD, HEAD):
            record = publish(github, [], review=current.replace(HEAD, commit), head_sha=commit)
            self.assertTrue(record["complete"], record["errors"])
            self.assertEqual(latest_reviewed_revision(self.published_history(github)), (BASE, commit))

    def published_history(self, github):
        return {"data": {"repository": {"pullRequest": {"comments": {"nodes": [
            {"body": item["body"], "author": {"login": "github-actions", "__typename": "Bot"},
             "createdAt": f"2026-11-13T01:00:{index:02d}Z"}
            for index, item in enumerate(github.issues)
        ]}}}}}

    def test_newer_incomplete_main_comment_blocks_older_baseline(self):
        github = FakeGitHub()
        publish(github, [], review="Clean\n" + revision_marker(BASE, OLD), head_sha=OLD)
        github.failures["Nit1"] = "ambiguous-missing"
        record = publish(github, [finding()], review="Clean\n" + revision_marker(BASE, HEAD),
                         head_sha=HEAD)
        self.assertFalse(record["complete"])
        self.assertNotIn("ai-review-revision", github.issues[-1]["body"])
        self.assertIsNone(latest_reviewed_revision(self.published_history(github)))

    def test_only_complete_matching_publication_can_establish_baseline(self):
        # GIVEN: publication may fail or carry a stamp for another commit.
        for failure, marker_head in (
            (None, HEAD),
            ("reject", HEAD),
            ("ambiguous-missing", HEAD),
            (None, OLD),
        ):
            with self.subTest(failure=failure, head=marker_head):
                github = FakeGitHub()
                if failure:
                    github.failures["Nit1"] = failure
                review = stamp_complete_review("Clean", BASE, marker_head)
                # WHEN: the publisher attempts to deliver the validated review's findings.
                publish(github, [finding()], review=review, head_sha=HEAD)
                # THEN: only confirmed delivery with a matching stamp establishes a baseline.
                expected = ((BASE, HEAD) if failure in (None, "reject")
                            and marker_head == HEAD else None)
                self.assertEqual(latest_reviewed_revision(self.published_history(github)), expected)

    def test_main_comment_requires_trusted_author_and_matching_head_metadata(self):
        github = FakeGitHub()
        publish(github, [], review="Clean\n" + revision_marker(BASE, HEAD), head_sha=HEAD)
        for change in ("author", "head", "ambiguous", "malformed"):
            with self.subTest(change=change):
                document = self.published_history(github)
                node = document["data"]["repository"]["pullRequest"]["comments"]["nodes"][0]
                if change == "author":
                    node["author"]["__typename"] = "User"
                elif change == "head":
                    node["body"] = node["body"].replace(json.dumps(HEAD), json.dumps(OLD))
                elif change == "ambiguous":
                    node["body"] += revision_marker(BASE, OLD)
                else:
                    node["body"] = node["body"].replace('"head_sha":', '"head_sha"')
                self.assertIsNone(latest_reviewed_revision(document))

    def test_effective_stack_base_controls_incremental_selection(self):
        self.metadata["base"]["sha"] = "d" * 40
        selection = select_review_diff(
            metadata=self.metadata, history=history(), full_diff="complete PR diff",
            review_base_sha=BASE, compare=self.compare,
        )
        self.assertEqual(selection.mode, "incremental")
        self.assertEqual(selection.diff, "incremental diff")
        self.assertEqual(self.metadata["base"]["sha"], "d" * 40)

    def test_workflow_passes_authorized_override_to_context_builder(self):
        import yaml

        document = yaml.safe_load(
            (Path(__file__).parents[2] / "workflows/ai-review.yml").read_text()
        )
        context_steps = [
            step
            for job in document["jobs"].values()
            for step in job.get("steps", [])
            if step.get("id") == "context"
        ]
        self.assertEqual(len(context_steps), 1)
        context = context_steps[0]
        self.assertEqual(
            context["env"]["FORCE_FULL_REVIEW"], "${{ needs.authorize.outputs.full_review }}"
        )
        self.assertIn('force_full=os.environ.get("FORCE_FULL_REVIEW") == "true"', context["run"])
        self.assertNotIn("description_context", context["run"])

    def test_review_command_options_match_documented_defaults_and_full_override(self):
        import yaml

        document = yaml.safe_load(
            (Path(__file__).parents[2] / "workflows/ai-review.yml").read_text()
        )
        trigger = next(step for step in document["jobs"]["authorize"]["steps"]
                       if step.get("id") == "trigger")
        for options, full in (
            ("", False), ("full", True), ("partial", None), ("inline full", None),
        ):
            with self.subTest(options=options), tempfile.TemporaryDirectory() as directory:
                output = Path(directory) / "output"
                result = subprocess.run(
                    ["bash", "-c", trigger["run"]], capture_output=True, text=True,
                    env={**os.environ, "ACTOR": "maintainer", "EVENT_NAME": "issue_comment",
                         "COMMENT_BODY": "/review " + options, "ISSUE_NUMBER": "1",
                         "GITHUB_OUTPUT": str(output)},
                )
                if full is None:
                    self.assertNotEqual(result.returncode, 0)
                    continue
                self.assertEqual(result.returncode, 0, result.stderr)
                parsed = dict(line.split("=", 1) for line in output.read_text().splitlines())
                self.assertEqual(parsed["full_review"], str(full).lower())

    def test_issue_comments_cannot_establish_review_baseline(self):
        document = history()
        pr = document["data"]["repository"]["pullRequest"]
        comment = pr["reviews"]["nodes"].pop()
        comment["createdAt"] = comment.pop("submittedAt")
        comment.pop("commit")
        pr["comments"] = {"nodes": [comment]}
        self.assertFull(document)

    def test_review_requires_matching_commit_metadata(self):
        document = history()
        document["data"]["repository"]["pullRequest"]["reviews"]["nodes"][0].pop("commit")
        self.assertFull(document)

    def test_merge_or_incomplete_commit_list_requires_full_review(self):
        for update in (
            {"commits": [{"parents": [{"sha": OLD}, {"sha": BASE}]}]},
            {"total_commits": 2},
            {"commits": None},
            {"commits": [{}]},
        ):
            with self.subTest(update=update):
                previous = self.comparison.copy()
                self.comparison.update(update)
                self.assertEqual(self.assertFull().reason, "nonlinear_history")
                self.comparison = previous

    def test_stamping_replaces_model_supplied_revision(self):
        # GIVEN: a review may contain revision markers supplied by the model.
        review = "## Blocking issues\n### Blocker1\nKeep this finding."
        for supplied in ("", revision_marker(BASE, OLD), revision_marker(BASE, OLD) * 2):
            with self.subTest(supplied=supplied):
                # WHEN: validation stamps the review with the actual reviewed revisions.
                stamped = stamp_complete_review(review + "\n" + supplied, BASE, HEAD)
                # THEN: the human-readable review and exactly one trusted stamp remain.
                self.assertEqual(stamped, review + "\n\n" + revision_marker(BASE, HEAD))

    def test_invalid_revision_is_rejected(self):
        with self.assertRaises(ValueError):
            revision_marker("main", HEAD)


if __name__ == "__main__":
    unittest.main()
