"""Check incremental review decisions and baseline publication without live services.

Fixtures model GitHub PR metadata, GraphQL bot history and comparison responses with fixed commit
IDs. An injected comparison records requests, so assertions check both the selected patch and
which ancestry/diff lookups occurred. Mutated fixtures cover missing or untrusted baselines,
changed merge bases, rebases, incomplete ancestry and broad or contract-changing updates.
Uncertainty must select the complete patch.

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
from unittest.mock import Mock

sys.path.insert(0, str(Path(__file__).parents[1]))
from review_incremental import (
    latest_reviewed_revision,
    metadata_fingerprint,
    publication_findings,
    review_has_no_severe_findings,
    revision_marker,
    select_review_diff,
)
from review_scope import review_merge_base
from review_publish import BOT_MARKER, strip_review_body
from test_finding_publication import FakeGitHub, complete_review, finding, publish, report

BASE, OLD, HEAD = "a" * 40, "b" * 40, "c" * 40


def patch_section(path, *changes):
    """Build one unified hunk with an unchanged context line on both sides."""
    old = 1 + sum(line.startswith("-") for line in changes)
    new = 1 + sum(line.startswith("+") for line in changes)
    return (
        f"diff --git a/{path} b/{path}\n--- a/{path}\n+++ b/{path}\n"
        f"@@ -1,{old} +1,{new} @@\n context\n" + "\n".join(changes) + "\n"
    )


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
            "files": [{"filename": "a.rs", "status": "modified"}],
            "total_commits": 1,
            "commits": [{"parents": [{"sha": OLD}]}],
        }
        self.diff = patch_section("a.rs", "+    return Err(error);")
        self.calls = []

    def compare(self, repository, base, head, diff):
        self.calls.append((repository, base, head, diff))
        return self.diff if diff else self.comparison

    def select(self, document=None, **kwargs):
        return select_review_diff(
            metadata=self.metadata,
            history=history() if document is None else document,
            full_diff="complete PR diff",
            compare=self.compare,
            **kwargs,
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
        self.assertEqual(selection.diff, self.diff)
        self.assertEqual(selection.reason, "eligible_update")
        self.assertEqual((selection.file_count, selection.line_count), (1, 1))
        self.assertEqual(selection.files, self.comparison["files"])
        self.assertIn(OLD + ".." + HEAD, selection.scope)
        self.assertEqual([c[1:] for c in self.calls], [(OLD, HEAD, False), (OLD, HEAD, True)])

    def test_same_head_reviews_description_without_comparison(self):
        self.metadata["head"]["sha"] = OLD
        selection = self.select()
        self.assertEqual(selection.diff, "")
        self.assertEqual(selection.mode, "metadata_only")
        self.assertEqual(selection.reason, "unchanged_revision")
        self.assertIn("description", selection.scope)
        self.assertEqual(self.calls, [])

    def test_same_head_and_matching_metadata_hash_shortcuts_review(self):
        # GIVEN: A real main comment published with metadata_hash via finding_publication.
        self.metadata["head"]["sha"] = OLD
        meta_hash = metadata_fingerprint("fix: title", "description")
        github = FakeGitHub()
        publish(github, [], assessment="Looks good.", review_base_sha=BASE,
                head_sha=OLD, metadata_hash=meta_hash)
        published_body = github.issues[0]["body"]

        def doc_with(body):
            return {
                "data": {"repository": {"pullRequest": {"comments": {"nodes": [{
                    "author": {"login": "github-actions", "__typename": "Bot"},
                    "createdAt": "2026-11-13T01:00:00Z",
                    "body": body,
                }]}}}}
            }

        # WHEN: select_review_diff runs on the same head with the same metadata_hash.
        selection = self.select(doc_with(published_body), metadata_hash=meta_hash)
        # THEN: It shortcuts with mode='unchanged' and records previous_clean=True.
        self.assertEqual(selection.mode, "unchanged")
        self.assertEqual(selection.reason, "unchanged_revision_and_metadata")
        self.assertEqual(selection.diff, "")
        self.assertTrue(selection.previous_clean)
        self.assertEqual(self.calls, [])

        # WHEN: Title/description changed, or a legacy baseline lacks metadata_hash, or force_full.
        # THEN: Changed/legacy fall back to metadata_only; force_full runs full.
        changed = metadata_fingerprint("fix: new title", "description")
        self.assertEqual(
            self.select(doc_with(published_body), metadata_hash=changed).mode, "metadata_only"
        )
        legacy_gh = FakeGitHub()
        publish(legacy_gh, [], assessment="Looks good.", review_base_sha=BASE, head_sha=OLD)
        self.assertEqual(
            self.select(doc_with(legacy_gh.issues[0]["body"]), metadata_hash=meta_hash).mode,
            "metadata_only",
        )
        self.assertEqual(
            self.select(doc_with(published_body), metadata_hash=meta_hash, force_full=True).mode,
            "full",
        )

        # WHEN: Only the target branch advances.
        self.set_moved_base("e" * 40, "e" * 40)
        selection = self.select(doc_with(published_body), metadata_hash=meta_hash)
        self.assertEqual(selection.mode, "unchanged")
        # THEN: Skip unchanged work and route text edits to metadata review.
        self.assertTrue(selection.previous_clean)
        self.assertEqual([c[1:] for c in self.calls], [
            (BASE, OLD, False), ("d" * 40, OLD, False),
        ])
        self.assertEqual(
            self.select(doc_with(published_body), metadata_hash=changed).mode, "metadata_only"
        )

    def test_review_has_no_severe_findings_checks_blockers_should_fixes_and_completeness(self):
        # GIVEN / WHEN / THEN: 0/0/0 and 0/0/N pass; Blockers, Should Fixes, incomplete/missing fail.
        for name, body, expected in (
                ("0/0/0", "**\U0001F6D1 0 Blockers · \U0001F527 0 Should Fix "
                          "· \U0001F4A1 0 Nits**", True),
                ("0/0/2 nits", "**\U0001F6D1 0 Blockers · \U0001F527 0 Should Fix "
                               "· \U0001F4A1 2 Nits**", True),
                ("1 blocker", "**\U0001F6D1 1 Blocker · \U0001F527 0 Should Fix "
                              "· \U0001F4A1 0 Nits**", False),
                ("1 should fix", "**\U0001F6D1 0 Blockers · \U0001F527 1 Should Fix "
                                 "· \U0001F4A1 0 Nits**", False),
                ("incomplete", "Publication incomplete: x\n"
                               "**\U0001F6D1 0 Blockers · \U0001F527 0 Should Fix "
                               "· \U0001F4A1 0 Nits**", False),
                ("counts unavailable", "Finding counts unavailable.", False),
                ("no headline", "No headline present.", False)):
            with self.subTest(name):
                self.assertEqual(review_has_no_severe_findings(body), expected)

    def test_empty_update_on_new_head_still_requires_code_review(self):
        self.comparison["files"] = []
        self.diff = ""
        selection = self.select()
        self.assertEqual(selection.mode, "incremental")
        self.assertEqual((selection.file_count, selection.line_count), (0, 0))

    def test_rust_declarations_and_ordinary_edits_on_either_side(self):
        # GIVEN: Each update adds or removes one line in a single file.
        for path, line, declaration in (
            ("README.md", "Note: updates are small.", None),
            (".github/workflows/ai-review.yml", "    name: Verify", None),
            (".github/omnigent/helper.py", "def helper():", None),
            ("README.md", "pub fn example() {}", None),
            ("code.rs", "    Self::do_work()?;", None),
            ("code.rs", "    Type::method();", None),
            ("code.rs", "    let x = 1;", None),
            ("code.rs", "    field: Option<T>,", "field_or_parameter"),
            ("code.rs", "    field: crate::types::Value,", "field_or_parameter"),
            ("code.rs", "    r#type: ::std::string::String,", "field_or_parameter"),
            ("code.rs", "    arg: &str,", "field_or_parameter"),
            ("code.rs", "    mut arg: crate::Input,", "field_or_parameter"),
            ("code.rs", "    -> crate::Output {", "return_type"),
            ("code.rs", ") -> Result<i64> {", "return_type"),
            ("code.rs", "    -> Result<i64>", "return_type"),
            ("code.rs", "pub fn changed() {}", "visibility"),
            ("code.rs", "    pub(crate) value: i64,", "visibility"),
            ("code.rs", "async fn helper() {}", "function"),
            ("code.rs", "trait Read {", "trait"),
            ("code.rs", "impl<T> Read for File<T> {", "implementation"),
            ("tests/read.rs", "fn private_helper() {}", "function"),
        ):
            for sign in ("+", "-"):
                with self.subTest(path=path, line=line, sign=sign):
                    self.comparison["files"] = [{"filename": path, "status": "modified"}]
                    self.diff = patch_section(path, sign + line)

                    # WHEN: Compare automatic selection with an explicit full request.
                    selection = self.select()
                    forced = self.select(force_full=True)

                    # THEN: Only real Rust declarations trigger automatic full review.
                    self.assertEqual(selection.mode, "full" if declaration else "incremental")
                    self.assertEqual(
                        selection.reason, "rust_declaration" if declaration else "eligible_update"
                    )
                    self.assertEqual(selection.declaration, declaration)
                    self.assertEqual((selection.file_count, selection.line_count), (1, 1))
                    self.assertEqual((forced.mode, forced.reason), ("full", "explicit_full"))
                    self.assertIsNone(forced.declaration)

    def test_mixed_files_context_and_missing_final_newlines(self):
        # GIVEN: A declaration in context and Markdown examples alongside a changed Rust call.
        self.comparison["files"] = [
            {"filename": path, "status": "modified"} for path in ("src/lib.rs", "README.md")
        ]
        rust = (
            "diff --git a/src/lib.rs b/src/lib.rs\n--- a/src/lib.rs\n+++ b/src/lib.rs\n"
            "@@ -1,2 +1,2 @@\n pub fn unchanged() {\n-    old();\n+    Self::work();\n"
            "@@ -50 +50 @@ fn context() {\n-old()\n\\ No newline at end of file\n"
            "+new()\n\\ No newline at end of file\n"
        )
        docs = patch_section("README.md", "-pub fn old() {}", "+Note: updated")

        # WHEN: Both file orders must keep the changed lines associated with their paths.
        for diff in (docs + rust, rust + docs):
            with self.subTest(first=diff.splitlines()[0]):
                self.diff = diff
                selection = self.select()

                # THEN: Only the changed lines count. The context cannot force full review.
                self.assertEqual(selection.reason, "eligible_update")
                self.assertEqual((selection.file_count, selection.line_count), (2, 6))

    def test_quoted_git_header_must_match_both_file_headers(self):
        # GIVEN: Git quotes the UTF-8 bytes in a path that also contains a space.
        self.comparison["files"] = [{"filename": "café file.rs", "status": "modified"}]
        old = r'"a/caf\303\251 file.rs"'
        new = r'"b/caf\303\251 file.rs"'
        self.diff = self.diff.replace("a/a.rs", old).replace("b/a.rs", new)

        # WHEN: Only the first line of the patch disagrees with the comparison.
        valid = self.select()
        self.diff = self.diff.replace(new, '"b/other file.rs"', 1)

        # THEN: An unambiguous path permits incremental review. A mismatch requires full review.
        self.assertEqual(valid.reason, "eligible_update")
        self.assertEqual(self.assertFull().reason, "ambiguous_diff")

    def test_declaration_in_later_rust_file_or_hunk_requires_full_review(self):
        # GIVEN: A small update starts with a call, followed by a declaration.
        first = patch_section("a.rs", "+work();")
        for paths, later, category in (
            (["a.rs", "b.rs"], patch_section("b.rs", "+pub fn added() {}"), "visibility"),
            (["a.rs"], "@@ -20,1 +21,0 @@\n-    field: Option<T>,\n", "field_or_parameter"),
        ):
            with self.subTest(category=category):
                self.comparison["files"] = [
                    {"filename": path, "status": "modified"} for path in paths
                ]
                self.diff = first + later

                # WHEN: The selector checks every changed Rust line.
                selection = self.assertFull()

                # THEN: The declaration alone forces full review below the size thresholds.
                self.assertEqual(selection.reason, "rust_declaration")
                self.assertEqual(selection.declaration, category)
                self.assertEqual(selection.line_count, 2)

    def test_new_test_function_still_requires_full_review(self):
        self.comparison["files"] = [{"filename": "tests/new.rs", "status": "added"}]
        self.diff = (
            "diff --git a/tests/new.rs b/tests/new.rs\nnew file mode 100644\n"
            "--- /dev/null\n+++ b/tests/new.rs\n@@ -0,0 +1,2 @@\n+#[test]\n+fn smoke() {}\n"
        )
        self.assertEqual(self.assertFull().declaration, "function")

    def set_moved_base(self, old_fork, new_fork):
        new_base = "d" * 40
        self.metadata["base"]["sha"] = new_base
        update = self.compare

        def compare(repository, base, head, diff):
            if base == OLD:
                return update(repository, base, head, diff)
            self.calls.append((repository, base, head, diff))
            return {
                "base_commit": {"sha": base},
                "merge_base_commit": {"sha": old_fork if base == BASE else new_fork},
            }

        self.compare = compare

    def test_unrelated_base_advance_keeps_incremental_update(self):
        # GIVEN: The target branch advanced without moving the fork.
        self.set_moved_base("e" * 40, "e" * 40)
        # WHEN: The PR adds a small linear update.
        selection = self.select()
        # THEN: Only the head-to-head patch goes to the reviewer.
        self.assertEqual(selection.mode, "incremental")
        self.assertEqual(selection.diff, self.diff)
        self.assertEqual([c[1:] for c in self.calls], [
            (BASE, OLD, False), ("d" * 40, HEAD, False),
            (OLD, HEAD, False), (OLD, HEAD, True),
        ])

        # WHEN: The patch changes a declaration or the history diverges.
        # THEN: The usual risk and ancestry checks still require full review.
        self.diff = patch_section("a.rs", "+fn changed() {}")
        self.assertEqual(self.assertFull().reason, "rust_declaration")
        self.comparison["status"] = "diverged"
        self.assertEqual(self.assertFull().reason, "unverified_ancestry")

    def test_changed_merge_base_requires_full_review(self):
        self.set_moved_base("e" * 40, "f" * 40)
        self.assertEqual(self.assertFull().reason, "merge_base_changed")
        self.assertEqual(len(self.calls), 2)

    def test_review_merge_base_verifies_comparison_and_requested_tip(self):
        # GIVEN: A valid fork alone does not prove which base GitHub compared.
        fork = "e" * 40
        valid = {"base_commit": {"sha": BASE}, "merge_base_commit": {"sha": fork}}
        self.assertEqual(review_merge_base(BASE, HEAD, Mock(return_value=valid)), fork)

        # WHEN: The response is malformed, mismatched, or unavailable.
        for response in (
            [], "invalid", {"merge_base_commit": valid["merge_base_commit"]},
            valid | {"base_commit": "invalid"}, valid | {"base_commit": {}},
            valid | {"base_commit": {"sha": OLD}},
        ):
            with self.subTest(response=response):
                # THEN: A review cannot be reused on this evidence.
                self.assertIsNone(review_merge_base(BASE, HEAD, Mock(return_value=response)))
        for error in (OSError(), ValueError(), subprocess.CalledProcessError(1, "gh")):
            with self.subTest(error=error):
                self.assertIsNone(review_merge_base(BASE, HEAD, Mock(side_effect=error)))

    def test_one_unverified_range_prevents_reuse(self):
        # GIVEN: One comparison is valid and the other has a missing fork or wrong tip.
        new_base = "d" * 40
        self.metadata["base"]["sha"] = new_base
        for bad_tip in (BASE, new_base):
            for invalid in ({"merge_base_commit": None}, {"base_commit": {"sha": OLD}}):
                with self.subTest(bad_tip=bad_tip, invalid=invalid):
                    def response(tip):
                        valid = {"base_commit": {"sha": tip}, "merge_base_commit": {"sha": OLD}}
                        return valid | invalid if tip == bad_tip else valid

                    # WHEN: The selector compares the two ranges.
                    self.compare = Mock(side_effect=[response(BASE), response(new_base)])
                    selection = self.assertFull()
                    # THEN: Report missing evidence before considering a head-to-head diff.
                    self.assertEqual(selection.reason, "comparison_unavailable")
                    self.assertEqual(self.compare.call_count, 2)

    def test_unverified_merge_base_requires_full_review(self):
        self.metadata["base"]["sha"] = "d" * 40
        for result in (None, {}, {"sha": "invalid"}, {"sha": None}):
            with self.subTest(result=result):
                self.compare = lambda repo, base, head, diff: {
                    "base_commit": {"sha": base}, "merge_base_commit": result,
                }
                self.assertEqual(self.assertFull().reason, "comparison_unavailable")

    def test_same_head_with_changed_merge_base_requires_full_review(self):
        self.metadata["head"]["sha"] = OLD
        self.set_moved_base("e" * 40, "f" * 40)
        self.assertEqual(self.assertFull().reason, "merge_base_changed")

    def test_untrusted_or_legacy_baselines_require_full_review(self):
        for document in (
            {},
            history(login="another-bot"),
            history(author_type="User"),
            history(marker=False),
            history(commit=HEAD),
        ):
            with self.subTest(document=document):
                self.assertEqual(self.assertFull(document).reason, "no_baseline")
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
            ({"files": [{"filename": "", "status": "modified"}]}, "missing_metadata"),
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
        findings = [dict(finding("Blocker1"), side="LEFT"), finding("Blocker2")]
        converted = publication_findings(findings, "incremental")
        self.assertEqual(converted[0], {
            **findings[0], "previous_location": ["file.rs", 1],
            "path": None, "line": None, "side": None,
        })
        self.assertEqual(converted[1], findings[1])
        github = FakeGitHub()
        record = publish(github, converted[:1])
        self.assertTrue(record["complete"], record["errors"])
        self.assertEqual(record["findings"][0]["placement"], "file")
        self.assertIn("A retained claim.", github.inline[0]["body"])
        self.assertEqual(publication_findings(findings, "full"), findings)

    def test_identical_deletions_keep_separate_locations_and_discussions(self):
        # GIVEN: Both deletions have the same claim and neither can use GitHub's PR base.
        github = FakeGitHub()
        entries = publication_findings([
            dict(finding("Blocker1", line=77), side="LEFT"),
            dict(finding("Blocker2", line=98), side="LEFT"),
        ], "incremental")

        # WHEN: Publish the same update twice.
        first = publish(github, entries)
        second = publish(github, entries)
        check = complete_review(report(entries))

        # THEN: Each location has its own discussion, reused on the second run.
        self.assertEqual(len(first["findings"]), 2)
        self.assertEqual(len(github.issues), 1)
        self.assertEqual(len(github.inline), 2)
        for i, line in enumerate((77, 98)):
            location = f"`file.rs:{line}` (previous reviewed head)"
            self.assertIn(location, check)
            self.assertIn(location, github.inline[i]["body"])
            self.assertEqual(second["findings"][i]["delivery"], "reused")
            self.assertEqual(second["findings"][i]["url"], first["findings"][i]["url"])

        # WHEN: A later review confirms the claim without a location.
        repeated = publish(github, [finding("Blocker1", line=None)], head_sha=HEAD)

        # THEN: Neither deleted line uniquely identifies the discussion to reuse.
        self.assertEqual(repeated["findings"][0]["delivery"], "new")
        self.assertNotIn(repeated["findings"][0]["url"], [f["url"] for f in first["findings"]])

    def test_unanchored_finding_reuses_a_unique_deletion_across_heads(self):
        # GIVEN: Other deletions share either the claim or its severity.
        github = FakeGitHub()
        deleted = publication_findings([
            dict(finding("ShouldFix1", line=77), side="LEFT"),
            dict(finding("Nit1", line=98), side="LEFT"),
            dict(finding("ShouldFix2", "A different claim.", line=99), side="LEFT"),
        ], "incremental")
        first = publish(github, deleted)

        # WHEN: A later patch no longer contains the deletion and the attribution changes.
        claim = finding("ShouldFix1", "A retained claim.\n\nRaised by: docs-reviewer", line=None)
        second = publish(
            github, [claim], head_sha=HEAD,
            run_url="https://github.com/example/project/actions/runs/2",
        )

        # THEN: The matching severity and canonical claim identify the original discussion.
        repeated = second["findings"][0]
        self.assertEqual(repeated["delivery"], "reused")
        self.assertEqual(repeated["url"], first["findings"][0]["url"])
        self.assertEqual(repeated["source_head_sha"], first["head_sha"])

    def test_deletion_reuse_requires_a_trusted_marked_discussion(self):
        # GIVEN: The original discussion loses its trusted author or identifying metadata.
        for change in ("author", "marker", "fingerprint", "id"):
            with self.subTest(change=change):
                github = FakeGitHub()
                entries = publication_findings([dict(finding(), side="LEFT")], "incremental")
                publish(github, entries)
                comment = github.inline[0]
                if change == "author":
                    comment["user"]["type"] = "User"
                elif change == "marker":
                    comment["body"] = comment["body"].removeprefix(BOT_MARKER)
                else:
                    comment["body"] = comment["body"].replace(f'"{change}"', '"unknown"')

                # WHEN: The same claim returns without a location.
                result = publish(github, [finding(line=None)], head_sha=HEAD)

                # THEN: The earlier comment cannot establish the destination.
                self.assertEqual(result["findings"][0]["delivery"], "new")

    def test_unanchored_claim_does_not_share_a_current_deletion_discussion(self):
        # GIVEN: A distinct unanchored claim and a deletion use the same wording.
        github = FakeGitHub()
        entries = publication_findings([
            dict(finding("Nit1", line=77), side="LEFT"), finding("Nit2", line=None),
        ], "incremental")
        first = publish(github, entries)

        # WHEN: Only the unanchored claim remains on the next head.
        second = publish(github, [finding(line=None)], head_sha=HEAD)

        # THEN: The two comments stay distinct and the exact match takes precedence.
        deleted, unanchored = first["findings"]
        self.assertNotEqual(deleted["url"], unanchored["url"])
        self.assertEqual(second["findings"][0]["url"], unanchored["url"])

    def test_pr_text_findings_use_file_threads_even_on_changed_lines(self):
        # Both placement patches replace file.rs:1, so either side would accept an inline comment.
        for side in ("LEFT", "RIGHT"):
            with self.subTest(side=side):
                github = FakeGitHub()
                findings = publication_findings([{**finding(), "side": side}], "metadata_only")
                record = publish(github, findings)
                self.assertTrue(record["complete"], record["errors"])
                self.assertEqual(record["findings"][0]["placement"], "file")
                self.assertEqual(github.inline[0]["subject_type"], "file")

    def test_workflow_marker_does_not_change_duplicate_body(self):
        body = BOT_MARKER + "\nReview text\n\n" + revision_marker(BASE, HEAD)
        self.assertEqual(strip_review_body(body), "Review text")

    def test_dependencies_wire_formats_moves_and_removals_require_full_review(self):
        for path in ("kernel/Cargo.toml", "Cargo.lock", "api/messages.proto"):
            with self.subTest(path=path):
                self.comparison["files"] = [{"filename": path, "status": "modified"}]
                self.diff = patch_section(path, "+dependency")
                self.assertEqual(self.assertFull().reason, "dependency_or_wire")
        self.comparison["files"] = [{
            "filename": "new.rs", "previous_filename": "old.rs", "status": "renamed",
        }]
        self.diff = (
            "diff --git a/old.rs b/new.rs\nsimilarity index 100%\n"
            "rename from old.rs\nrename to new.rs\n"
        )
        self.assertEqual(self.assertFull().reason, "move_or_deletion")
        self.comparison["files"] = [{"filename": "old.rs", "status": "removed"}]
        self.diff = (
            "diff --git a/old.rs b/old.rs\ndeleted file mode 100644\n"
            "--- a/old.rs\n+++ /dev/null\n@@ -1 +0,0 @@\n-fn removed() {}\n"
        )
        self.assertEqual(self.assertFull().reason, "move_or_deletion")

    def test_file_threshold_counts_the_whole_comparison(self):
        for count, reason in ((20, "eligible_update"), (21, "file_limit")):
            with self.subTest(count=count):
                paths = [f"src/file_{index}.rs" for index in range(count)]
                self.comparison["files"] = [
                    {"filename": path, "status": "modified", "changes": 1} for path in paths
                ]
                self.diff = "".join(patch_section(path, "+work();") for path in paths)
                selection = self.select()
                self.assertEqual((selection.file_count, selection.line_count), (count, count))
                self.assertEqual(selection.reason, reason)
                self.assertEqual(selection.mode, "incremental" if count == 20 else "full")

    def test_line_threshold_counts_additions_and_removals_across_file_types(self):
        # GIVEN: Header-like hunk content counts as changed text, unlike actual file headers.
        self.comparison["files"] = [
            {"filename": path, "status": "modified"} for path in ("README.md", "code.rs")
        ]
        docs = patch_section("README.md", *(["--- old"] * 125 + ["+++ new"] * 125))
        rust = ["-old();"] * 125 + ["+new();"] * 125

        # WHEN: An extra declaration exceeds the limit by one line.
        self.diff = docs + patch_section("code.rs", *rust)
        boundary = self.select()
        self.diff = docs + patch_section("code.rs", *rust, "+fn another() {}")
        over = self.assertFull()

        # THEN: The limit is inclusive and wins over a later declaration check.
        self.assertEqual((boundary.reason, boundary.line_count), ("eligible_update", 500))
        self.assertEqual((over.reason, over.line_count), ("line_limit", 501))

    def test_ambiguous_sections_or_malformed_hunks_require_full_review(self):
        valid = self.diff
        for diff in (
            "+missing section\n",
            patch_section("other.rs", "+work();"),
            valid.replace("+++ b/a.rs", "+++ b/README.md"),
            valid.replace("diff --git a/a.rs b/a.rs", "diff --git a/b.rs b/b.rs"),
            valid.replace("--- a/a.rs\n", ""),
            valid.replace("@@ -1,1 +1,2 @@", "@@ malformed @@"),
            valid.replace("+1,2 @@", "+1,3 @@"),
            valid.replace("@@ -1", "+fn outside_hunk() {}\n@@ -1"),
            valid.replace("@@ -1", "+pub fn hidden() {}\n--- a/a.rs\n+++ b/a.rs\n@@ -1"),
            valid + "+extra line\n",
            valid + valid,
            valid + patch_section("unexpected.md", "+Note: extra"),
            "diff --git a/a.rs b/a.rs\nBinary files a/a.rs and b/a.rs differ\n",
        ):
            with self.subTest(diff=diff):
                self.diff = diff
                self.assertEqual(self.assertFull().reason, "ambiguous_diff")

    def test_comparison_files_must_match_the_patch_sections_and_change_counts(self):
        changed = {"filename": "a.rs", "status": "modified", "changes": 1}
        for files in (
            [],
            [changed, changed],
            [changed, {**changed, "filename": "missing.rs"}],
            [{**changed, "changes": 2}],
            [{**changed, "changes": True}],
            [{**changed, "additions": 1.0}],
            [{**changed, "deletions": False}],
            [{**changed, "status": "added"}],
            [{"filename": "a.rs"}],
        ):
            with self.subTest(files=files):
                self.comparison["files"] = files
                self.assertEqual(self.assertFull().reason, "ambiguous_diff")

    def test_supplied_counts_must_match_each_side_of_the_patch(self):
        self.diff = patch_section("a.rs", "-old();", "+new();")
        for counts, reason in (
            ({}, "eligible_update"),
            ({"changes": 2, "additions": 1, "deletions": 1}, "eligible_update"),
            ({"deletions": 1}, "eligible_update"),
            ({"additions": 2}, "ambiguous_diff"),
            ({"deletions": 0}, "ambiguous_diff"),
            ({"changes": 2, "additions": 2, "deletions": 0}, "ambiguous_diff"),
        ):
            with self.subTest(counts=counts):
                self.comparison["files"] = [dict(filename="a.rs", status="modified", **counts)]
                self.assertEqual(self.select().reason, reason)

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
        self.assertEqual(selection.reason, "explicit_full")
        self.assertIn("explicit", selection.scope)
        self.assertEqual(self.calls, [])

    def test_clean_main_comments_advance_baseline_for_each_revision(self):
        github = FakeGitHub()
        for commit in (OLD, HEAD):
            record = publish(github, [], review_base_sha=BASE, head_sha=commit)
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
        publish(github, [], review_base_sha=BASE, head_sha=OLD)
        github.failures["Nit1"] = "ambiguous-missing"
        record = publish(github, [finding()], review_base_sha=BASE,
                         head_sha=HEAD)
        self.assertFalse(record["complete"])
        self.assertNotIn("ai-review-revision", github.issues[-1]["body"])
        self.assertIsNone(latest_reviewed_revision(self.published_history(github)))

    def test_only_complete_matching_publication_can_establish_baseline(self):
        for failure in (None, "reject", "ambiguous-missing"):
            with self.subTest(failure=failure):
                github = FakeGitHub()
                if failure:
                    github.failures["Nit1"] = failure
                publish(github, [finding()], review_base_sha=BASE, head_sha=HEAD)
                expected = (BASE, HEAD) if failure in (None, "reject") else None
                self.assertEqual(latest_reviewed_revision(self.published_history(github)), expected)

    def test_main_comment_requires_trusted_author_and_matching_head_metadata(self):
        github = FakeGitHub()
        publish(github, [], review_base_sha=BASE, head_sha=HEAD)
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
        self.assertEqual(selection.diff, self.diff)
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

    def test_invalid_revision_is_rejected(self):
        with self.assertRaises(ValueError):
            revision_marker("main", HEAD)


if __name__ == "__main__":
    unittest.main()
