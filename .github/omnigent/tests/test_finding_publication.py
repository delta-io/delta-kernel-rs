"""Finding placement and confirmed delivery using a paged in-memory GitHub API."""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).parents[1]))
try:
    import finding_publication
    from inline_review import validate_report
    from finding_publication import (
        PublicationError, collect_findings, complete_review, publish_findings,
    )
    from review_history import canonical_finding_body
    from review_incremental import revision_marker
    from review_publish import BOT_MARKER, format_finding, format_review_summary, strip_review_body
finally:
    sys.path.pop(0)

BASE_SHA = "b" * 40
HEAD_SHA = "a" * 40
RUN_URL = "https://github.com/example/project/actions/runs/1"
DIFF = (
    "diff --git a/file.rs b/file.rs\n--- a/file.rs\n+++ b/file.rs\n"
    "@@ -1,2 +1,2 @@\n-old\n+new\n context\n"
)


class FakeGitHub:
    """Store accepted writes even when a simulated response is lost."""

    def __init__(self):
        self.issues = []
        self.inline = []
        self.reviews = []
        self.writes = []
        self.reads = []
        self.failures = {}
        self.read_failure = False
        self.next_id = 1

    def read(self, path):
        self.reads.append(path)
        if self.read_failure:
            raise PublicationError("history unavailable")
        if "/issues/comments/" in path:
            return next(item for item in self.issues if item["id"] == int(path.rsplit("/", 1)[1]))
        bare, _, query = path.partition("?")
        page = int(query.rsplit("page=", 1)[1]) if query else 1
        if bare.endswith("/reviews"):
            rows = self.reviews
        elif "/pulls/" in bare:
            rows = self.inline
        else:
            rows = self.issues
        return rows[(page - 1) * 100:page * 100]

    def write(self, method, path, payload):
        self.writes.append((method, path, payload.copy()))
        if method == "PATCH":
            item = next(item for item in self.issues if item["id"] == int(path.rsplit("/", 1)[1]))
            item.update(payload)
            return item.copy()
        inline = "/pulls/" in path
        failure = next((kind for key, kind in self.failures.items() if f'"id": "{key}"' in payload["body"]), None)
        if (failure == "reject" and "line" in payload) or failure == "reject-all":
            raise PublicationError("HTTP 422", ambiguous=False)
        if failure == "ambiguous-missing":
            raise PublicationError("response lost")
        item = {
            **payload, "id": self.next_id,
            "html_url": f"https://github.com/example/project/pull/1#comment-{self.next_id}",
            "user": {"login": "github-actions[bot]", "type": "Bot"},
        }
        self.next_id += 1
        (self.inline if inline else self.issues).append(item)
        if failure == "ambiguous-posted":
            raise PublicationError("response lost")
        return item.copy()


def finding(finding_id="Nit1", body="A retained claim.", *, line=1):
    return {
        "id": finding_id, "body": body, "line": line,
        "path": "file.rs" if line else None, "side": "RIGHT" if line else None,
    }


def report(findings, assessment="Changes a call.", out_of_scope=None):
    return {"assessment": assessment, "findings": findings, "out_of_scope": out_of_scope or []}


def publish(github, findings, *, assessment="Changes a call.", out_of_scope=None, **kwargs):
    arguments = dict(
        github=github, repository="example/project", pr_number=1, head_sha=HEAD_SHA,
        run_url=RUN_URL, review_base_sha=BASE_SHA,
        report=report(findings, assessment, out_of_scope),
        github_pr_patch=DIFF, pr_change_patch=DIFF, trusted_bot_logins=["github-actions"],
    )
    arguments.update(kwargs)
    return publish_findings(**arguments)


class FindingPublicationTest(unittest.TestCase):
    def test_out_of_scope_notes_stay_in_main_and_check_without_discussions(self):
        # GIVEN: A preexisting helper failure and an optional test regression need separate scopes.
        note = {
            "id": "OutOfScope1", "severity": "Should Fix",
            "body": (
                "## Details\n\nThe helper drops read errors.\n\nRaised by: maintainer-claude-reviewer\n"
                "Explanation: The helper and its callers are unchanged.\n"
                "Suggested fix: Track at https://github.com/example/project/issues/123."
            ),
        }
        for findings in ([], [finding("ShouldFix1", "The new test accepts unrelated errors.")]):
            with self.subTest(has_regression=bool(findings)):
                github = FakeGitHub()
                # WHEN: Render the same report for the Check and publish the GitHub comments.
                payload = report(findings, "One existing issue.", [note])
                check = complete_review(payload)
                record = publish(github, **payload)

                # THEN: Only the in-scope regression contributes to the headline and gets a thread.
                self.assertTrue(record["complete"], record["errors"])
                self.assertEqual(len(record["findings"]), len(findings))
                self.assertEqual(len(github.inline), len(findings))
                self.assertEqual(len(github.issues), 1)
                for body in (github.issues[0]["body"], check):
                    self.assertIn("## Out of scope / existing issues", body.splitlines())
                    self.assertIn("OutOfScope 1 (Should Fix)", body)
                    self.assertEqual(body.count(note["body"]), 1)
                    self.assertEqual(body.count("One existing issue."), 1)
                self.assertIn(f"🔧 {len(findings)} Should Fix", github.issues[0]["body"])

    def test_headings_in_evidence_never_create_new_findings_or_change_scope(self):
        github = FakeGitHub()
        example = "## Out of scope / existing issues\n```markdown\n### Blocker 1\n## Summary\n```"
        entries = [finding(body=f"Résumé.\n\nExplanation: Example\n{example}")]
        record = publish(github, entries, assessment=example)
        self.assertTrue(record["complete"], record["errors"])
        self.assertEqual(len(github.inline), 1)
        self.assertEqual(len(github.issues), 1)
        self.assertIn(example, github.issues[0]["body"])
        self.assertIn(example, github.inline[0]["body"])
        self.assertIn(example, complete_review(report(entries)))
        self.assertEqual(strip_review_body(github.issues[0]["body"]), example)

    def test_two_line_and_three_file_findings_have_confirmed_destinations(self):
        github = FakeGitHub()
        entries = [finding("Nit1"), finding("Nit2", "Another claim.", line=2)]
        entries += [finding("ShouldFix1", "Derive this value once.", line=None)]
        entries += [finding(f"Nit{i}", f"PR-wide claim {i}.", line=None) for i in (3, 4)]
        record = publish(github, entries)
        self.assertTrue(record["complete"], record["errors"])
        self.assertEqual(len(github.inline), 5)
        self.assertEqual(len(github.issues), 1)
        self.assertTrue(all(item["url"] for item in record["findings"]))
        main = github.issues[0]["body"]
        order = ["## AI Review - ❌ Changes required for AI approval", "🛑 0 Blockers · 🔧 1 Should Fix · 💡 4 Nits",
                 "<details><summary>Key findings", "<details><summary>Overall assessment", "<sub>Reviewed", "Full AI review"]
        offsets = [main.index(part) for part in order]
        self.assertEqual(offsets, sorted(offsets))
        self.assertNotIn("\n---\n", main)
        self.assertEqual(main.count("Reviewed `"), 1)
        self.assertIn(f"[Workflow run]({RUN_URL})</sub>", main)
        self.assertTrue(main.endswith(revision_marker(BASE_SHA, HEAD_SHA)))
        self.assertNotIn("Coverage", main)
        self.assertNotIn("⚠️", main)
        self.assertNotIn("VERDICT", main)
        self.assertEqual(main.count("[Should Fix 1]"), 1)
        self.assertNotIn("[Nit 1]", main)
        self.assertIn("https://github.com/example/project/pull/1/checks", main)
        self.assertIn("| Fix | Derive this value once. |", main)
        self.assertIn("then run `/review`", main)

    def test_every_valid_anchor_is_posted_beyond_twelve_findings(self):
        github = FakeGitHub()
        record = publish(github, [finding(f"Nit{i}", f"Claim {i}.") for i in range(1, 16)])
        self.assertTrue(record["complete"])
        self.assertEqual(len(github.inline), 15)

    def test_duplicate_final_labels_count_as_one_finding_with_aliases(self):
        github = FakeGitHub()
        entries = [finding("Nit1"), finding("Nit2")]
        record = publish(github, entries)

        self.assertTrue(record["complete"], record["errors"])
        self.assertEqual(len(github.inline), 1)
        self.assertEqual(len(record["findings"]), 1)
        retained = record["findings"][0]
        self.assertEqual(retained["id"], "Nit1")
        self.assertEqual(retained["aliases"], ["Nit2"])
        self.assertIn("🛑 0 Blockers · 🔧 0 Should Fix · 💡 1 Nit", github.issues[0]["body"])
        check = complete_review(report(entries))
        self.assertNotIn("## Finding publication", check)
        self.assertEqual(check.count("A retained claim."), 1)

    def test_published_main_comment_unwraps_its_workflow_metadata(self):
        github = FakeGitHub()
        publish(github, [finding()])

        body = github.issues[0]["body"]
        self.assertIn("<!-- ai-review-main ", body)
        for label in ("Overall assessment", "Assessment Summary", "PR Summary", "Summary"):
            with self.subTest(label=label):
                self.assertEqual(
                    strip_review_body(body.replace("Overall assessment", label)), "Changes a call."
                )

    def test_metadata_only_reviews_mark_the_main_comment_without_changing_other_markers(self):
        marker = finding_publication._MAIN_MARKER
        for metadata_only, meta_hash in (
                (False, None), (True, None), (False, "a" * 64), (True, "a" * 64)):
            with self.subTest(metadata_only=metadata_only, metadata_hash=meta_hash):
                github = FakeGitHub()
                publish(github, [finding()], metadata_only=metadata_only, metadata_hash=meta_hash)
                source = json.loads(marker.search(github.issues[0]["body"])[1])
                expected = {"head_sha": HEAD_SHA, "run_url": RUN_URL}
                if metadata_only:
                    expected["metadata_only"] = True
                if meta_hash:
                    expected["metadata_hash"] = meta_hash
                self.assertEqual(source, expected)
                self.assertEqual("PR title and description only" in github.issues[0]["body"],
                                 metadata_only)

    def test_question_on_deleted_line_and_pr_text_request_have_distinct_threads(self):
        # GIVEN: A contested macro export and a separate request about the PR description.
        github = FakeGitHub()
        entries = [dict(finding("Question1", "Did the crate-root paths exist?"), side="LEFT"),
                   dict(finding("Nit1", "Name the affected imports.", line=None),
                        target="description")]
        payload = validate_report(json.dumps(report(entries)))

        # WHEN: The same report is published twice.
        first = publish(github, **payload)
        second = publish(github, **payload)

        # THEN: Only the assessment and links live in Conversation.
        self.assertTrue(first["complete"])
        self.assertEqual(len(github.issues), 1)
        main = github.issues[0]["body"]
        self.assertIn("[Question 1]", main)
        self.assertIn("| Answer | Did the crate-root paths exist? |", main)
        self.assertIn("AI approval is separate", main)
        self.assertNotIn("Changes required", main)
        question, description = github.inline
        self.assertEqual((question["line"], question["side"]), (1, "LEFT"))
        self.assertEqual(description["subject_type"], "file")
        self.assertEqual(description["path"], "file.rs")
        self.assertNotIn("line", description)
        self.assertNotIn("side", description)
        self.assertIn('"target": "description"', description["body"])
        self.assertEqual([f["delivery"] for f in second["findings"]], ["reused", "reused"])
        with self.assertRaises(ValueError):
            validate_report(json.dumps(report([dict(entries[0], target="source")])))

    def test_legacy_conversation_finding_does_not_replace_a_thread(self):
        github = FakeGitHub()
        publish(github, [finding(line=42)])
        github.issues.append(github.inline.pop())
        record = publish(github, [finding(line=42)])
        self.assertEqual(record["findings"][0]["delivery"], "new")
        self.assertEqual(github.inline[0]["subject_type"], "file")

    def test_metadata_only_and_code_requests_keep_distinct_evidence_requirements(self):
        # GIVEN: An unanchored PR text request has no explicit title or description target.
        github = FakeGitHub()
        entries = [finding(line=None)]
        publish(github, entries, metadata_only=True)

        # WHEN: A full review makes an identically worded request about code.
        code = publish(github, entries)
        repeated = publish(github, entries, metadata_only=True)

        # THEN: Only the metadata review reuses the PR text thread.
        self.assertEqual(code["findings"][0]["delivery"], "new")
        self.assertEqual(repeated["findings"][0]["delivery"], "reused")
        self.assertEqual(len(github.inline), 2)

    def test_missing_or_rejected_file_does_not_complete_the_review(self):
        for diff in ("", DIFF):
            with self.subTest(diff=diff):
                github = FakeGitHub()
                github.failures["Nit1"] = "reject-all"
                record = publish(github, [finding()], github_pr_patch=diff)
                self.assertFalse(record["complete"])
                self.assertEqual(len(github.issues), 1)
                self.assertNotIn("ai-review-revision", github.issues[0]["body"])

    def test_copied_markers_from_untrusted_authors_are_not_reused_or_updated(self):
        authors = (
            {"login": "contributor", "type": "User"},
            {"login": "github-actions", "type": "User"},
            {"login": "another-app[bot]", "type": "Bot"},
        )
        for author in authors:
            with self.subTest(author=author):
                github = FakeGitHub()
                original = publish(github, [finding()])
                copied_main = github.issues[0]
                copied_finding = github.inline[0]
                for comment in (copied_main, copied_finding):
                    comment["user"] = author.copy()
                github.writes.clear()

                record = publish(github, [finding()])

                self.assertTrue(record["complete"], record["errors"])
                self.assertEqual(record["findings"][0]["delivery"], "new")
                self.assertNotEqual(record["findings"][0]["url"], original["findings"][0]["url"])
                self.assertNotEqual(record["main_url"], original["main_url"])
                self.assertFalse(any(
                    method == "PATCH" and path.endswith(f"/{copied_main['id']}")
                    for method, path, _ in github.writes
                ))

    def test_left_findings_use_file_threads_when_the_two_diff_sections_differ(self):
        wider_diff = DIFF.replace("@@ -1,2 +1,2 @@", "@@ -1,3 +1,3 @@") + " more context\n"
        for pr_change_patch, expected in ((DIFF, "inline"), (wider_diff, "file")):
            with self.subTest(placement=expected):
                github = FakeGitHub()
                record = publish(
                    github, [dict(finding(), side="LEFT")], pr_change_patch=pr_change_patch,
                )

                self.assertTrue(record["complete"], record["errors"])
                self.assertEqual(record["findings"][0]["placement"], expected)
                self.assertEqual(len(github.inline), 1)
                if expected == "inline":
                    self.assertNotIn("Location:", github.inline[0]["body"])
                else:
                    self.assertIn("`file.rs:1` (old side)", github.inline[0]["body"])

    def test_publisher_cli_preserves_embedded_carriage_returns_in_both_diff_inputs(self):
        raw_diff = DIFF.replace("+new\n", "+first\rstill first\n").encode()
        wider_diff = DIFF.replace("@@ -1,2 +1,2 @@", "@@ -1,3 +1,3 @@") + " third\n"
        for raw_input in ("github-pr-patch", "pr-change-patch"):
            with self.subTest(raw_input=raw_input), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                paths = {
                    name: root / name
                    for name in (
                        "report", "github-pr-patch", "pr-change-patch", "trusted-bot-logins",
                        "output",
                    )
                }
                payload = report([finding(line=3)])
                paths["report"].write_text(json.dumps(payload))
                paths["trusted-bot-logins"].write_text('["github-actions"]')
                for name in ("github-pr-patch", "pr-change-patch"):
                    paths[name].write_bytes(raw_diff if name == raw_input else wider_diff.encode())
                arguments = ["finding_publication.py"]
                for name, path in paths.items():
                    arguments.extend((f"--{name}", str(path)))
                arguments.extend((
                    "--review-base-sha", BASE_SHA, "--head-sha", HEAD_SHA, "--run-url", RUN_URL,
                    "--repository", "example/project", "--pr-number", "1",
                ))
                github = FakeGitHub()

                with patch.object(sys, "argv", arguments), patch.object(
                    finding_publication, "GitHub", return_value=github,
                ):
                    finding_publication.main()

                record = json.loads(paths["output"].read_text())
                self.assertTrue(record["complete"], record["errors"])
                self.assertEqual(github.inline[0]["subject_type"], "file")
                self.assertEqual(record["findings"][0]["placement"], "file")
                self.assertEqual(len(github.issues), 1)

    def test_invalid_runner_revisions_prevent_publication(self):
        for field in ("review_base_sha", "head_sha"):
            with self.subTest(field=field):
                github = FakeGitHub()
                with self.assertRaises(ValueError):
                    publish(github, [finding()], **{field: "invalid"})
                self.assertEqual(github.writes, [])

    def test_unmappable_coordinates_keep_distinct_file_threads(self):
        github = FakeGitHub()
        entries = [finding("ShouldFix1", line=300), finding("Nit1", "PR title.", line=None)]
        record = publish(github, entries)
        self.assertTrue(record["complete"])
        self.assertEqual(len(github.inline), 2)
        self.assertEqual(len(github.issues), 1)
        self.assertIn("A retained claim.", github.inline[0]["body"])
        self.assertIn("PR title.", github.inline[1]["body"])

    def test_long_paths_reuse_the_original_unanchored_discussion(self):
        github = FakeGitHub()
        original = publish(github, [finding(line=None)])["findings"][0]
        for length, delivery in ((501, "reused"), (500, "new")):
            with self.subTest(length=length):
                entry = dict(finding(), path="a" * length)
                posted = publish(github, [entry])["findings"][0]
                self.assertEqual(posted["delivery"], delivery)
                self.assertEqual(posted["url"] == original["url"], delivery == "reused")

    def test_rejected_inline_finding_uses_visible_fallback(self):
        github = FakeGitHub()
        github.failures["Nit1"] = "reject"
        entries = [finding(body="Retained claim.\n\nSuggested fix: change it.")]
        record = publish(github, entries)
        self.assertTrue(record["complete"])
        self.assertEqual(github.inline[0]["subject_type"], "file")
        self.assertEqual(len(github.issues), 1)
        self.assertNotIn("<details>", github.inline[0]["body"])
        check = complete_review(report(entries))
        self.assertIn("Retained claim.", check)
        self.assertNotIn("New finding comments:", check)

    def test_lost_response_stays_unconfirmed_without_readback_or_fallback(self):
        github = FakeGitHub()
        github.failures["Nit1"] = "ambiguous-posted"
        record = publish(github, [finding()])
        self.assertFalse(record["complete"])
        self.assertEqual(len(github.inline), 1)
        self.assertEqual(len(github.issues), 1)
        self.assertIsNone(record["findings"][0]["url"])
        self.assertIn("could not be confirmed", record["findings"][0]["error"])
        self.assertEqual(len(github.reads), 3)
        main = github.issues[0]["body"]
        self.assertIn("Review incomplete", main)
        self.assertIn("Finding counts unavailable.", main)
        self.assertNotIn("No Blocker", main)

    def test_unobserved_write_stays_incomplete_and_retry_reuses_prior_success(self):
        github = FakeGitHub()
        github.failures["Nit2"] = "ambiguous-missing"
        entries = [finding(), finding("Nit2", "Second claim.")]
        first = publish(github, entries)
        self.assertFalse(first["complete"])
        self.assertEqual(len(github.inline), 1)
        github.failures.clear()
        second = publish(github, entries)
        self.assertTrue(second["complete"])
        self.assertEqual(len(github.inline), 2)
        self.assertEqual(len(github.issues), 1)
        self.assertEqual([item["delivery"] for item in second["findings"]], ["reused", "new"])

    def test_reused_findings_keep_final_counts_and_advisory_summary_links(self):
        for severity in ("Blocker", "ShouldFix", "Nit"):
            with self.subTest(severity=severity):
                github = FakeGitHub()
                entries = [finding(f"{severity}1")]
                publish(github, entries)
                second = publish(github, entries, run_url=RUN_URL + "2")
                self.assertTrue(second["complete"])
                self.assertEqual(len(github.inline), 1)
                self.assertEqual(second["findings"][0]["delivery"], "reused")
                check = complete_review(report(entries))
                self.assertNotIn("## Finding publication", check)
                main = github.issues[-1]["body"]
                self.assertEqual("existing thread" in main, severity != "Nit")

    def test_rephrased_finding_reuses_verified_prior_comment(self):
        # GIVEN: A trusted inline finding on the first revision.
        github = FakeGitHub()
        publish(github, [finding(body="The helper rustdoc permits rejecting valid bounds.")])
        original = github.inline[0].copy()
        # WHEN: The next report rephrases the issue and supplies the prior ID.
        repeat = dict(finding(body="Document that all supported bounds must be accepted."),
                      prior_comment_id=str(original["id"]))
        entries = validate_report(json.dumps(report([repeat])))["findings"]
        result = publish(github, entries, run_url=RUN_URL + "2", head_sha="c" * 40)
        # THEN: Publication points to the unchanged original comment.
        self.assertEqual(github.inline, [original])
        self.assertEqual(result["findings"][0]["delivery"], "reused")
        self.assertEqual(result["findings"][0]["url"], original["html_url"])

    def test_invalid_prior_comment_ids_fail_report_validation(self):
        for invalid in (None, 2, "", "2.0", "0", "0123", "-1", " 1"):
            with self.assertRaisesRegex(ValueError, "Invalid prior"):
                validate_report(json.dumps(report([dict(finding(), prior_comment_id=invalid)])))

    def test_prior_comment_cannot_hide_a_different_or_unverified_finding(self):
        for change in ({"path": "other.rs"}, {"line": None}, {"line": 2}, {"side": "LEFT"},
                       {"subject_type": "file"}, {"in_reply_to_id": 9}, {"id": 12345},
                       {"user": {"login": "someone", "type": "User"}}):
            with self.subTest(change=change):
                # GIVEN: A reworded finding names a published root.
                github = FakeGitHub()
                publish(github, [finding()])
                repeat = dict(finding(body="Rephrased."), prior_comment_id=str(github.inline[0]["id"]))
                # WHEN: The stored comment fails a trust or location check.
                github.inline[0].update(change)
                result = publish(github, [repeat], run_url=RUN_URL + "2")
                # THEN: The publisher opens a separate discussion.
                self.assertEqual(result["findings"][0]["delivery"], "new")

    def test_repeated_left_or_unanchored_findings_cannot_use_a_prior_id(self):
        for side in ("LEFT", None):
            with self.subTest(side=side):
                # GIVEN: An old deletion or a comment whose current line is unavailable.
                github = FakeGitHub()
                publish(github, [dict(finding(), side="LEFT")])
                root = github.inline[0]
                if side is None:
                    root["line"] = None
                # WHEN: A rephrased finding names the old discussion.
                repeat = dict(finding(body="Rephrased.", line=1 if side else None),
                              side=side, prior_comment_id=str(root["id"]))
                result = publish(github, [repeat], run_url=RUN_URL + "2")
                # THEN: Only current RIGHT lines qualify for semantic reuse.
                self.assertEqual(result["findings"][0]["delivery"], "new")

    def test_prior_comment_rejects_pr_text_metadata_and_invalid_markers(self):
        for marker, current, metadata_only in (
            ({"target": "title"}, {}, False), ({"metadata_only": True}, {}, False),
            ({"fingerprint": "z" * 64}, {}, False), ({"id": "Bogus"}, {}, False),
            ({}, {"target": "description"}, False), ({}, {}, True),
        ):
            with self.subTest(marker=marker, current=current, metadata_only=metadata_only):
                # GIVEN: A trusted inline root with otherwise matching coordinates.
                github = FakeGitHub()
                publish(github, [finding()])
                root = github.inline[0]
                match = finding_publication._FINDING_MARKER.search(root["body"])
                data = json.loads(match[1])
                root["body"] = root["body"].replace(match[1], json.dumps(data | marker))

                # WHEN: A proposed repeat has incompatible metadata on either side.
                repeat = dict(finding(body="Rephrased."), prior_comment_id=str(root["id"]), **current)
                result = publish(github, [repeat], run_url=RUN_URL + "2", metadata_only=metadata_only)

                # THEN: The proposal cannot redirect publication to the old discussion.
                self.assertEqual(result["findings"][0]["delivery"], "new")
                self.assertNotEqual(result["findings"][0]["url"], root["html_url"])

    def test_prior_comment_is_reserved_for_one_finding_of_matching_severity(self):
        # GIVEN: A blocker and two nits all propose the same prior nit.
        for extra in (finding("Nit3"), None):
            github = FakeGitHub()
            publish(github, [finding()])
            prior = str(github.inline[0]["id"])
            entries = [dict(finding(label, label), prior_comment_id=prior)
                       for label in ("Blocker1", "Nit1", "Nit2")]
            # WHEN: An exact match may also appear later in the report.
            if extra:
                entries.append(extra)
            result = publish(github, entries, run_url=RUN_URL + "2")
            # THEN: The exact match has priority, otherwise the first nit wins.
            expected = ["new", "new", "new", "reused"] if extra else ["new", "reused", "new"]
            self.assertEqual([f["delivery"] for f in result["findings"]], expected)

    def test_labels_do_not_identify_different_findings_on_later_runs(self):
        github = FakeGitHub()
        publish(github, [finding()])
        record = publish(github, [finding(body="An unrelated claim.")], run_url=RUN_URL + "2")
        self.assertTrue(record["complete"])
        self.assertEqual(len(github.inline), 2)

    def test_rule_citation_changes_reuse_existing_inline_and_file_comments(self):
        for placement in ("inline", "file"):
            with self.subTest(placement=placement):
                # GIVEN: The changed-line location selects inline or file-level delivery.
                github = FakeGitHub()
                line = 1 if placement == "inline" else 42
                first = publish(github, [finding(line=line)])
                original = first["findings"][0]
                for suffix in ("\n\nRule: rule_01", "\n\nRule: rule_02", ""):
                    with self.subTest(suffix=suffix):
                        entry = finding(body="A retained claim." + suffix, line=line)
                        # WHEN: Its citation changes or disappears on a later review.
                        record = publish(github, [entry], run_url=RUN_URL + "2")
                        # THEN: The same comment and fingerprint are reused, without duplication.
                        self.assertTrue(record["complete"], record["errors"])
                        retained = record["findings"][0]
                        self.assertEqual(retained["delivery"], "reused")
                        self.assertEqual(retained["url"], original["url"])
                        self.assertEqual(retained["fingerprint"], original["fingerprint"])
                        self.assertEqual(retained["body"], entry["body"])
                self.assertEqual(len(github.inline), 1)

    def test_rule_citation_survives_collection_and_visible_publication(self):
        # GIVEN: A finding with evidence, attribution, and a rule citation.
        body = (
            "Claim.\n\nExplanation: Evidence.\n\nSuggested fix: use x.\n\n"
            "Raised by: delta-protocol-reviewer\n\nRule: rule_01"
        )
        for placement in ("inline", "file"):
            with self.subTest(placement=placement):
                line = 1 if placement == "inline" else 42
                github = FakeGitHub()
                # WHEN: Its changed-line location selects inline or file-level delivery.
                entries = [finding("ShouldFix1", body, line=line)]
                record = publish(github, entries)
                # THEN: The citation stays visible without changing the finding's identity.
                self.assertTrue(record["complete"], record["errors"])
                self.assertEqual(record["findings"][0]["body"], body)
                comment = github.inline[0]["body"]
                self.assertIn("**[Should Fix 1]** Claim.", comment)
                self.assertIn("**Explanation:** Evidence.", comment)
                self.assertIn("**Suggested fix:** use x.", comment)
                self.assertIn("\n\nRule: rule_01\n\n---\n<sub>Raised by:", comment)
                self.assertIn("Raised by: delta-protocol-reviewer · Reviewed", comment)
                self.assertIn("<sub>Feedback:", comment)
                self.assertIn(body, complete_review(report(entries)))
                self.assertEqual(canonical_finding_body(comment), canonical_finding_body(body))
                self.assertEqual(
                    canonical_finding_body(comment),
                    canonical_finding_body(body.removesuffix("\n\nRule: rule_01")),
                )

    def test_independent_findings_can_cite_the_same_rule(self):
        entries = [
            finding("Nit1", "First defect.\n\nRule: rule_01"),
            finding("Nit2", "Second defect.\n\nRule: rule_01"),
            finding("Nit3", "General finding."),
        ]
        github = FakeGitHub()
        record = publish(github, entries)
        self.assertTrue(record["complete"], record["errors"])
        self.assertEqual(len(record["findings"]), 3)
        self.assertEqual(len(github.inline), 3)

    def test_complete_paged_history_prevents_a_duplicate_after_first_page(self):
        github = FakeGitHub()
        publish(github, [finding()])
        github.inline[:0] = [dict(github.inline[0], id=100 + i, body="unrelated") for i in range(100)]
        second = publish(github, [finding()], run_url=RUN_URL + "2")
        self.assertTrue(second["complete"])
        self.assertEqual(second["findings"][0]["delivery"], "reused")
        self.assertTrue(any("page=2" in path for path in github.reads))

    def test_unknown_history_does_not_risk_duplicate_writes(self):
        github = FakeGitHub()
        github.read_failure = True
        record = publish(github, [finding()])
        self.assertFalse(record["complete"])
        self.assertEqual(github.writes, [])

    def test_fingerprints_match_preexisting_discussions(self):
        github = FakeGitHub()
        # GIVEN: A marked comment from a prior publication of the same claim on file.rs.
        fingerprint = "797ca456af9cde84afd2abc4947e6189c7f2ce824c2a790d391874154ef8e2ce"
        github.inline.append({
            "id": 10, "html_url": RUN_URL + "#discussion",
            "user": {"login": "github-actions[bot]", "type": "Bot"},
            "body": f'{BOT_MARKER}\n<!-- ai-review-finding {{"fingerprint":"{fingerprint}"}} -->',
        })
        # WHEN: The current finding adds reviewer attribution and a citation.
        entry = finding(body="A retained claim.\n\nRaised by: docs-reviewer\n\nRule: rule_01")
        record = publish(github, [entry])
        # THEN: The URL stays authoritative even across report formats.
        self.assertEqual(record["findings"][0]["delivery"], "reused")
        self.assertEqual(record["findings"][0]["url"], github.inline[0]["html_url"])
        self.assertEqual(len(github.inline), 1)

    def test_visible_explanation_and_fix_preserve_attribution_and_finding_identity(self):
        bodies = (
            "Claim.\n\nEvidence.\n\nRaised by: protocol-reviewer\n\nSuggested fix: use x.",
            "Claim.\n\nExplanation: Evidence.\n\nSuggested fix: use x.\n\nRaised by: protocol-reviewer",
        )
        for body in bodies:
            with self.subTest(body=body):
                comment = format_finding(finding(body=body), head_sha=HEAD_SHA, main_url=RUN_URL)
                self.assertNotIn("<details>", comment)
                self.assertIn("**Explanation:**", comment)
                self.assertIn("Evidence.", comment)
                self.assertIn("**Suggested fix:** use x.", comment)
                self.assertIn("<sub>Raised by: protocol-reviewer · Reviewed", comment)
                self.assertIn("</sub>\n<sub>Feedback:", comment)
                self.assertEqual(canonical_finding_body(comment), canonical_finding_body(body))
                previous_footer = comment.replace("</sub>\n<sub>Feedback:", "</sub><br>\n<sub>Feedback:")
                self.assertEqual(canonical_finding_body(previous_footer), canonical_finding_body(body))

    def test_finding_fields_inside_code_examples_are_not_reformatted_or_moved(self):
        example = "```text\nRaised by: example\nSuggested fix: example\n```"
        body = f"Claim.\n\n{example}\n\nSuggested fix: use x.\n\nRaised by: docs-reviewer"
        comment = format_finding(finding(body=body), head_sha=HEAD_SHA, main_url=RUN_URL)
        self.assertIn(example, comment)
        self.assertIn("<sub>Raised by: docs-reviewer · Reviewed", comment)
        self.assertEqual(canonical_finding_body(comment), canonical_finding_body(body))

    def test_clean_review_has_no_key_findings(self):
        self.assertEqual(complete_review(report([])), "## Overall assessment\n\nChanges a call.")
        github = FakeGitHub()
        publish(github, [])
        body = github.issues[0]["body"]
        self.assertEqual(strip_review_body(body), "Changes a call.")
        self.assertNotIn("<summary>Key findings", body)
        self.assertIn("0 Blockers", body)
        self.assertIn("AI approval is separate", body)
        self.assertIn(f"[Check the verdict in Actions]({RUN_URL})", body)
        self.assertIn("`/verdict` to request approval", body)
        self.assertNotIn("approval granted", body)

    def test_finding_table_keeps_pipes_and_html_inside_the_notes_cell(self):
        github = FakeGitHub()
        claim = "Handle `a | b`, `Vec<Option<i32>>` and `&[u8]` before </details>."
        publish(github, [finding("Blocker1", claim)])
        main = github.issues[0]["body"]
        self.assertIn(r"| Fix | Handle `a \| b`, `Vec<Option<i32>>` and `&[u8]` before \</details\>. |",
                      main)
        self.assertEqual(strip_review_body(main), "Changes a call.")

    def test_readable_headings_keep_compact_metadata_ids(self):
        for finding_id, heading in (("Blocker1", "Blocker 1"),
                                    ("ShouldFix1", "Should Fix 1"), ("Nit1", "Nit 1")):
            with self.subTest(finding_id=finding_id):
                payload = report([finding(finding_id)], "Assessment.")
                entries = collect_findings(payload)
                self.assertEqual([item["id"] for item in entries], [finding_id])
                check = complete_review(payload)
                self.assertIn("## Overall assessment\n\nAssessment.", check)
                self.assertIn(
                    f"### {heading}\n\nLocation: `file.rs:1` (head)\n\nA retained claim.", check
                )

    def test_legacy_unknown_severity_split_does_not_fabricate_zeroes(self):
        body = format_review_summary(
            overview="Legacy review.", head_sha=HEAD_SHA, findings=[], run_url=RUN_URL,
            counts_available=False,
        )
        self.assertIn("Finding counts unavailable", body)
        self.assertNotIn("0 Blockers", body)


class GitHubTransportTest(unittest.TestCase):
    def run_gh(self, returncode=0, stdout="", stderr=""):
        completed = subprocess.CompletedProcess([], returncode, stdout, stderr)
        return patch.object(finding_publication.subprocess, "run", return_value=completed)

    def test_pages_reads_every_page_with_the_expected_gh_command(self):
        with self.run_gh(stdout="[[1],[2]]") as run:
            self.assertEqual(finding_publication.GitHub().pages("graphql", "-f", "query=q"),
                             [[1], [2]])
        self.assertEqual(run.call_args.args[0],
                         ["gh", "api", "--paginate", "--slurp", "graphql", "-f", "query=q"])

    def test_pages_fails_on_errors_unreadable_output_and_too_many_pages(self):
        github = finding_publication.GitHub()
        for name, gh, kwargs in (("failure", dict(returncode=1), {}),
                                 ("not json", dict(stdout="not json"), {}),
                                 ("not a list", dict(stdout="{}"), {}),
                                 ("too many", dict(stdout="[[1],[2],[3]]"), {"max_pages": 2})):
            with self.subTest(name), self.run_gh(**gh), self.assertRaises(PublicationError):
                github.pages("p", **kwargs)
        with self.run_gh(stdout="[[1],[2],[3]]"):
            self.assertEqual(github.pages("p", max_pages=3), [[1], [2], [3]])

    def test_pages_failure_includes_a_short_escaped_stderr_tail(self):
        stderr = "ignored\n" * 100 + 'gh: HTTP 502 "Bad Gateway"\n::add-mask::x'
        with self.run_gh(returncode=1, stderr=stderr), \
             self.assertRaises(PublicationError) as raised:
            finding_publication.GitHub().pages("p")
        message = str(raised.exception)
        self.assertIn("HTTP 502", message)
        self.assertNotIn("\n", message)
        self.assertLess(len(message), 260)

    def test_write_sends_the_json_payload_on_stdin(self):
        with self.run_gh(stdout='{"id": 5}') as run:
            self.assertEqual(finding_publication.GitHub().write("POST", "repos/o/r", {"a": 1}),
                             {"id": 5})
        self.assertEqual(run.call_args.args[0],
                         ["gh", "api", "--method", "POST", "repos/o/r", "--input", "-"])
        self.assertEqual(json.loads(run.call_args.kwargs["input"]), {"a": 1})


if __name__ == "__main__":
    unittest.main()
