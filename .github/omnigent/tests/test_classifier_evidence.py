"""Verify complete scoped patches, guidance, thread inputs and citations using GitHub fixtures."""

import json
from unittest.mock import patch

from classifier_answers import PATH, answer
from classifier_fixture import BASE, HEAD, PATCH, REPO, AssessmentTestCase, comment
from classifier import evidence
from classifier.record import new_record, read_assessment
from finding_publication import PublicationError


class EvidenceTest(AssessmentTestCase):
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
        self.assertEqual(read_assessment(new_record()), record)

    def test_unmatched_inline_reply_leaves_discussion_incomplete(self):
        # GIVEN: The REST reply names a root absent from the GraphQL thread list.
        self.github.inline = [dict(comment(12, "Question"), in_reply_to_id=111)]
        # WHEN: The classifier collects the complete diff and human feedback.
        record = self.assess()
        # THEN: Only discussion is incomplete, which still prevents a recommendation.
        self.assert_incomplete_evidence(record, files=True, patches=True)

    def test_hunk_lengths_must_match_even_when_file_totals_agree(self):
        # GIVEN: Two replacements match GitHub's totals. The first hunk needs one context line.
        self.github.files[0].update(additions=2, deletions=2)
        header = self.github.diff.partition("@@")[0]
        first = "@@ -1,2 +1,2 @@\n-old\n+new\n"
        last = ("@@ -10 +10 @@\n-before\n\\ No newline at end of file\n"
                "+after\n\\ No newline at end of file\n")

        # WHEN: Only the first hunk's context varies.
        for context in ("", " same\n extra\n", " same\n"):
            with self.subTest(context=context):
                self.github.diff = header + first + context + last
                self.model.reset_mock()
                record = self.assess()

                # THEN: Only the complete patch reaches the model.
                if context == " same\n":
                    self.assertEqual(record["status"], "ok")
                    self.model.assert_called_once()
                else:
                    self.assert_incomplete_evidence(record, files=True, patches=False)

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
        self.github.merge_base = "d" * 40
        for status, mode, index in [("added", "new", "0000000..e69de29"),
                                    ("removed", "deleted", "e69de29..0000000")]:
            with self.subTest(status=status):
                self.github.files[0].update(filename=path, status=status, additions=0, deletions=0)
                header = f"diff --git a/{path} b/{path}\n{mode} file mode 100644\n"
                self.github.diff = header + f"index {index}\n"
                value = answer()
                record = self.assess(value)
                self.assertEqual(record["status"], "ok")
                sha = HEAD if status == "added" else self.github.merge_base
                self.assertEqual(record["sources"]["files"][path],
                                 f"https://github.com/{REPO}/blob/{sha}/{path}")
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
        self.assertGreater(len(packet["guidance"][0]["text"]), 30_000)
        self.assertEqual(packet["guidance"][1]["text"], "short")

    def test_supplementary_context_records_omissions_and_stays_within_budget(self):
        # GIVEN: Each endpoint can fail independently or return more context than fits.
        merges = [dict(title="\U00020000" * 200, html_url="pr", merged_at="today")] * 10
        run = dict(name="r" * 200, status="completed", conclusion="success", html_url="run")
        runs = {"workflow_runs": [run] * 100, "total_count": 101}
        failure = PublicationError("unavailable")
        for responses, field, limit, gaps in (
            ([failure, runs], "repository_checks", 10_000,
             ["history unavailable", "additional workflow runs omitted"]),
            ([merges, failure], "recent_merges", 22_000, ["repository checks unavailable"]),
        ):
            with self.subTest(field=field), \
                    patch.object(self.github, "read", side_effect=responses):
                # WHEN: The classifier adds optional context to the evidence.
                packet = {"pr": {"head": HEAD}, "guidance": [{"text": "Guide"}], "gaps": []}
                evidence.add_context(self.github, packet, REPO)
                # THEN: The model receives a bounded list and a notice for each omission.
                self.assertTrue(packet[field])
                self.assertLessEqual(len(json.dumps(packet[field]).encode()), limit)
                for gap in [*gaps, f"{field} shortened"]:
                    self.assertEqual(packet["gaps"].count(gap), 1)

    def test_pure_rename_cites_each_revision_and_counts_zero_lines(self):
        # GIVEN: A file moved without edits after the branch diverged from its target.
        old = "kernel/src/old name.rs"
        self.github.merge_base = "d" * 40
        self.github.files[0].update(status="renamed", previous_filename=old,
                                    additions=0, deletions=0)
        self.github.diff = (f"diff --git a/{old} b/{PATH}\nsimilarity index 100%\n"
                            f"rename from {old}\nrename to {PATH}\n")

        # WHEN: The model cites the original name.
        record = self.assess(answer(source=1))

        # THEN: Only the merge base has the old file and only the head has the new one.
        prefix = f"https://github.com/{REPO}/blob"
        self.assertEqual(record["sources"]["files"], {
            old: f"{prefix}/{self.github.merge_base}/kernel/src/old%20name.rs",
            PATH: f"{prefix}/{HEAD}/{PATH}",
        })
        self.assertEqual(record["evidence"]["risk"]["path"], old)
        self.assertEqual(evidence.lines_changed(record["sources"]), 0)
        self.assertTrue(self.model.call_args.args[1]["files"][0]["metadata_only"])
        self.github.files[0]["previous_filename"] = "different.rs"
        self.model.reset_mock()
        self.assert_incomplete_evidence(self.assess(), files=True, patches=False)

    def test_rename_and_replacement_at_the_same_path_need_revision_specific_citations(self):
        # GIVEN: The original file moves and a replacement takes its name.
        moved = "kernel/src/moved.rs"
        self.github.merge_base = "d" * 40
        self.github.pr["changed_files"] = 2
        self.github.files = [
            dict(filename=moved, previous_filename=PATH, status="renamed",
                 additions=0, deletions=0),
            dict(filename=PATH, status="added", additions=1, deletions=0),
        ]
        self.github.diff = (
            f"diff --git a/{PATH} b/{moved}\nsimilarity index 100%\n"
            f"rename from {PATH}\nrename to {moved}\n"
            f"diff --git a/{PATH} b/{PATH}\nnew file mode 100644\n"
            f"--- /dev/null\n+++ b/{PATH}\n@@ -0,0 +1 @@\n+pub mod replacement;"
        )
        prefix = f"https://github.com/{REPO}/blob"
        before, after = f"{prefix}/{self.github.merge_base}/{PATH}", f"{prefix}/{HEAD}/{PATH}"

        # WHEN: The model cites both revisions of the same path.
        value = answer(source=2)
        value["evidence"]["risk"]["source"] = 3
        value["evidence"]["complexity"]["source"] = 1
        record = self.assess(value)

        # THEN: Both targets survive validation when the saved artifact is read back.
        self.assertEqual(record["status"], "ok")
        self.assertEqual(record["sources"]["previous_files"][PATH], before)
        self.assertEqual(record["sources"]["files"][PATH], after)
        table = self.model.call_args.args[1]["citation_sources"]
        self.assertEqual([row for row in table if row["path"] == PATH], [
            dict(id=1, path=PATH, url=after), dict(id=3, path=PATH, url=before)])
        self.assertEqual(record["evidence"]["risk"]["url"], before)
        self.assertEqual(record["evidence"]["complexity"]["url"], after)
        self.assertEqual(read_assessment(new_record()), record)
        for url in ("", f"{prefix}/{HEAD}/{moved}"):
            with self.subTest(url=url):
                record["evidence"]["risk"]["url"] = url
                self.path.write_text(json.dumps(record))
                self.assertEqual(read_assessment(new_record())["reason"], "artifact")

    def test_invalid_merge_base_stops_before_reading_the_patch(self):
        for base in (None, "g" * 40, BASE[:-1], BASE + "0"):
            with self.subTest(base=base), patch("classifier.evidence._raw_diff") as raw:
                self.github.merge_base = base
                self.assert_incomplete_evidence(self.assess(), files=True, patches=False)
                raw.assert_not_called()

    def test_rejects_a_preamble_before_matching_sections_to_metadata(self):
        self.github.diff = "unexpected preamble\n" + self.github.diff
        with self.assertRaisesRegex(ValueError, "Unrecognized diff section"):
            evidence._change(self.github, REPO, BASE, self.github.pr, {})

    def test_scoped_comparison_excludes_inherited_changes(self):
        self.github.pr["changed_files"] = 4
        parent = "f" * 40
        with patch("classifier.evidence.resolve_review_base", return_value=parent), \
                patch("classifier.evidence._raw_diff", return_value=self.github.diff) as diff:
            record = self.assess()
        self.assertEqual(record["revision"]["scoped_base"], parent)
        self.assertEqual(record["sources"]["line_counts"]["other"], 2)
        diff.assert_called_once_with(f"repos/{REPO}/compare/{parent}...{HEAD}", timeout=60)

    def test_changed_or_unresolvable_stack_parent_supersedes_an_assessed_scope(self):
        # GIVEN: A prior assessment used a different stack parent.
        revision = new_record()["revision"]
        with patch("classifier.evidence.resolve_review_base", return_value=BASE) as resolve:
            # WHEN: Publication rechecks the parent after a move or divergence.
            with self.assertRaises(evidence.Superseded):
                evidence.collect(self.github, revision, self.github.pr, expected_scope="f" * 40)
            resolve.side_effect = ValueError("Diverged parent")
            with self.assertRaises(evidence.Superseded):
                evidence.collect(self.github, revision, self.github.pr, expected_scope=BASE)
            # THEN: During initial assessment the same error remains a collection failure.
            with self.assertRaisesRegex(ValueError, "Diverged parent"):
                evidence.collect(self.github, revision, self.github.pr)
