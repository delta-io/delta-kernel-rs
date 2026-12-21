"""Check artifact provenance, byte limits, validation and ordering without network access."""

from io import BytesIO
import json
import os
from pathlib import Path
from unittest.mock import patch
from zipfile import ZIP_DEFLATED, ZipFile
import zlib

from classifier_answers import answer
from classifier_fixture import REPO, WORKFLOW, AssessmentTestCase
from classifier import assess
from classifier.record import MAX_RECORD_BYTES, RUN_MARKER, new_record, read_assessment


class RecordTest(AssessmentTestCase):
    def test_only_default_branch_history_from_the_marked_attempt_is_reused(self):
        # GIVEN: The marked report points to an archived assessment from the same PR.
        self.remember(self.assess())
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

            # THEN: Reject untrusted provenance and oversized downloads before fetching bytes.
            for target, edits in [
                (info, {"path": ".github/workflows/ai-review.yml"}),
                (info, {"repository": {"full_name": "other/repo"}}),
                (info, {"head_repository": {"full_name": "other/repo"}}),
                (info, {"head_branch": "preview"}), (info, {"event": "pull_request"}),
                (info, {"run_number": 11}), (info, {"run_attempt": 2}), (info, {"id": 456}),
                (item, {"name": "classification-pr-7-123-2"}), (item, {"expired": True}),
                (item, {"size_in_bytes": MAX_RECORD_BYTES + 1}),
            ]:
                with self.subTest(edits=edits), patch.dict(target, edits):
                    self.assertEqual(self.assess()["reuse"], "none")
            download.assert_called_once()

            # WHEN: A small archive contains the right JSON but violates the entry contract.
            with ZipFile(archive) as artifact:
                data = artifact.read("assessment.json")
            padded = data.ljust(MAX_RECORD_BYTES + 1)
            for entries in ({"other.json": data}, {"assessment.json": data, "extra": b""},
                            {"assessment.json": padded}):
                invalid = BytesIO()
                with ZipFile(invalid, "w", ZIP_DEFLATED) as artifact:
                    for name, content in entries.items():
                        artifact.writestr(name, content)
                download.return_value.stdout = invalid.getvalue()

                # THEN: Reassess without using the untrusted record.
                with self.subTest(names=list(entries)):
                    self.assertEqual(self.assess()["model_calls"], 1)

    def test_corrupt_history_falls_back_to_one_fresh_assessment(self):
        # GIVEN: The report points to a previous successful assessment.
        self.remember(self.assess())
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

    def test_serialized_record_limit_and_compact_failure_round_trip(self):
        # GIVEN: Vary just one ASCII field to reach the exact serialized byte limit.
        reply = answer()
        self.assess(reply)
        reply["remaining_work"]["summary"] += "x" * (MAX_RECORD_BYTES - self.path.stat().st_size)
        exact = self.assess(reply)
        self.assertEqual(self.path.stat().st_size, MAX_RECORD_BYTES)
        self.assertEqual(exact["status"], "ok")
        self.assertEqual(read_assessment(new_record()), exact)

        # WHEN: An otherwise valid result grows one byte larger.
        self.path.write_bytes(self.path.read_bytes() + b" ")
        self.assertEqual(read_assessment(new_record())["reason"], "artifact")
        reply["remaining_work"]["summary"] += "x"
        failed = self.assess(reply)

        # THEN: The writer and reader preserve the size-specific failure and omit the count.
        self.assertEqual((failed["status"], failed["reason"]), ("unavailable", "record_size"))
        self.assertIsNone(failed["reviewer_count"])
        self.assertEqual(failed["model_calls"], 1)
        self.assertLess(self.path.stat().st_size, MAX_RECORD_BYTES)
        self.assertEqual(read_assessment(new_record()), failed)

    def test_missing_invalid_or_inconsistent_current_records_are_unavailable(self):
        self.assertEqual(read_assessment(new_record())["reason"], "artifact")
        record = self.assess()
        ambiguous = '{"reviewer_count": 2, ' + json.dumps(record)[1:]
        for contents in ("{", "[]", ambiguous, json.dumps(dict(record, reviewer_count=2)),
                         json.dumps(dict(record, schema_version=True)),
                         json.dumps(dict(record, change=dict(record["change"], security="none"))),
                         json.dumps(dict(record, versions=dict(record["versions"], rubric=1)))):
            self.path.write_text(contents)
            self.assertEqual(read_assessment(new_record())["reason"], "artifact")

    def test_both_outcomes_are_bound_to_the_assessment_attempt(self):
        for reply in (answer(), {}):
            record = self.assess(reply)
            self.assertEqual(read_assessment(new_record()), record)
            for field in ("ASSESSMENT_ATTEMPT", "GITHUB_RUN_NUMBER", "GITHUB_RUN_ID", "PR_NUMBER"):
                with self.subTest(field=field), patch.dict(os.environ, {field: "42"}):
                    self.assertEqual(read_assessment(new_record())["reason"], "artifact")

    def _assert_assessment_skipped(self):
        output = Path(os.environ["GITHUB_OUTPUT"])
        output.unlink(missing_ok=True)
        assess.main()
        self.assertEqual(output.read_text(), "skip=true\n")
        self.model.assert_not_called()
        self.assertFalse(self.path.exists())

    def test_closed_draft_or_moved_pr_skips_model_and_artifact(self):
        for edits in ({"state": "closed"}, {"draft": True},
                      {"head": {"sha": "e" * 40}}, {"base": {"sha": "d" * 40}}):
            with self.subTest(edits=edits), patch.dict(self.github.pr, edits):
                self._assert_assessment_skipped()

    def test_newer_report_or_conflicting_run_id_skips_model_and_artifact(self):
        # GIVEN: The report was written by run 12, id 123, attempt 2.
        os.environ["ASSESSMENT_ATTEMPT"] = "2"
        self.remember(self.assess())
        self.path.unlink()
        self.model.reset_mock()
        for number, run_id, attempt in ((11, 1, 99), (12, 999, 2), (12, 123, 1)):
            with self.subTest(number=number, run_id=run_id, attempt=attempt):
                # WHEN: The report is newer or identifies a different run with the same number.
                os.environ.update(GITHUB_RUN_NUMBER=str(number), GITHUB_RUN_ID=str(run_id),
                                  ASSESSMENT_ATTEMPT=str(attempt))
                # THEN: The assessment stops before spending a model call or writing a record.
                self._assert_assessment_skipped()

    def test_same_run_allows_the_same_attempt_and_a_later_retry(self):
        old = self.assess()
        self.remember(old)
        for attempt in (1, 2):
            with self.subTest(attempt=attempt):
                os.environ["ASSESSMENT_ATTEMPT"] = str(attempt)
                self.path.unlink()
                current = self.assess()
                self.assertEqual(current["status"], "ok")
                self.assertEqual(current["prior_run"], old["revision"]["run"])
                self.assertEqual(current["revision"]["run"]["attempt"], attempt)

    def test_copied_report_markers_cannot_supersede_a_run(self):
        # GIVEN: A genuine report with this run number would supersede the assessment.
        self.remember(self.assess())
        os.environ.update(GITHUB_RUN_NUMBER="11", GITHUB_RUN_ID="1")
        report = self.github.reports[0]
        for edits in ({"user": {"login": "author", "type": "User"}},
                      {"user": {"login": "other[bot]", "type": "Bot"}},
                      {"body": "Quoted report\n" + report["body"]}):
            with self.subTest(edits=edits), patch.dict(report, edits):
                # WHEN: Another author copies the report or the App quotes it below the first line.
                self.path.unlink()
                self.model.reset_mock()
                current = self.assess()
                # THEN: No copied marker controls the run order or supplies history.
                self.assertIsNone(current["prior_run"])
                self.assertEqual(current["status"], "ok")
                self.model.assert_called_once()

    def test_ambiguous_ordering_stops_before_assessment(self):
        self.remember(self.assess())
        self.path.unlink()
        self.model.reset_mock()
        base, marker = self.github.reports[0]["body"].splitlines()
        for invalid in ("", marker + "\n" + marker, RUN_MARKER + "bad -->",
                        marker.replace('"number": 12', '"number": 14, "number": 12'),
                        marker.replace('"attempt": 1', '"attempt": true'),
                        marker.replace('"number": 12', '"number": 0')):
            self.github.reports[0]["body"] = base + "\n" + invalid
            with self.subTest(marker=invalid), self.assertRaisesRegex(SystemExit, "ordering"):
                assess.main()
        self.model.assert_not_called()
        self.assertFalse(self.path.exists())
        self.assertIn("publication order", self.summary.read_text())

    def test_newer_ordering_marker_uses_the_original_artifact_for_history(self):
        # GIVEN: An overlapping verdict retained the first complete judgment.
        first = self.assess(answer(persisted_data=True))
        self.remember(first)
        report = self.github.reports[0]
        prefix, data = report["body"].split(RUN_MARKER)
        state = json.loads(data.removesuffix(" -->"))
        state["run"] = {"number": 14, "id": 456, "attempt": 1}
        report["body"] = prefix + RUN_MARKER + json.dumps(state) + " -->"

        # WHEN: Another verdict sees the same evidence.
        os.environ.update(GITHUB_RUN_NUMBER="15", GITHUB_RUN_ID="789")
        with patch("classifier.record._download", return_value=(first, WORKFLOW)) as download:
            current = self.assess()

        # THEN: Run 14 orders the report but run 12 supplied the judgment.
        download.assert_called_once_with(self.github, REPO, 7, first["revision"]["run"])
        self.assertEqual(current["prior_run"], state["run"])
        self.assertEqual((current["reuse"], current["reviewer_count"]), ("full", 2))

    def test_untrusted_or_mismatched_history_forces_a_fresh_answer(self):
        # GIVEN: A later run can find the published assessment for this PR.
        old = self.assess()
        self.remember(old)
        os.environ.update(GITHUB_RUN_NUMBER="13", GITHUB_RUN_ID="456")

        # WHEN: Each case makes one part of the saved assessment invalid or stale.
        for target, edits in (
            (old["versions"], {"model": "other"}), (old["versions"], {"rubric": 2}),
            (old["revision"], {"head": "e" * 40}), (old["revision"], {"workflow_sha": "d" * 40}),
            (old["revision"], {"scoped_base": "f" * 40}),
            (old["digests"], {"diff": "b" * 64}), (old["digests"], {"guidance": "f" * 64}),
            (old["minimums"], {"author": 2}), (old["sources"], {"author": None}),
            (old, {"status": "unavailable", "reason": "model", "reviewer_count": None}),
        ):
            with self.subTest(edits=edits), patch.dict(target, edits), \
                    patch("classifier.record._download", return_value=(old, WORKFLOW)):
                fresh = self.assess(answer(persisted_data=True))
                # THEN: One fresh judgment finds a persisted data change and raises the count.
                self.assertEqual((fresh["reuse"], fresh["model_calls"], fresh["reviewer_count"]),
                                 ("none", 1, 2))
