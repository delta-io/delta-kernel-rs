"""Feed fixed replies to the test-only pass and verify patch routing, coverage and citations."""

import hashlib
from io import StringIO
import json
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock

sys.path.insert(0, str(Path(__file__).parents[1]))
try:
    from classifier.golden import summarize_tests
    from classifier.schema import EvidenceError, InvalidJudgment
finally:
    sys.path.pop(0)


GOLDEN = "xtask/tests/golden/delta_error_conditions.rs"
PATCH = "@@ -1 +1 @@\n-    MissingField,\n+    MissingColumn,"


def changed(path, patch=PATCH):
    return {"path": path, "url": f"https://github.com/delta-io/delta-kernel-rs/blob/main/{path}",
            "status": "modified", "additions": 1, "deletions": 1, "patch": patch}


def finding(identity="0", **overrides):
    return {"id": identity, "change": "semantic", "summary": "Renames the expected error.",
            "test_cases": [], "limitations": ["No caller is shown."],
            "before_lines": [2, 2], "after_lines": [3, 3], **overrides}


def summarize_batch(prompt, packet, schema):
    return {"findings": [finding(f["id"]) for f in packet["fragments"]]}


class GoldenTest(unittest.TestCase):
    def test_tests_without_goldens_stay_in_the_main_pass(self):
        files = [changed("kernel/src/snapshot/tests.rs"), changed("kernel/src/snapshot/mod.rs")]
        call = Mock()
        self.assertEqual(summarize_tests(files, call), (files, []))
        call.assert_not_called()

    def test_only_tests_and_goldens_reach_the_first_pass(self):
        # GIVEN: The test and the implementation change along with the expected output.
        implementation = changed("kernel/src/error/mod.rs")
        test = changed("kernel/src/error/tests.rs")
        golden = changed(GOLDEN)
        call = Mock(return_value={"findings": [finding("1"), finding("0")]})

        # WHEN: The reply identifies fragments out of order.
        remaining, findings = summarize_tests([golden, implementation, test], call)

        # THEN: The classifier gets the implementation and citations bound to the input IDs.
        self.assertEqual(remaining, [implementation])
        _, packet, _ = call.call_args.args
        self.assertEqual([f["path"] for f in packet["fragments"]], [GOLDEN, test["path"]])
        self.assertEqual({f["id"]: f["url"] for f in findings},
                         {"0": golden["url"], "1": test["url"]})
        for result in findings:
            self.assertEqual(result["before"], "-    MissingField,")
            self.assertEqual(result["after"], "+    MissingColumn,")
            self.assertNotIn("before_truncated", result)
            self.assertNotIn("after_truncated", result)
            self.assertEqual(result["limitations"], ["No caller is shown."])

    def test_renaming_the_only_golden_to_an_ordinary_test_still_summarizes_it(self):
        rename = dict(changed("xtask/tests/expected.rs"), previous_filename=GOLDEN,
                      status="renamed")
        call = Mock(return_value={"findings": [finding()]})
        remaining, findings = summarize_tests([rename], call)
        call.assert_called_once()
        self.assertEqual(remaining, [])
        self.assertEqual(findings[0]["previous_filename"], GOLDEN)

    def test_only_lf_separates_numbered_patch_lines_and_quotes(self):
        old, new = "-old\rvalue", "+new\u2028value"
        call = Mock(return_value={"findings": [finding()]})
        _, findings = summarize_tests([changed(GOLDEN, f"@@ -1 +1 @@\n{old}\n{new}")], call)
        patch = call.call_args.args[1]["fragments"][0]["patch"]
        self.assertEqual(patch, f"1|@@ -1 +1 @@\n2|{old}\n3|{new}")
        self.assertEqual((findings[0]["before"], findings[0]["after"]), (old, new))

    def test_small_fragments_keep_their_ids_across_the_ten_fragment_batch_limit(self):
        files = [changed(f"tests/{n}.snap") for n in range(12)]
        call = Mock(side_effect=summarize_batch)
        _, findings = summarize_tests(files, call)
        self.assertEqual([len(c.args[1]["fragments"]) for c in call.call_args_list], [10, 2])
        self.assertEqual([row["id"] for row in findings], [str(n) for n in range(12)])

    def test_batches_preserve_the_whole_patch_and_rename_metadata(self):
        # GIVEN: A large snapshot exceeds one batch. An unchanged file moves out of golden/.
        patch = "@@ -0,0 +1,10000 @@\n" + "+assertion\n" * 10_000
        snapshot = changed("tools/ast-grep/tests/__snapshots__/case.yml", patch)
        rename = dict(changed("xtask/tests/expected.rs", ""), previous_filename=GOLDEN,
                      status="renamed", additions=0, deletions=0, metadata_only=True)
        fragments = []

        def summarize(prompt, packet, schema):
            self.assertLessEqual(len(json.dumps(packet)), 100_000)
            fragments.extend(packet["fragments"])
            return {"findings": [finding(f["id"], before_lines=None, after_lines=None)
                                 for f in packet["fragments"]]}

        # WHEN: Each batch returns a summary without optional quotes.
        call = Mock(side_effect=summarize)
        remaining, findings = summarize_tests([snapshot, rename], call)

        # THEN: Every fragment reaches the final assessment, including the patchless rename.
        self.assertGreater(call.call_count, 1)
        self.assertEqual(remaining, [])
        self.assertEqual(len(findings), len(fragments))
        self.assertEqual(findings[-1]["previous_filename"], GOLDEN)
        offset = 0
        digest = hashlib.sha256(patch.encode()).hexdigest()
        for fragment in fragments[:-1]:
            self.assertTrue(fragment["patch"].startswith("1|"))
            self.assertEqual(fragment["patch_sha256"], digest)
            self.assertEqual(fragment["patch_start"], offset)
            recovered = "".join(line.partition("|")[2] for line in StringIO(fragment["patch"]))
            self.assertEqual(recovered, patch[offset:fragment["patch_end"]])
            offset = fragment["patch_end"]
        self.assertEqual(offset, len(patch))

    def test_incomplete_or_misleading_summaries_fail_closed(self):
        # GIVEN: Two complete findings cover both fragments of the same batch.
        files = [changed(GOLDEN), changed("kernel/tests/case.rs")]
        call = Mock(return_value={"findings": [finding(), finding("1")]})
        _, findings = summarize_tests(files, call)
        self.assertEqual([row["id"] for row in findings], ["0", "1"])

        # WHEN: The model omits a finding or returns an invalid field or quote.
        invalid_id = "Unknown or duplicate test finding ID"
        malformed = "Invalid field at .*findings.*: expected"
        for rows, expected in (
            ([], "Expected one finding per test fragment"),
            ([finding(), finding("1", summary="x" * 24_000)],
             "Test reply exceeds the output limit"),
            ([finding(), finding()], invalid_id),
            ([finding("2"), finding("1")], invalid_id),
            ([finding(), finding("1", path="unexpected.rs")], malformed),
            ([finding(), finding("1", limitations="none")], malformed),
            ([finding(), finding("1", change="unknown")], malformed),
            ([finding(), finding("1", limitations=[""])], "Invalid finding field limitations"),
            ([finding(), finding("1", summary=" ")], "Invalid finding field summary"),
            ([finding(), finding("1", before_lines=[2, 3])], "Invalid test quote side"),
            ([finding(), finding("1", after_lines=[1, 1])], "Invalid test quote side"),
            ([finding(), finding("1", after_lines=[3, 4])], "Invalid test quote range"),
            ([finding(), finding("1", before_lines=[True, 2])], malformed),
        ):
            # THEN: Each case fails at the corresponding validation rule.
            with self.subTest(expected=expected), self.assertRaisesRegex(InvalidJudgment, expected):
                summarize_tests(files, Mock(return_value={"findings": rows}))

    def test_quote_range_accepts_up_to_three_lines_including_context(self):
        # GIVEN: An unchanged line and three additions are all valid on the after side.
        patch = "@@ -1 +1,4 @@\n keep\n+a\n+b\n+c"
        files = [dict(changed(GOLDEN, patch), additions=3, deletions=0)]

        def summarize_span(span):
            row = finding(before_lines=[2, 2], after_lines=span)
            _, findings = summarize_tests(files, Mock(return_value={"findings": [row]}))
            return findings[0]

        # WHEN: The model quotes three consecutive lines starting with context.
        result = summarize_span([2, 4])

        # THEN: Context is valid on either side, and the range includes both endpoints.
        self.assertEqual(result["before"], " keep")
        self.assertEqual(result["after"], " keep\n+a\n+b")
        for span in ([2], [2, 3, 4], [3, 2], [0, 1], [2, 5]):
            with self.subTest(span=span), self.assertRaisesRegex(
                    InvalidJudgment, "Invalid test quote range"):
                summarize_span(span)

    def test_finding_limits_are_inclusive(self):
        # GIVEN: A finding fills each field budget and the combined budget including empty quotes.
        row = finding(summary="s" * 800, test_cases=["t" * 160] + ["t"] * 5,
                      limitations=["l" * 240, "a", "b", ""], before_lines=None, after_lines=None)
        padding = 1_600 - len(json.dumps(dict(row, before="", after="")))
        row["limitations"][-1] = "c" * padding
        files = [changed(GOLDEN)]
        _, findings = summarize_tests(files, Mock(return_value={"findings": [row]}))
        self.assertEqual(findings[0]["limitations"], row["limitations"])

        # WHEN: One field or the combined finding exceeds its budget by one.
        for invalid, message in (
            (finding(summary="s" * 801), "Invalid finding field summary"),
            (finding(test_cases=["t"] * 7), "Invalid finding field test_cases"),
            (finding(test_cases=["t" * 161]), "Invalid finding field test_cases"),
            (finding(limitations=["l"] * 5), "Invalid finding field limitations"),
            (finding(limitations=["l" * 241]), "Invalid finding field limitations"),
            (dict(row, limitations=[*row["limitations"][:-1], "c" * (padding + 1)]),
             "Test finding and quotes exceed the output limit"),
        ):
            # THEN: The failing limit determines the diagnostic.
            with self.subTest(message=message), self.assertRaisesRegex(InvalidJudgment, message):
                summarize_tests(files, Mock(return_value={"findings": [invalid]}))

    def test_invalid_evidence_stops_before_the_first_batch(self):
        # GIVEN: Valid fragments already fill a batch before the malformed file.
        files = [changed(f"tests/{n}.snap") for n in range(11)]
        for file, message in (
            (changed(""), "Missing file path"),
            (dict(changed(GOLDEN), previous_filename=1), "Invalid previous filename"),
            (dict(changed(GOLDEN), previous_filename=None), "Invalid previous filename"),
            (dict(changed(GOLDEN), previous_filename=" "), "Invalid previous filename"),
            (dict(changed(GOLDEN), url=" "), "Missing test URL"),
            (changed(GOLDEN, ""), "Missing test patch"),
            (dict(changed(GOLDEN, ""), metadata_only=True, deletions=0), "Missing test patch"),
            (dict(changed(GOLDEN), headers="a" * 100_000), "Test fragment exceeds the input limit"),
        ):
            with self.subTest(message=message):
                call = Mock()
                # WHEN: A later fragment cannot be summarized safely.
                with self.assertRaisesRegex(EvidenceError, message):
                    summarize_tests([*files, file], call)
                # THEN: No earlier batch has spent a model call.
                call.assert_not_called()

    def test_single_patch_line_must_fit_with_its_number_and_json_quotes(self):
        # GIVEN: The serialized numbered line exactly fills a fragment.
        line = "+" + "a" * (60_000 - len(json.dumps("1|+")))
        call = Mock(return_value={"findings": [finding(before_lines=None, after_lines=[1, 1])]})
        summarize_tests([changed(GOLDEN, line)], call)
        call.assert_called_once()

        # WHEN: The same line grows by one byte.
        call.reset_mock()
        with self.assertRaisesRegex(EvidenceError, "Test line exceeds the fragment limit"):
            summarize_tests([changed(GOLDEN, line + "a")], call)
        # THEN: The classifier cannot split the line across two fragments.
        call.assert_not_called()

    def test_aggregate_limit_includes_metadata_from_every_batch(self):
        # GIVEN: Each file fits in a separate batch, but together they exceed 1.5 MB.
        files = [dict(changed(f"tests/{n}.snap"), headers="a" * 95_000) for n in range(16)]

        # WHEN: The classifier collects all the individually valid findings.
        call = Mock(side_effect=summarize_batch)
        message = "Summarized test evidence exceeds the input limit"
        with self.assertRaisesRegex(EvidenceError, message):
            summarize_tests(files, call)
        # THEN: Only the aggregate limit prevents forwarding them to the main assessment.
        self.assertEqual(call.call_count, len(files))

    def test_empty_golden_and_long_unicode_quotes_preserve_coverage(self):
        # GIVEN: An empty golden accompanies test lines larger than the serialized quote limit.
        empty = dict(changed(GOLDEN, ""), status="added", additions=0, deletions=0,
                     metadata_only=True)
        line = "é" * 149
        test = changed("tests/test_output.py", f"@@ -1 +1 @@\n-{line}\n+{line}!")
        call = Mock(return_value={"findings": [
            finding("0", before_lines=None, after_lines=None), finding("1")]})

        # WHEN: The model returns a finding for each file.
        remaining, findings = summarize_tests([empty, test], call)

        # THEN: Both files survive and both excerpts keep diff text within the byte limit.
        self.assertEqual(remaining, [])
        self.assertEqual([f["path"] for f in findings], [GOLDEN, test["path"]])
        for side, sign in (("before", "-"), ("after", "+")):
            excerpt = findings[1][side]
            self.assertTrue(findings[1][f"{side}_truncated"])
            self.assertTrue((sign + line).startswith(excerpt))
            self.assertGreater(len(excerpt), 1)
            self.assertLessEqual(len(json.dumps(excerpt)) - 2, 300)

    def test_moves_between_production_and_tests_keep_the_raw_patch(self):
        for old, new in [(GOLDEN, "xtask/src/error.rs"), ("xtask/src/error.rs", GOLDEN)]:
            with self.subTest(old=old, new=new):
                files = [dict(changed(new), previous_filename=old, status="renamed")]
                call = Mock()
                self.assertEqual(summarize_tests(files, call), (files, []))
                call.assert_not_called()
