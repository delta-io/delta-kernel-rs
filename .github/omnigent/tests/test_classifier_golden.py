"""Feed fixed replies to the test-only pass and verify patch routing, coverage and citations."""

import json
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock

sys.path.insert(0, str(Path(__file__).parents[1]))
try:
    from classifier.golden import EvidenceError, summarize_tests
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
            self.assertEqual(result["limitations"], ["No caller is shown."])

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
        recovered = "".join(line.partition("|")[2] for fragment in fragments
                            for line in fragment["patch"].splitlines(keepends=True))
        self.assertEqual(recovered, patch)

    def test_incomplete_or_misleading_summaries_fail_closed(self):
        # GIVEN: Two complete findings cover both fragments of the same batch.
        files = [changed(GOLDEN), changed("kernel/tests/case.rs")]
        call = Mock(return_value={"findings": [finding(), finding("1")]})
        _, findings = summarize_tests(files, call)
        self.assertEqual([row["id"] for row in findings], ["0", "1"])

        # WHEN: The model omits a finding or returns an invalid field or quote.
        invalid = "Invalid or duplicate test finding"
        for rows, expected in (
            ([], "Expected one finding per test fragment"),
            ([finding(), finding()], invalid),
            ([finding("2"), finding("1")], invalid),
            ([finding(), finding("1", path="unexpected.rs")], invalid),
            ([finding(), finding("1", limitations="none")], "Invalid test limitations"),
            ([finding(), finding("1", summary=" ")], invalid),
            ([finding(), finding("1", before_lines=[2, 3])], "Invalid test quote side"),
            ([finding(), finding("1", after_lines=[1, 1])], "Invalid test quote side"),
            ([finding(), finding("1", after_lines=[3, 4])], "Invalid test quote range"),
            ([finding(), finding("1", before_lines=[True, 2])], "Invalid test quote range"),
        ):
            # THEN: Each case fails at the corresponding validation rule.
            with self.subTest(rows=rows), self.assertRaisesRegex(ValueError, expected):
                summarize_tests(files, Mock(return_value={"findings": rows}))

    def test_missing_patch_cannot_be_replaced_by_a_summary(self):
        call = Mock(return_value={"findings": [finding()]})
        with self.assertRaisesRegex(EvidenceError, "Missing test patch"):
            summarize_tests([changed(GOLDEN, "")], call)
        call.assert_not_called()

    def test_empty_golden_and_long_unicode_quotes_preserve_coverage(self):
        empty = dict(changed(GOLDEN, ""), status="added", additions=0, deletions=0,
                     metadata_only=True)
        line = "é" * 149
        test = changed("tests/test_output.py", f"@@ -1 +1 @@\n-{line}\n+{line}!")
        call = Mock(return_value={"findings": [
            finding("0", before_lines=None, after_lines=None), finding("1")]})
        remaining, findings = summarize_tests([empty, test], call)
        self.assertEqual(remaining, [])
        self.assertEqual([f["path"] for f in findings], [GOLDEN, test["path"]])
        self.assertTrue(findings[1]["after_truncated"])
        self.assertTrue(("+" + line).startswith(findings[1]["after"]))

    def test_moves_between_production_and_tests_keep_the_raw_patch(self):
        for old, new in [(GOLDEN, "xtask/src/error.rs"), ("xtask/src/error.rs", GOLDEN)]:
            with self.subTest(old=old, new=new):
                files = [dict(changed(new), previous_filename=old, status="renamed")]
                call = Mock()
                self.assertEqual(summarize_tests(files, call), (files, []))
                call.assert_not_called()
