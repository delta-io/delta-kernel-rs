"""Protocol-law cases and fault tests for the finite legality transport and independent oracle."""

import copy
from collections import Counter
import itertools
import unittest

from harness import FORMAL, Worker
import legality_space as space


class LegalityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lean = Worker(FORMAL / ".lake/build/bin/delta-state")

    @classmethod
    def tearDownClass(cls):
        cls.lean.__exit__()

    def checked(self, request):
        response = self.lean.request(request)
        self.assertNotIn("error", response)
        self.assertEqual(space.normalized(response), space.normalized(space.reference(request)))
        return response

    def test_exhaustive_short_histories_and_feature_constraint_interactions_agree(self):
        report = space.run(2, self.lean, progress_every=0)
        self.assertEqual(report["histories"], 4 * (1 + 14 + 14 ** 2) + 67)
        self.assertGreater(report["accepted"], 0)
        self.assertGreater(report["rejected"], 0)
        self.assertIn("appendOnly", report["rejectionsByObligation"])
        self.assertIn("existingChecks", report["rejectionsByObligation"])

    def test_refresh_keeps_one_copy_but_compaction_must_preserve_duplicate_rows(self):
        refreshed = self.checked(space.fixture(("add-a", "refresh-a")))
        self.assertTrue(refreshed["legal"])
        self.assertEqual(refreshed["rows"], [1, 1])
        for profile in ("multiplicity", "values"):
            with self.subTest(profile=profile):
                response = self.checked(space.fixture(("add-a", "compact-a-b"), profile))
                self.assertFalse(response["legal"])
                self.assertEqual(response["rejection"]["obligations"], ["dataUnchanged"])
                self.assertEqual(response["version"], 1)
                self.assertEqual(response["rows"], [1, 1])

    def test_true_actions_do_not_hide_false_group_data_loss(self):
        response = self.checked(space.fixture(("add-a", "mixed-loss")))
        self.assertEqual(response["rejection"]["obligations"], ["dataUnchanged"])
        self.assertEqual(response["rows"], [1, 1])

    def test_atomic_dv_action_permutations_have_the_same_acceptance_and_rows(self):
        request = space.fixture(("add-a", "dv-rearrange"))
        expected = self.checked(request)
        for actions in itertools.permutations(request["commits"][2]):
            permuted = copy.deepcopy(request)
            permuted["commits"][2] = list(actions)
            self.assertEqual(space.normalized(self.checked(permuted)), space.normalized(expected))
        rejected = self.checked(space.fixture(("add-a", "dv-rearrange"), "multiplicity"))
        self.assertEqual(rejected["rejection"]["obligations"], ["dataUnchanged"])

    def test_dv_fixtures_only_delete_physical_rows_and_report_the_matching_cardinality(self):
        for profile in space.ROW_PROFILES:
            files = space.fixture(profile=profile)["legality"]["files"]
            plain, _, dv = files
            self.assertFalse(Counter(dv["rows"]) - Counter(plain["rows"]))
            self.assertEqual(dv["deletionVector"]["cardinality"],
                             len(plain["rows"]) - len(dv["rows"]))
            self.assertEqual(dv["stats"], plain["stats"])
            self.assertEqual(dv["size"], plain["size"])

    def test_new_check_validates_old_rows_even_when_the_commit_removes_them(self):
        name, request = next((name, request) for name, request in space.curated_cases()
                             if name == "check-creation-removes-invalid-old-rows")
        response = self.checked(request)
        self.assertEqual(response["rejection"]["obligations"], ["existingChecks"])
        self.assertEqual(response["version"], 1)
        self.assertCountEqual(response["rows"], [None, 1])

    def test_null_and_false_constraints_reject_only_nonempty_added_rows(self):
        for kind in ("checks", "invariants"):
            for constraint in ("false", "null"):
                request = space.fixture(("add-a",))
                request["legality"]["metadata"][0][kind] = [constraint]
                response = self.checked(request)
                self.assertEqual(response["rejection"]["obligations"],
                                 ["addedRows" if kind == "checks" else "insertedRows"])
                request["legality"]["files"][0]["rows"] = []
                space.with_insertions(request)
                self.assertTrue(self.checked(request)["legal"])

    def test_new_invariants_do_not_turn_existing_add_refreshes_into_row_insertions(self):
        cases = dict(space.curated_cases())
        refresh = self.checked(cases["new-invariant/refresh-a"])
        self.assertTrue(refresh["legal"])
        self.assertEqual(refresh["version"], 3)
        self.assertEqual(refresh["rows"], [0, 0])
        inserted = self.checked(cases["new-invariant/add-b"])
        self.assertEqual(inserted["rejection"]["obligations"], ["insertedRows"])
        self.assertEqual(inserted["version"], 2)
        for operation in ("dv-change", "compact-a-b"):
            with self.subTest(operation=operation):
                self.assertTrue(self.checked(cases[f"new-invariant/{operation}"])["legal"])

    def test_missing_duplicate_and_unknown_interpretations_are_input_errors(self):
        mutations = (
            (lambda r: r["legality"]["files"].clear(), "missing logical-file"),
            (lambda r: r["legality"]["metadata"].clear(), "missing metadata"),
            (lambda r: r["legality"]["insertions"].clear(), "missing inserted-row"),
            (lambda r: r["legality"]["insertions"].append(r["legality"]["insertions"][0]),
             "duplicate inserted-row"),
            (lambda r: r["legality"]["files"].append(r["legality"]["files"][0]),
             "duplicate logical-file"),
            (lambda r: r["legality"]["metadata"].append(r["legality"]["metadata"][0]),
             "duplicate metadata"),
            (lambda r: r["legality"]["metadata"][0].update(checks=["SQL"]),
             "constraint outside finite vocabulary"),
            (lambda r: r["legality"]["metadata"][0].update(version=99),
             "metadata interpretation outside history"),
            (lambda r: r["legality"]["metadata"].append({"version": 1}),
             "metadata interpretation requires a metadata action"),
            (lambda r: r["commits"][1][0]["add"].pop("dataChange"), "dataChange"),
        )
        for mutate, message in mutations:
            with self.subTest(message=message):
                request = space.fixture(("add-a",))
                mutate(request)
                response = self.lean.request(request)
                self.assertEqual(response["error"]["kind"], "input")
                self.assertIn(message, response["error"]["message"])
        self.assertTrue(self.checked(space.fixture())["legal"])

    def test_search_detects_acceptance_and_row_multiplicity_disagreements(self):
        class Corrupted:
            def __init__(self, lean, corrupt):
                self.lean, self.corrupt = lean, corrupt

            def request(self, request):
                response = self.lean.request(request)
                self.corrupt(response)
                return response

        for corrupt in (lambda r: r.update(legal=not r["legal"]),
                        lambda r: r["rows"].append(1)):
            with self.subTest(corrupt=corrupt):
                with self.assertRaises(AssertionError):
                    space.run(0, Corrupted(self.lean, corrupt), progress_every=0)

    def test_semantic_transport_is_removed_before_rust_reads_and_rejections_bypass_rust(self):
        class EchoSnapshots:
            def __init__(self, lean):
                self.lean = lean
                self.count = 0

            def request(inner, request):
                self.assertNotIn("legality", request)
                states = inner.lean.request(request)["snapshots"]
                inner.count += 1
                return {"snapshots": states, "incrementalSnapshots": states,
                        "updatedSnapshots": states, "latestSnapshot": states[-1]}

        kernel = EchoSnapshots(self.lean)
        report = space.run(1, self.lean, kernel, batch_sizes=(1,), progress_every=0)
        self.assertEqual(report["rustReadComparisons"], kernel.count)
        self.assertEqual(kernel.count, 44)
        self.assertEqual(report["rustReadPaths"], 4 * kernel.count)


if __name__ == "__main__":
    unittest.main()
