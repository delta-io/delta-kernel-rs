"""Protocol column-writer boundaries, independent finite comparisons, and harness fault tests."""

import copy
import itertools
import unittest

from harness import FORMAL, Worker, remove_file
import column_space as columns
import legality_space as base


class ColumnTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lean = Worker(FORMAL / ".lake/build/bin/delta-state")

    @classmethod
    def tearDownClass(cls):
        cls.lean.__exit__()

    def checked(self, request):
        response = self.lean.request(request)
        self.assertNotIn("error", response)
        self.assertEqual(base.normalized(response), base.normalized(columns.reference(request)))
        return response

    def test_bounded_column_histories_agree_with_independent_oracle(self):
        report = columns.run(self.lean, depth=2)
        self.assertEqual(report["histories"], 45 * (1 + 4 + 16) * 3 + 16 + 36)
        self.assertGreater(report["accepted"], 0)
        self.assertGreater(report["rejected"], 0)
        self.assertEqual(report["rustWriteComparisons"], 0)

    def test_identity_order_and_skips_do_not_change_the_committed_watermark(self):
        for step in (-2, 2):
            for indices in itertools.permutations((1, 2, 3)):
                request = columns.identity_fixture(1, step, 0, indices)
                response = self.checked(request)
                self.assertTrue(response["legal"])
                self.assertCountEqual(response["rows"], [1] + [1 + i * step for i in indices])

    def test_rejected_identity_update_preserves_files_rows_version_and_watermark_prefix(self):
        request = columns.identity_fixture(1, 2, 0, (1, 2), proposed="wrong")
        response = self.checked(request)
        self.assertEqual(response["rejection"], dict(kind="columns", version=2,
                                                   obligations=["identities"]))
        self.assertEqual(response["version"], 1)
        self.assertEqual(response["rows"], [1])
        self.assertEqual(len(response["acceptedVersions"]), 2)

    def test_freshness_checks_live_values_even_without_an_assumed_watermark_bound(self):
        request = columns.identity_fixture(1, 2, 0, (1,))
        # A deliberately inconsistent old-row interpretation cannot evade the live-value check
        # just because the supplied old watermark is smaller. This is a negative semantic input.
        for file in request["legality"]["files"]:
            if file["path"] == "written-1.parquet":
                file["rows"] = [3]
        response = self.checked(request)
        self.assertEqual(response["rejection"]["obligations"], ["identityFreshness"])
        self.assertEqual(response["version"], 1)

    def test_long_edges_and_overflow_in_both_directions(self):
        for start, step in ((columns.LONG_MAX, 1), (columns.LONG_MIN, -1)):
            boundary = columns.identity_fixture(start, step, None, (0,))
            self.assertTrue(self.checked(boundary)["legal"])
            response = self.checked(columns.identity_fixture(start, step, 0, (1,)))
            self.assertEqual(response["rejection"]["version"], 2)
            self.assertEqual(response["rejection"]["obligations"], ["identities"])

    def test_identity_attributes_and_explicit_insert_policy(self):
        for field, value in (("start", 99), ("step", 3), ("allowExplicitInsert", True)):
            request = columns.identity_fixture(1, 2, 0, ())
            request["legality"]["columnWrites"]["metadata"][-1]["identities"][0][field] = value
            self.assertEqual(self.checked(request)["rejection"]["obligations"], ["identities"])
        for allow in (False, True):
            request = columns.identity_fixture(1, 2, None, ())
            for metadata in request["legality"]["columnWrites"]["metadata"]:
                metadata["identities"][0]["allowExplicitInsert"] = allow
            write = request["legality"]["columnWrites"]["commits"][2]["identities"][0]
            # Explicit-enabled mode permits user values, including repetitions.
            write["explicitValues"] = [42, 42]
            columns.write_rows(request, 2, [42, 42])
            self.assertEqual(self.checked(request)["legal"], allow)

    def test_generated_cells_apply_to_rewrites_but_refreshes_write_no_rows(self):
        for rewrite in (False, True):
            request = columns.fixture()
            columns.write_rows(request, 1, [1])
            req = columns.requirements()
            req["generated"] = ["zero"]
            columns.set_metadata(request, 2, req)
            original = request["commits"][1][0]["add"]
            if rewrite:
                columns.write_rows(request, 2, [1], data_change=False)
                removed = remove_file(original)
                removed["remove"]["dataChange"] = False
                request["commits"][2].append(removed)
            else:
                refresh = copy.deepcopy(original)
                refresh["dataChange"] = False
                request["commits"][2].append({"add": refresh})
            response = self.checked(request)
            self.assertEqual(response["legal"], not rewrite)
            if rewrite:
                self.assertEqual(response["rejection"]["obligations"], ["generated"])
                self.assertEqual(response["rows"], [1])

    def test_default_new_column_and_variant_metadata_rules(self):
        request = columns.fixture()
        req = columns.requirements()
        req["defaults"] = ["id"]
        columns.set_metadata(request, 1, req)
        self.assertTrue(self.checked(request)["legal"])
        request["legality"]["columnWrites"]["commits"][1]["addedColumns"] = ["id"]
        self.assertEqual(self.checked(request)["rejection"]["obligations"], ["newColumns"])
        request = columns.fixture()
        request["legality"]["columnWrites"]["metadata"][0]["variantDefaultsNull"] = False
        self.assertEqual(self.checked(request)["rejection"]["obligations"], ["variantDefaults"])

    def test_legacy_and_feature_support_for_each_column_family(self):
        for family, feature, introduced in (("generated", "generatedColumns", 4),
                ("defaults", "allowColumnDefaults", 7), ("identities", "identityColumns", 6)):
            for version, declared in itertools.product(range(3, 8), (False, True)):
                request = columns.fixture()
                protocol = dict(minReaderVersion=1, minWriterVersion=version)
                if version == 7:
                    protocol["writerFeatures"] = [feature] if declared else []
                request["commits"][0][0]["protocol"] = protocol
                metadata = request["legality"]["columnWrites"]["metadata"][0]
                if family == "identities":
                    metadata[family] = [dict(name="id", start=1, step=1,
                        allowExplicitInsert=False, highWaterMark=None)]
                    for write in request["legality"]["columnWrites"]["commits"]:
                        write[family] = [dict(name="id", generated=[], explicitValues=[])]
                else:
                    metadata[family] = ["identity" if family == "generated" else "id"]
                expected = (introduced <= version <= 6) or version == 7 and declared
                self.assertEqual(self.checked(request)["legal"], expected,
                                 (family, version, declared))

    def test_missing_duplicate_and_unknown_column_meanings_are_input_errors(self):
        mutations = (
            (lambda c: c["metadata"].clear(), "missing column metadata"),
            (lambda c: c["commits"].clear(), "missing column-write"),
            (lambda c: c["commits"].append(c["commits"][0]), "duplicate column-write"),
            (lambda c: c["metadata"].append(c["metadata"][0]), "duplicate column metadata"),
            (lambda c: c["metadata"][0].update(generated=["sql"]), "finite vocabulary"),
            (lambda c: c["commits"][0].pop("rows"), "rows"),
            (lambda c: c["commits"][0].update(version=99), "outside history"),
        )
        for mutate, message in mutations:
            request = columns.fixture()
            mutate(request["legality"]["columnWrites"])
            self.assertIn(message, self.lean.request(request)["error"]["message"])
        request = columns.identity_fixture(1, 1, 0, (1,))
        request["legality"]["columnWrites"]["commits"][2]["identities"] = []
        self.assertIn("each current identity", self.lean.request(request)["error"]["message"])

    def test_oracle_detects_deliberately_corrupted_acceptance_and_partial_publication(self):
        request = columns.identity_fixture(1, 1, 0, (1,), proposed="wrong")
        correct = self.checked(request)
        for field, wrong in (("legal", True), ("version", 2), ("rows", [1, 2])):
            corrupted = copy.deepcopy(correct)
            corrupted[field] = wrong
            self.assertNotEqual(base.normalized(corrupted),
                                base.normalized(columns.reference(request)))


if __name__ == "__main__":
    unittest.main()
