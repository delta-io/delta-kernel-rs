"""Independent codec vectors and corruption tests for physical row conformance."""

import copy
import struct
import unittest
import zlib
from unittest.mock import Mock

import harness
import physical_space as space


class PhysicalCodecs(unittest.TestCase):
    def test_z85_reference_vector_and_alignment(self):
        self.assertEqual(space.z85(bytes.fromhex("864fd26fb559f75b")), "HelloWorld")
        self.assertEqual(space.z85(b"\0"), "00000")

    def test_array_and_run_container_golden_bytes(self):
        self.assertEqual(space.roaring32([2, 0, 2]).hex(),
                         "3a30000001000000000001001000000000000200")
        self.assertEqual(space.roaring32([0, 1, 2, 4], runs=True).hex(),
                         "3b300000010000030002000000020004000000")
        self.assertEqual(space.roaring32([]), bytes.fromhex("3a30000000000000"))

    def test_64_bit_envelope_bucket_keys_and_nonnegative_bounds(self):
        data = space.dv_bytes([0, 2 ** 32 + 3])
        self.assertEqual(struct.unpack_from("<IQI", data), (1681511377, 2, 0))
        # Each single-member 32-bit bitmap occupies 18 bytes after its four-byte bucket key.
        self.assertEqual(struct.unpack_from("<I", data, 12 + 4 + 18)[0], 1)
        for index in (-1, 2 ** 63):
            with self.assertRaises(ValueError):
                space.dv_bytes([index])

    def test_on_disk_file_version_offsets_lengths_and_crc(self):
        descriptors, files = space.vectors([{0, 3}, {1, 2, 4}], "uuid")
        data = bytes(files[0]["bytes"])
        self.assertEqual(data[0], 1)
        self.assertEqual(descriptors[0]["offset"], 1)
        for descriptor, positions in zip(descriptors, ({0, 3}, {1, 2, 4})):
            offset = descriptor["offset"]
            length = struct.unpack_from(">I", data, offset)[0]
            payload = data[offset + 4:offset + 4 + length]
            self.assertEqual(length, descriptor["sizeInBytes"])
            self.assertEqual(payload, space.dv_bytes(positions))
            self.assertEqual(struct.unpack_from(">I", data, offset + 4 + length)[0],
                             zlib.crc32(payload))
        self.assertGreater(descriptors[1]["offset"], descriptors[0]["offset"])
        self.assertEqual(space.dv_id(descriptors[0]),
                         "u" + descriptors[0]["pathOrInlineDv"] + "@1")


class PhysicalRows(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lean = harness.Worker(harness.FORMAL / ".lake/build/bin/delta-state")

    @classmethod
    def tearDownClass(cls):
        cls.lean.__exit__()

    def trace(self):
        spec = space.fixture(mask=5, mapping="name", form="v2-json")
        physical = [dict(path=file["path"], rows=file["rows"], size=300 + len(file["rows"]))
                    for file in spec["physicalRead"]["files"]]
        request = space.request_for(spec, physical)
        expected = self.lean.request(request)
        self.assertNotIn("invalid", expected)
        self.assertNotIn("error", expected)
        loads = []
        for query, outcome in zip(request["loads"], expected["loads"]):
            loads.append(dict(targetVersion=query["targetVersion"],
                baseVersion=query.get("baseVersion"), crcReplay=query["crcReplay"],
                snapshot=copy.deepcopy(outcome["snapshot"]),
                rows=space.expected_rows(request, outcome["snapshot"]),
                checkpointVersion=2, hasChecksum=False))
        return request, expected, dict(loads=loads, physicalFiles=physical)

    def test_indexed_rows_restore_and_delete_without_losing_duplicate_occurrences(self):
        request, expected, actual = self.trace()
        self.assertEqual(space.compare(request, expected, actual, self.lean).kind, "match")
        self.assertEqual(space.compare(request, expected, actual, self.lean).detail["rowComparisons"], 18)
        self.assertEqual(len(expected["physicalRows"][2]), 9)
        self.assertEqual(len(expected["physicalRows"][3]), 5)
        self.assertEqual(len(expected["physicalRows"][4]), 5)
        self.assertEqual(len(expected["physicalRows"][5]), 11)
        self.assertEqual(expected["physicalRows"][6], [])

    def test_actual_outputs_are_certified_in_arbitrary_order(self):
        request, expected, actual = self.trace()
        for load in actual["loads"]:
            load["rows"].reverse()
        compared = space.compare(request, expected, actual, self.lean)
        self.assertEqual(compared.kind, "match")
        self.assertEqual(compared.detail["certifiedReads"], 18)

    def test_certificate_tampering_is_rejected_by_lean(self):
        request, expected, actual = self.trace()
        snapshot = expected["loads"][0]["snapshot"]
        certificate = space.read_certificate(request, snapshot, actual["loads"][0]["rows"])
        self.assertTrue(self.lean.request({**request, "readCertificates": [certificate]})
                        ["readChecks"][0])
        duplicated = copy.deepcopy(certificate)
        repeated = [i for i, value in enumerate(certificate["rows"]) if value == 1]
        self.assertGreaterEqual(len(repeated), 2)
        duplicated["occurrences"][repeated[1]] = duplicated["occurrences"][repeated[0]]
        mutations = [
            duplicated,
            {**certificate, "occurrences": certificate["occurrences"][:-1]},
            {**certificate, "rows": certificate["rows"][:-1]},
        ]
        for field, value in (("index", 999), ("index", 0),
                             ("path", "missing.parquet"), ("dvId", "wrong-dv")):
            changed = copy.deepcopy(certificate)
            # A's first eligible row is at position 1 for mask 5; position 0 is deleted.
            target = next(occurrence for occurrence in changed["occurrences"]
                          if occurrence["path"] == "a.parquet")
            self.assertNotEqual(target["index"], 0)
            target[field] = value
            mutations.append(changed)
        for changed in mutations:
            with self.subTest(certificate=changed):
                self.assertEqual(self.lean.request({**request, "readCertificates": [changed]})
                                 ["readChecks"], [False])

    def test_lean_certification_cannot_be_skipped_or_forged(self):
        request, expected, actual = self.trace()
        for response in ({}, {"readChecks": []}, {"readChecks": [1] * 18},
                         {"readChecks": [False] * 18}):
            def reply(query):
                if "snapshotCertificates" in query:
                    return self.lean.request(query)
                return response

            with self.subTest(response=response), self.assertRaises(harness.WorkerError):
                space.compare(request, expected, actual, Mock(request=reply))

    def test_correct_rows_cannot_certify_a_corrupt_or_missing_snapshot(self):
        request, expected, actual = self.trace()
        snapshot = expected["loads"][0]["snapshot"]
        certificate = space.read_certificate(request, snapshot, actual["loads"][0]["rows"])
        for mutation in (
                lambda c: c.pop("snapshot"),
                lambda c: c["snapshot"]["activeFiles"].clear(),
                lambda c: c["snapshot"]["fileMetrics"].update(numFiles=0),
                lambda c: c["snapshot"].update(version=0)):
            changed = copy.deepcopy(certificate)
            mutation(changed)
            with self.subTest(mutation=mutation):
                self.assertEqual(self.lean.request({**request, "readCertificates": [changed]})
                                 ["readChecks"], [False])

    def test_lost_duplicates_wrong_values_and_unapplied_dvs_fail(self):
        request, expected, actual = self.trace()
        mutations = (
            lambda a: a["loads"][0]["rows"].pop(),
            lambda a: a["loads"][0]["rows"][0].update(id=999),
            lambda a: a["loads"][0]["rows"].append(dict(id=None)),
            lambda a: a["loads"][4]["rows"][0].update(renamed=-999),
        )
        for mutation in mutations:
            corrupted = copy.deepcopy(actual)
            mutation(corrupted)
            with self.subTest(mutation=mutation):
                result = space.compare(request, expected, corrupted, self.lean)
                self.assertEqual(result.kind, "mismatch")
                self.assertEqual(result.detail["path"], "loads.rows")

    def test_state_row_and_materialization_evidence_cannot_be_omitted(self):
        request, expected, actual = self.trace()
        corrupted = copy.deepcopy(actual)
        corrupted["loads"][0]["snapshot"]["activeFiles"].clear()
        self.assertEqual(space.compare(request, expected, corrupted, self.lean).kind, "mismatch")
        for mutation in (
                lambda a: a.pop("physicalFiles"),
                lambda a: a["loads"][0].pop("rows"),
                lambda a: a["physicalFiles"][0]["rows"].pop(),
                lambda a: a["loads"][0]["rows"][0].update(unexpected=0)):
            corrupted = copy.deepcopy(actual)
            mutation(corrupted)
            with self.assertRaises(harness.WorkerError):
                space.compare(request, expected, corrupted, self.lean)

    def test_missing_out_of_bounds_or_incorrect_semantic_dv_meanings_are_rejected(self):
        request, expected, actual = self.trace()
        for meaning in (None, [8000]):
            candidate = copy.deepcopy(request)
            identity = next(iter(candidate["deletions"]))
            if meaning is None:
                candidate["deletions"].pop(identity)
            else:
                candidate["deletions"][identity] = meaning
            self.assertEqual(self.lean.request(candidate).get("error", {}).get("kind"), "input")
        corrupted = copy.deepcopy(expected)
        corrupted["physicalRows"][2][0] = 999
        with self.assertRaises(harness.WorkerError):
            space.compare(request, corrupted, actual, self.lean)

    def test_known_cleanup_case_keeps_its_success_expectation_when_enabled(self):
        spec = space.fixture(form="v1")
        physical = [dict(path=file["path"], rows=file["rows"], size=300 + len(file["rows"]))
                    for file in spec["physicalRead"]["files"]]
        request = space.request_for(spec, physical, include_known_cleanup=True)
        expected = self.lean.request(request)
        queries = [(query, result) for query, result in zip(request["loads"], expected["loads"])
                   if query["targetVersion"] == query.get("baseVersion")]
        self.assertEqual(len(queries), 2)
        self.assertTrue(all(result["available"] for _, result in queries))

    def test_large_file_probes_keep_each_semantic_transition_and_forward_crc(self):
        request, _, _ = self.trace()
        queries = space.quick_loads(request)
        self.assertEqual(len(queries), 5)
        self.assertEqual({query["targetVersion"] for query in queries}, {2, 3, 4, 5, 6})
        self.assertTrue(any(query.get("baseVersion") == 2 and query["targetVersion"] == 3
                            and query["crcReplay"] for query in queries))


if __name__ == "__main__":
    unittest.main()
