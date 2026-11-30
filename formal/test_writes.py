"""Fault tests for public write traces, requested rows, physical statistics and read coverage."""

import copy
import json
import unittest

from harness import FORMAL, Worker, add_file, creation
from legality_space import SearchMismatch
import write_space as space


class WriteTraceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lean = Worker(FORMAL / ".lake/build/bin/delta-state")

    @classmethod
    def tearDownClass(cls):
        cls.lean.__exit__()

    def trace(self, rejection=False, ict=False):
        request = space.fixture(("append-a",))
        created = creation()
        if ict:
            metadata = next(a["metaData"] for a in created if "metaData" in a)
            metadata["configuration"]["delta.enableInCommitTimestamps"] = "true"
            created.insert(0, dict(commitInfo=dict(inCommitTimestamp=10)))
        added = add_file("a.parquet")["add"]
        added["stats"] = json.dumps(dict(numRecords=3, minValues=dict(id=1),
                                        maxValues=dict(id=1), nullCount=dict(id=1)))
        actions = [dict(add=added)]
        if ict:
            actions.insert(0, dict(commitInfo=dict(inCommitTimestamp=11)))
        commits = [created, actions]
        snapshots = self.lean.request(dict(commits=commits))["snapshots"]
        initial = dict(snapshot=snapshots[0], rows=[])
        probe = dict(snapshot=snapshots[1], rows=[None, 1, 1])
        modes = {mode: copy.deepcopy(probe) for mode in
                 ("postCommit", "cold", "latest", "incremental", "originalBase")}
        actual = dict(commits=commits, outcomes=[dict(step=0, committed=True, version=1,
                                                     started=10, finished=11)],
                      probes=[copy.deepcopy(initial), modes], historical=[initial, probe],
                      physicalFiles=[dict(path="a.parquet", size=added["size"], rows=[None, 1, 1])],
                      checksums=[], creationClock=dict(started=10, finished=10))
        if rejection:
            request["writeProgram"]["steps"].append(dict(kind="delete-all", expectRejection=True))
            actual["outcomes"].append(dict(step=1, committed=False, version=1,
                error=dict(kind="kernel", code="Rejected", sqlState=None, parameters={}),
                started=12, finished=12))
            actual["probes"].append(copy.deepcopy(modes))
        return request, actual

    def test_complete_trace_checks_every_required_read_and_creation(self):
        request, actual = self.trace()
        counts = space.validate_trace(request, actual, self.lean)
        self.assertEqual((counts["snapshotComparisons"], counts["rowComparisons"]), (8, 8))
        self.assertEqual(counts["legalHistories"], 1)

    def test_corrupted_rows_states_statistics_and_trace_holes_are_detected(self):
        request, actual = self.trace()
        mutations = (
            (lambda a: a["probes"][1]["cold"]["rows"].pop(), "requested effect"),
            (lambda a: a["historical"][0].update(rows=[1]), "historical snapshot"),
            (lambda a: a["probes"][1]["incremental"]["snapshot"].update(version=8),
             "state differs"),
            (lambda a: a["probes"][1].pop("originalBase"), "read mode"),
            (lambda a: a["probes"].pop(), "read probes"),
            (lambda a: a["commits"].append([]), "successful operations"),
            (lambda a: a["physicalFiles"].clear(), "physical-file"),
            (lambda a: a["physicalFiles"][0].update(size=0), "size differs"),
            (lambda a: a["commits"][1][0]["add"].update(stats='{"numRecords":9}'), "record count"),
            (lambda a: a["commits"][1][0]["add"].update(stats='{"minValues":{"id":0}}'),
             "long bound"),
            (lambda a: a["commits"][1][0]["add"].update(stats='{"nullCount":{"id":0}}'),
             "null count"),
        )
        for mutation, message in mutations:
            with self.subTest(message=message):
                corrupted = copy.deepcopy(actual)
                mutation(corrupted)
                with self.assertRaises(SearchMismatch) as caught:
                    space.validate_trace(request, corrupted, self.lean)
                self.assertIn(message, caught.exception.evidence["reason"])

    def test_rejection_must_leave_version_state_and_rows_atomic(self):
        request, actual = self.trace(rejection=True)
        self.assertEqual(space.validate_trace(request, actual, self.lean)["rejections"], 1)
        changed = copy.deepcopy(actual)
        changed["outcomes"][1]["version"] = 2
        with self.assertRaisesRegex(SearchMismatch, "partially advanced"):
            space.validate_trace(request, changed, self.lean)
        changed = copy.deepcopy(actual)
        changed["probes"][2]["postCommit"]["rows"] = []
        with self.assertRaisesRegex(SearchMismatch, "requested effect"):
            space.validate_trace(request, changed, self.lean)

    def test_ict_checks_physical_order_long_range_and_clock_rollback(self):
        request, actual = self.trace(ict=True)
        actual["outcomes"][0].update(started=1, finished=2)
        self.assertEqual(space.check_timestamps(request, actual), 2)
        mutations = (
            lambda a: a["commits"][1].reverse(),
            lambda a: a["commits"][1][0]["commitInfo"].update(inCommitTimestamp=10),
            lambda a: a["commits"][1][0]["commitInfo"].update(inCommitTimestamp=2 ** 63),
            lambda a: a["commits"][1][0]["commitInfo"].clear(),
        )
        for mutation in mutations:
            changed = copy.deepcopy(actual)
            mutation(changed)
            with self.assertRaises(SearchMismatch):
                space.check_timestamps(request, changed)

    def test_supplied_bad_crc_is_detected_independently_of_correct_reads(self):
        request, actual = self.trace()
        snapshot = actual["historical"][1]["snapshot"]
        actual["checksums"] = [dict(version=1, contents=dict(numFiles=2, tableSizeBytes=0,
            numProtocol=1, numMetadata=1, protocol=snapshot["protocol"],
            metadata=next(a["metaData"] for a in actual["commits"][0] if "metaData" in a)))]
        with self.assertRaisesRegex(SearchMismatch, "checkpoint/checksum violates"):
            space.validate_trace(request, actual, self.lean)

    def test_wide_bounds_allow_conservative_extrema_and_unknown_intermediate_null_counts(self):
        add = dict(stats=json.dumps(dict(tightBounds=False, numRecords=3,
            minValues=dict(id=-100), maxValues=dict(id=100), nullCount=dict(id=2))))
        space.check_statistics({}, {}, add, [None, 1, 1])
        for stats in (dict(tightBounds=False, minValues=dict(id=2)),
                      dict(tightBounds=False, maxValues=dict(id=0)),
                      dict(tightBounds=False, nullCount=dict(id=0)),
                      dict(tightBounds=False, nullCount=dict(id=3))):
            with self.assertRaises(SearchMismatch):
                space.check_statistics({}, {}, dict(stats=json.dumps(stats)), [None, 1, 1])

    def test_preserved_public_write_checkpoint_violation_has_a_passing_row_control(self):
        trace = json.loads((FORMAL / "diagnostics/checkpoint-remove-statistics.json").read_text())
        with self.assertRaisesRegex(SearchMismatch, "checkpoint/checksum violates"):
            space.validate_trace(trace["request"], trace["actual"], self.lean)
        request, actual = copy.deepcopy(trace["request"]), copy.deepcopy(trace["actual"])
        for step in request["writeProgram"]["steps"]:
            step.pop("checkpoint", None)
        actual["checkpoints"] = []
        self.assertGreater(space.validate_trace(request, actual, self.lean)["rowComparisons"], 0)

    def test_requested_checkpoint_cannot_disappear_from_the_observed_trace(self):
        request, actual = self.trace()
        request["writeProgram"]["steps"][0]["checkpoint"] = True
        with self.assertRaisesRegex(SearchMismatch, "checkpoint production observations"):
            space.validate_trace(request, actual, self.lean)


if __name__ == "__main__":
    unittest.main()
