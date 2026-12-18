"""Real Lean snapshot certificates, independent targets, and output-namespace corruption."""

import copy
import unittest
from unittest.mock import Mock

import harness


class SnapshotCertificates(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lean = harness.Worker(harness.FORMAL / ".lake/build/bin/delta-state")

    @classmethod
    def tearDownClass(cls):
        cls.lean.__exit__()

    def trace(self):
        added = harness.add_file("A.parquet")
        refreshed = copy.deepcopy(added)
        refreshed["add"].update(dataChange=False, modificationTime=12345)
        commits = [harness.creation(),
                   [added, {"txn": {"appId": "app", "version": 9}},
                    {"domainMetadata": {"domain": "example", "configuration": "old",
                                        "removed": False}}],
                   [refreshed, {"txn": {"appId": "app", "version": 2}},
                    {"domainMetadata": {"domain": "example", "configuration": "old",
                                        "removed": True}}],
                   [harness.remove_file(refreshed["add"])]]
        request = dict(commits=commits)
        response = self.lean.request(request)
        self.assertNotIn("error", response)
        return request, response["snapshots"]

    def accepted(self, request, target, snapshot):
        result = self.lean.request({**request, "snapshotCertificates": [
            dict(targetVersion=target, snapshot=snapshot)]})
        self.assertIn("snapshotChecks", result)
        return result["snapshotChecks"] == [True]

    def test_latest_references_and_refresh_totals_are_certified(self):
        request, snapshots = self.trace()
        refreshed = snapshots[2]
        self.assertEqual(len(refreshed["activeFiles"]), 1)
        self.assertEqual(refreshed["transactions"], {"app": 2})
        self.assertEqual(refreshed["domains"], {"example": None})
        self.assertEqual(refreshed["fileMetrics"], dict(numFiles=1,
            tableSizeBytes=request["commits"][1][0]["add"]["size"]))
        result = harness.certify_snapshots(request, list(enumerate(snapshots)), self.lean)
        self.assertEqual(result.kind, "match")
        self.assertEqual(result.detail["certifiedSnapshots"], 4)

    def test_stale_missing_extra_duplicate_and_incorrect_metrics_are_rejected(self):
        request, snapshots = self.trace()
        mutations = (
            lambda s: s.update(version=1),
            lambda s: s["protocol"].update(minReaderVersion=1),
            lambda s: s["metadata"].update(id="stale"),
            lambda s: s["activeFiles"].clear(),
            lambda s: s["activeFiles"].extend(copy.deepcopy(s["activeFiles"])),
            lambda s: s["activeFiles"].append({**s["activeFiles"][0], "path": "extra.parquet"}),
            lambda s: s["activeFiles"][0].update(modificationTime=0),
            lambda s: s["transactions"].update(app=9),
            lambda s: s["transactions"].clear(),
            lambda s: s["transactions"].update(extra=2),
            lambda s: s["domains"].update(example="old"),
            lambda s: s["domains"].clear(),
            lambda s: s["fileMetrics"].update(numFiles=2),
            lambda s: s["fileMetrics"].update(tableSizeBytes=0),
        )
        for mutation in mutations:
            changed = copy.deepcopy(snapshots[2])
            mutation(changed)
            with self.subTest(mutation=mutation):
                self.assertFalse(self.accepted(request, 2, changed))

    def test_removal_cannot_resurrect_and_reader_view_can_omit_tombstones(self):
        request, snapshots = self.trace()
        changed = copy.deepcopy(snapshots[3])
        changed["activeFiles"] = snapshots[2]["activeFiles"]
        self.assertFalse(self.accepted(request, 3, changed))
        changed = copy.deepcopy(snapshots[3])
        changed["tombstones"].clear()
        self.assertFalse(self.accepted(request, 3, changed))
        changed.pop("tombstones")
        self.assertTrue(self.accepted({**request, "readerOnly": True}, 3, changed))

    def test_matching_wrong_expected_outputs_cannot_bypass_checker(self):
        request, snapshots = self.trace()
        for snapshot in snapshots:
            snapshot["fileMetrics"]["numFiles"] += 1

        def lean_response(query):
            if "snapshotCertificates" in query:
                return self.lean.request(query)
            return dict(snapshots=snapshots)

        actual = {path: snapshots for path in
                  ("snapshots", "incrementalSnapshots", "updatedSnapshots")}
        actual["latestSnapshot"] = snapshots[-1]
        result = harness.compare_request(request, Mock(request=lean_response),
                                         Mock(request=Mock(return_value=actual)))
        self.assertEqual((result.kind, result.detail["path"]),
                         ("mismatch", "snapshot.certificate"))

    def test_checker_response_cannot_be_missing_truncated_or_truthy(self):
        request, snapshots = self.trace()
        for response in ({}, {"snapshotChecks": []}, {"snapshotChecks": [1]},
                         {"snapshotChecks": [True, True]}):
            with self.subTest(response=response), self.assertRaises(harness.WorkerError):
                harness.certify_snapshots(request, [(2, snapshots[2])],
                    Mock(request=Mock(return_value=response)))


if __name__ == "__main__":
    unittest.main()
