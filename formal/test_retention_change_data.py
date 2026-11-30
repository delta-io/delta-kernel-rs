"""Protocol boundary tests for retained checkpoint state and change data certificates."""

from copy import deepcopy
import unittest

import change_data_space
import compaction_space
from harness import FORMAL, Worker, add_file, creation, remove_file
from invariant_cases import checkpoint


class RetentionAndChangeDataTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lean = Worker(FORMAL / ".lake/build/bin/delta-state")

    @classmethod
    def tearDownClass(cls):
        cls.lean.__exit__()

    def test_checkpoint_expiry_keeps_latest_remove_at_boundary(self):
        a = add_file("a.parquet")
        b = add_file("b.parquet")
        expired = remove_file(a["add"])
        expired["remove"]["deletionTimestamp"] = -20
        boundary = remove_file(b["add"])
        boundary["remove"]["deletionTimestamp"] = 0
        txn = {"txn": {"appId": "writer", "version": 7, "lastUpdated": -20}}
        commits = [creation() + [a, b, txn], [expired, boundary], [a], [expired]]
        commits[-1][0] = deepcopy(expired)
        commits[-1][0]["remove"]["deletionTimestamp"] = 11
        records = compaction_space.snapshot_rows(commits, 1)
        without_a = [row for row in records if row.get("remove", {}).get("path") != "a.parquet"]
        without_removes = [row for row in records if "remove" not in row]
        without_txn = [row for row in without_a if "txn" not in row]
        invalid_latest = deepcopy(records)
        for row in invalid_latest:
            if row.get("remove", {}).get("path") == "a.parquet":
                row["remove"]["deletionTimestamp"] = -21
        certificates = [
            dict(checkpoint=checkpoint(1, rows, False), writtenAt=10, retentionMillis=10,
                 readAt=12, targetVersion=3, commitVersions=versions)
            for rows, versions in ((without_a, [1, 2, 3]), (records, [1, 2, 3]),
                (without_removes, [1, 2, 3]), (without_txn, [1, 2, 3]),
                (invalid_latest, [1, 2, 3]), (without_a, [2, 3]), (without_a, [1, 3]))
        ]
        certificates.append(dict(certificates[0], targetVersion=0))
        results = self.lean.request(dict(commits=commits, retentionCertificates=certificates))
        checks = results["retentionChecks"]
        self.assertEqual([result["checkpointValid"] for result in checks],
                         [True, True, False, False, False, True, True, True])
        self.assertEqual(checks[0]["snapshot"], checks[1]["snapshot"])
        self.assertEqual(checks[0]["snapshot"]["activeFiles"], [])
        self.assertEqual([tomb["path"] for tomb in checks[0]["snapshot"]["tombstones"]],
                         ["a.parquet"])
        self.assertEqual(checks[0]["snapshot"]["transactions"], {"writer": 7})
        self.assertTrue(all(check["snapshot"] is None for check in checks[2:]))
        # At the anchor there must be no resurrection from the Add that preceded its Remove.
        anchor = self.lean.request(dict(commits=commits, retentionCertificates=[
            dict(certificates[0], targetVersion=1, readAt=10)]))["retentionChecks"][0]["snapshot"]
        self.assertEqual(anchor["activeFiles"], [])
        self.assertEqual([tomb["path"] for tomb in anchor["tombstones"]], ["b.parquet"])

    def test_undated_removes_remain_required(self):
        added = add_file("undated.parquet")
        removed = remove_file(added["add"])
        removed["remove"].pop("deletionTimestamp")
        commits = [creation() + [added], [removed]]
        records = compaction_space.snapshot_rows(commits, 1)
        entries = [dict(checkpoint=checkpoint(1, rows, False), writtenAt=9999,
                        readAt=9999, retentionMillis=0, targetVersion=1, commitVersions=[1])
                   for rows in (records, [row for row in records if "remove" not in row])]
        checks = self.lean.request(dict(commits=commits,
            retentionCertificates=entries))["retentionChecks"]
        self.assertEqual([item["checkpointValid"] for item in checks], [True, False])

    def test_cdf_preserves_provenance_multiplicity_and_version_local_selection(self):
        request = change_data_space.history("enablement")
        stamps = request["commitFileTimestamps"]

        def event(kind, id, version, stamp=None):
            if stamp is None:
                stamp = stamps[version] + int(version >= 2)
            return dict(id=id, _change_type=kind, _commit_version=version,
                        _commit_timestamp=stamp)

        rows = [event("insert", value, 1) for value in (1, 1, None)]
        rows += [event("update_preimage", None, 2), event("update_postimage", 4, 2)]
        rows += [event("delete", value, 4) for value in (1, 1, 4)]
        rows += [event("insert", value, 4) for value in (5, 5, None)]
        rows.append(event("insert", 6, 5))
        variants = [list(reversed(rows)), rows[1:],
                    rows + [event("delete", 1, 2)], rows + [event("insert", 1, 3)],
                    rows[:-1] + [event("insert", 6, 4)],
                    rows[:-1] + [event("insert", 6, 5, stamps[5])]]
        request["changeData"]["observations"] = [
            dict(startVersion=1, endVersion=5, rows=output) for output in variants]
        self.assertEqual(self.lean.request(request)["changeReadChecks"],
                         [True, False, False, False, False, False])

    def test_cdf_uses_explicit_files_even_when_fallback_files_are_missing(self):
        request = change_data_space.history("filesystem")
        program = request["changeData"]
        program["dataFiles"] = []
        rows = [dict(row, _commit_version=2, _commit_timestamp=request["commitFileTimestamps"][2])
                for row in program["cdcFiles"][0]["rows"]]
        program["observations"] = [dict(startVersion=2, endVersion=2, rows=rows)]
        self.assertEqual(self.lean.request(request)["changeReadChecks"], [True])
        program["cdcFiles"] = []
        self.assertEqual(self.lean.request(request)["changeReadChecks"], [False])
        program["observations"] = [dict(startVersion=1, endVersion=1, rows=[])]
        self.assertEqual(self.lean.request(request)["changeReadChecks"], [False])


if __name__ == "__main__":
    unittest.main()
