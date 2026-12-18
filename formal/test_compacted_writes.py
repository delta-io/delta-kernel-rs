"""Fault tests for persisted compactions and the snapshots used by subsequent transactions."""

import copy
import unittest

import compaction_space
import compacted_write_space
from harness import FORMAL, Worker
from legality_space import SearchMismatch
import test_writes
import write_space


class CompactedWriteTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lean = Worker(FORMAL / ".lake/build/bin/delta-state")

    @classmethod
    def tearDownClass(cls):
        cls.lean.__exit__()

    def trace(self):
        request, actual = test_writes.WriteTraceTests.trace(self)
        request["writeProgram"]["steps"] += [dict(kind="empty"), dict(kind="empty",
            compactions=[dict(startVersion=0, endVersion=2)])]
        request["writeProgram"]["requireCompactionRead"] = True
        actual["commits"] += [[], []]
        snapshots = self.lean.request(dict(commits=actual["commits"]))["snapshots"]
        for index in (1, 2):
            actual["outcomes"].append(dict(step=index, committed=True, version=index + 1,
                                           started=12 + index, finished=12 + index))
            probe = dict(snapshot=snapshots[index + 1], rows=[None, 1, 1])
            actual["probes"].append({mode: copy.deepcopy(probe) for mode in actual["probes"][1]})
            actual["historical"].append(copy.deepcopy(probe))
        output = dict(startVersion=0, endVersion=2,
                      actions=compaction_space.reconcile_rows(actual["commits"][:3]))
        actual["compactions"] = [dict(step=2, beforeVersion=2, outputs=[output])]
        actual["writeBases"] = [dict(step=2, probe=dict(snapshot=snapshots[2], rows=[None, 1, 1],
            jsonReads=["00000000000000000000.00000000000000000002.compacted.json"]))]
        return request, actual

    def test_compaction_production_and_actual_write_base_are_checked(self):
        request, actual = self.trace()
        counts = write_space.validate_trace(request, actual, self.lean)
        self.assertEqual((counts["compactions"], counts["compactedWriteBases"]), (1, 1))

    def test_missing_outputs_wrong_ranges_bad_payloads_and_unused_compactions_fail(self):
        request, actual = self.trace()
        mutations = (
            lambda a: a["compactions"].clear(),
            lambda a: a["writeBases"].clear(),
            lambda a: a["compactions"][0]["outputs"].clear(),
            lambda a: a["compactions"][0].update(beforeVersion=1),
            lambda a: a["compactions"][0]["outputs"][0].update(startVersion=1),
            lambda a: a["compactions"][0]["outputs"][0]["actions"].pop(),
            lambda a: a["writeBases"][0]["probe"].update(rows=[]),
            lambda a: a["writeBases"][0]["probe"].update(jsonReads=[]),
        )
        for mutation in mutations:
            corrupted = copy.deepcopy(actual)
            mutation(corrupted)
            with self.subTest(mutation=mutation), self.assertRaises(SearchMismatch):
                write_space.validate_trace(request, corrupted, self.lean)

    def test_range_certificate_erases_only_atomic_data_change_flags(self):
        request = dict(compaction_space.writer_probes())["file-expired1-ext1-p1"]
        actions = compaction_space.reconcile_rows(request["commits"][1:])
        actions[0]["remove"]["dataChange"] = False
        output = dict(startVersion=1, endVersion=2, actions=actions)
        def checked(candidate):
            return self.lean.request(dict(commits=request["commits"],
                compactionCertificates=[candidate])).get("compactionChecks")
        self.assertEqual(checked(output), [True])
        for mutation in (
                lambda o: o["actions"].pop(0),
                lambda o: o["actions"][0]["remove"].update(size=0),
                lambda o: o["actions"][1]["add"].update(partitionValues={"p": "wrong"}),
                lambda o: o["actions"].append(copy.deepcopy(o["actions"][0])),
                lambda o: o["actions"].append(dict(commitInfo={})),
                lambda o: o.update(endVersion=1)):
            corrupted = copy.deepcopy(output)
            mutation(corrupted)
            self.assertEqual(checked(corrupted), [False])

    def test_campaign_ranges_stay_after_checkpoint_and_precede_the_next_write(self):
        cases = list(compacted_write_space.cases(batch_sizes=(1,)))
        self.assertEqual(len(cases), 144)
        for name, request in cases:
            floor = -1
            for index, step in enumerate(request["writeProgram"]["steps"]):
                for item in step.get("compactions", []):
                    with self.subTest(name=name, step=index):
                        self.assertGreater(item["startVersion"], floor)
                        self.assertLess(item["startVersion"], item["endVersion"])
                        self.assertLessEqual(item["endVersion"], index)
                if step.get("checkpoint"):
                    floor = index + 1

    def test_mapped_and_parsed_partition_compactions_have_independent_valid_contents(self):
        cases = list(compaction_space.partition_cases(batch_sizes=(1,)))
        self.assertEqual(len(cases), 84)
        for name, request in cases:
            with self.subTest(name=name):
                compacted = self.lean.request(request)
                self.assertNotIn("error", compacted)
                raw = copy.deepcopy(request)
                raw.pop("compactedCommits")
                self.assertEqual(compacted["snapshots"], self.lean.request(raw)["snapshots"])


if __name__ == "__main__":
    unittest.main()
