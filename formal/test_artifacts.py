"""Independent numeric CRC oracles and checkpoint information-projection regressions."""

from bisect import bisect_right
import copy
import itertools
import json
import unittest

from harness import FORMAL, Worker, add_file, creation, descriptor, remove_file


def histogram(boundaries, values):
    """Assign each measurement by binary search, independently of Lean's recursive partition."""
    counts, totals = [0] * len(boundaries), [0] * len(boundaries)
    for value in values:
        index = bisect_right(boundaries, value) - 1
        counts[index] += 1
        totals[index] += value
    return dict(sortedBinBoundaries=boundaries, fileCounts=counts, totalBytes=totals)


def checksum_fixture(boundaries=(0, 100, 1024), fields=(True,) * 4):
    deleted = [0, 0, 1, 9, 10, 99, 100, 999, 1000, 9999999, 10000000, 2147483646, 2147483647]
    sizes = [0, 1, 99, 100, 101, 1023, 1024, 1025, 4095, 4096, 10000, 100000, 100001]
    adds = []
    for index, (size, count) in enumerate(zip(sizes, deleted)):
        dv = descriptor(index) if index else None
        if dv:
            dv["cardinality"] = count
        action = add_file(f"file-{index}.parquet", dv=dv)
        action["add"].update(size=size, stats=json.dumps(dict(numRecords=count + 10)))
        adds.append(action)
    created = creation()
    refresh = copy.deepcopy(adds[1])
    refresh["add"].update(dataChange=False, tags={"refreshed": "true"})
    commits = [created, adds, [refresh], [remove_file(adds[2]["add"])]]
    # Expected live files are fixed from the requested transitions, not replayed through Lean.
    live_sizes = [size for index, size in enumerate(sizes) if index != 2]
    live_deleted = [count for index, count in enumerate(deleted) if index != 2]
    contents = dict(numFiles=len(live_sizes), tableSizeBytes=sum(live_sizes),
                    numProtocol=1, numMetadata=1, protocol=created[0]["protocol"],
                    metadata=created[1]["metaData"])
    if fields[0]:
        contents["fileSizeHistogram"] = histogram(list(boundaries), live_sizes)
    if fields[1]:
        contents["numDeletedRecordsOpt"] = sum(live_deleted)
    if fields[2]:
        contents["numDeletionVectorsOpt"] = len(live_sizes) - 1
    if fields[3]:
        thresholds = [0, 1, 10, 100, 1000, 10000, 100000, 1000000, 10000000, 2147483647]
        contents["deletedRecordCountsHistogramOpt"] = dict(
            deletedRecordCounts=histogram(thresholds, live_deleted)["fileCounts"])
    return dict(commits=commits,
                storage=dict(commitVersions=list(range(4)), checkpoints=[],
                             checksums=[dict(version=3, contents=contents)]),
                loads=[dict(targetVersion=3)])


class ArtifactTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lean = Worker(FORMAL / ".lake/build/bin/delta-state")

    @classmethod
    def tearDownClass(cls):
        cls.lean.__exit__()

    def test_crc_histograms_and_dv_metrics_match_independent_bins_in_every_field_combination(self):
        for boundaries in ((0,), (0, 100, 1024), (0, 100, 100, 1024), (0, 1, 4096)):
            for fields in itertools.product((False, True), repeat=4):
                request = checksum_fixture(boundaries, fields)
                response = self.lean.request(request)
                self.assertNotIn("error", response, (boundaries, fields))
                self.assertTrue(response["loads"][0]["available"])

    def test_corrupted_crc_histograms_and_dv_totals_are_rejected(self):
        request = checksum_fixture()
        mutations = (
            lambda c: c["fileSizeHistogram"]["fileCounts"].__setitem__(0, 9),
            lambda c: c["fileSizeHistogram"]["totalBytes"].__setitem__(0, 9),
            lambda c: c["fileSizeHistogram"]["fileCounts"].pop(),
            lambda c: c["fileSizeHistogram"]["sortedBinBoundaries"].__setitem__(0, 1),
            lambda c: c["fileSizeHistogram"].update(sortedBinBoundaries=[0, 1024, 100]),
            lambda c: c["fileSizeHistogram"].update(sortedBinBoundaries=[]),
            lambda c: c.update(numDeletedRecordsOpt=0),
            lambda c: c.update(numDeletionVectorsOpt=0),
            lambda c: c["deletedRecordCountsHistogramOpt"]["deletedRecordCounts"].pop(),
            lambda c: c["deletedRecordCountsHistogramOpt"]["deletedRecordCounts"].reverse(),
        )
        for mutation in mutations:
            changed = copy.deepcopy(request)
            mutation(changed["storage"]["checksums"][0]["contents"])
            self.assertIn("error", self.lean.request(changed))

    def test_crc_optional_metadata_and_protocol_fields_accept_omission_or_null(self):
        request = checksum_fixture()
        for action in request["commits"][0]:
            if "metaData" in action:
                for field in ("name", "description", "createdTime"):
                    action["metaData"].pop(field, None)
        contents = request["storage"]["checksums"][0]["contents"]
        contents["metadata"] = copy.deepcopy(contents["metadata"])
        for field in ("name", "description", "createdTime"):
            contents["metadata"][field] = None
        self.assertNotIn("error", self.lean.request(request))

    def test_checkpoint_omits_remove_stats_and_tags_but_preserves_other_tombstone_fields(self):
        created, added = creation(), add_file("removed.parquet")
        removed = remove_file(added["add"])
        removed["remove"].update(stats=added["add"]["stats"], tags={"source": "writer"})
        checkpoint_remove = copy.deepcopy(removed)
        checkpoint_remove["remove"].pop("stats")
        checkpoint_remove["remove"].pop("tags")
        request = dict(commits=[created, [added], [removed], []],
            storage=dict(commitVersions=[2, 3], checkpoints=[dict(version=2, spec="v1",
                parts=[created + [checkpoint_remove]])]), loads=[dict(targetVersion=3)])
        response = self.lean.request(request)
        self.assertNotIn("error", response)
        self.assertTrue(response["loads"][0]["available"])
        self.assertEqual(len(response["loads"][0]["snapshot"]["tombstones"]), 1)
        for field, value in (("deletionTimestamp", 0), ("stats", '{"numRecords":10}'),
                             ("tags", {"source": "writer"})):
            changed = copy.deepcopy(request)
            changed["storage"]["checkpoints"][0]["parts"][0][-1]["remove"][field] = value
            self.assertIn("error", self.lean.request(changed), field)


if __name__ == "__main__":
    unittest.main()
