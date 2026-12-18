"""Fault tests for atomic history, independently of reconciled snapshot agreement."""

import copy
import unittest

import commit_range_space as space
from harness import FORMAL, Worker
from legality_space import SearchMismatch


class AtomicHistoryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lean = Worker(FORMAL / ".lake/build/bin/delta-state")

    @classmethod
    def tearDownClass(cls):
        cls.lean.__exit__()

    def certificate(self):
        request = space.fixture("plain", "json", ((0, 6),), 1)
        observed = [dict(version=version, actions=copy.deepcopy(rows))
                    for version, rows in enumerate(request["commits"])]
        entry = dict(firstVersion=0, lastVersion=6, actionKinds=list(space.ALL), commits=observed)
        return request, entry

    def accepted(self, request, entry):
        source = [[space.normalize_row(row) for row in rows] for rows in request["commits"]]
        return self.lean.request(dict(commits=source,
            historyCertificates=[entry])).get("historyChecks") == [True]

    def test_atomic_history_allows_reordering_only_within_versions(self):
        request, entry = self.certificate()
        self.assertTrue(self.accepted(request, entry))
        for commit in entry["commits"]:
            commit["actions"].reverse()
        self.assertTrue(self.accepted(request, entry))
        entry["commits"].reverse()
        self.assertFalse(self.accepted(request, entry))

    def test_snapshot_irrelevant_flags_and_provenance_remain_required_in_history(self):
        request, entry = self.certificate()
        mutations = (
            lambda e: e["commits"].pop(),
            lambda e: e["commits"][1]["actions"].pop(0),
            lambda e: e["commits"][2]["actions"][0]["commitInfo"].update(timestamp=-1),
            lambda e: next(row["add"] for row in e["commits"][2]["actions"] if "add" in row)
                .update(dataChange=True),
            lambda e: e["commits"][1]["actions"].append(
                copy.deepcopy(e["commits"][1]["actions"][1])),
            lambda e: e["commits"][1].update(version=4),
        )
        for mutation in mutations:
            changed = copy.deepcopy(entry)
            mutation(changed)
            with self.subTest(mutation=mutation):
                self.assertFalse(self.accepted(request, changed))

    def test_projection_preserves_empty_version_entries(self):
        request, entry = self.certificate()
        entry["actionKinds"] = ["add", "remove"]
        for commit in entry["commits"]:
            commit["actions"] = [row for row in commit["actions"]
                                  if next(iter(row)) in entry["actionKinds"]]
        self.assertTrue(self.accepted(request, entry))
        self.assertEqual(entry["commits"][-1]["actions"], [])
        entry["commits"].pop()
        self.assertFalse(self.accepted(request, entry))

    def test_range_checker_does_not_accept_boundary_or_payload_changes(self):
        request, entry = self.certificate()
        query = request["commitRanges"][0]
        query.update(startVersion=0, endVersion=6, actions=list(space.ALL))
        request["commitRanges"] = [query]
        records = copy.deepcopy(entry["commits"])
        for record in records:
            record["timestamp"] = request["commitFileTimestamps"][record["version"]]
        actual = dict(commitRanges=[dict(query=query, startVersion=0, endVersion=6,
                                        commits=records, jsonReads=[])])
        self.assertEqual(space.validate(request, actual, self.lean)["certifiedRanges"], 1)
        for mutation in (lambda a: a["commitRanges"].clear(),
                         lambda a: a["commitRanges"][0].update(endVersion=5),
                         lambda a: a["commitRanges"][0]["commits"].pop(),
                         lambda a: a["commitRanges"][0]["commits"][2]["actions"].pop(),
                         lambda a: a["commitRanges"][0]["commits"][2].update(timestamp=-1)):
            changed = copy.deepcopy(actual)
            mutation(changed)
            with self.assertRaises(SearchMismatch):
                space.validate(request, changed, self.lean)


    def test_handle_boundary_refusals_do_not_excuse_available_path_or_tail_failures(self):
        request = space.fixture("plain", "v1", ((0, 6),), 1)
        query = dict(startVersion=0, endVersion=0, snapshotVersion=6, actions=list(space.ALL))
        request["commitRanges"] = [query]
        error = dict(kind="kernel", code="StartVersionNotFound", sqlState=None, parameters={})
        actual = dict(commitRanges=[dict(query=query, error=error)])
        self.assertEqual(space.validate(request, actual, self.lean)["snapshotHandleRejections"], 1)
        query.pop("snapshotVersion")
        with self.assertRaises(SearchMismatch):
            space.validate(request, actual, self.lean)
        query.update(startVersion=3, endVersion=3, snapshotVersion=6)
        with self.assertRaises(SearchMismatch):
            space.validate(request, actual, self.lean)


if __name__ == "__main__":
    unittest.main()
