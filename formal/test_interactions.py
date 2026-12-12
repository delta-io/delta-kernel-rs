"""Check history diversity, protocol fixture rules, and independent artifact validation."""

import copy
import json
import unittest

import harness
import interaction_space


class InteractionFixtures(unittest.TestCase):
    def test_sample_is_reproducible_distinct_and_every_transition_is_enabled(self):
        words = interaction_space.selected_words(64, 4, 17)
        self.assertEqual(words, interaction_space.selected_words(64, 4, 17))
        self.assertEqual(len(set(words)), 64)
        self.assertNotEqual(words, interaction_space.selected_words(64, 4, 18))
        for word in words:
            identities = (0, 1)
            for symbol in word:
                identities = dict(interaction_space.enabled(identities))[symbol]

    def test_fixtures_respect_immutable_files_dv_stats_and_domain_preimages(self):
        for number, word in enumerate(interaction_space.selected_words(64, 4, 0)):
            commits, _ = interaction_space.fixture(word, number % 4)
            physical, live = {}, {}
            domains = {}
            for rows in commits:
                added = [row["add"] for row in rows if "add" in row]
                removed = [row["remove"] for row in rows if "remove" in row]
                self.assertEqual(len(added), len({row["path"] for row in added}))
                self.assertEqual(len(removed), len({row["path"] for row in removed}))
                for row in removed:
                    self.assertEqual(row.get("deletionVector"), live.pop(row["path"]))
                for row in added:
                    path, dv = row["path"], row.get("deletionVector")
                    if path in live:
                        self.assertEqual(dv, live[path])
                        self.assertFalse(row["dataChange"])
                    live[path] = dv
                    fields = [row[field] for field in
                              ("size", "modificationTime", "partitionValues")]
                    self.assertEqual(physical.setdefault(path, fields), fields)
                    if dv is not None:
                        self.assertEqual(json.loads(row["stats"])["numRecords"], 10)
                for row in rows:
                    if "domainMetadata" in row:
                        value = row["domainMetadata"]
                        domain = value["domain"]
                        if value["removed"]:
                            self.assertEqual(value["configuration"], domains.pop(domain))
                        else:
                            domains[domain] = value["configuration"]

    def test_schedule_axes_vary_and_cleanup_keeps_its_anchor_and_tail(self):
        cases = list(interaction_space.cases(32))
        combinations = set()
        for _, request, facts in cases:
            combinations.add((facts["form"], facts["arrival"], facts["cleanup"]))
            for stage in request["timeline"]:
                storage = stage["storage"]
                for checkpoint in storage["checkpoints"]:
                    self.assertEqual(len(checkpoint["parts"]), 1)
                    if facts["form"] == "v2-parquet-inline":
                        self.assertEqual(checkpoint["sidecars"], [])
                        self.assertEqual(checkpoint["format"], "parquet")
                if "lastCheckpoint" in storage:
                    hint = storage["lastCheckpoint"]
                    checkpoint = next(cp for cp in storage["checkpoints"]
                                      if cp["version"] == hint["version"])
                    self.assertEqual(checkpoint["spec"], "v1")
                    self.assertEqual(hint["size"], len(checkpoint["parts"][0]))
                floor = min(storage["commitVersions"])
                self.assertEqual(storage["commitVersions"],
                                 list(range(floor, stage["publishedThrough"] + 1)))
                if floor:
                    self.assertIn(floor, [cp["version"] for cp in storage["checkpoints"]])
                self.assertTrue(all(crc["version"] <= stage["publishedThrough"]
                                    for crc in storage["checksums"]))
        self.assertEqual(len(combinations), 4 * 2 * 2)

    def test_known_symptom_labels_do_not_swallow_other_errors_or_state_differences(self):
        detail = dict(path="loads.available", queryInput=dict(baseVersion=3, targetVersion=3),
            actual=dict(id="old-handle-noop", buildSucceeded=True,
                        error=dict(message="File not found: old checkpoint")))
        self.assertEqual(interaction_space.symptom_family(harness.Comparison("mismatch", detail)),
                         "known-cached-cleanup-contract-question")
        for mutate in (lambda d: d["actual"].update(id="different-query"),
                       lambda d: d["queryInput"].update(targetVersion=4),
                       lambda d: d["actual"].update(buildSucceeded=False),
                       lambda d: d["actual"]["error"].update(message="CRC parse failure"),
                       lambda d: d.update(path="loads.snapshot")):
            changed = copy.deepcopy(detail)
            mutate(changed)
            self.assertEqual(interaction_space.symptom_family(
                harness.Comparison("mismatch", changed)), "untriaged")
        detail["actual"]["error"]["message"] = (
            "CRC file metrics disagree with reconciled live files: "
            "CRC reports 3 files and 304 bytes; replay has 2 files and 203 bytes")
        self.assertEqual(interaction_space.symptom_family(harness.Comparison("mismatch", detail)),
                         "known-crc-metric-symptom")
        self.assertEqual(interaction_space.metric_deltas(harness.Comparison("mismatch", detail)),
                         dict(numFiles=1, tableSizeBytes=101))
        detail["actual"]["error"]["message"] = (
            "CRC file metrics disagree with reconciled live files: "
            "CRC reports 1 files and 102 bytes; replay has 2 files and 203 bytes")
        self.assertEqual(interaction_space.symptom_family(harness.Comparison("mismatch", detail)),
                         "untriaged")


class InteractionOracle(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lean = harness.Worker(harness.FORMAL / ".lake/build/bin/delta-state")

    @classmethod
    def tearDownClass(cls):
        cls.lean.__exit__()

    def test_all_boundary_motifs_and_forms_have_valid_artifacts_and_available_loads(self):
        for name, request, _ in interaction_space.cases(6):
            references = harness.timeline_references(request, self.lean)
            self.assertIsInstance(references, list, name)
            for _, expected, _ in references:
                self.assertTrue(all(load["available"] for load in expected["loads"]), name)

    def test_lean_rejects_corrupted_generator_checkpoint_and_crc_candidates(self):
        _, request, _ = next(interaction_space.cases(1))
        for artifact in ("checkpoints", "checksums"):
            storage = copy.deepcopy(request["timeline"][1]["storage"])
            if artifact == "checkpoints":
                storage[artifact][0]["parts"][0] = [row for row in
                    storage[artifact][0]["parts"][0] if "add" not in row]
            else:
                storage[artifact][0]["contents"]["numFiles"] += 1
            response = self.lean.request(dict(commits=request["commits"], storage=storage,
                                              loads=[dict(targetVersion=1)]))
            self.assertIn("error", response, artifact)


if __name__ == "__main__":
    unittest.main()
