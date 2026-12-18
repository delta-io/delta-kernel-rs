"""Whole-range replay enumeration and optional-field codec regressions."""

import copy
import json
import unittest

from harness import FORMAL, Worker
import replay_space as space


class ReplayPlanTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lean = Worker(FORMAL / ".lake/build/bin/delta-state")

    @classmethod
    def tearDownClass(cls):
        cls.lean.__exit__()

    def test_all_overlap_choices_match_an_independent_interval_graph(self):
        for checkpoint in (False, True):
            for mask in range(16):
                request = space.fixture(127, mask, checkpoint)
                response = self.lean.request(request)
                self.assertNotIn("error", response)
                for target, observed in enumerate(response["loads"]):
                    self.assertEqual(space.normalized_plans(observed["plans"]),
                                     space.normalized_plans(space.reference_plans(request, target)))

    def test_optional_compaction_does_not_authorize_missing_required_raw_commits(self):
        request = space.fixture((1 << 3) | (1 << 6), 15)
        response = self.lean.request(request)
        self.assertNotIn("error", response)
        final = response["loads"][6]
        self.assertFalse(final["available"])
        self.assertTrue(final["mayLoad"])
        self.assertTrue(any(p["segments"] for p in final["plans"]))
        self.assertTrue(all(not response["loads"][v]["plans"] for v in (0, 1, 2, 4, 5)))

    def test_no_range_can_be_split_at_a_checkpoint_or_target(self):
        request = space.fixture(127, 8, True)  # Only the crossing interval [1,5].
        response = self.lean.request(request)
        self.assertNotIn("error", response)
        for target, load in enumerate(response["loads"]):
            for plan in load["plans"]:
                for segment in plan["segments"]:
                    if segment["kind"] == "compacted":
                        self.assertEqual((segment["startVersion"], segment["endVersion"]), (1, 5))
                        self.assertGreaterEqual(target, 5)
                        self.assertEqual(plan["source"]["kind"], "creation")

    def test_compaction_must_retain_suppressing_file_and_domain_records(self):
        request = space.fixture(127, 15)
        for name in ("remove", "domainMetadata"):
            changed = copy.deepcopy(request)
            candidate = next(r for r in changed["compactedCommits"]
                             if any(name in a and (name == "remove" or a[name]["removed"])
                                    for a in r["actions"]))
            candidate["actions"] = [a for a in candidate["actions"]
                                    if not (name in a and
                                            (name == "remove" or a[name]["removed"]))]
            self.assertIn("error", self.lean.request(changed))

    def test_omitted_and_explicit_null_action_fields_represent_identical_values(self):
        request = space.fixture(127, 0, True)
        changed = copy.deepcopy(request)
        for action in changed["storage"]["checkpoints"][0]["parts"][0]:
            name, payload = next(iter(action.items()))
            fields = {"metaData": ("name", "description", "createdTime"),
                      "add": ("tags", "deletionVector", "baseRowId", "defaultRowCommitVersion",
                              "clusteringProvider")}.get(name, ())
            for field in fields:
                payload.setdefault(field, None)
        expected = self.lean.request(request)
        self.assertNotIn("error", expected)
        self.assertEqual(self.lean.request(changed), expected)

    def test_checkpoint_json_payload_format_and_feature_order_do_not_change_semantics(self):
        request = space.fixture(127, 0, True)
        expected = self.lean.request(request)
        self.assertNotIn("error", expected)
        for name, field in (("metaData", "schemaString"), ("add", "stats"),
                            ("protocol", "writerFeatures")):
            changed = copy.deepcopy(request)
            payload = next(a[name] for a in changed["storage"]["checkpoints"][0]["parts"][0]
                           if name in a)
            payload[field] = (list(reversed(payload[field])) if name == "protocol" else
                              json.dumps(json.loads(payload[field]), indent=3))
            self.assertEqual(self.lean.request(changed), expected, field)


if __name__ == "__main__":
    unittest.main()
