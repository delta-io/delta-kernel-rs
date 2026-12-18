"""Fault-injection tests for the conformance driver and its process boundary."""

import copy
import json
from pathlib import Path
import sys
import tempfile
import unittest
import uuid

import check_error_catalog
import compaction_space
import harness
import invariant_cases
import migration_cases
import reader_cases
import state_space


class Reply:
    """Transport-only test double; semantic certificates use the real Lean worker elsewhere."""
    def __init__(self, response):
        self.response = response
        self.calls = 0

    def request(self, request):
        self.calls += 1
        if "snapshotCertificates" in request:
            return {"snapshotChecks": [True] * len(request["snapshotCertificates"])}
        return copy.deepcopy(self.response)


def snapshot(version=0):
    return {"version": version,
            "protocol": {"minReaderVersion": 3, "minWriterVersion": 7,
                         "readerFeatures": ["deletionVectors", "v2Checkpoint"],
                         "writerFeatures": ["domainMetadata", "deletionVectors"]},
            "metadata": {"schema": {"fields": [{"name": "id"}, {"name": "value"}]}},
            "activeFiles": [{"path": "a"}, {"path": "b"}],
            "tombstones": [{"path": "old"}], "transactions": {}, "domains": {},
            "fileMetrics": {"numFiles": 2, "tableSizeBytes": 200}}


def replies(states):
    return Reply({"snapshots": states}), Reply({
        "snapshots": copy.deepcopy(states), "incrementalSnapshots": copy.deepcopy(states),
        "updatedSnapshots": copy.deepcopy(states), "crcReplaySnapshots": copy.deepcopy(states),
        "crcReplayIncrementalSnapshots": copy.deepcopy(states),
        "crcReplayUpdatedSnapshots": copy.deepcopy(states),
        "latestSnapshot": copy.deepcopy(states[-1])})


class ArchitectureTests(unittest.TestCase):
    def test_protocol_core_imports_only_specification_modules_and_standard_libraries(self):
        modules = [harness.FORMAL / "DeltaProtocol.lean",
                   *(harness.FORMAL / "DeltaProtocol").rglob("*.lean")]
        for module in modules:
            for line in module.read_text().splitlines():
                if not line.startswith("import "):
                    continue
                for dependency in line.split()[1:]:
                    with self.subTest(module=module.name, dependency=dependency):
                        self.assertIn(dependency.split(".")[0],
                                      {"DeltaProtocol", "Init", "Std", "Lean"})


class CompactionTests(unittest.TestCase):
    def test_range_fixtures_retain_suppression_and_distinguish_dv_identities(self):
        history, _ = compaction_space.history_fixture(0, False, True)
        rows = compaction_space.reconcile_rows(history[1:3])
        self.assertTrue(any(row.get("domainMetadata", {}).get("removed") for row in rows))
        files = [row for row in rows if "add" in row or "remove" in row]
        old = [row for row in files if row.get("remove", {}).get("path", "").endswith("c.parquet")]
        new = [row for row in files if row.get("add", {}).get("path", "").endswith("c.parquet")]
        self.assertEqual(len(old), 1)
        self.assertEqual(len(new), 1)
        self.assertNotIn("deletionVector", old[0]["remove"])
        self.assertIn("deletionVector", new[0]["add"])

    def test_pruning_accepts_conservative_extras_and_rejects_lost_empty_string_nulls(self):
        live = [{"path": path, "partitionValues": {"p": value}}
                for path, value in (("empty", ""), ("null", None), ("other", "north"))]
        predicate = {"op": "isNull"}
        request = {"partitionScans": [predicate]}
        expected = {"loads": [{"snapshot": {"activeFiles": live}}]}
        actual = {"loads": [{"snapshot": {}, "partitionScans": [
            {"predicate": predicate, "files": copy.deepcopy(live)}]}]}
        self.assertEqual(compaction_space.check_partitions(request, expected, actual), (None, 1))
        actual["loads"][0]["partitionScans"][0]["files"] = live[1:]
        self.assertEqual(compaction_space.check_partitions(request, expected, actual)[0]["path"],
                         "partitions.files")

    def test_pruning_rejects_duplicates_and_requires_parallel_evidence(self):
        live = [{"path": "a", "partitionValues": {"p": "north"}}]
        predicate = {"op": "eq", "value": "north"}
        request = {"partitionScans": [predicate], "parallelScans": True}
        expected = {"loads": [{"snapshot": {"activeFiles": live}}]}
        actual = {"loads": [{"snapshot": {}, "partitionScans": [
            {"predicate": predicate, "files": live}]}]}
        with self.assertRaisesRegex(harness.WorkerError, "parallelFiles"):
            compaction_space.check_partitions(request, expected, actual)
        actual["loads"][0]["partitionScans"][0]["parallelFiles"] = live * 2
        self.assertEqual(compaction_space.check_partitions(request, expected, actual)[0]["path"],
                         "partitions.parallelFiles")


class ReaderChecksTests(unittest.TestCase):
    def test_partition_counterexamples_can_be_grouped_without_losing_the_request(self):
        result = harness.Comparison("mismatch", {"path": "partitions.files", "actual": []})
        self.assertEqual(state_space.failure_signature(result)[0], "partitions.files")

    def test_physical_names_and_renames_do_not_hide_matching_files(self):
        metadata = {"configuration": {"delta.columnMapping.mode": "id"}, "schema": {"fields": [
            {"name": "renamed", "type": "long", "metadata": {
                "delta.columnMapping.physicalName": "col-2"}}]}}
        live = [{"path": "match", "partitionValues": {"col-2": "9223372036854775807"}},
                {"path": "empty", "partitionValues": {"col-2": ""}}]
        predicate = {"op": "eq", "column": "renamed", "type": "long",
                     "value": 9223372036854775807}
        expected = {"loads": [{"snapshot": {"metadata": metadata, "activeFiles": live}}]}
        actual = {"loads": [{"snapshot": {}, "partitionScans": [
            {"predicate": predicate, "files": live[1:]}]}]}
        difference, _ = reader_cases.check_partitions({"partitionScans": [predicate]},
                                                      expected, actual)
        self.assertEqual(difference["required"], [json.dumps(live[0], sort_keys=True)])
        self.assertTrue(reader_cases.evaluates({"op": "isNull", "column": "renamed"},
                                               live[1], metadata))

    def test_boolean_combinations_preserve_unknown_and_false(self):
        metadata = {"schema": {"fields": [
            {"name": "p", "type": "long"}, {"name": "q", "type": "boolean"}]}}
        file = {"partitionValues": {"p": "", "q": "false"}}
        unknown = {"op": "eq", "column": "p", "value": 1}
        false = {"op": "eq", "column": "q", "value": True}
        true = {"op": "isNull", "column": "p"}
        for op, children, wanted in (("and", [unknown, false], False),
                                     ("or", [unknown, false], None),
                                     ("and", [unknown, true], None),
                                     ("or", [unknown, true], True)):
            self.assertIs(reader_cases.evaluates({"op": op, "children": children}, file, metadata),
                          wanted)

    def test_state_space_runner_detects_partition_loss_even_when_full_state_matches(self):
        request, expected, actual = InventoryComparisonTests().sample()
        predicate = {"op": "isNull"}
        request["partitionScans"] = [predicate]
        file = {"path": "empty", "partitionValues": {"p": ""}}
        expected["loads"][0]["snapshot"]["activeFiles"] = [file]
        actual["loads"][0]["snapshot"]["activeFiles"] = [file]
        actual["loads"][0]["partitionScans"] = [{"predicate": predicate, "files": []}]
        results = list(state_space.query_comparisons(request, Reply(expected), Reply(actual)))
        self.assertEqual(results[0].kind, "mismatch")
        self.assertEqual(results[0].detail["path"], "partitions.files")


class StateSpaceTests(unittest.TestCase):
    def test_declarative_cases_pair_planned_observations_with_identical_controls(self):
        cases = list(state_space.declarative_cases(1))
        self.assertEqual(len(cases), 198)
        for (control_name, control), (planned_name, planned) in zip(cases[::2], cases[1::2]):
            self.assertTrue(control_name.endswith("-imperative"))
            self.assertTrue(planned_name.endswith("-planned"))
            self.assertFalse(control["declarative"])
            self.assertTrue(planned["declarative"])
            self.assertEqual({**control, "declarative": True}, planned)

    def test_declarative_search_requires_and_counts_executor_evidence_once(self):
        request, expected, actual = InventoryComparisonTests().sample()
        request["declarative"] = True
        with self.assertRaisesRegex(harness.WorkerError, "reference-executor evidence"):
            list(state_space.query_comparisons(request, Reply(expected), Reply(actual)))
        actual["planExecution"] = {"executor": "sync-reference", "queries": 3, "nodes": 17}
        results = list(state_space.query_comparisons(request, Reply(expected), Reply(actual)))
        self.assertEqual(sum(result.detail.get("planExecutions", 0) for result in results), 3)
        self.assertEqual(sum(result.detail.get("planNodes", 0) for result in results), 17)
        request["declarative"] = False
        with self.assertRaisesRegex(harness.WorkerError, "imperative control"):
            list(state_space.query_comparisons(request, Reply(expected), Reply(actual)))

    def test_corpus_files_keep_physical_identity_and_enable_dv_creation(self):
        for path in sorted((harness.FORMAL / "corpus").glob("*.json")):
            request = json.loads(path.read_text())
            physical, configuration = {}, {}
            for rows in request["commits"]:
                for row in rows:
                    if "metaData" in row:
                        uuid.UUID(row["metaData"]["id"])
                        configuration = row["metaData"]["configuration"]
                    if "add" in row:
                        added = row["add"]
                        identity = [added[field] for field in (
                            "size", "modificationTime", "partitionValues")]
                        self.assertEqual(physical.setdefault(added["path"], identity),
                                         identity, path)
                        if "deletionVector" in added:
                            self.assertEqual(configuration.get("delta.enableDeletionVectors"),
                                             "true", path)

    def test_incremental_fixture_keeps_the_data_file_unchanged_across_dv_incarnations(self):
        history, _ = harness.incremental_fixture()
        original = history[1][0]["add"]
        replacement = history[3][1]["add"]
        for field in ("path", "size", "modificationTime", "partitionValues", "stats"):
            self.assertEqual(original[field], replacement[field], field)
        self.assertNotEqual(original["deletionVector"], replacement["deletionVector"])

    def test_two_file_words_preserve_physical_metadata_and_atomic_dv_replacement(self):
        histories = list(state_space.logical_histories(2))
        unique_words = {tuple(words) for words, _ in histories}
        self.assertEqual((len(histories), len(unique_words)), (115, 115))
        for words, commits in histories:
            live = {"a.parquet": None, "b.parquet": harness.descriptor(1)}
            for rows in commits:
                added = {row["add"]["path"]: row["add"] for row in rows if "add" in row}
                removed = {row["remove"]["path"]: row["remove"] for row in rows if "remove" in row}
                self.assertEqual(len(added), sum("add" in row for row in rows), words)
                self.assertEqual(len(removed), sum("remove" in row for row in rows), words)
                for path, row in removed.items():
                    self.assertIn(path, live, words)
                    self.assertEqual(row.get("deletionVector"), live[path], words)
                    live.pop(path)
                for path, row in added.items():
                    if path in live:
                        self.assertEqual(row.get("deletionVector"), live[path], words)
                    live[path] = row.get("deletionVector")
                    marker = 1 if path == "a.parquet" else 2
                    self.assertEqual((row["size"], row["modificationTime"], row["partitionValues"]),
                                     (100 + marker, 1000 + marker, {}), words)

    def test_bounded_words_cover_the_declared_enabled_alphabet(self):
        first = list(state_space.short_histories(1))
        self.assertEqual({words[0] for words, _ in first}, {
            "empty", "txn-zero", "txn-one", "domain-set", "domain-remove", "refresh", "remove"})
        words = [tuple(words) for words, _ in state_space.short_histories(3)]
        # At each step: live -> 6 live + 1 absent; absent -> 1 live + 5 absent.
        self.assertEqual((len(words), len(set(words))), (325, 325))

    def test_generated_catalog_updates_respect_the_incremental_api_direction(self):
        for _, request in state_space.catalog_cases(4):
            base = request["timeline"][0]["loads"][0]["targetVersion"]
            for query in request["timeline"][1]["loads"]:
                if "baseId" in query and query["targetVersion"] is not None:
                    self.assertGreaterEqual(query["targetVersion"], base)

    def test_generated_files_keep_physical_identity_across_logical_readds_and_dv_changes(self):
        for seed in range(32):
            request = harness.generate_history(seed, 32)
            physical = {}
            for rows in request["commits"]:
                for row in rows:
                    if "metaData" in row:
                        uuid.UUID(row["metaData"]["id"])
                        self.assertEqual(row["metaData"]["configuration"].get(
                            "delta.enableDeletionVectors"), "true")
                    if "add" in row:
                        added = row["add"]
                        identity = [added[field] for field in (
                            "size", "modificationTime", "partitionValues", "stats")]
                        self.assertEqual(physical.setdefault(added["path"], identity), identity)

    def test_search_compares_later_queries_after_an_earlier_mismatch(self):
        request, expected, actual = InventoryComparisonTests().sample()
        actual["loads"][0]["snapshot"]["activeFiles"][0]["path"] = "wrong"
        actual["loads"][1]["snapshot"] = snapshot()
        results = list(state_space.query_comparisons(request, Reply(expected), Reply(actual)))
        self.assertEqual([(result.detail["query"], result.detail["path"]) for result in results],
                         [(0, "loads.snapshot"), (1, "loads.unavailable")])


class ComparisonTests(unittest.TestCase):
    def test_unordered_files_and_features_match_without_mutating_input(self):
        original = snapshot()
        reordered = copy.deepcopy(original)
        reordered["activeFiles"].reverse()
        reordered["protocol"]["readerFeatures"].reverse()
        lean, kernel = replies([original])
        kernel.response["snapshots"] = [reordered]
        self.assertEqual(harness.compare_request({"commits": [[]]}, lean, kernel).kind, "match")
        self.assertEqual(original, snapshot())

    def test_duplicate_missing_or_changed_state_is_detected_in_every_loading_path(self):
        for layout in ("json", "crc"):
            for path in ("snapshots", "incrementalSnapshots", "updatedSnapshots", "latestSnapshot",
                         *(["crcReplaySnapshots", "crcReplayIncrementalSnapshots",
                            "crcReplayUpdatedSnapshots"] if layout == "crc" else [])):
                for corruption in ("duplicate", "missing", "schema-order", "duplicate-feature"):
                    with self.subTest(layout=layout, path=path, corruption=corruption):
                        lean, kernel = replies([snapshot()])
                        kernel.response = copy.deepcopy(kernel.response)
                        state = (kernel.response[path] if path == "latestSnapshot"
                                 else kernel.response[path][0])
                        if corruption == "duplicate":
                            state["activeFiles"].append(copy.deepcopy(state["activeFiles"][0]))
                        elif corruption == "missing":
                            state["tombstones"].clear()
                        elif corruption == "schema-order":
                            state["metadata"]["schema"]["fields"].reverse()
                        else:
                            state["protocol"]["readerFeatures"].append("deletionVectors")
                        result = harness.compare_request(
                            {"commits": [[]], "layout": layout}, lean, kernel)
                        self.assertEqual((result.kind, result.detail["path"]), ("mismatch", path))

    def test_checkpoint_compares_only_versions_available_after_cleanup(self):
        states = [snapshot(v) for v in range(4)]
        lean, _ = replies(states)
        _, kernel = replies(states[2:])
        result = harness.compare_request(
            {"commits": [[], [], [], []], "layout": "checkpoint"}, lean, kernel)
        self.assertEqual(result.kind, "match")
        kernel.response["snapshots"].pop()
        self.assertEqual(harness.compare_request(
            {"commits": [[], [], [], []], "layout": "checkpoint"}, lean, kernel).kind, "mismatch")

    def test_worker_response_missing_required_fields_is_a_harness_error(self):
        for response in ({}, {"snapshots": [None]}, {"snapshots": [{}]}):
            with self.subTest(response=response), self.assertRaises(harness.WorkerError):
                lean, _ = replies([snapshot()])
                harness.compare_request({"commits": [[]]}, lean, Reply(response))

    def test_typed_failures_compare_code_sqlstate_and_parameters_not_messages(self):
        expected = {"kind": "delta", "code": "DELTA_VERSIONS_NOT_CONTIGUOUS", "sqlState": "KD00C",
                    "parameters": {"versionList": "0, 2", "startVersion": "0",
                                   "endVersion": "2", "versionToLoad": "2"}}
        actual = {**expected, "message": "diagnostic text is not a classification key"}
        lean, kernel = Reply({"error": expected}), Reply({"error": actual})
        self.assertEqual(harness.compare_request({}, lean, kernel).kind, "match")
        changes = (("code", "OTHER"), ("sqlState", None), ("parameters", {}), ("kind", "kernel"))
        for field, value in changes:
            with self.subTest(field=field):
                kernel.response = {"error": {**actual, field: value}}
                self.assertEqual(harness.compare_request({}, lean, kernel).kind, "mismatch")

    def test_catalog_gap_error_matches_its_protocol_rejection_with_valid_diagnostics(self):
        expected = {"kind": "protocol", "code": "nonContiguousVersions", "sqlState": None,
                    "parameters": {"missingVersion": 1}}
        actual = {"kind": "delta", "code": "DELTA_VERSIONS_NOT_CONTIGUOUS", "sqlState": "KD00C",
                  "parameters": {"versionList": "0,2", "startVersion": "0",
                                 "endVersion": "2", "versionToLoad": "2"}}
        lean = Reply({"error": expected})
        for versions in ("0,2", "0, 2"):
            reported = {**actual, "parameters": {**actual["parameters"], "versionList": versions}}
            with self.subTest(versions=versions):
                self.assertEqual(harness.compare_request(
                    {}, lean, Reply({"error": reported})).kind, "match")
        changes = [
            {"code": "OTHER"}, {"sqlState": None}, {"parameters": {}},
            {"parameters": {"versionList": "0,1,3", "startVersion": "0",
                            "endVersion": "3", "versionToLoad": "3"}},
        ]
        for field, value in (
                ("versionList", "0,1,2"), ("versionList", "0,2,2"),
                ("versionList", "2,0"), ("versionList", ""), ("versionList", "invalid"),
                ("versionList", 2), ("startVersion", "1"), ("endVersion", "3"),
                ("versionToLoad", "1")):
            changes.append({"parameters": {**actual["parameters"], field: value}})
        for change in changes:
            with self.subTest(change=change):
                self.assertEqual(harness.compare_request(
                    {}, lean, Reply({"error": {**actual, **change}})).kind, "mismatch")

    def test_success_when_failure_expected_and_failure_when_success_expected_are_mismatches(self):
        failure = {"error": {"kind": "kernel", "code": "MissingProtocol",
                             "sqlState": None, "parameters": {}}}
        lean, kernel = replies([snapshot()])
        self.assertEqual(harness.compare_request(
            {"commits": [[]]}, lean, Reply(failure)).kind, "mismatch")
        self.assertEqual(harness.compare_request({}, Reply(failure), kernel).kind, "mismatch")

    def test_model_rejection_does_not_claim_a_kernel_error_contract(self):
        kernel = Reply({})
        failure = {"error": {"kind": "model", "message": "conflict"}}
        result = harness.compare_request({}, Reply(failure), kernel)
        self.assertEqual(result.kind, "invalid")
        self.assertEqual(kernel.calls, 0)


class ShrinkingTests(unittest.TestCase):
    def test_shrink_keeps_creation_and_failure_and_rejects_invalid_candidates(self):
        request = {"commits": [["protocol", "metadata"], ["noise"], ["failure", "noise"], []]}
        original = copy.deepcopy(request)

        def accepted_failure(candidate):
            return candidate["commits"][0] == ["protocol", "metadata"] and any(
                "failure" in rows for rows in candidate["commits"])

        minimized = harness.minimize_request(request, accepted_failure)
        self.assertEqual(minimized["commits"], [["protocol", "metadata"], ["failure"]])
        self.assertEqual(request, original)

    def test_shrink_obeys_attempt_budget(self):
        attempts = []
        request = {"commits": [["protocol", "metadata"]] + [["noise"]] * 20}
        result = harness.minimize_request(
            request, lambda candidate: attempts.append(candidate), budget=3)
        self.assertEqual(len(attempts), 3)
        self.assertEqual(result, request)

    def test_failure_artifact_and_minimized_replay_are_valid_json(self):
        request = {"commits": [["protocol", "metadata"], ["failure"]],
                   "batchSize": 2, "layout": "json"}
        with tempfile.TemporaryDirectory() as directory:
            lean, kernel = replies([snapshot()])
            path = harness.save_failure(Path(directory), "seed-0", request,
                harness.Comparison("invalid", {"lean": {"error": "test"}}), lean, kernel)
            self.assertEqual(json.loads(path.read_text()), request)
            self.assertEqual(
                json.loads(path.with_suffix(".result.json").read_text())["kind"], "invalid")


class InventoryComparisonTests(unittest.TestCase):
    def sample(self):
        queries = [{"targetVersion": 0, "baseVersion": None},
                   {"targetVersion": 1, "baseVersion": None}]
        request = {"commits": [[]], "storage": {}, "loads": queries}
        expected = {"loads": [
            {**queries[0], "available": True, "mayLoad": True, "snapshot": snapshot(),
             "sources": [{"kind": "creation"}]},
            {**queries[1], "available": False, "mayLoad": False,
             "snapshot": None, "sources": []}]}
        actual = {"loads": [
            {**queries[0], "snapshot": snapshot(), "checkpointVersion": None},
            {**queries[1], "error": {"kind": "protocol", "code": "nonContiguousVersions",
                                   "parameters": {"missingVersion": 1}, "sqlState": None}}]}
        return request, expected, actual

    def test_availability_and_snapshot_results_are_compared_per_query(self):
        request, expected, actual = self.sample()
        result = harness.compare_request(request, Reply(expected), Reply(actual))
        self.assertEqual(result.kind, "match")
        self.assertEqual(result.detail, {"loadQueries": 2, "availableLoads": 1, "optionalLoads": 0,
                                         "unavailableLoads": 1, "checksumLoads": 0,
                                         "advancedChecksums": 0, "certifiedSnapshots": 1})
        changes = [
            (0, {"error": actual["loads"][1]["error"]}, "loads.available"),
            (1, {"snapshot": snapshot(1)}, "loads.unavailable"),
            (0, {"targetVersion": 2}, "loads.identity"),
            (0, {"snapshot": snapshot(2)}, "loads.snapshot"),
            (0, {"checkpointVersion": 2}, "loads.checkpoint")]
        for index, changed, path in changes:
            with self.subTest(path=path):
                corrupted = copy.deepcopy(actual)
                corrupted["loads"][index].update(changed)
                result = harness.compare_request(request, Reply(expected), Reply(corrupted))
                self.assertEqual((result.kind, result.detail["path"]), ("mismatch", path))

    def test_forced_checkpoint_reconstruction_requires_selection_evidence(self):
        request, expected, actual = self.sample()
        expected["loads"][0]["sources"] = [{"kind": "checkpoint", "index": 0, "version": 0}]
        result = harness.compare_request(request, Reply(expected), Reply(actual))
        self.assertEqual(result.detail["path"], "loads.checkpoint")
        actual["loads"][0]["checkpointVersion"] = 0
        self.assertEqual(harness.compare_request(request, Reply(expected), Reply(actual)).kind,
                         "match")

    def test_unavailable_load_does_not_accept_a_materializer_or_observer_failure(self):
        request, expected, actual = self.sample()
        actual["loads"][1]["error"] = {"kind": "observer", "message": "invalid schema"}
        with self.assertRaises(harness.WorkerError):
            harness.compare_request(request, Reply(expected), Reply(actual))
        with self.assertRaises(harness.WorkerError):
            harness.compare_request(request, Reply(expected), Reply({"error": "cannot write file"}))

    def test_missing_anchor_allows_rejection_or_a_correct_projected_snapshot(self):
        request, expected, actual = self.sample()
        expected["loads"][0]["available"] = False
        self.assertEqual(harness.compare_request(request, Reply(expected), Reply(actual)).kind,
                         "match")
        actual["loads"][0]["snapshot"] = snapshot(2)
        self.assertEqual(harness.compare_request(request, Reply(expected), Reply(actual)).kind,
                         "mismatch")
        actual["loads"][0].pop("snapshot")
        actual["loads"][0]["error"] = actual["loads"][1]["error"]
        self.assertEqual(harness.compare_request(request, Reply(expected), Reply(actual)).kind,
                         "match")

    def test_inventory_generator_enumerates_every_mask_for_each_checkpoint_form(self):
        variants = {}
        for name, request in harness.storage_cases():
            variant = name.rsplit("-commits-", 1)[0]
            masks = variants.setdefault(variant, set())
            mask = sum(1 << version for version in request["storage"]["commitVersions"])
            self.assertNotIn(mask, masks)
            masks.add(mask)
            self.assertEqual(request["layout"], "json")
            self.assertTrue(any(query["baseVersion"] is not None for query in request["loads"]))
        for masks in variants.values():
            self.assertEqual(masks, set(range(8)))
        self.assertTrue(any("v1-multipart" in name for name in variants))
        self.assertTrue(any("v2-parquet-sidecars" in name for name in variants))

    def test_checksum_resolution_requires_evidence_and_counts_advanced_targets(self):
        request, expected, actual = self.sample()
        request["storage"]["checksums"] = []
        with self.assertRaisesRegex(harness.WorkerError, "checksum resolution"):
            harness.compare_request(request, Reply(expected), Reply(actual))
        actual["loads"][0]["hasChecksum"] = True
        result = harness.compare_request(request, Reply(expected), Reply(actual))
        self.assertEqual((result.detail["checksumLoads"], result.detail["advancedChecksums"]),
                         (1, 1))
        request["storage"]["checksums"] = [{"version": 0}]
        result = harness.compare_request(request, Reply(expected), Reply(actual))
        self.assertEqual(result.detail["advancedChecksums"], 0)

    def test_disabled_crc_replay_is_distinct_from_a_zero_commit_budget(self):
        request, expected, actual = self.sample()
        request["loads"][0]["crcReplay"] = False
        expected["loads"][0]["crcReplay"] = False
        actual["loads"][0]["crcReplay"] = 0
        result = harness.compare_request(request, Reply(expected), Reply(actual))
        self.assertEqual((result.kind, result.detail["path"]), ("mismatch", "loads.identity"))

    def test_checksum_generator_covers_optional_fields_placements_and_finite_budgets(self):
        variants = {}
        for name, request in harness.checksum_cases():
            variant, suffix = name.split("-fields-")
            mask, placement = suffix.split("-")
            variants.setdefault(variant, set()).add((int(mask, 2), placement))
            self.assertEqual({json.dumps(query["crcReplay"]) for query in request["loads"]},
                             {"false", "0", "1", "2", "true"})
            for checksum in request["storage"]["checksums"]:
                self.assertIn(checksum["version"], request["storage"]["commitVersions"])
                fields = checksum["contents"]
                for bit, field in enumerate(("allFiles", "setTransactions", "domainMetadata")):
                    self.assertEqual(field in fields, bool(int(mask, 2) & (1 << bit)))
        expected = {(0, "absent")} | {(mask, placement) for mask in range(8)
                                     for placement in ("root", "latest", "both")}
        self.assertEqual(len(variants), 3)
        for combinations in variants.values():
            self.assertEqual(combinations, expected)

    def test_incremental_generator_covers_all_base_target_pairs_and_publication_changes(self):
        for name, request in harness.incremental_cases(0):
            with self.subTest(name=name):
                pairs, published, artifact_only = set(), -1, 0
                for stage in request["timeline"]:
                    through = stage["publishedThrough"]
                    artifact_only += through == published
                    published = through
                    self.assertTrue(all(v <= through for v in stage["storage"]["commitVersions"]))
                    for query in stage["loads"]:
                        base = query.get("baseId", "")
                        if base.startswith("seed-") and query.get("targetVersion") is not None:
                            target = query["targetVersion"]
                            if target < len(request["commits"]):
                                pairs.add((int(base.removeprefix("seed-")), target))
                self.assertTrue({(base, target) for target in range(len(request["commits"]))
                                 for base in range(target + 1)} <= pairs)
                if name != "incremental-protocol-upgrade":
                    self.assertGreaterEqual(artifact_only, 3)
                self.assertTrue(any(query.get("baseId", "").startswith("chain-")
                    for stage in request["timeline"] for query in stage["loads"]))


class WorkerTests(unittest.TestCase):
    def worker(self, directory, body, timeout=2):
        executable = Path(directory) / "worker"
        executable.write_text(f"#!{sys.executable}\nimport sys, time\n" + body)
        executable.chmod(0o755)
        return harness.Worker(executable, timeout=timeout)

    def test_worker_survives_multiple_requests(self):
        with tempfile.TemporaryDirectory() as directory:
            body = "for line in sys.stdin:\n print(line, end='', flush=True)\n"
            with self.worker(directory, body) as worker:
                for value in ({"first": 1}, {"second": 2}):
                    self.assertEqual(worker.request(value), value)

    def test_worker_crash_malformed_response_and_timeout_are_distinct_from_mismatches(self):
        crash = "sys.stdin.readline()\nprint('crashed', file=sys.stderr)\nsys.exit(3)\n"
        cases = [(crash, "crashed"),
                 ("sys.stdin.readline()\nprint('not JSON', flush=True)\n", "invalid JSON"),
                 ("sys.stdin.readline()\nprint('[]', flush=True)\n", "must be an object"),
                 ("sys.stdin.readline()\ntime.sleep(20)\n", "timed out")]
        for body, diagnostic in cases:
            with self.subTest(diagnostic=diagnostic), tempfile.TemporaryDirectory() as directory:
                timeout = 0.5 if diagnostic == "timed out" else 10
                with self.worker(directory, body, timeout=timeout) as worker:
                    with self.assertRaisesRegex(harness.WorkerError, diagnostic):
                        worker.request({})
                    self.assertIsNotNone(worker.process.poll())


class CatalogTests(unittest.TestCase):
    def test_lean_catalog_matches_pinned_source(self):
        self.assertEqual(check_error_catalog.generated_source(),
                         (harness.FORMAL / "DeltaProtocol/ErrorCatalog.lean").read_text())

    def test_catalog_digest_mismatch_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            directory = Path(directory)
            for name in ("error-source.json", "delta-error-classes.json", "selected-errors.json"):
                (directory / name).write_bytes((check_error_catalog.CATALOG / name).read_bytes())
            (directory / "delta-error-classes.json").write_text("{}")
            with self.assertRaisesRegex(ValueError, "SHA-256"):
                check_error_catalog.generated_source(directory)


@unittest.skipUnless((harness.FORMAL / ".lake/build/bin/delta-state").exists(),
                     "run lake build first")
class LeanWireTests(unittest.TestCase):
    def test_absent_and_explicit_zero_dv_offsets_remain_distinct_reconciliation_keys(self):
        with harness.Worker(harness.FORMAL / ".lake/build/bin/delta-state") as lean:
            for name, request in invariant_cases.dv_offset_cases():
                with self.subTest(name=name):
                    response = lean.request(request)
                    self.assertNotIn("error", response)
                    self.assertTrue(all(load["available"] for load in response["loads"]))
                    state = response["loads"][0]["snapshot"]
                    self.assertEqual(len(state["activeFiles"]), 1)
                    self.assertEqual(len(state["tombstones"]), 1)
                    self.assertNotEqual(state["activeFiles"][0]["dvId"],
                                        state["tombstones"][0]["dvId"])

    def test_typed_mapped_reader_roots_and_action_orders_represent_the_same_history(self):
        references = {}
        with harness.Worker(harness.FORMAL / ".lake/build/bin/delta-state") as lean:
            for name, request in reader_cases.cases():
                with self.subTest(name=name):
                    response = lean.request(request)
                    self.assertNotIn("error", response)
                    self.assertTrue(all(load["available"] for load in response["loads"]))
                    states = [harness.canonical_snapshot(load["snapshot"], True)
                              for load in response["loads"]]
                    # V2 roots enable an additional protocol feature; compare other root forms
                    # together and both V2 action orders separately.
                    key = (*name.split("-")[:3], "-v2-" in name, "-parsed-" in name)
                    self.assertEqual(references.setdefault(key, states), states)

    def test_compacted_range_fixtures_are_accepted_without_changing_protocol_state(self):
        with harness.Worker(harness.FORMAL / ".lake/build/bin/delta-state") as lean:
            for name, request in compaction_space.cases(batch_sizes=(1,)):
                with self.subTest(name=name):
                    response = lean.request(request)
                    self.assertNotIn("error", response)
                    raw = copy.deepcopy(request)
                    raw.pop("compactedCommits")
                    ordinary = lean.request(raw)
                    self.assertEqual(ordinary["snapshots"], response["snapshots"])
                    # Optional plans add replay evidence, without changing state or availability.
                    self.assertEqual([{k: v for k, v in load.items() if k != "plans"}
                                      for load in ordinary["loads"]],
                                     [{k: v for k, v in load.items() if k != "plans"}
                                      for load in response["loads"]])

    def test_partial_compaction_cannot_omit_file_or_domain_suppression(self):
        probes = dict(compaction_space.writer_probes())
        with harness.Worker(harness.FORMAL / ".lake/build/bin/delta-state") as lean:
            for name in ("file-expired1-ext0-p1", "domain-expired0-ext0-p1"):
                request = probes[name]
                request.pop("writeCompactions")
                rows = compaction_space.reconcile_rows(request["commits"][1:])
                request["compactedCommits"] = [{"startVersion": 1, "endVersion": 2,
                                                "actions": rows}]
                self.assertNotIn("error", lean.request(request))
                request["compactedCommits"][0]["actions"] = [row for row in rows if "add" in row]
                self.assertIn("compacted actions do not represent",
                              lean.request(request)["error"]["message"])

    def test_compaction_rejects_duplicate_rows_even_when_final_state_matches(self):
        creation = harness.generate_history(0, 1)["commits"][0]
        request = {"commits": [creation, []], "compactedCommits": [
            {"startVersion": 0, "endVersion": 1, "actions": copy.deepcopy(creation)}]}
        with harness.Worker(harness.FORMAL / ".lake/build/bin/delta-state") as lean:
            self.assertNotIn("error", lean.request(request))
            protocol = next(row for row in creation if "protocol" in row)
            request["compactedCommits"][0]["actions"].append(copy.deepcopy(protocol))
            self.assertIn("compacted actions do not represent",
                          lean.request(request)["error"]["message"])

    def test_migrations_keep_the_downgrade_readable_until_its_publication_fence(self):
        with harness.Worker(harness.FORMAL / ".lake/build/bin/delta-state") as lean:
            for name, request in migration_cases.migration_cases():
                with self.subTest(case=name):
                    phases = harness.timeline_references(request, lean)
                    self.assertIsInstance(phases, list)
                    downgrade = next(stage["ratifiedThrough"] for stage in request["timeline"]
                                     if stage["phase"] == "downgrade-ratified")
                    for stage, (_, expected, _) in zip(request["timeline"], phases):
                        self.assertTrue(all(load["available"] for load in expected["loads"]))
                        snapshots = [harness.canonical_snapshot(load["snapshot"], True)
                                     for load in expected["loads"]]
                        self.assertTrue(all(state == snapshots[0] for state in snapshots))
                        state = snapshots[0]
                        self.assertEqual(state["version"], stage["ratifiedThrough"])
                        published = stage["publishedThrough"]
                        self.assertEqual(stage["storage"]["commitVersions"],
                                         list(range(published + 1)))
                        self.assertTrue(all(cp["version"] <= published
                                            for cp in stage["storage"]["checkpoints"]))
                        if stage["phase"] == "downgrade-ratified":
                            self.assertEqual(published, downgrade - 1)
                            self.assertNotIn("catalogManaged", state["protocol"]["readerFeatures"])
                            self.assertEqual(stage["storage"]["catalog"]["ratifiedVersions"],
                                             [downgrade])
                        elif stage["phase"].startswith("filesystem-after-downgrade"):
                            self.assertGreater(published, downgrade)
                            self.assertIn(downgrade, stage["storage"]["commitVersions"])
                            self.assertNotIn("catalog", stage["storage"])

    def test_provenance_changes_do_not_change_reconciled_state(self):
        references = {}
        with harness.Worker(harness.FORMAL / ".lake/build/bin/delta-state") as lean:
            for name, request in invariant_cases.provenance_cases():
                with self.subTest(case=name):
                    self.assertNotIn("inCommitTimestamp",
                        request["commits"][0][0]["protocol"]["writerFeatures"])
                    phases = harness.timeline_references(request, lean)
                    self.assertIsInstance(phases, list)
                    states = [harness.canonical_snapshot(load["snapshot"])
                              for load in phases[-1][1]["loads"]]
                    self.assertTrue(all(state == states[0] for state in states))
                    # Check the semantic transformation directly as well as routing invariance.
                    key = (name.split("-")[1], name.rsplit("-", 1)[1])
                    self.assertEqual(references.setdefault(key, states[0]), states[0])

    def test_replay_partitions_and_artifacts_agree_with_the_same_protocol_history(self):
        references = {}
        with harness.Worker(harness.FORMAL / ".lake/build/bin/delta-state") as lean:
            for name, request in invariant_cases.replay_partition_cases():
                with self.subTest(case=name):
                    phases = harness.timeline_references(request, lean)
                    self.assertIsInstance(phases, list)
                    for index, (_, expected, _) in enumerate(phases):
                        self.assertTrue(all(load["available"] for load in expected["loads"]))
                        states = [harness.canonical_snapshot(load["snapshot"])
                                  for load in expected["loads"]]
                        self.assertTrue(all(state == states[0] for state in states))
                        key = ("v2" in name, index)
                        self.assertEqual(references.setdefault(key, states[0]), states[0])
                    final = states[0]
                    self.assertEqual(final["transactions"], {"alpha": -1, "beta": 4})
                    self.assertEqual(final["domains"], {"example.settings": "restored",
                                                       "example.other": None})
                    self.assertEqual(final["fileMetrics"], {"numFiles": 3,
                                                            "tableSizeBytes": 312})

    def test_written_crc_is_independently_validated_even_when_snapshot_observation_fails(self):
        path = harness.FORMAL / "diagnostics/crc-refresh-persisted.json"
        request = json.loads(path.read_text())
        with harness.Worker(harness.FORMAL / ".lake/build/bin/delta-state") as lean:
            normalized = harness.timeline_references(request, lean)[0][0]
            query = normalized["loads"][1]
            self.assertTrue(query["writeChecksum"])
            contents = copy.deepcopy(normalized["storage"]["checksums"][0]["contents"])
            observed = {"buildSucceeded": True, "checksumWriteResult": "written",
                        "writtenChecksum": contents,
                        "error": {"kind": "observer", "message": "metrics disagree"}}
            self.assertIsNone(harness.compare_checksum_write(normalized, query, observed, lean))
            for field, bad in (("numFiles", 2), ("tableSizeBytes", 202)):
                with self.subTest(field=field):
                    changed = copy.deepcopy(observed)
                    changed["writtenChecksum"][field] = bad
                    result = harness.compare_checksum_write(normalized, query, changed, lean)
                    self.assertEqual(result.kind, "mismatch")
                    self.assertEqual(result.detail["path"], "timeline.writtenChecksum")
                    self.assertIn(field, result.detail["validation"]["message"])

    def test_catalog_crc_requires_the_target_in_commit_timestamp(self):
        request = next(state_space.catalog_artifact_cases())[1]
        with harness.Worker(harness.FORMAL / ".lake/build/bin/delta-state") as lean:
            self.assertIsInstance(harness.timeline_references(request, lean), list)
            request["timeline"][0]["storage"]["checksums"][0]["contents"].pop(
                "inCommitTimestampOpt")
            rust = Reply({})
            result = harness.compare_request(request, lean, rust)
            self.assertEqual(result.kind, "invalid")
            self.assertIn("inCommitTimestampOpt", result.detail["lean"]["error"]["message"])
            self.assertEqual(rust.calls, 0)

    def test_reduced_crc_refresh_case_keeps_one_immutable_live_file(self):
        path = harness.FORMAL / "diagnostics/crc-refresh-overcount.json"
        request = json.loads(path.read_text())
        with harness.Worker(harness.FORMAL / ".lake/build/bin/delta-state") as lean:
            response = lean.request(request)
            self.assertTrue(all(load["available"] for load in response["loads"]))
            for load in response["loads"]:
                self.assertEqual(load["snapshot"]["fileMetrics"],
                                 {"numFiles": 1, "tableSizeBytes": 101})
            original, refreshed = request["commits"][1][0]["add"], request["commits"][2][0]["add"]
            for field in ("path", "size", "modificationTime", "partitionValues"):
                self.assertEqual(original[field], refreshed[field])

    def test_routing_metadata_does_not_change_protocol_availability_or_state(self):
        request = {"commits": [harness.creation(), [harness.add_file("part.parquet", 1)]],
                   "storage": {"commitVersions": [0, 1], "checkpoints": [], "checksums": []},
                   "loads": [{"targetVersion": 1, "baseVersion": base, "crcReplay": replay}
                             for base, replay in ((None, False), (0, True), (99, 0))]}
        with harness.Worker(harness.FORMAL / ".lake/build/bin/delta-state") as lean:
            response = lean.request(request)
            self.assertNotIn("error", response)
            outcomes = [{key: value for key, value in load.items()
                         if key not in {"baseVersion", "crcReplay"}} for load in response["loads"]]
            self.assertTrue(outcomes[0]["available"])
            self.assertTrue(all(outcome == outcomes[0] for outcome in outcomes))

    def timeline_outcomes(self, request, lean):
        actual = {"stages": []}
        for stage, (normalized, expected, facts) in zip(
                request["timeline"], harness.timeline_references(request, lean)):
            loads = []
            for original, query, wanted, fact in zip(
                    stage["loads"], normalized["loads"], expected["loads"], facts):
                outcome = {**query, "id": fact["id"], "baseId": fact["baseId"]}
                outcome["buildSucceeded"] = wanted["available"]
                if wanted["available"]:
                    outcome["isBuiltAsLatest"] = original.get("expectLatest", fact["latest"])
                if original.get("checkCheckpoint"):
                    outcome["checkpointAllowed"] = query["targetVersion"] in (
                        stage["storage"]["commitVersions"])
                if wanted["available"]:
                    roots = [source["version"] for source in wanted["sources"]
                             if source["kind"] == "checkpoint"]
                    outcome.update({"snapshot": wanted["snapshot"], "hasChecksum": False,
                                    "checkpointVersion": roots[0] if roots else None})
                else:
                    outcome["error"] = {"kind": "kernel", "code": "MissingVersion",
                                        "parameters": {}, "sqlState": None}
                loads.append(outcome)
            actual["stages"].append({"publishedThrough": stage["publishedThrough"], "loads": loads})
        return actual

    def test_issue_fixtures_do_not_mutate_previously_yielded_histories(self):
        cases = harness.github_issue_cases()
        _, first = next(cases)
        original = copy.deepcopy(first)
        list(cases)
        self.assertEqual(first, original)

    def test_catalog_bounds_ratification_publication_and_gaps_reach_the_load_oracle(self):
        request = {"commits": harness.catalog_history(4), "storage": {
            "commitVersions": [0, 3], "stagedVersions": [1, 2], "checkpoints": [],
            "catalog": {"latestVersion": 2, "ratifiedVersions": [1, 2]}},
            "loads": [{"targetVersion": version} for version in (2, 3)]}
        with harness.Worker(harness.FORMAL / ".lake/build/bin/delta-state") as lean:
            response = lean.request(request)
            self.assertEqual([load["available"] for load in response["loads"]], [True, False])
            request["storage"]["catalog"]["ratifiedVersions"] = [2]
            self.assertFalse(lean.request(request)["loads"][0]["available"])
            request["storage"]["commitVersions"] = [0, 1, 2, 3]
            self.assertTrue(lean.request(request)["loads"][0]["available"])
            request["storage"]["catalog"]["ratifiedVersions"] = [2, 2]
            self.assertIn("duplicate catalog", lean.request(request)["error"]["message"])

    def test_unratified_staged_files_do_not_authorize_replay(self):
        request = {"commits": harness.catalog_history(3), "layout": "json", "readerOnly": True,
                   "timeline": [harness.catalog_stage(0, 2, [{"id": "latest"}])]}
        request["timeline"][0]["storage"]["catalog"]["ratifiedVersions"] = []
        with harness.Worker(harness.FORMAL / ".lake/build/bin/delta-state") as lean:
            references = harness.timeline_references(request, lean)
            self.assertFalse(references[0][1]["loads"][0]["available"])
            request["timeline"][0]["storage"]["catalog"]["ratifiedVersions"] = [1, 2]
            request["timeline"][0]["storage"]["stagedVersions"] = [2]
            rust = Reply({})
            result = harness.compare_request(request, lean, rust)
            self.assertEqual(result.kind, "invalid")
            self.assertEqual(rust.calls, 0)

    def test_ratified_unpublished_crc_is_allowed_but_does_not_establish_authority(self):
        history = harness.catalog_history(2)
        contents = {"numFiles": 1, "tableSizeBytes": 101, "numProtocol": 1, "numMetadata": 1,
                    "inCommitTimestampOpt": 1001,
                    "protocol": history[0][1]["protocol"],
                    "metadata": history[0][2]["metaData"]}
        request = {"commits": history, "storage": harness.catalog_stage(0, 1, [])["storage"],
                   "loads": [{"targetVersion": 1}]}
        request["storage"]["checksums"] = [{"version": 1, "contents": contents}]
        with harness.Worker(harness.FORMAL / ".lake/build/bin/delta-state") as lean:
            self.assertTrue(lean.request(request)["loads"][0]["available"])
            request["storage"]["catalog"]["ratifiedVersions"] = []
            self.assertIn("authoritative commit", lean.request(request)["error"]["message"])

    def test_issue_assertions_detect_freshness_publication_and_validation_timing(self):
        cases = dict(harness.github_issue_cases())
        changes = [
            ("gh-3833-demotion", "isBuiltAsLatest", True, "timeline.freshness"),
            ("gh-3845-published-evidence", "checkpointAllowed", False,
             "timeline.checkpointEligibility"),
            ("gh-3834-leading-gap", "buildSucceeded", True, "timeline.buildValidation")]
        with harness.Worker(harness.FORMAL / ".lake/build/bin/delta-state") as lean:
            for name, field, value, path in changes:
                with self.subTest(name=name):
                    request = cases[name]
                    actual = self.timeline_outcomes(request, lean)
                    self.assertEqual(harness.compare_request(request, lean, Reply(actual)).kind,
                                     "match")
                    actual["stages"][1]["loads"][0][field] = value
                    result = harness.compare_request(request, lean, Reply(actual))
                    self.assertEqual((result.kind, result.detail["path"]), ("mismatch", path))

    def test_reader_projection_omits_only_tombstones_and_still_detects_wrong_files(self):
        request = dict(harness.github_issue_cases())["gh-3851-complete-tail-control"]
        with harness.Worker(harness.FORMAL / ".lake/build/bin/delta-state") as lean:
            actual = self.timeline_outcomes(request, lean)
            state = actual["stages"][1]["loads"][0]["snapshot"]
            state.pop("tombstones")
            self.assertEqual(harness.compare_request(request, lean, Reply(actual)).kind, "match")
            state["activeFiles"].pop()
            result = harness.compare_request(request, lean, Reply(actual))
            self.assertEqual((result.kind, result.detail["path"]), ("mismatch", "loads.snapshot"))

    def test_maximum_wire_target_is_rejected_without_enumerating_versions(self):
        request = json.loads((harness.FORMAL / "diagnostics/version-max.json").read_text())
        with harness.Worker(harness.FORMAL / ".lake/build/bin/delta-state") as lean:
            reference = harness.timeline_references(request, lean)[0][1]["loads"][0]
            self.assertFalse(reference["available"])
            self.assertEqual(reference["sources"], [])

    def test_incremental_driver_checks_states_base_identity_and_chained_latest_updates(self):
        request = next(harness.incremental_cases(0))[1]
        request["timeline"] = request["timeline"][:2]
        with harness.Worker(harness.FORMAL / ".lake/build/bin/delta-state") as lean:
            actual = self.timeline_outcomes(request, lean)
            result = harness.compare_request(request, lean, Reply(actual))
            self.assertEqual(result.kind, "match")
            for dimension in ("updates", "chained", "latest", "noOp", "historical", "rejected"):
                self.assertGreater(result.detail["incrementalCoverage"][dimension], 0, dimension)
            index = next(index for index, outcome in enumerate(actual["stages"][1]["loads"])
                         if outcome["baseId"] == "chain-0-true")
            for change, path in (({"baseVersion": None}, "loads.identity"),
                                 ({"id": "incorrect"}, "timeline.identity"),
                                 ({"snapshot": actual["stages"][0]["loads"][0]["snapshot"]},
                                  "loads.snapshot")):
                with self.subTest(path=path):
                    corrupted = copy.deepcopy(actual)
                    corrupted["stages"][1]["loads"][index].update(change)
                    result = harness.compare_request(request, lean, Reply(corrupted))
                    self.assertEqual((result.kind, result.detail["path"]), ("mismatch", path))

    def test_invalid_incremental_schedules_do_not_reach_rust(self):
        request = next(harness.incremental_cases(0))[1]
        changes = [{"timeline": []}]
        unknown_base = copy.deepcopy(request)
        unknown_base["timeline"][0]["loads"][0]["baseId"] = "never-loaded"
        future_commit = copy.deepcopy(request)
        future_commit["timeline"][0]["storage"]["commitVersions"].append(1)
        future_checkpoint = copy.deepcopy(request)
        future_checkpoint["timeline"][0]["storage"]["checkpoints"] = [{"version": 1}]
        changes += [unknown_base, future_commit, future_checkpoint]
        with harness.Worker(harness.FORMAL / ".lake/build/bin/delta-state") as lean:
            for corrupted in changes:
                rust = Reply({})
                self.assertEqual(harness.compare_request(corrupted, lean, rust).kind, "invalid")
                self.assertEqual(rust.calls, 0)

    def test_independent_incremental_artifacts_are_valid_at_every_publication_stage(self):
        with harness.Worker(harness.FORMAL / ".lake/build/bin/delta-state") as lean:
            for name, request in harness.incremental_cases(2, 10):
                with self.subTest(name=name):
                    references = harness.timeline_references(request, lean)
                    self.assertIsInstance(references, list)
                    for _, expected, _ in references:
                        self.assertTrue(any(outcome["available"] for outcome in expected["loads"]))

    def test_checkpoint_keeps_distinct_removed_dvs_but_rejects_duplicate_logical_keys(self):
        history, records = harness.incremental_fixture()
        request = {"commits": history, "storage": {"commitVersions": [6, 7, 8],
            "checkpoints": [{"version": 6, "spec": "v1", "parts": [records[6]]}]},
            "loads": [{"targetVersion": 6}]}
        with harness.Worker(harness.FORMAL / ".lake/build/bin/delta-state") as lean:
            response = lean.request(request)
            self.assertNotIn("error", response)
            self.assertTrue(response["loads"][0]["available"])
            self.assertEqual(len(response["loads"][0]["snapshot"]["tombstones"]), 2)
            duplicated = next(row for row in records[6] if "remove" in row)
            request["storage"]["checkpoints"][0]["parts"][0].append(duplicated)
            self.assertIn("duplicate keys", lean.request(request)["error"]["message"])

    def test_cleanup_diagnostic_keeps_lean_success_expectations_for_cold_and_cached_loads(self):
        path = harness.FORMAL / "diagnostics/incremental-noop-after-cleanup.json"
        with harness.Worker(harness.FORMAL / ".lake/build/bin/delta-state") as lean:
            references = harness.timeline_references(json.loads(path.read_text()), lean)
            self.assertIsInstance(references, list)
            for _, expected, _ in references:
                self.assertTrue(all(outcome["available"] for outcome in expected["loads"]))

    def test_rejects_unknown_conflicting_and_multi_action_rows_then_accepts_next_request(self):
        with harness.Worker(harness.FORMAL / ".lake/build/bin/delta-state") as lean:
            for row in ({"futureAction": {}}, {"add": {}, "remove": {}}):
                response = lean.request({"commits": [harness.creation(), [row]]})
                self.assertEqual(response["error"]["kind"], "input")
            duplicate = harness.creation() + [copy.deepcopy(harness.creation()[0])]
            self.assertEqual(lean.request({"commits": [duplicate]})["error"]["kind"], "model")
            self.assertEqual(len(lean.request({"commits": [harness.creation()]})["snapshots"]), 1)

    def test_seeded_generator_is_deterministic_and_model_accepts_its_histories(self):
        with harness.Worker(harness.FORMAL / ".lake/build/bin/delta-state") as lean:
            for seed in range(32):
                request = harness.generate_history(seed, 16)
                self.assertEqual(request, harness.generate_history(seed, 16))
                self.assertNotIn("error", lean.request(request), f"seed {seed}")

    def test_independent_storage_fixtures_are_valid_and_predict_both_load_outcomes(self):
        available = unavailable = 0
        with harness.Worker(harness.FORMAL / ".lake/build/bin/delta-state") as lean:
            for name, request in harness.storage_cases():
                response = lean.request(request)
                self.assertNotIn("error", response, name)
                self.assertEqual(len(response["loads"]), len(request["loads"]))
                for outcome in response["loads"]:
                    available += outcome["available"]
                    unavailable += not outcome["available"]
        self.assertGreater(available, 0)
        self.assertGreater(unavailable, 0)

    def test_independent_checksums_are_valid_for_every_optional_field_combination(self):
        with harness.Worker(harness.FORMAL / ".lake/build/bin/delta-state") as lean:
            for name, request in harness.checksum_cases():
                response = lean.request(request)
                self.assertNotIn("error", response, name)
                self.assertTrue(all(outcome["available"] for outcome in response["loads"]), name)

    def test_checksums_with_incorrect_metrics_or_optional_state_are_rejected(self):
        request = next(request for name, request in harness.checksum_cases()
                       if name == "checksum-json-fields-111-latest")
        changes = {"numFiles": 0, "tableSizeBytes": 0, "numProtocol": 2, "numMetadata": 0,
                   "protocol": {}, "metadata": {}, "allFiles": [], "setTransactions": [],
                   "domainMetadata": []}
        with harness.Worker(harness.FORMAL / ".lake/build/bin/delta-state") as lean:
            for field, value in changes.items():
                with self.subTest(field=field):
                    corrupted = copy.deepcopy(request)
                    corrupted["storage"]["checksums"][0]["contents"][field] = value
                    response = lean.request(corrupted)
                    self.assertIn("error", response)
                    self.assertIn(field, response["error"]["message"])
            duplicate = copy.deepcopy(request)
            duplicate["storage"]["checksums"] *= 2
            self.assertIn("duplicate stored checksum", lean.request(duplicate)["error"]["message"])
            self.assertNotIn("error", lean.request(request))


if __name__ == "__main__":
    unittest.main()
