#!/usr/bin/env python3
"""Compare Lean protocol replay and storage inventories with Rust snapshot observations."""

import argparse
import copy
from dataclasses import dataclass
import json
import os
from pathlib import Path
import queue
import random
import subprocess
import sys
import tempfile
import threading


FORMAL = Path(__file__).resolve().parent
ROOT = FORMAL.parent
# Tombstones must not expire while comparing a model without a clock to checkpoint replay.
REMOVAL_TIME = 4_102_444_800_000


class WorkerError(RuntimeError):
    """A worker failed to follow the JSON-lines interface."""


class Worker:
    def __init__(self, executable, timeout=30):
        self.timeout = timeout
        self.label = str(executable)
        self.closed = False
        self.stderr = tempfile.TemporaryFile(mode="w+t")
        try:
            self.process = subprocess.Popen(
                [str(executable)], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=self.stderr, text=True, bufsize=1,
            )
        except OSError:
            self.stderr.close()
            raise
        self.lines = queue.Queue()
        self.reader = threading.Thread(target=self._read, daemon=True)
        self.reader.start()

    def _read(self):
        for line in self.process.stdout:
            self.lines.put(line)
        self.lines.put(None)

    def request(self, value):
        if self.closed:
            raise WorkerError(f"worker is closed: {self.label}")
        try:
            self.process.stdin.write(json.dumps(value, separators=(",", ":")) + "\n")
            self.process.stdin.flush()
            line = self.lines.get(timeout=self.timeout)
        except (BrokenPipeError, queue.Empty) as error:
            reason = "timed out" if isinstance(error, queue.Empty) else "closed its input"
            raise self.failure(reason) from error
        if line is None:
            raise self.failure("exited before responding")
        try:
            result = json.loads(line)
        except json.JSONDecodeError as error:
            raise self.failure(f"emitted invalid JSON: {line[:200]}") from error
        if not isinstance(result, dict):
            raise self.failure("response must be an object")
        return result

    def failure(self, reason):
        self.close(force=True)
        self.stderr.seek(0)
        diagnostics = self.stderr.read()[-4000:]
        return WorkerError(f"{self.label}: {reason}\n{diagnostics}".rstrip())

    def close(self, force=False):
        if self.closed:
            return
        self.closed = True
        if self.process.poll() is None:
            if force:
                self.process.kill()
            try:
                self.process.stdin.close()
            except BrokenPipeError:
                pass
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()
        self.reader.join(timeout=1)
        self.process.stdout.close()
        self.process.stdin.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()
        self.stderr.close()


def canonical_snapshot(snapshot, reader_only=False):
    """Normalize unordered collections without discarding duplicates or schema field order."""
    if not isinstance(snapshot, dict):
        raise WorkerError("snapshot must be an object")
    required = {"version", "protocol", "metadata", "activeFiles", "tombstones",
                "transactions", "domains", "fileMetrics"}
    permitted = [required]
    if reader_only:
        permitted.append(required - {"tombstones"})
    if set(snapshot) not in permitted:
        raise WorkerError(f"unexpected snapshot fields: {sorted(snapshot)}")
    for field in ("protocol", "metadata", "transactions", "domains", "fileMetrics"):
        if not isinstance(snapshot[field], dict):
            raise WorkerError(f"snapshot {field} must be an object")
    result = copy.deepcopy(snapshot)
    if reader_only:
        result.pop("tombstones", None)
    for field in (["activeFiles"] if reader_only else ["activeFiles", "tombstones"]):
        if not isinstance(result[field], list) or any(
                not isinstance(value, dict) for value in result[field]):
            raise WorkerError(f"snapshot {field} must be an array of objects")
        result[field].sort(key=lambda value: json.dumps(value, sort_keys=True))
    for field in ("readerFeatures", "writerFeatures"):
        if field not in result["protocol"]:
            raise WorkerError(f"snapshot protocol is missing {field}")
        features = result["protocol"][field]
        if features is not None:
            if not isinstance(features, list) or any(not isinstance(f, str) for f in features):
                raise WorkerError(f"snapshot {field} must be null or an array of strings")
            features.sort()
    return result


@dataclass
class Comparison:
    kind: str
    detail: dict


def canonical_error(error, *, protocol=False):
    """Normalize typed identities, optionally projecting a catalog-backed protocol rejection."""
    if not isinstance(error, dict) or error.get("kind") not in ("delta", "kernel", "protocol"):
        raise WorkerError("worker returned an unclassified error instead of a typed failure")
    required = ("kind", "code", "sqlState", "parameters")
    if any(field not in error for field in required) or not isinstance(error["parameters"], dict):
        raise WorkerError("typed errors require code, sqlState, and named parameters")
    result = {field: error[field] for field in required}
    if not protocol or (result["kind"], result["code"], result["sqlState"]) != (
            "delta", "DELTA_VERSIONS_NOT_CONTIGUOUS", "KD00C"):
        return result
    parameters = result["parameters"]
    if set(parameters) != {"versionList", "startVersion", "endVersion", "versionToLoad"} or any(
            not isinstance(value, str) for value in parameters.values()):
        return result
    try:
        versions = [int(value) for value in parameters["versionList"].split(",")]
        start, end, target = (int(parameters[field]) for field in (
            "startVersion", "endVersion", "versionToLoad"))
    except ValueError:
        return result
    if (versions != sorted(set(versions)) or versions[0] != start or versions[-1] != end
            or not 0 <= start <= end <= target):
        return result
    missing = next((left + 1 for left, right in zip(versions, versions[1:])
                    if left + 1 < right), None)
    if missing is None:
        return result
    return {"kind": "protocol", "code": "nonContiguousVersions", "sqlState": None,
            "parameters": {"missingVersion": missing}}


def certify_snapshots(request, observations, lean):
    """Submit actual outputs to the proved checker, using independently requested targets.

    Each observation is (target_version, snapshot). No generated expected snapshot enters this
    check: Lean compares decoded output records directly with latest references in the history.
    JSON decoding and the selected observation projection remain adapter assumptions.
    """
    certificates = [{"targetVersion": target, "snapshot": snapshot}
                    for target, snapshot in observations]
    if not certificates:
        return Comparison("match", {"certifiedSnapshots": 0})
    query = {"commits": request["commits"],
             "readerOnly": request.get("readerOnly", False),
             "snapshotCertificates": certificates}
    if "versions" in request:
        query["versions"] = request["versions"]
    response = lean.request(query)
    checks = response.get("snapshotChecks")
    if not isinstance(checks, list) or len(checks) != len(certificates) or any(
            type(accepted) is not bool for accepted in checks):
        raise WorkerError(f"missing Lean snapshot-certificate results: {response}")
    for index, (accepted, certificate) in enumerate(zip(checks, certificates)):
        if not accepted:
            return Comparison("mismatch", {"path": "snapshot.certificate", "observation": index,
                "targetVersion": certificate["targetVersion"],
                "actual": certificate["snapshot"], "certificateAccepted": False})
    return Comparison("match", {"certifiedSnapshots": len(checks)})


def compare_request(request, lean, kernel):
    if "timeline" in request:
        return compare_timeline(request, lean, kernel)
    expected = lean.request(request)
    if "error" in expected:
        error = expected["error"]
        if not isinstance(error, dict):
            raise WorkerError("Lean error must be an object")
        if error.get("kind") in ("input", "model"):
            return Comparison("invalid", {"lean": expected})
        expected_error = canonical_error(error)
        actual = kernel.request(request)
        path = f"error.{expected_error['kind']}.{expected_error['code']}"
        if "error" not in actual or canonical_error(
                actual["error"], protocol=expected_error["kind"] == "protocol") != expected_error:
            return Comparison("mismatch", {"path": path, "expected": expected_error,
                                           "actual": actual})
        return Comparison("match", {})
    if "storage" in request:
        return compare_inventory(request, expected, kernel.request(request), lean)
    expected_states = expected.get("snapshots")
    if not isinstance(expected_states, list) or not expected_states:
        raise WorkerError("Lean worker returned no snapshots")
    if len(expected_states) != len(request["commits"]):
        raise WorkerError("Lean worker returned the wrong number of snapshots")
    expected_states = [canonical_snapshot(state) for state in expected_states]
    targets = request.get("versions", list(range(len(request["commits"]))))
    if "checkpoint" in request.get("layout", "json"):
        expected_states = expected_states[len(expected_states) // 2:]
        targets = targets[len(targets) // 2:]
    actual = kernel.request(request)
    if "error" in actual:
        return Comparison("mismatch", {"path": "kernel-error", "kernel": actual})
    paths = ["snapshots", "incrementalSnapshots", "updatedSnapshots"]
    if "crc" in request.get("layout", "json"):
        paths += ["crcReplaySnapshots", "crcReplayIncrementalSnapshots",
                  "crcReplayUpdatedSnapshots"]
    certificates = []
    for path in paths:
        actual_states = actual.get(path)
        if not isinstance(actual_states, list):
            raise WorkerError(f"kernel worker is missing the {path} array")
        if len(actual_states) != len(expected_states):
            return Comparison("mismatch", {"path": path, "expectedCount": len(expected_states),
                                           "actual": actual_states})
        for version, (expected_state, actual_state) in enumerate(
                zip(expected_states, actual_states)):
            if expected_state != canonical_snapshot(actual_state):
                return Comparison("mismatch", {"path": path, "version": version,
                    "expected": expected_state, "actual": actual_state})
        certificates.extend(zip(targets, actual_states))
    if "latestSnapshot" not in actual:
        raise WorkerError("kernel worker is missing latestSnapshot")
    if expected_states[-1] != canonical_snapshot(actual["latestSnapshot"]):
        return Comparison("mismatch", {"path": "latestSnapshot",
            "expected": expected_states[-1], "actual": actual["latestSnapshot"]})
    certificates.append((targets[-1], actual["latestSnapshot"]))
    return certify_snapshots(request, certificates, lean)


def compare_inventory(request, expected, actual, lean):
    """Compare storage availability, selected observations, and evidence of usable replay roots."""
    predicted, observed = expected.get("loads"), actual.get("loads")
    if not isinstance(predicted, list) or len(predicted) != len(request["loads"]):
        raise WorkerError("Lean inventory worker returned the wrong number of load outcomes")
    if not isinstance(observed, list):
        raise WorkerError(f"Rust inventory worker returned no load outcomes: {actual}")
    if len(observed) != len(predicted):
        return Comparison("mismatch", {"path": "loads.count", "actual": observed,
                                       "expectedCount": len(predicted)})
    available_count = optional_count = checksum_count = advanced_count = 0
    certificates = []
    for index, (query, wanted, got) in enumerate(zip(request["loads"], predicted, observed)):
        if not isinstance(wanted, dict) or not isinstance(got, dict):
            raise WorkerError("inventory load outcomes must be objects")
        identity = {"targetVersion": query["targetVersion"],
                    "baseVersion": query.get("baseVersion")}
        if "crcReplay" in query:
            identity["crcReplay"] = query["crcReplay"]
        if any(type(wanted.get(key)) is not type(value) or wanted.get(key) != value
               or type(got.get(key)) is not type(value) or got.get(key) != value
               for key, value in identity.items()):
            return Comparison("mismatch", {"path": "loads.identity", "query": index,
                "expected": identity, "actual": got})
        if not isinstance(wanted.get("available"), bool) or not isinstance(
                wanted.get("sources"), list):
            raise WorkerError("Lean inventory outcome lacks availability or source evidence")
        if not isinstance(wanted.get("mayLoad"), bool):
            raise WorkerError("Lean inventory outcome lacks projected-state availability")
        if wanted["mayLoad"] != bool(wanted["sources"]) or (
                wanted["available"] and not wanted["mayLoad"]):
            raise WorkerError("Lean inventory availability contradicts its replay sources")
        available_count += wanted["available"]
        optional_count += wanted["mayLoad"] and not wanted["available"]
        if wanted["mayLoad"] and "error" not in got:
            reader_only = request.get("readerOnly", False)
            reference = canonical_snapshot(wanted.get("snapshot"), reader_only)
            if reference != canonical_snapshot(got.get("snapshot"), reader_only):
                return Comparison("mismatch", {"path": "loads.snapshot", "query": index,
                    "expected": wanted, "actual": got})
            certificates.append((query["targetVersion"], got["snapshot"]))
            if "checkpointVersion" not in got:
                raise WorkerError("Rust inventory outcome lacks checkpoint selection evidence")
            selected = got["checkpointVersion"]
            allowed = [source["version"] for source in wanted["sources"]
                       if source["kind"] == "checkpoint"]
            if selected is not None and selected not in allowed:
                return Comparison("mismatch", {"path": "loads.checkpoint", "query": index,
                    "expectedSources": wanted["sources"], "actual": got})
            if "checksums" in request["storage"]:
                if not isinstance(got.get("hasChecksum"), bool):
                    raise WorkerError("Rust inventory outcome lacks checksum resolution evidence")
                if got["hasChecksum"]:
                    checksum_count += 1
                    stored_versions = {item["version"]
                                       for item in request["storage"]["checksums"]}
                    advanced_count += query["targetVersion"] not in stored_versions
            if selected is None and query.get("baseVersion") is None and not any(
                    source["kind"] == "creation" for source in wanted["sources"]):
                return Comparison("mismatch", {"path": "loads.checkpoint", "query": index,
                    "expectedSources": wanted["sources"], "actual": got})
        else:
            if wanted["available"]:
                return Comparison("mismatch", {"path": "loads.available", "query": index,
                    "expected": wanted, "actual": got})
            if "snapshot" in got:
                return Comparison("mismatch", {"path": "loads.unavailable", "query": index,
                    "expected": wanted, "actual": got})
            # Insufficient history requires rejection, but the protocol does not name a catalog
            # condition for every case. Preserve the typed failure without inventing its code.
            canonical_error(got.get("error"))
    certified = certify_snapshots(request, certificates, lean)
    if certified.kind != "match":
        return certified
    return Comparison("match", {**certified.detail,
        "loadQueries": len(predicted), "availableLoads": available_count,
        "optionalLoads": optional_count,
        "unavailableLoads": len(predicted) - available_count - optional_count,
        "checksumLoads": checksum_count, "advancedChecksums": advanced_count})


def visible_version(stage):
    """Physical publication and catalog ratification can advance independently."""
    return max(stage["publishedThrough"], stage.get("ratifiedThrough", -1))


def compare_checksum_write(request, query, observed, lean):
    """Validate emitted bytes with the independent protocol adapter, even if observing fails.

    CRC writing is best-effort. A reported write error is retained, while a successful write
    must produce a checksum that agrees with the canonical history. This reuses Lean's fixture
    validator rather than introducing another reconciliation or checksum implementation.
    """
    if not query.get("writeChecksum"):
        return None
    if not isinstance(observed.get("buildSucceeded"), bool):
        raise WorkerError("checksum write observation lacks the snapshot build outcome")
    if not observed["buildSucceeded"]:
        return None
    if "checksumWriteError" in observed:
        if "checksumWriteResult" in observed or "writtenChecksum" in observed:
            raise WorkerError("checksum write reports both success and failure")
        canonical_error(observed["checksumWriteError"])
        return None
    if observed.get("checksumWriteResult") not in ("written", "alreadyExists") or not isinstance(
            observed.get("writtenChecksum"), dict):
        raise WorkerError("successful checksum write lacks its result or persisted contents")
    version = query["targetVersion"]
    storage = copy.deepcopy(request["storage"])
    storage["checksums"] = [crc for crc in storage.get("checksums", [])
                            if crc["version"] != version]
    storage["checksums"].append({"version": version, "contents": observed["writtenChecksum"]})
    checked = lean.request({**request, "storage": storage,
                            "loads": [{"targetVersion": version, "baseVersion": None}]})
    if "error" in checked:
        return Comparison("mismatch", {"path": "timeline.writtenChecksum",
            "expected": "checksum agrees with canonical protocol state",
            "actual": observed, "validation": checked["error"]})
    return None


def timeline_references(request, lean):
    """Resolve scheduling references; Lean alone supplies state and availability expectations."""
    cached, used_ids, references = {}, set(), []
    published = -1
    previous_checkpoints, previous_checksums, removed_commits = [], {}, set()
    known_checkpoints, known_checksums = [], {}
    prior_published = set()
    if not request["timeline"]:
        raise ValueError("timeline must contain publication stages")
    for stage in request["timeline"]:
        through, storage = visible_version(stage), stage["storage"]
        if type(through) is not int or not max(0, published) <= through < len(request["commits"]):
            raise ValueError("timeline must publish a growing canonical prefix")
        checkpoints, checksums = storage["checkpoints"], storage["checksums"]
        for checkpoint in checkpoints:
            if checkpoint in known_checkpoints:
                if checkpoint not in previous_checkpoints:
                    raise ValueError("timeline cannot resurrect a deleted checkpoint")
            else:
                if checkpoint.get("spec") == "v1" and any(
                        prior.get("spec") == "v1" and prior["version"] == checkpoint["version"]
                        and len(prior["parts"]) == len(checkpoint["parts"])
                        for prior in known_checkpoints):
                    raise ValueError("timeline cannot overwrite a V1 checkpoint filename")
                known_checkpoints.append(checkpoint)
        by_version = {crc["version"]: crc for crc in checksums}
        for version, checksum in by_version.items():
            if version in known_checksums:
                if known_checksums[version] != checksum:
                    raise ValueError("timeline cannot overwrite an installed CRC")
                if version not in previous_checksums:
                    raise ValueError("timeline cannot resurrect a deleted CRC")
            known_checksums[version] = checksum
        versions = set(storage["commitVersions"])
        if not versions <= set(range(through + 1)) or versions & removed_commits:
            raise ValueError("timeline cannot expose future or resurrect deleted commits")
        if any(cp["version"] > through for cp in checkpoints) or any(
                version > through for version in by_version):
            raise ValueError("timeline artifacts must follow publication of their version")
        if "catalog" in storage:
            staged = set(storage.get("stagedVersions", []))
            ratified = set(storage["catalog"]["ratifiedVersions"])
            if not staged <= set(range(through + 1)) or not ratified <= staged | versions:
                raise ValueError(
                    "ratified references must have physical staged or published content")
            if any(cp["version"] > stage["publishedThrough"] for cp in checkpoints):
                raise ValueError("catalog checkpoints require prior publication")
        normalized, query_facts = [], []
        for query in stage["loads"]:
            identity, base_id = query["id"], query.get("baseId")
            if identity in used_ids or (base_id is not None and base_id not in cached):
                raise ValueError("timeline ids must be unique and bases must already be loaded")
            used_ids.add(identity)
            latest = query.get("maxCatalogVersion", storage.get("catalog", {}).get(
                "latestVersion", through))
            target = latest if query.get("targetVersion") is None else query["targetVersion"]
            base = cached.get(base_id)
            normalized.append({"targetVersion": target,
                "baseVersion": None if base is None else base["version"],
                "crcReplay": query.get("crcReplay"),
                **({"writeChecksum": True} if query.get("writeChecksum") else {})})
            query_facts.append({"id": identity, "baseId": base_id,
                "chained": base is not None and base["incremental"],
                "latest": query.get("targetVersion") is None,
                "artifactOnly": through == published})
            # The schedule assigns names to requested versions, not expected table states. A
            # dependency on a query that cannot load is rejected after Lean checks availability.
            cached[identity] = {"version": target, "incremental": base is not None}
        phase_request = {"commits": request["commits"], "storage": storage,
                         "loads": normalized, "layout": "json",
                         "readerOnly": request.get("readerOnly", False)}
        expected = lean.request(phase_request)
        if "error" in expected:
            return Comparison("invalid", {"lean": expected})
        failed = set()
        for fact, outcome in zip(query_facts, expected["loads"]):
            if fact["baseId"] in failed:
                raise ValueError("timeline cannot depend on a rejected load")
            if not outcome["available"]:
                cached.pop(fact["id"], None)
                failed.add(fact["id"])
        references.append((phase_request, expected, query_facts))
        removed_commits |= prior_published - versions
        prior_published = versions
        published, previous_checkpoints, previous_checksums = through, checkpoints, by_version
    return references


def compare_timeline(request, lean, kernel):
    """Check each evolving storage stage against the existing independent inventory oracle."""
    try:
        references = timeline_references(request, lean)
    except (ValueError, KeyError, TypeError) as error:
        return Comparison("invalid", {"timeline": str(error)})
    if isinstance(references, Comparison):
        return references
    actual = kernel.request(request)
    stages = actual.get("stages")
    if not isinstance(stages, list) or len(stages) != len(references):
        raise WorkerError(f"Rust timeline worker returned incorrect stage outcomes: {actual}")
    totals, coverage = {}, {}
    for index, (stage, observed, reference) in enumerate(
            zip(request["timeline"], stages, references)):
        normalized, expected, facts = reference
        if observed.get("publishedThrough") != stage["publishedThrough"]:
            return Comparison("mismatch", {"path": "timeline.publication", "stage": index})
        for query, outcome in zip(normalized["loads"], observed.get("loads", [])):
            written = compare_checksum_write(normalized, query, outcome, lean)
            if written is not None:
                return Comparison(written.kind, {**written.detail, "stage": index})
        result = compare_inventory(normalized, expected, observed, lean)
        if result.kind != "match":
            return Comparison(result.kind, {**result.detail, "stage": index})
        for key, value in result.detail.items():
            totals[key] = totals.get(key, 0) + value
        for fact, query, outcome in zip(facts, normalized["loads"], observed["loads"]):
            if any(outcome.get(key) != fact[key] for key in ("id", "baseId")):
                return Comparison("mismatch", {"path": "timeline.identity", "stage": index,
                    "expected": fact, "actual": outcome})
        for query, wanted, outcome in zip(stage["loads"], normalized["loads"], observed["loads"]):
            for assertion, actual_field, path in (
                    ("expectLatest", "isBuiltAsLatest", "timeline.freshness"),
                    ("expectBuild", "buildSucceeded", "timeline.buildValidation")):
                if assertion in query and outcome.get(actual_field) != query[assertion]:
                    return Comparison("mismatch", {"path": path, "stage": index,
                        "id": query["id"], "expected": query[assertion], "actual": outcome})
            if query.get("checkCheckpoint"):
                permitted = wanted["targetVersion"] in stage["storage"]["commitVersions"]
                if outcome.get("checkpointAllowed") != permitted:
                    return Comparison("mismatch", {"path": "timeline.checkpointEligibility",
                        "stage": index, "id": query["id"], "expected": permitted,
                        "actual": outcome})
        for fact, query, outcome in zip(facts, normalized["loads"], observed["loads"]):
            base, target = query["baseVersion"], query["targetVersion"]
            if base is None:
                continue
            categories = {"updates": True, "chained": fact["chained"],
                "latest": fact["latest"],
                "noOp": base == target, "skippedVersions": target > base + 1,
                "historical": target < visible_version(stage),
                "artifactOnly": fact["artifactOnly"], "rejected": "error" in outcome,
                "successful": "error" not in outcome,
                "afterCleanup": len(stage["storage"]["commitVersions"]) <
                    stage["publishedThrough"] + 1,
                "acrossCheckpoint": any(base < cp["version"] <= target
                    for cp in stage["storage"]["checkpoints"])}
            for category, present in categories.items():
                coverage[category] = coverage.get(category, 0) + int(present)
    return Comparison("match", {**totals, "incrementalCoverage": coverage})


def creation(partitioned=False, modern=True):
    fields = [{"name": "id", "type": "long", "nullable": True, "metadata": {}}]
    if partitioned:
        fields.append({"name": "p", "type": "string", "nullable": True, "metadata": {}})
    protocol = {"minReaderVersion": 1, "minWriterVersion": 2}
    if modern:
        protocol = {"minReaderVersion": 3, "minWriterVersion": 7,
            "readerFeatures": ["deletionVectors"],
            "writerFeatures": ["deletionVectors", "domainMetadata"]}
    metadata = {"id": "00000000-0000-0000-0000-000000000001", "name": None, "description": None,
        "format": {"provider": "parquet", "options": {}},
        "schemaString": json.dumps({"type": "struct", "fields": fields}),
        "partitionColumns": ["p"] if partitioned else [],
        # Histories using this modern prefix can create new DVs later. The feature must be
        # active, not merely supported, before a writer creates those deletion vectors.
        "configuration": {"delta.enableDeletionVectors": "true"} if modern else {},
        "createdTime": 0}
    return [{"protocol": protocol}, {"metaData": metadata}]


def add_file(path, marker=0, dv=None, partition=None):
    value = {"path": path, "size": 100 + marker, "modificationTime": 1000 + marker,
        "partitionValues": partition or {}, "dataChange": True,
        "stats": json.dumps({"numRecords": 10})}
    if dv is not None:
        value["deletionVector"] = copy.deepcopy(dv)
    return {"add": value}


def remove_file(add):
    value = {"path": add["path"], "deletionTimestamp": REMOVAL_TIME, "dataChange": True}
    if "deletionVector" in add:
        value["deletionVector"] = copy.deepcopy(add["deletionVector"])
    return {"remove": value}


def descriptor(number):
    return {"storageType": "u", "pathOrInlineDv": "00000000000000000000",
        "offset": number * 16, "sizeInBytes": 16, "cardinality": 1}


def generate_history(seed, commit_count):
    """Track identities to choose legal transitions, without supplying expected observations."""
    rng = random.Random(seed)
    partitioned = bool(seed % 2)
    first = creation(partitioned)
    metadata = copy.deepcopy(first[1]["metaData"])
    protocol = copy.deepcopy(first[0]["protocol"])
    commits = [first]
    live = {}
    physical_files = {}
    for version in range(1, commit_count):
        action = rng.choice(["add", "add", "remove", "replace", "update", "compact",
                             "transaction", "domain", "metadata", "protocol", "empty"])
        rows = []
        if action == "add":
            available = [f"part-{number}.parquet" for number in range(5) if number not in live]
            if available:
                path = rng.choice(available)
                number = int(path.split("-")[1].split(".")[0])
                partition = {"p": rng.choice([None, "", "north", "south"])} if partitioned else {}
                added = add_file(path, version, partition=partition)
                live[number] = added["add"]
                rows.append(added)
        elif action in ("remove", "replace", "update") and live:
            number = rng.choice(list(live))
            previous = live[number]
            if action == "remove":
                rows.append(remove_file(previous))
                del live[number]
            else:
                dv = descriptor(version) if action == "replace" else previous.get("deletionVector")
                added = add_file(previous["path"], version, dv, previous["partitionValues"])
                if action == "replace":
                    rows.append(remove_file(previous))
                rows.append(added)
                live[number] = added["add"]
        elif action == "compact":
            candidates = [number for number, file in live.items() if "deletionVector" not in file]
            if candidates:
                first_number = rng.choice(candidates)
                partition = live[first_number]["partitionValues"]
                selected = [number for number in candidates
                            if live[number]["partitionValues"] == partition][:2]
                if len(selected) == 2:
                    for number in selected:
                        removed = remove_file(live.pop(number))
                        removed["remove"]["dataChange"] = False
                        rows.append(removed)
                    added = add_file(f"compacted-{version}.parquet", version, partition=partition)
                    added["add"]["dataChange"] = False
                    added["add"]["stats"] = json.dumps({"numRecords": 20})
                    live[5 + version] = added["add"]
                    rows += [added, {"commitInfo": {
                        "operation": "OPTIMIZE", "timestamp": 1000 + version}}]
        elif action == "transaction":
            rows.append({"txn": {"appId": f"app-{rng.randrange(3)}",
                "version": rng.randrange(20), "lastUpdated": 1000 + version}})
        elif action == "domain":
            rows.append({"domainMetadata": {"domain": f"example.domain-{rng.randrange(3)}",
                "configuration": f"configuration-{version}", "removed": rng.choice([False, True])}})
        elif action == "metadata":
            metadata["name"] = f"table-{version}"
            metadata["configuration"] = {
                **metadata["configuration"], "harness.marker": str(version)}
            rows.append({"metaData": copy.deepcopy(metadata)})
        elif action == "protocol":
            rng.shuffle(protocol["writerFeatures"])
            rows.append({"protocol": copy.deepcopy(protocol)})
        # Mix independent actions into file commits to exercise cross-batch state.
        if action in ("add", "remove", "replace", "update") and rng.choice([False, True]):
            rows.append({"txn": {"appId": "file-writer", "version": version}})
        if action != "compact" and rng.randrange(3) == 0:
            rows.append({"commitInfo": {"operation": "WRITE", "timestamp": 1000 + version}})
        for row in rows:
            if "add" in row:
                added = row["add"]
                original = physical_files.setdefault(added["path"], copy.deepcopy(added))
                # Refreshing/restoring a logical file never overwrites its physical contents.
                for field in ("size", "modificationTime", "partitionValues"):
                    added[field] = copy.deepcopy(original[field])
                added["stats"] = original["stats"]
        rng.shuffle(rows)
        commits.append(rows)
    rng.shuffle(commits[0])
    return {"commits": commits}


def storage_cases():
    """Enumerate commit-presence masks and independent checkpoint forms over a short history."""
    first = creation()
    added_a, added_b = add_file("a.parquet", 1), add_file("b.parquet", 2)
    progress_1 = {"txn": {"appId": "writer", "version": 7}}
    progress_2 = {"txn": {"appId": "writer", "version": 2}}
    domain = {"domainMetadata": {"domain": "example.settings",
                                "configuration": "old", "removed": False}}
    removed_domain = {"domainMetadata": {**domain["domainMetadata"], "removed": True}}
    changed_metadata = copy.deepcopy(first[1])
    changed_metadata["metaData"]["name"] = "updated"
    history = [first, [added_a, progress_1, domain],
               [remove_file(added_a["add"]), added_b, progress_2,
                removed_domain, changed_metadata]]
    # Explicit fixture records, not an expected-state algorithm. Lean checks these against the
    # canonical commits before admitting a complete checkpoint as an alternate replay root.
    at_zero = {"version": 0, "spec": "v1", "parts": [first]}
    records = first + [added_a, progress_1, domain]
    classic = {"version": 1, "spec": "v1", "parts": [records]}
    multipart = {"version": 1, "spec": "v1", "parts": [records[:2], records[2:]]}
    incomplete = {**multipart, "parts": [records[:2], None]}
    future_incomplete = {"version": 2, "spec": "v1", "parts": [None, [added_b]]}
    variants = [("no-checkpoint", [], None), ("v1-classic", [classic], None),
                ("v1-multipart", [multipart], None),
                ("v1-incomplete", [incomplete], None),
                ("older-complete-newer-incomplete", [at_zero, future_incomplete], None),
                ("stale-hint", [at_zero, classic], {"version": 0, "size": len(first)}),
                ("future-hint", [classic], {"version": 1, "size": len(records)})]
    v2_first = copy.deepcopy(first)
    for features in ("readerFeatures", "writerFeatures"):
        v2_first[0]["protocol"][features].append("v2Checkpoint")
    v2_history = [v2_first, *history[1:]]
    for encoding in ("json", "parquet"):
        for sidecars in (False, True):
            checkpoint = {"version": 1, "spec": "v2", "format": encoding,
                "metadataVersions": [1],
                "parts": [v2_first + [added_a, progress_1, domain]], "sidecars": []}
            if sidecars:
                checkpoint["parts"] = [v2_first + [progress_1, domain]]
                checkpoint["sidecars"] = [[added_a]]
            variants.append((f"v2-{encoding}-{'sidecars' if sidecars else 'inline'}",
                             [checkpoint], None))
    for name, checkpoints, hint in variants:
        source_history = v2_history if name.startswith("v2-") else history
        for mask in range(1 << len(history)):
            stored = [version for version in range(len(history)) if mask & (1 << version)]
            loads = [{"targetVersion": target, "baseVersion": base}
                     for target in range(len(history) + 1)
                     for base in [None, *range(min(target, len(history)))]]
            if mask == (1 << len(history)) - 1:
                loads += [{"targetVersion": version, "baseVersion": version}
                          for version in range(len(history))]
            yield f"storage-{name}-commits-{mask:03b}", {
                "commits": source_history, "layout": "json", "loads": loads,
                "storage": {"commitVersions": stored, "checkpoints": checkpoints,
                            "lastCheckpoint": hint}}


def checksum_cases():
    """Vary independent CRC presence, optional state fields, replay budgets, and replay roots."""
    for layout in ("json", "v1", "v2-sidecars"):
        first = creation()
        if layout == "v2-sidecars":
            for features in ("readerFeatures", "writerFeatures"):
                first[0]["protocol"][features].append("v2Checkpoint")
        added_a = add_file("a.parquet", 1, descriptor(1))
        added_b, added_c = add_file("b.parquet", 2), add_file("c.parquet", 3)
        removed_a = remove_file(added_a["add"])
        progress = [{"txn": {"appId": "writer", "version": version}} for version in (9, 7, 2, 1)]
        domains = [{"domainMetadata": {"domain": "example.settings", "configuration": name,
                                      "removed": False}} for name in ("old", "first", "new")]
        removed_domain = {"domainMetadata": {**domains[1]["domainMetadata"], "removed": True}}
        write = {"commitInfo": {"operation": "WRITE"}}
        history = [first + [progress[0], domains[0]],
            [added_a, progress[1], domains[1], write],
            [removed_a, added_b, progress[2], removed_domain, write],
            [added_c, progress[3], domains[2], write]]
        # Explicit records for fixture production; Lean independently validates their meaning.
        records = [first + [progress[0], domains[0]],
            first + [added_a, progress[1], domains[1]],
            first + [removed_a, added_b, progress[2]],
            first + [removed_a, added_b, added_c, progress[3], domains[2]]]
        root = 0 if layout == "json" else 1
        checkpoints = []
        if layout == "v1":
            checkpoints = [{"version": 1, "spec": "v1", "parts": [records[1]]}]
        elif layout == "v2-sidecars":
            checkpoints = [{"version": 1, "spec": "v2", "format": "json",
                "metadataVersions": [1], "parts": [first + [progress[1], domains[1]]],
                "sidecars": [[added_a]]}]
        for optional_mask in range(8):
            for placement in ("absent", "root", "latest", "both"):
                if placement == "absent" and optional_mask:
                    continue
                versions = {"absent": [], "root": [root], "latest": [3], "both": [root, 3]}
                checksums = []
                for version in versions[placement]:
                    live = [row["add"] for row in records[version] if "add" in row]
                    contents = {"numFiles": len(live),
                        "tableSizeBytes": sum(file["size"] for file in live),
                        "numProtocol": 1, "numMetadata": 1,
                        "protocol": first[0]["protocol"], "metadata": first[1]["metaData"]}
                    for bit, field, action in ((0, "allFiles", "add"),
                            (1, "setTransactions", "txn"), (2, "domainMetadata", "domainMetadata")):
                        if optional_mask & (1 << bit):
                            contents[field] = [row[action] for row in records[version]
                                               if action in row]
                    checksums.append({"version": version, "contents": contents})
                loads = [{"targetVersion": target, "baseVersion": base, "crcReplay": policy}
                         for target in range(root, len(history))
                         for base in ([None] if target == 0 else [None, 0])
                         for policy in (False, 0, 1, 2, True)]
                yield f"checksum-{layout}-fields-{optional_mask:03b}-{placement}", {
                    "commits": history, "layout": "json", "loads": loads,
                    "storage": {"commitVersions": list(range(root, len(history))),
                        "checkpoints": checkpoints, "checksums": checksums}}


def incremental_fixture(v2=False):
    """Explicit histories and artifact records; only Lean computes expected observations."""
    first = creation()
    if v2:
        for features in ("readerFeatures", "writerFeatures"):
            first[0]["protocol"][features].append("v2Checkpoint")
    # These logical incarnations share one immutable physical data file.
    a1, a2 = add_file("a.parquet", 1, descriptor(1)), add_file("a.parquet", 1, descriptor(3))
    b, c, d = [add_file(f"{name}.parquet", version) for name, version in zip("bcd", (5, 6, 8))]
    removed_a1, removed_a2 = remove_file(a1["add"]), remove_file(a2["add"])
    progress = [{"txn": {"appId": "writer", "version": version}}
                for version in (9, 7, 7, 2, 1, 12, 0, -1, 3)]
    domains = [{"domainMetadata": {"domain": "example.settings", "configuration": name,
                                   "removed": False}} for name in ("old", "first", "new", "last")]
    removed_domain = {"domainMetadata": {**domains[1]["domainMetadata"], "removed": True}}
    metadata_4, metadata_7 = copy.deepcopy(first[1]), copy.deepcopy(first[1])
    metadata_4["metaData"]["name"] = "updated"
    metadata_7["metaData"].update({"name": "updated", "description": "latest"})
    history = [first + [progress[0], domains[0]], [a1, progress[1], domains[1]], [],
        [removed_a1, a2, progress[3], removed_domain], [metadata_4, progress[4], domains[2]],
        [removed_a2, b, progress[5]], [c, progress[6]],
        [metadata_7, progress[7], removed_domain], [d, progress[8], domains[3]]]
    for version in (1, 3, 5, 6, 8):
        history[version].append({"commitInfo": {"operation": "WRITE"}})
    records = [first + [progress[0], domains[0]], first + [a1, progress[1], domains[1]],
        first + [a1, progress[1], domains[1]], first + [removed_a1, a2, progress[3]],
        [first[0], metadata_4, removed_a1, a2, progress[4], domains[2]],
        [first[0], metadata_4, removed_a1, removed_a2, b, progress[5], domains[2]],
        [first[0], metadata_4, removed_a1, removed_a2, b, c, progress[6], domains[2]],
        [first[0], metadata_7, removed_a1, removed_a2, b, c, progress[7]],
        [first[0], metadata_7, removed_a1, removed_a2, b, c, d, progress[8], domains[3]]]
    return history, records


def incremental_queries(through, ordinal, retained_from=0, pinned_from=0):
    """All base/target pairs, persistent chains, branching, latest, and pinned historical loads."""
    loads = []
    prefix = f"stage-{ordinal}"
    first_publication = ordinal == through
    if first_publication:
        loads.append({"id": f"seed-{through}", "targetVersion": through})
    for base in range(through + 1):
        for policy in (False, 0, 1, 2, True):
            label = json.dumps(policy)
            loads.append({"id": f"{prefix}-from-{base}-budget-{label}",
                "baseId": f"seed-{base}", "targetVersion": through, "crcReplay": policy})
        if base >= max(retained_from, pinned_from):
            loads.append({"id": f"{prefix}-pinned-{base}", "baseId": f"seed-{base}",
                          "targetVersion": base})
    for policy in (False, 0, 1, 2, True):
        label = json.dumps(policy)
        base = f"seed-0" if through == 0 else f"chain-{through - 1}-{label}"
        loads.append({"id": f"chain-{through}-{label}", "baseId": base,
                      "targetVersion": None, "crcReplay": policy})
        loads.append({"id": f"{prefix}-noop-{label}", "baseId": f"chain-{through}-{label}",
                      "targetVersion": through, "crcReplay": policy})
    if through > retained_from + 1:
        loads.append({"id": f"{prefix}-historical", "baseId": f"seed-{retained_from}",
                      "targetVersion": through - 1})
    loads.append({"id": f"{prefix}-unpublished", "baseId": "seed-0",
                  "targetVersion": through + 1})
    return loads


def incremental_cases(seed_count=4, commit_count=12, seed_start=0):
    """Publish logs over time, install independent acceleration files, and retain real bases."""
    forms = ("json", "v1-classic", "v1-multipart", "v2-json-sidecars", "v2-parquet-inline")
    for form in forms:
        history, records = incremental_fixture(form.startswith("v2"))
        for cleanup in ((False,) if form == "json" else (False, True)):
            for crc_mode in ("none", "full", "partial-delayed"):
                timeline, checkpoints, checksums, floor = [], [], [], 0
                for version in range(len(history)):
                    # An older checkpoint arrives after an intermediate base already exists.
                    if form != "json" and version in (5, 7):
                        checkpoint_version = 3 if version == 5 else 6
                        rows = records[checkpoint_version]
                        checkpoint = {"version": checkpoint_version, "spec": "v1", "parts": [rows]}
                        if form == "v1-multipart":
                            checkpoint["parts"] = [rows[:2], rows[2:]]
                        elif form.startswith("v2"):
                            checkpoint.update({"spec": "v2",
                                "metadataVersions": [checkpoint_version],
                                "format": "json" if "json" in form else "parquet", "sidecars": []})
                            if "sidecars" in form:
                                checkpoint["parts"] = [[row for row in rows
                                    if "add" not in row and "remove" not in row]]
                                checkpoint["sidecars"] = [[row for row in rows
                                    if "add" in row or "remove" in row]]
                        checkpoints.append(checkpoint)
                        if cleanup:
                            floor = checkpoint_version
                    arrivals = {"none": {}, "full": {0: 0, 3: 3, 6: 6},
                                "partial-delayed": {1: 0, 5: 3, 8: 6}}
                    if version in arrivals[crc_mode]:
                        at_version = arrivals[crc_mode][version]
                        rows = records[at_version]
                        live = [row["add"] for row in rows if "add" in row]
                        contents = {"numFiles": len(live),
                            "tableSizeBytes": sum(file["size"] for file in live),
                            "numProtocol": 1, "numMetadata": 1,
                            "protocol": next(row["protocol"] for row in rows if "protocol" in row),
                            "metadata": next(row["metaData"] for row in rows if "metaData" in row)}
                        for field, action in (("setTransactions", "txn"),
                                ("domainMetadata", "domainMetadata"), ("allFiles", "add")):
                            if crc_mode == "full" or field == "setTransactions":
                                contents[field] = [row[action] for row in rows if action in row]
                        checksums.append({"version": at_version, "contents": contents})
                    # Keep the source JSON for retained CRC fixtures. Other old commits are pruned.
                    stored = sorted(set(range(floor, version + 1)) |
                                    {crc["version"] for crc in checksums})
                    storage = {"commitVersions": stored, "checkpoints": copy.deepcopy(checkpoints),
                               "checksums": copy.deepcopy(checksums)}
                    if version in (5, 7):
                        maintenance = copy.deepcopy(storage)
                        maintenance["commitVersions"] = [v for v in stored if v < version]
                        timeline.append({"publishedThrough": version - 1, "storage": maintenance,
                            "loads": [{"id": f"maintenance-{version}",
                                "baseId": f"chain-{version - 1}-true", "targetVersion": None,
                                "crcReplay": True},
                                {"id": f"maintenance-{version}-old", "baseId": "seed-0",
                                 "targetVersion": None},
                                {"id": f"maintenance-{version}-again",
                                 "baseId": f"maintenance-{version}",
                                 "targetVersion": version - 1}]})
                    timeline.append({"publishedThrough": version, "storage": storage,
                        # Historical no-op handles must still reference retained storage. The
                        # pre-cleanup handle case is preserved as a standalone diagnostic.
                        "loads": incremental_queries(version, version, floor,
                            0 if not floor else (5 if floor == 3 else 7))})
                # Refresh without new commits, then branch from the refreshed snapshot again.
                last = copy.deepcopy(timeline[-1])
                last["loads"] = [{"id": "refresh", "baseId": "chain-8-true",
                                  "targetVersion": None, "crcReplay": True},
                    {"id": "refresh-again", "baseId": "refresh", "targetVersion": 8},
                    {"id": "old-branch", "baseId": "seed-0", "targetVersion": None}]
                timeline.append(last)
                yield f"incremental-{form}-{'cleanup' if cleanup else 'retained'}-{crc_mode}", {
                    "commits": history, "layout": "json", "timeline": timeline}
    legacy, modern = creation(modern=False), creation()
    modern[1]["metaData"]["configuration"] = {"delta.enableDeletionVectors": "true"}
    original = add_file("upgrade.parquet", 1)
    replacement = add_file("upgrade.parquet", 1, descriptor(3))
    domain = {"domainMetadata": {"domain": "example.upgrade", "configuration": "enabled",
                                "removed": False}}
    upgrade_history = [legacy, [original], modern,
        [remove_file(original["add"]), replacement, domain],
        [{"domainMetadata": {**domain["domainMetadata"], "removed": True}}], []]
    yield "incremental-protocol-upgrade", {"commits": upgrade_history, "layout": "json",
        "timeline": [{"publishedThrough": version,
            "storage": {"commitVersions": list(range(version + 1)),
                        "checkpoints": [], "checksums": []},
            "loads": incremental_queries(version, version)}
            for version in range(len(upgrade_history))]}
    for seed in range(seed_start, seed_start + seed_count):
        request = generate_history(seed, commit_count)
        request.update({"layout": "json", "timeline": [
            {"publishedThrough": version, "storage": {"commitVersions": list(range(version + 1)),
                "checkpoints": [], "checksums": []},
             "loads": incremental_queries(version, version)} for version in range(commit_count)]})
        yield f"incremental-seed-{seed}", request


def catalog_history(count):
    """Protocol-valid ordinary catalog commits, with ICT and unique transaction identifiers."""
    first = creation()
    for features in ("readerFeatures", "writerFeatures"):
        first[0]["protocol"][features].append("catalogManaged")
    first[0]["protocol"]["writerFeatures"].append("inCommitTimestamp")
    first[1]["metaData"]["configuration"] = {"delta.enableInCommitTimestamps": "true"}
    return [[{"commitInfo": {"inCommitTimestamp": 1000 + version,
        "txnId": f"00000000-0000-0000-0000-{version:012}", "operation": "WRITE"}},
        *(first if version == 0 else [add_file(f"part-{version}.parquet", version)])]
        for version in range(count)]


def catalog_stage(published, ratified, loads, latest=None):
    staged = list(range(published + 1, ratified + 1))
    return {"publishedThrough": published, "ratifiedThrough": ratified,
        "storage": {"commitVersions": list(range(published + 1)), "stagedVersions": staged,
            "checkpoints": [], "checksums": [],
            "catalog": {"latestVersion": ratified if latest is None else latest,
                        "ratifiedVersions": staged}}, "loads": loads}


def staged_tail(versions, published=False):
    return [{"version": version, "published": published} for version in versions]


def github_issue_cases():
    """Issue reports supply schedules; expected logical states come from the pinned protocol."""
    history = catalog_history(8)
    cached = {"id": "cached", "maxCatalogVersion": 6, "logTail": staged_tail(range(4, 7))}
    for name, tail, incremental, skip in (
            ("short-tail", [7], True, False), ("complete-tail-control", range(4, 8), True, False),
            ("skip-checkpoints-control", [7], True, True),
            ("cold-control", range(4, 8), False, False)):
        query = {"id": "updated", "maxCatalogVersion": 7, "logTail": staged_tail(tail),
                 "skipCheckpoints": skip}
        if incremental:
            query["baseId"] = "cached"
        yield f"gh-3851-{name}", {"commits": history, "layout": "json", "readerOnly": True,
            "timeline": [catalog_stage(3, 6, [cached]), catalog_stage(3, 7, [query])]}
    for name, incremental in (("published-evidence", True), ("cold-control", False)):
        initial = {"id": "cached", "maxCatalogVersion": 1, "logTail": staged_tail([1]),
                   "checkCheckpoint": True}
        updated = {"id": "published", "maxCatalogVersion": 1,
                   "logTail": staged_tail([1], published=True), "checkCheckpoint": True}
        if incremental:
            updated["baseId"] = "cached"
        first = catalog_stage(0, 1, [initial])
        second = catalog_stage(1, 1, [updated])
        # The immutable staged copy remains present after publication, and catalog precedence
        # is compatible with either physical copy of the same ratified entry.
        second["storage"]["stagedVersions"] = [1]
        second["storage"]["catalog"]["ratifiedVersions"] = [1]
        yield f"gh-3845-{name}", {"commits": history[:2], "layout": "json", "readerOnly": True,
            "timeline": [first, second]}
    for name, promotion, incremental in (
            ("promotion-with-bound-control", True, True), ("promotion-cold-control", True, False),
            ("demotion", False, True), ("demotion-cold-control", False, False)):
        initial = {"id": "cached", "maxCatalogVersion": 1}
        updated = {"id": "updated", "maxCatalogVersion": 1 if promotion else 2,
                   "expectLatest": promotion}
        if promotion:
            initial["targetVersion"] = 1
        else:
            updated["targetVersion"] = 1
        if incremental:
            updated["baseId"] = "cached"
        freshness_history = copy.deepcopy(history[:3])
        if promotion:
            # Exercise a published enabling commit. This revision requires a catalog bound even
            # for the initial explicit read, so this controls a narrower case than the report.
            freshness_history[0] = creation()
            freshness_history[1] = copy.deepcopy(history[1][:1] + history[0][1:] + history[1][1:])
            freshness_history[1][2]["metaData"]["configuration"].update({
                "delta.inCommitTimestampEnablementVersion": "1",
                "delta.inCommitTimestampEnablementTimestamp": "1001"})
        yield f"gh-3833-{name}", {"commits": freshness_history, "layout": "json",
            "readerOnly": True,
            "timeline": [catalog_stage(1, 1, [initial]),
                         catalog_stage(1 if promotion else 2, 1 if promotion else 2, [updated])]}
    bounded = catalog_stage(7, 7, [{"id": "bounded", "maxCatalogVersion": 6}], latest=6)
    yield "gh-catalog-bound-control", {"commits": history, "layout": "json", "readerOnly": True,
                                       "timeline": [bounded]}
    filesystem = [creation(), *[[add_file(f"gap-{version}.parquet", version)]
                               for version in range(1, 4)]]
    for name, retained, checkpoint, expect_build in (
            ("leading-gap", [0, 2, 3], False, False),
            ("interior-gap-control", [0, 1, 3], False, False),
            ("intact-control", [0, 1, 2, 3], False, True),
            ("covering-checkpoint-control", [2, 3], True, True)):
        first = {"publishedThrough": 3, "storage": {"commitVersions": [0, 1, 2, 3],
            "checkpoints": [], "checksums": []}, "loads": [{"id": "cached", "targetVersion": 3}]}
        second = {"publishedThrough": 3, "storage": {"commitVersions": retained,
            "checkpoints": [], "checksums": []},
            "loads": [{"id": "refreshed", "baseId": "cached", "expectBuild": expect_build}]}
        if checkpoint:
            second["storage"]["checkpoints"] = [{"version": 2, "spec": "v1",
                "parts": [filesystem[0] + filesystem[1] + filesystem[2]]}]
        yield f"gh-3834-{name}", {"commits": filesystem, "layout": "json",
                                 "timeline": [first, second]}
    for name, incremental in (("cold", False), ("incremental", True)):
        first = {"publishedThrough": 1, "storage": {"commitVersions": [0, 1],
            "checkpoints": [], "checksums": []}, "loads": [{"id": "cached"}]}
        query = {"id": "latest"}
        if incremental:
            query["baseId"] = "cached"
        second = {"publishedThrough": 3, "storage": {"commitVersions": [0, 1, 2, 3],
            "checkpoints": [], "checksums": [], "lastCheckpoint": {"version": 2, "size": 1}},
            "loads": [query]}
        yield f"gh-2579-{name}", {"commits": filesystem, "layout": "json",
                                 "timeline": [first, second]}


def minimize_request(request, is_failure, budget=128):
    """Delete commits and actions while preserving an accepted-history mismatch."""
    current = copy.deepcopy(request)
    remaining = budget

    def reduce_items(items, candidate_request):
        nonlocal current, remaining
        granularity = 2
        while items and remaining > 0:
            width = max(1, (len(items) + granularity - 1) // granularity)
            reduced = False
            for start in range(0, len(items), width):
                candidate_items = items[:start] + items[start + width:]
                candidate = candidate_request(candidate_items)
                remaining -= 1
                if is_failure(candidate):
                    current = candidate
                    items = candidate_items
                    granularity = max(2, granularity - 1)
                    reduced = True
                    break
                if remaining <= 0:
                    break
            if not reduced:
                if granularity >= len(items):
                    break
                granularity = min(len(items), granularity * 2)
        return items

    def without_commits(tail):
        return {**current, "commits": [current["commits"][0]] + tail}

    if "timeline" in current:
        reduce_items(current["timeline"], lambda stages: {**current, "timeline": stages})
        for stage_index in range(len(current["timeline"])):
            def without_queries(queries):
                candidate = copy.deepcopy(current)
                candidate["timeline"][stage_index]["loads"] = queries
                return candidate

            reduce_items(current["timeline"][stage_index]["loads"], without_queries)
        return current
    if "loads" in current:
        reduce_items(current["loads"], lambda loads: {**current, "loads": loads})
    reduce_items(current["commits"][1:], without_commits)
    for version in range(len(current["commits"])):
        if remaining <= 0:
            break

        def without_actions(rows):
            candidate = copy.deepcopy(current)
            candidate["commits"][version] = rows
            return candidate

        reduce_items(current["commits"][version], without_actions)
    return current


def save_failure(directory, name, request, result, lean, kernel, shrink=True):
    directory.mkdir(parents=True, exist_ok=True)
    destination = directory / name
    suffix = 1
    while destination.with_suffix(".json").exists():
        destination = directory / f"{name}-{suffix}"
        suffix += 1
    destination.with_suffix(".json").write_text(json.dumps(request, indent=2) + "\n")
    destination.with_suffix(".result.json").write_text(
        json.dumps({"kind": result.kind, **result.detail}, indent=2) + "\n")
    if shrink and result.kind == "mismatch":
        original_path = result.detail["path"]

        def same_failure(candidate):
            comparison = compare_request(candidate, lean, kernel)
            return comparison.kind == "mismatch" and comparison.detail["path"] == original_path

        try:
            minimized = minimize_request(request, same_failure)
        except WorkerError as error:
            raise WorkerError(f"failure saved at {destination.with_suffix('.json')}; "
                              f"shrinking stopped: {error}") from error
        destination.with_suffix(".min.json").write_text(json.dumps(minimized, indent=2) + "\n")
    return destination.with_suffix(".json")


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cases", type=int, default=32, help="number of seeded histories")
    parser.add_argument("--commits", type=int, default=12, help="commits per generated history")
    parser.add_argument("--seed", type=int, default=0, help="first random seed")
    parser.add_argument("--batch-sizes", type=int, nargs="+", default=[1, 2, 1024])
    parser.add_argument("--layouts", nargs="+",
                        choices=["json", "checkpoint", "crc", "checkpoint-crc"],
                        default=["json", "checkpoint", "crc", "checkpoint-crc"])
    parser.add_argument("--replay", type=Path, help="run one saved request")
    parser.add_argument("--no-build", action="store_true")
    parser.add_argument("--no-shrink", action="store_true")
    parser.add_argument("--keep-going", action="store_true", help="save differences and continue")
    parser.add_argument("--progress-every", type=int, default=25,
                        help="report progress after this many comparisons; zero disables reports")
    storage_options = parser.add_mutually_exclusive_group()
    storage_options.add_argument("--storage-only", action="store_true",
                                 help="run the bounded independent storage inventory matrix")
    storage_options.add_argument("--include-storage-cases", action="store_true",
                                 help="include the experimental storage inventory matrix")
    storage_options.add_argument("--incremental-only", action="store_true",
                                 help="run evolving-log updates with retained snapshot objects")
    storage_options.add_argument("--github-issues-only", action="store_true",
                                 help="run protocol cases derived from open snapshot issues")
    parser.add_argument("--lean-binary", type=Path)
    parser.add_argument("--kernel-binary", type=Path)
    parser.add_argument("--report", type=Path, help="write bounded campaign evidence as JSON")
    parser.add_argument("--failures", type=Path, default=FORMAL / ".harness-failures")
    args = parser.parse_args()
    if args.cases < 0 or args.commits < 1 or any(size < 1 for size in args.batch_sizes):
        parser.error("cases must be nonnegative; commits and batch sizes must be positive")
    if args.progress_every < 0:
        parser.error("progress interval must be nonnegative")
    return args


def main():
    args = arguments()
    if not args.no_build:
        subprocess.run([sys.executable, str(FORMAL / "check_protocol.py")], check=True)
        subprocess.run([sys.executable, str(FORMAL / "check_error_catalog.py")], check=True)
        subprocess.run(["lake", "build"], cwd=FORMAL, check=True)
        subprocess.run(["cargo", "build", "--locked", "-p", "test_utils", "--example",
                        "protocol-observer"], cwd=ROOT, check=True)
    lean_binary = args.lean_binary or FORMAL / ".lake/build/bin/delta-state"
    if args.kernel_binary:
        kernel_binary = args.kernel_binary
    else:
        metadata = json.loads(subprocess.check_output(
            ["cargo", "metadata", "--locked", "--no-deps", "--format-version", "1"], cwd=ROOT))
        extension = ".exe" if os.name == "nt" else ""
        kernel_binary = Path(metadata["target_directory"]) / "debug/examples" / (
            "protocol-observer" + extension)
    if args.replay:
        cases = [(args.replay.stem, json.loads(args.replay.read_text()))]
    elif args.storage_only:
        cases = [*storage_cases(), *checksum_cases()]
    elif args.incremental_only:
        cases = list(incremental_cases(args.cases, args.commits, args.seed))
    elif args.github_issues_only:
        cases = list(github_issue_cases())
    else:
        cases = [(path.stem, json.loads(path.read_text())) for path in sorted(
            (FORMAL / "corpus").glob("*.json"))]
        cases += [(f"seed-{seed}", generate_history(seed, args.commits))
                  for seed in range(args.seed, args.seed + args.cases)]
        if args.include_storage_cases:
            cases += [*storage_cases(), *checksum_cases()]
    if not cases:
        raise WorkerError("no corpus or generated histories to compare")
    checked = 0
    differences = 0
    load_queries = available_loads = unavailable_loads = optional_loads = 0
    checksum_loads = advanced_checksums = 0
    certified_snapshots = 0
    incremental_coverage = {}
    with Worker(lean_binary) as lean, Worker(kernel_binary) as kernel:
        for name, history in cases:
            sizes = [history["batchSize"]] if "batchSize" in history else args.batch_sizes
            layouts = [history["layout"]] if "layout" in history else args.layouts
            for size, layout in ((size, layout) for size in sizes for layout in layouts):
                request = {**history, "batchSize": size, "layout": layout}
                case_name = f"{name}-batch-{size}-{layout}"
                try:
                    result = compare_request(request, lean, kernel)
                except WorkerError as error:
                    saved = save_failure(args.failures, case_name, request,
                        Comparison("worker-error", {"error": str(error)}), lean, kernel,
                        shrink=False)
                    raise WorkerError(f"request saved at {saved}: {error}") from error
                if result.kind != "match":
                    saved = save_failure(args.failures, case_name, request,
                        result, lean, kernel, shrink=not args.no_shrink)
                    print(f"{result.kind}: {case_name}; saved {saved}", file=sys.stderr)
                    differences += 1
                    if not args.keep_going:
                        return 1
                    continue
                checked += 1
                load_queries += result.detail.get("loadQueries", 0)
                available_loads += result.detail.get("availableLoads", 0)
                unavailable_loads += result.detail.get("unavailableLoads", 0)
                optional_loads += result.detail.get("optionalLoads", 0)
                checksum_loads += result.detail.get("checksumLoads", 0)
                advanced_checksums += result.detail.get("advancedChecksums", 0)
                certified_snapshots += result.detail.get("certifiedSnapshots", 0)
                for category, count in result.detail.get("incrementalCoverage", {}).items():
                    incremental_coverage[category] = incremental_coverage.get(category, 0) + count
                if args.progress_every and checked % args.progress_every == 0:
                    print(f"Checked {checked} comparisons; {load_queries} inventory loads; "
                          f"last: {case_name}", file=sys.stderr, flush=True)
    print(f"Matched {checked} layout/batch-size runs from {len(cases)} histories; "
          f"{differences} differences "
          "(full, incremental, latest, reconciliation, and typed error observations).")
    if load_queries:
        print(f"Inventory loads: {load_queries} queries; {available_loads} required successes, "
              f"{unavailable_loads} required rejections, {optional_loads} missing-anchor cases "
              "(finite fixtures, not complete protocol coverage).")
        print(f"Resolved checksum loads: {checksum_loads}; "
              f"{advanced_checksums} at targets without a stored at-version CRC.")
    if incremental_coverage:
        print("Incremental snapshot coverage: " + json.dumps(incremental_coverage, sort_keys=True))
    print(f"Proved snapshot checker accepted {certified_snapshots} actual Rust outputs.")
    if args.report:
        report = dict(kernelRevision=subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
            protocol=json.loads((FORMAL / "protocol/source.json").read_text()),
            contract="SnapshotOutput.Correct",
            bounds=dict(cases=args.cases, commits=args.commits, seed=args.seed,
                        batchSizes=args.batch_sizes, layouts=args.layouts,
                        storageOnly=args.storage_only, incrementalOnly=args.incremental_only,
                        githubIssuesOnly=args.github_issues_only),
            histories=len(cases), matchingRuns=checked, differences=differences,
            certifiedSnapshots=certified_snapshots, loadQueries=load_queries,
            availableLoads=available_loads, unavailableLoads=unavailable_loads,
            optionalLoads=optional_loads, checksumLoads=checksum_loads,
            advancedChecksums=advanced_checksums, incrementalCoverage=incremental_coverage)
        args.report.write_text(json.dumps(report, indent=2) + "\n")
    return 1 if differences else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, WorkerError, subprocess.CalledProcessError) as error:
        print(f"harness error: {error}", file=sys.stderr)
        sys.exit(2)
