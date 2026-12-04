#!/usr/bin/env python3
"""Certify atomic commit history across compacted segments and alternate snapshot roots.

Delta Log Entries defines atomic versioned records. Rust iteration direction, action selection,
seeding, and builder choices are adapter contracts. Snapshot equivalence is insufficient here.
"""

import argparse
from collections import Counter
import copy
import itertools
import json
from pathlib import Path
import subprocess

import compaction_space
from harness import FORMAL, ROOT, Worker, canonical_error
from invariant_cases import checkpoint, checksum
from legality_space import SearchMismatch

ALL = ("add", "remove", "protocol", "metaData", "commitInfo", "txn", "domainMetadata")


def normalize_row(row):
    # Optional action fields may be absent or NULL. Map entries, including NULL partitions,
    # stay intact. Every non-NULL field and each atomic dataChange flag remains observable.
    return {kind: {name: value for name, value in fields.items() if value is not None}
            for kind, fields in row.items() if fields is not None}


def fixture(profile, form, ranges, batch):
    history, _ = compaction_space.history_fixture(0, True, profile != "plain",
                                                form.startswith("v2"))
    history.append([])  # A commit with provenance but no state actions must remain in the feed.
    if profile != "plain":
        history[0][0]["protocol"]["writerFeatures"].append("inCommitTimestamp")
    if profile == "boundary":
        metadata = copy.deepcopy(next(row for row in history[2] if "metaData" in row))
        metadata["metaData"]["configuration"].update({"delta.enableInCommitTimestamps": "true",
            "delta.inCommitTimestampEnablementVersion": "3",
            "delta.inCommitTimestampEnablementTimestamp": "1003"})
        history[3].append(metadata)
    if profile == "ict":
        for commit in history:
            for row in commit:
                if "metaData" in row:
                    row["metaData"]["configuration"]["delta.enableInCommitTimestamps"] = "true"
    for version, commit in enumerate(history):
        info = dict(timestamp=1000 + version, operation="WRITE")
        if profile == "ict" or (profile == "boundary" and version >= 3):
            info["inCommitTimestamp"] = 1000 + version
        commit.insert(0, dict(commitInfo=info))
    rows = compaction_space.snapshot_rows(history, 2)
    roots = [checkpoint(2, rows, form.startswith("v2"))] if form.startswith(("v1", "v2")) else []
    checksums = ([checksum(2, rows, 7 if form == "crc-full" else 0)]
                 if form.startswith("crc") else [])
    if checksums and profile == "ict":
        checksums[0]["contents"]["inCommitTimestampOpt"] = 1002
    retained = list(range(2 if form.endswith("cleanup") else 0, len(history)))
    compacted = [dict(startVersion=start, endVersion=end,
        actions=compaction_space.reconcile_rows(history[start:end + 1])) for start, end in ranges
        if not form.endswith("cleanup") or start > 2]
    queries = []
    for start, end in itertools.combinations_with_replacement(range(len(history)), 2):
        for kinds, mode in itertools.product((ALL, ("add", "remove"), ("commitInfo",)), range(4)):
            query = dict(startVersion=start, endVersion=end, actions=list(kinds),
                         descending=mode % 2 == 1, seed=mode >= 2)
            if mode >= 2:
                query["snapshotVersion"] = end if mode == 2 else len(history) - 1
            queries.append(query)
    for start, mode in itertools.product((0, 3, 6), range(4)):
        query = dict(startVersion=start, actions=list(ALL), descending=mode % 2 == 1,
                     seed=mode >= 2)
        if mode >= 2:
            query["snapshotVersion"] = 6
        queries.append(query)
    return dict(commits=history, commitFileTimestamps=list(range(500, 507)),
        batchSize=batch, layout="json", readerOnly=True,
        compactedCommits=compacted, commitRanges=queries, loads=[],
        storage=dict(commitVersions=retained, checkpoints=roots, checksums=checksums))


def cases(batch_sizes=(1, 1024)):
    forms = ("json", "v1", "v2", "crc-partial", "crc-full", "v1-cleanup", "v2-cleanup")
    range_sets = (((0, 6),), ((1, 2), (1, 5), (3, 6)))
    for profile, form, ranges, batch in itertools.product(
            ("plain", "ict", "boundary"), forms, range_sets, batch_sizes):
        name = f"{profile}-{form}-ranges{len(ranges)}-b{batch}"
        yield name, fixture(profile, form, ranges, batch)


def validate(request, actual, lean):
    def fail(reason, **details):
        raise SearchMismatch(dict(reason=reason, request=request, actual=actual, **details))
    if "error" in actual:
        fail("observer failed before returning commit ranges")
    observed = actual.get("commitRanges", [])
    if len(observed) != len(request["commitRanges"]):
        fail("missing commit-range observations")
    certificates, counts = [], Counter()
    history = [[normalize_row(row) for row in commit] for commit in request["commits"]]
    for index, (query, result) in enumerate(zip(request["commitRanges"], observed)):
        if result.get("query") != query:
            fail("commit-range query identity changed", queryIndex=index)
        start, end = query["startVersion"], query.get("endVersion", len(history) - 1)
        available = all(version in request["storage"]["commitVersions"]
                        for version in range(start, end + 1))
        if "error" in result:
            canonical_error(result["error"])
            snapshot_version = query.get("snapshotVersion")
            roots = request["storage"]["checkpoints"]
            handle_floor = max((root["version"] for root in roots
                                if snapshot_version is not None and
                                root["version"] <= snapshot_version), default=-1)
            # This client API reuses a snapshot's retained log segment. A path-based reader
            # can list older canonical commits that are outside that handle's range.
            if available and (snapshot_version is None or start > handle_floor):
                fail("available canonical commit range was rejected", queryIndex=index)
            counts["snapshotHandleRejections" if available else "unavailableHistoryRejections"] += 1
            continue
        if result.get("startVersion") != start or result.get("endVersion") != end:
            fail("commit-range endpoints changed", queryIndex=index)
        expected_versions = list(range(start, end + 1))
        if query.get("descending"):
            expected_versions.reverse()
        records = result.get("commits", [])
        if [record.get("version") for record in records] != expected_versions:
            fail("commit versions were omitted, duplicated, or reordered", queryIndex=index)
        for record in records:
            info = request["commits"][record["version"]][0]["commitInfo"]
            timestamp = info.get("inCommitTimestamp",
                request["commitFileTimestamps"][record["version"]])
            if record.get("timestamp") != timestamp:
                fail("commit timestamp differs from its protocol source", queryIndex=index)
            counts["commitObservations"] += 1
            counts["ictTimestampChecks"] += "inCommitTimestamp" in info
        normalized = [dict(version=record["version"],
                           actions=[normalize_row(row) for row in record["actions"]])
                      for record in records]
        if query.get("descending"):
            normalized.reverse()
        certificates.append(dict(firstVersion=start, lastVersion=end,
                                 actionKinds=query["actions"], commits=normalized))
        counts["successfulRanges"] += 1
        counts["historyReadsOfCompactedFiles"] += any(path.endswith(".compacted.json")
                                                     for path in result.get("jsonReads", []))
    checked = lean.request(dict(commits=history, historyCertificates=certificates))
    if checked.get("historyChecks") != [True] * len(certificates):
        failed = next((i for i, value in enumerate(checked.get("historyChecks", []))
                       if not value), None)
        fail("atomic history rejected by the proved checker", certificateIndex=failed,
             certificate=certificates[failed] if failed is not None else None, validation=checked)
    counts["certifiedRanges"] += len(certificates)
    counts["rangeQueries"] += len(observed)
    return counts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kernel", type=Path,
                        default=ROOT / "target/debug/examples/protocol-observer")
    parser.add_argument("--batch-sizes", type=int, nargs="+", default=[1, 1024])
    parser.add_argument("--limit", type=int)
    parser.add_argument("--output", type=Path,
                        default=FORMAL / ".harness-failures/commit-ranges")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    counts, failures, controls = Counter(), Counter(), {}
    with Worker(FORMAL / ".lake/build/bin/delta-state", timeout=120) as lean, \
            Worker(args.kernel, timeout=120) as kernel:
        for name, request in itertools.islice(cases(args.batch_sizes), args.limit):
            raw = copy.deepcopy(request)
            raw.pop("compactedCommits")
            control_key = json.dumps(raw, sort_keys=True)
            if control_key not in controls:
                source = lean.request(dict(raw, loads=[dict(targetVersion=6)]))
                if "error" in source:
                    raise ValueError(f"invalid source inventory {name}: {source}")
                actual = kernel.request(raw)
                counts["controlQueries"] += len(raw["commitRanges"])
                try:
                    result = validate(raw, actual, lean)
                except SearchMismatch as error:
                    controls[control_key] = error.evidence
                    counts["rawControlFailures"] += 1
                    (args.output / f"control-{name}.json").write_text(str(error) + "\n")
                else:
                    controls[control_key] = None
            source = lean.request(dict(request, loads=[dict(targetVersion=6)]))
            if "error" in source:
                raise ValueError(f"invalid compacted inventory {name}: {source}")
            actual = kernel.request(request)
            try:
                result = validate(request, actual, lean)
            except SearchMismatch as error:
                failures[error.evidence["reason"]] += 1
                error.evidence["rawControl"] = controls[control_key]
                (args.output / f"failure-{name}.json").write_text(str(error) + "\n")
                counts["compactionSpecificFailures"] += controls[control_key] is None
            else:
                counts.update(result)
                counts["matchingInventories"] += 1
            counts["inventories"] += 1
            if counts["inventories"] % 4 == 0:
                print(json.dumps(dict(counts)), flush=True)
    report = dict(counts=counts, failures=failures,
        kernelRevision=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT,
                                                text=True).strip(),
        bounds=dict(batchSizes=args.batch_sizes, limit=args.limit, versions=7,
                    profiles=["plain", "ict", "boundary"],
                    scope="Raw atomic history; CDF rows and incremental-scan semantics excluded"))
    (args.output / "summary.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2), flush=True)
    return int(bool(failures))


if __name__ == "__main__":
    raise SystemExit(main())
