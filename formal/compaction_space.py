#!/usr/bin/env python3
"""Search compaction replay boundaries and partition pruning against the protocol oracle.

The supported writer requires an observer built with declarative-plans and a local plan executor.
Expected snapshots always come from the unchanged Lean protocol state machine. The small
latest-action reducer constructs alternate representations; Lean independently validates them.
"""

import argparse
import copy
import itertools
import json
from pathlib import Path
import sys
import subprocess
import time

import harness
from invariant_cases import checkpoint, checksum
from reader_cases import check_partitions
import reader_cases


def reconcile_rows(commits):
    """Construct a range fixture, retaining suppressing actions even without earlier Adds."""
    latest = {}
    for commit in commits:
        for row in commit:
            kind, value = next(iter(row.items()))
            if kind in ("add", "remove"):
                dv = value.get("deletionVector")
                identity = None if dv is None else (dv["storageType"], dv["pathOrInlineDv"],
                                                    dv.get("offset"))
                key = ("file", value["path"], identity)
            elif kind == "txn":
                key = (kind, value["appId"])
            elif kind == "domainMetadata":
                key = (kind, value["domain"])
            elif kind in ("protocol", "metaData"):
                key = (kind,)
            else:
                continue
            latest[key] = copy.deepcopy(row)
    return list(latest.values())


def snapshot_rows(history, version):
    """Checkpoints omit removed domains; range compactions must retain their suppression."""
    return [row for row in reconcile_rows(history[:version + 1])
            if not row.get("domainMetadata", {}).get("removed", False)]


def removal(added, extended, expired=False):
    row = harness.remove_file(added["add"])
    if expired:
        row["remove"]["deletionTimestamp"] = 1_600_000_000_000
    if extended:
        row["remove"].update({"extendedFileMetadata": True, "size": added["add"]["size"],
            "partitionValues": copy.deepcopy(added["add"]["partitionValues"])})
    return row


def history_fixture(profile, extended, dv, v2=False):
    """Mix distinct partitions, replacement identities, tombstones, metadata, and domains."""
    first = harness.creation(partitioned=True)
    if v2:
        for field in ("readerFeatures", "writerFeatures"):
            first[0]["protocol"][field].append("v2Checkpoint")
    values = [("north", "south", None), (None, "", "a/b= c%雪"),
              ("__HIVE_DEFAULT_PARTITION__", "north", "south")][profile]
    a, b, c = [harness.add_file(f"p=wrong/{name}.parquet", index,
                               partition={"p": value})
               for index, (name, value) in enumerate(zip("abc", values), 1)]
    changed = copy.deepcopy(c)
    changed["add"]["dataChange"] = False
    changed["add"]["stats"] = json.dumps({"numRecords": 10, "tightBounds": False})
    if dv:
        changed["add"]["deletionVector"] = harness.descriptor(1)
        changed["add"]["dataChange"] = True
    domain = {"domainMetadata": {"domain": "example.compaction", "configuration": "initial",
                                 "removed": False}}
    removed_domain = {"domainMetadata": {**domain["domainMetadata"], "removed": True}}
    restored_domain = {"domainMetadata": {**domain["domainMetadata"], "configuration": "restored"}}
    transaction = lambda version: {"txn": {"appId": "compaction", "version": version}}
    metadata = copy.deepcopy(first[1])
    metadata["metaData"]["description"] = "after compaction boundary"
    replacement = [removal(c, extended), changed] if dv else [changed]
    history = [first + [a, c, domain, transaction(9)],
        [removal(a, extended), b, transaction(3)],
        replacement + [removed_domain, metadata],
        [removal(b, extended), copy.deepcopy(a), transaction(-1)],
        [removal(changed, extended), restored_domain],
        [copy.deepcopy(b), transaction(2)]]
    predicates = [{"op": "eq", "value": value} for value in
                  dict.fromkeys([*filter(lambda value: value is not None, values), "absent"])]
    predicates.append({"op": "isNull"})
    return history, predicates


RANGE_SETS = [
    [(0, 5)], [(1, 5)], [(1, 2), (3, 5)],
    [(0, 2), (1, 4), (3, 5)], [(1, 2), (1, 4), (1, 5)],
    [(0, 3), (2, 4), (4, 5)],
]


def cases(batch_sizes=(1, 1024), writer=False, interval_sweep=False):
    """A bounded product; every query also has an uncompacted control with the same roots."""
    forms = ("json", "v1", "v2", "crc-partial", "crc-full")
    range_sets = RANGE_SETS
    seen = set()
    profiles, extensions, identities = range(3), (False, True), (False, True)
    if interval_sweep:
        intervals = list(itertools.combinations(range(6), 2))
        range_sets = [[interval] for interval in intervals]
        range_sets += [list(pair) for pair in itertools.combinations(intervals, 2)]
        profiles, extensions, identities, forms = (0,), (False,), (True,), ("json",)
    for profile, extended, dv, batch, form, ranges in itertools.product(
            profiles, extensions, identities, batch_sizes, forms, range_sets):
        history, predicates = history_fixture(profile, extended, dv, form == "v2")
        roots = [] if form not in ("v1", "v2") else [
            checkpoint(2, snapshot_rows(history, 2), form == "v2")]
        checksums = [] if not form.startswith("crc-") else [
            checksum(2, snapshot_rows(history, 2), 7 if form == "crc-full" else 0)]
        floor = 2 if roots else 0
        if writer and roots:
            # The public minor-compaction API accepts only the tail after its latest checkpoint.
            ranges = list(dict.fromkeys((max(start, floor + 1), end) for start, end in ranges
                                       if max(start, floor + 1) < end))
            if not ranges:
                continue
        # Keep complete canonical commits. Consuming compaction is protocol-optional.
        loads = [{"targetVersion": target, "crcReplay": False}
                 for target in range(floor, 6)]
        loads += [{"targetVersion": 5, "baseVersion": base, "crcReplay": policy}
                  for base in (0, 1, 2, 3, 4) for policy in (False, True)]
        request = {"commits": history, "layout": "json", "batchSize": batch,
            "readerOnly": True, "partitionScans": predicates,
            "storage": {"commitVersions": list(range(6)), "checkpoints": roots,
                        "checksums": checksums}, "loads": loads}
        if writer:
            request["declarative"] = True
            request["checkDeclarativeReads"] = False
            request["writeCompactions"] = [{"startVersion": start, "endVersion": end}
                                            for start, end in ranges]
        else:
            request["compactedCommits"] = [{"startVersion": start, "endVersion": end,
                "actions": reconcile_rows(history[start:end + 1])} for start, end in ranges]
        interval = "_".join(f"{a}-{b}" for a, b in ranges)
        name = f"p{profile}-ext{int(extended)}-dv{int(dv)}-b{batch}-{form}-{interval}"
        if name in seen:
            continue
        seen.add(name)
        yield name, request


def writer_probes():
    """Minimal prefix-sensitive retention and domain-deletion counterexamples."""
    for kind, expired, extended, partitioned in itertools.product(
            ("file", "domain"), (False, True), (False, True), (False, True)):
        first = harness.creation(partitioned=partitioned)
        a = harness.add_file("p=wrong/a.parquet", 1,
                             partition={"p": "north"} if partitioned else {})
        b = harness.add_file("p=wrong/b.parquet", 2,
                             partition={"p": "south"} if partitioned else {})
        if kind == "file":
            before, after = a, removal(a, extended, expired)
        else:
            before = {"domainMetadata": {"domain": "example.removed", "configuration": "old",
                                         "removed": False}}
            after = {"domainMetadata": {**before["domainMetadata"], "removed": True}}
        yield f"{kind}-expired{int(expired)}-ext{int(extended)}-p{int(partitioned)}", {
            "commits": [first + [before], [after], [b]], "layout": "json", "readerOnly": True,
            "declarative": True, "checkDeclarativeReads": False,
            "writeCompactions": [{"startVersion": 1, "endVersion": 2}],
            "storage": {"commitVersions": [0, 1, 2], "checkpoints": []},
            "loads": [{"targetVersion": 2}, {"targetVersion": 2, "baseVersion": 0}],
            "partitionScans": [{"op": "eq", "value": "north"}, {"op": "eq", "value": "south"}]
                              if partitioned else []}


def writer_rejections():
    """Public API rejection boundaries; these restrictions are not protocol requirements."""
    history, predicates = history_fixture(0, True, True)
    invalid = [[(1, 2, False), (1, 2, True)], [(2, 2, True), (1, 2, False)],
               [(3, 1, True), (4, 6, True), (1, 2, False)],
               [(1, 4, True), (2, 5, True), (3, 5, False)]]
    for index, sequence in enumerate(invalid):
        roots = [checkpoint(2, snapshot_rows(history, 2), False)] if index == 3 else []
        yield f"api-rejections-{index}", dict(commits=copy.deepcopy(history), readerOnly=True,
            declarative=True, checkDeclarativeReads=False,
            partitionScans=predicates,
            storage=dict(commitVersions=list(range(6)), checkpoints=roots),
            loads=[dict(targetVersion=5)], writeCompactions=[dict(startVersion=start,
                endVersion=end, expectError=rejected) for start, end, rejected in sequence])


def partition_cases(batch_sizes=(1, 1024), writer=False):
    """Mapped logical renames, two partition columns, and raw/parsed checkpoint encodings."""
    for name, fixture in reader_cases.cases(profiles=("string", "multi")):
        for batch in batch_sizes:
            request = copy.deepcopy(fixture)
            request["batchSize"] = batch
            interval = dict(startVersion=2, endVersion=3)
            if writer:
                request.update(declarative=True, checkDeclarativeReads=False,
                               writeCompactions=[interval])
            else:
                request["compactedCommits"] = [dict(interval,
                    actions=reconcile_rows(request["commits"][2:4]))]
            yield f"compacted-{name}-b{batch}", request


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kernel-binary", type=Path, required=True)
    parser.add_argument("--lean-binary", type=Path,
                        default=harness.FORMAL / ".lake/build/bin/delta-state")
    parser.add_argument("--writer", action="store_true")
    parser.add_argument("--legacy-writer", action="store_true",
                        help="explicitly exercise the older, disabled writer entry point")
    parser.add_argument("--probes-only", action="store_true")
    parser.add_argument("--rejections-only", action="store_true")
    parser.add_argument("--parallel", action="store_true")
    parser.add_argument("--cleanup", action="store_true")
    parser.add_argument("--interval-sweep", action="store_true")
    parser.add_argument("--partition-sweep", action="store_true")
    parser.add_argument("--replay", type=Path)
    parser.add_argument("--batch-sizes", type=int, nargs="+", default=[1, 1024])
    parser.add_argument("--limit", type=int)
    parser.add_argument("--output", type=Path,
                        default=harness.FORMAL / ".harness-failures/compaction")
    args = parser.parse_args()
    if any(size < 1 for size in args.batch_sizes) or (args.limit is not None and args.limit < 0):
        parser.error("batch sizes must be positive and limit must be nonnegative")
    args.output.mkdir(parents=True, exist_ok=True)
    selected = writer_probes() if args.probes_only else cases(
        args.batch_sizes, args.writer, args.interval_sweep)
    if args.rejections_only:
        selected = writer_rejections()
    if args.partition_sweep:
        selected = partition_cases(args.batch_sizes, args.writer)
    if args.replay:
        selected = [(args.replay.stem, json.loads(args.replay.read_text()))]
    totals = {"cases": 0, "loads": 0, "partitionChecks": 0, "compactionReadLoads": 0,
              "compactedFilesRead": 0, "mismatches": 0, "rawControlFailures": 0,
              "writerErrors": 0, "oracleRejectedWriterOutputs": 0,
              "stateMismatches": 0, "partitionMismatches": 0, "controlPartitionFailures": 0,
              "compactionSpecificPartitionMismatches": 0, "workerGroups": 0,
              "controlLoads": 0, "writerOutputs": 0, "writerReusedCompactions": 0,
              "expectedWriterRejections": 0}
    started = time.monotonic()
    controls = {}
    with harness.Worker(args.lean_binary) as lean, harness.Worker(args.kernel_binary) as kernel:
        for name, request in itertools.islice(selected, args.limit):
            if args.legacy_writer:
                request["compactionWriter"] = "legacy"
            if args.cleanup and request["storage"]["checkpoints"]:
                if "writeCompactions" in request:
                    raise harness.WorkerError("cleanup campaign requires independent compactions")
                floor = max(root["version"] for root in request["storage"]["checkpoints"])
                request["storage"]["commitVersions"] = list(range(floor, len(request["commits"])))
                request["compactedCommits"] = [item for item in request.get("compactedCommits", [])
                                                if item["startVersion"] > floor]
            if args.parallel:
                request["parallelScans"] = True
                request["workerGroupSize"] = request.get("batchSize", 1)
                for root in request["storage"]["checkpoints"]:
                    if root["spec"] == "v2":
                        root["sidecars"] = [[row] for rows in root["sidecars"] for row in rows]
            raw = copy.deepcopy(request)
            raw.pop("compactedCommits", None)
            raw.pop("writeCompactions", None)
            control_key = json.dumps(raw, sort_keys=True)
            if control_key not in controls:
                expected = lean.request(raw)
                if "error" in expected:
                    raise harness.WorkerError(f"invalid source history {name}: {expected}")
                control = kernel.request(raw)
                control_result = harness.compare_inventory(raw, expected, control, lean)
                control_pruning, _ = check_partitions(raw, expected, control)
                controls[control_key] = expected, control, control_result, control_pruning
                totals["controlLoads"] += len(raw["loads"])
            expected, control, control_result, control_pruning = controls[control_key]
            if control_result.kind != "match" or control_pruning:
                totals["rawControlFailures"] += 1
                diagnostic = {"request": raw, "expected": expected, "actual": control,
                    "comparison": control_result.detail, "pruning": control_pruning}
                (args.output / f"control-{name}.json").write_text(json.dumps(diagnostic, indent=2))
                if control_result.kind != "match":
                    continue
            totals["controlPartitionFailures"] += bool(control_pruning)
            if "compactedCommits" in request:
                validated = lean.request(request)
                if "error" in validated:
                    raise harness.WorkerError(f"invalid compacted fixture {name}: {validated}")
            actual = kernel.request(request)
            rejected_outputs = []
            outputs = actual.get("generatedCompactions", [])
            requested_ranges = request.get("writeCompactions", [])
            if len(outputs) != len(requested_ranges):
                raise harness.WorkerError(f"missing compaction observations: {name}: {actual}")
            unexpected_errors = []
            for requested, generated in zip(requested_ranges, outputs):
                if any(requested[key] != generated.get(key)
                       for key in ("startVersion", "endVersion")):
                    raise harness.WorkerError(f"writer range identity changed: {name}")
                if "error" in generated:
                    if requested.get("expectError"):
                        harness.canonical_error(generated["error"])
                        totals["expectedWriterRejections"] += 1
                    else:
                        totals["writerErrors"] += 1
                        unexpected_errors.append(generated)
                    continue
                if requested.get("expectError"):
                    raise harness.WorkerError(f"writer accepted a rejected API request: {name}")
                totals["writerOutputs"] += 1
                totals["writerReusedCompactions"] += any(
                    path.endswith(".compacted.json") for path in generated.get("jsonReads", []))
                validation = lean.request(dict(commits=raw["commits"],
                                               compactionCertificates=[generated]))
                if validation.get("compactionChecks") != [True]:
                    totals["oracleRejectedWriterOutputs"] += 1
                    rejected_outputs.append(dict(output=generated, validation=validation))
            result = harness.compare_inventory(raw, expected, actual, lean)
            pruning, checks = check_partitions(request, expected, actual)
            totals["cases"] += 1
            totals["loads"] += len(request["loads"])
            totals["partitionChecks"] += checks
            totals["stateMismatches"] += result.kind != "match"
            totals["partitionMismatches"] += bool(pruning)
            totals["compactionSpecificPartitionMismatches"] += bool(pruning) and not control_pruning
            for load in actual.get("loads", []):
                reads = [file for file in load.get("jsonReads", [])
                         if file.endswith(".compacted.json")]
                totals["compactionReadLoads"] += bool(reads)
                totals["compactedFilesRead"] += len(reads)
                totals["workerGroups"] += sum(scan.get("workerGroups", 0)
                                               for scan in load.get("partitionScans", []))
            if result.kind != "match" or pruning or rejected_outputs or unexpected_errors:
                totals["mismatches"] += 1
                diagnostic = {"request": request, "expected": expected, "actual": actual,
                    "comparison": result.detail, "pruning": pruning,
                    "rejectedWriterOutputs": rejected_outputs}
                (args.output / f"failure-{name}.json").write_text(json.dumps(diagnostic, indent=2))
                if result.kind != "match" or not control_pruning:
                    print(f"Mismatch {name}: {result.detail.get('path') or pruning}", flush=True)
            if totals["cases"] % 20 == 0:
                print(json.dumps(totals), flush=True)
    summary = {"counts": totals, "seconds": round(time.monotonic() - started, 2),
        "bounds": {"writer": args.writer or args.probes_only or args.rejections_only,
                   "probesOnly": args.probes_only, "rejectionsOnly": args.rejections_only,
                   "parallel": args.parallel,
                   "cleanup": args.cleanup,
                   "intervalSweep": args.interval_sweep,
                   "partitionSweep": args.partition_sweep,
                   "batchSizes": args.batch_sizes, "limit": args.limit},
        "kernelBinary": str(args.kernel_binary),
        "kernelRevision": subprocess.check_output(["git", "rev-parse", "HEAD"],
            cwd=harness.FORMAL.parent, text=True).strip()}
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2), flush=True)
    return int(bool(totals["mismatches"] or totals["rawControlFailures"] or
                    totals["writerErrors"] or totals["oracleRejectedWriterOutputs"]))


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, harness.WorkerError) as error:
        print(f"compaction search error: {error}", file=sys.stderr)
        sys.exit(2)
