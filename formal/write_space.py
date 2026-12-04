#!/usr/bin/env python3
"""Protocol conformance of public Rust writes, real rows, emitted logs, CRCs, and snapshot reads.

Requested row multisets are independent of emitted actions. Physical Parquet cells independently
interpret file contents for Lean legality checks. Client API contracts remain outside core Lean.
"""

import argparse
from collections import Counter
import copy
import itertools
import json
from pathlib import Path

from harness import FORMAL, Worker, canonical_error, canonical_snapshot, certify_snapshots
from legality_space import SearchMismatch, CLIENT

DEFAULT_KERNEL = FORMAL.parent / "target/debug/examples/protocol-observer"
PROFILES = {
    "plain": {},
    "ict": {"delta.enableInCommitTimestamps": "true"},
    "append-only": {"delta.appendOnly": "true"},
    "append-only-ict": {"delta.appendOnly": "true", "delta.enableInCommitTimestamps": "true"},
}
ALPHABET = ("append-a", "append-b", "empty", "replace", "delete", "rearrange")


def _counter(rows):
    return Counter(json.dumps(row) for row in rows)


def _fail(request, actual, reason, **details):
    raise SearchMismatch(dict(request=request, actual=actual, reason=reason, **details))


def check_statistics(request, actual, add, rows):
    """Check supplied nullable-long statistics using Per-file Statistics in PROTOCOL.md.

    This physical fixture has no DV and no truncated string/timestamp extrema. Missing column
    statistics are permitted. Wide intermediate null counts convey no additional information.
    """
    stats = json.loads(add.get("stats") or "{}")
    if "numRecords" in stats and (type(stats["numRecords"]) is not int or
                                  stats["numRecords"] != len(rows)):
        _fail(request, actual, "emitted record count differs from physical rows")
    values = [value for value in rows if value is not None]
    tight = stats.get("tightBounds", True)
    if type(tight) is not bool:
        _fail(request, actual, "emitted tightBounds is not a boolean")
    for field, extremum, too_narrow in (("minValues", min, lambda a, b: a > b),
                                        ("maxValues", max, lambda a, b: a < b)):
        value = stats.get(field, {}).get("id")
        if value is None or not values:
            continue
        expected = extremum(values)
        if type(value) is not int or (value != expected if tight else too_narrow(value, expected)):
            _fail(request, actual, "emitted long bound violates physical values", field=field)
    nulls = stats.get("nullCount", {}).get("id")
    if nulls is not None:
        count = len(rows) - len(values)
        if (type(nulls) is not int or not 0 <= nulls <= len(rows) or
                (tight and nulls != count) or
                (not tight and nulls in (0, len(rows)) and nulls != count)):
            _fail(request, actual, "emitted null count violates physical values")


def validate_trace(request, actual, lean):
    """Check requested effects and emitted representations against the protocol."""
    if "error" in actual:
        _fail(request, actual, "writer/observer failed before producing a complete trace")
    commits = actual["commits"]
    outcomes = actual["outcomes"]
    if len(outcomes) != len(request["writeProgram"]["steps"]):
        _fail(request, actual, "missing operation outcomes")
    if len(commits) != 1 + sum(outcome["committed"] for outcome in outcomes):
        _fail(request, actual, "emitted history does not match successful operations")
    if len(actual["probes"]) != len(outcomes) + 1:
        _fail(request, actual, "missing operation read probes")
    expected_checkpoints = [outcome["version"] for step, outcome in
                            zip(request["writeProgram"]["steps"], outcomes)
                            if outcome["committed"] and step.get("checkpoint")]
    if [stored["version"] for stored in actual.get("checkpoints", [])] != expected_checkpoints:
        _fail(request, actual, "checkpoint production observations do not match requested writes")
    reference = lean.request(dict(commits=commits))
    if "error" in reference:
        _fail(request, actual, "emitted log violates structural protocol", reference=reference)
    snapshots = reference["snapshots"]
    physical = {file["path"]: file for file in actual["physicalFiles"]}
    if len(physical) != len(actual["physicalFiles"]):
        _fail(request, actual, "duplicate physical-file observations")
    client = copy.deepcopy(CLIENT)
    client["readerFeatures"] += ["v2Checkpoint"]
    client["writerFeatures"] += ["inCommitTimestamp", "v2Checkpoint", "domainMetadata"]
    meanings = dict(client=client, metadata=[], files=[], insertions=[dict(version=0, rows=[])])
    for version, actions in enumerate(commits):
        for action in actions:
            if "metaData" in action:
                config = action["metaData"]["configuration"]
                meanings["metadata"].append(dict(version=version,
                    appendOnly=config.get("delta.appendOnly") == "true"))
            if "add" in action:
                add = action["add"]
                if add["path"] not in physical:
                    _fail(request, actual, "missing physical-file observation")
                file = physical[add["path"]]
                if add["size"] != file["size"]:
                    _fail(request, actual, "emitted Add size differs from physical bytes")
                check_statistics(request, actual, add, file["rows"])
    for file in physical.values():
        meanings["files"].append(dict(path=file["path"], rows=file["rows"]))
    expected_rows, historical_rows = [], [[]]
    counts = Counter()
    initial = actual["probes"][0]
    if (canonical_snapshot(initial["snapshot"]) != canonical_snapshot(snapshots[0]) or
            initial["rows"]):
        _fail(request, actual, "creation read differs from the empty committed table")
    counts.update(snapshotComparisons=1, rowComparisons=1)
    certificates = [(0, initial["snapshot"])]
    for index, (step, outcome) in enumerate(zip(request["writeProgram"]["steps"], outcomes)):
        if outcome["step"] != index:
            _fail(request, actual, "operation identity changed")
        rejected = step.get("expectRejection", False)
        if outcome["committed"] == rejected:
            _fail(request, actual, "unexpected commit/rejection", step=index, outcome=outcome)
        if outcome["committed"]:
            kind = step["kind"]
            if kind == "append":
                expected_rows += step["rows"]
            elif kind in ("replace-all", "rearrange"):
                if kind == "rearrange" and _counter(expected_rows) != _counter(step["rows"]):
                    raise ValueError("rearrangement fixture changes requested row multiset")
                expected_rows = list(step["rows"])
            elif kind == "delete-all":
                expected_rows = []
            elif kind != "empty":
                raise ValueError("unknown requested write kind")
            version = len(historical_rows)
            if outcome["version"] != version:
                _fail(request, actual, "commit skipped or repeated a table version")
            historical_rows.append(list(expected_rows))
            inserted = step.get("rows", []) if kind in ("append", "replace-all") else []
            meanings["insertions"].append(dict(version=version, rows=inserted))
            counts["commits"] += 1
        else:
            canonical_error(outcome["error"])
            if outcome["version"] != len(historical_rows) - 1:
                _fail(request, actual, "rejection partially advanced the table")
            counts["rejections"] += 1
        probes = actual["probes"][index + 1]
        if set(probes) != {"postCommit", "cold", "latest", "incremental", "originalBase"}:
            _fail(request, actual, "missing or unknown snapshot read mode")
        for mode, probe in probes.items():
            expected_snapshot = snapshots[outcome["version"]]
            if canonical_snapshot(probe["snapshot"]) != canonical_snapshot(expected_snapshot):
                _fail(request, actual, "write/read state differs from protocol replay", mode=mode)
            if _counter(probe["rows"]) != _counter(expected_rows):
                _fail(request, actual, "write/read rows differ from requested effect", mode=mode,
                      expectedRows=expected_rows, observedRows=probe["rows"])
            counts["snapshotComparisons"] += 1
            counts["rowComparisons"] += 1
            certificates.append((len(historical_rows) - 1, probe["snapshot"]))
    if len(actual["historical"]) != len(historical_rows):
        _fail(request, actual, "historical read count does not match committed prefix")
    for version, (probe, rows) in enumerate(zip(actual["historical"], historical_rows)):
        if (canonical_snapshot(probe["snapshot"]) != canonical_snapshot(snapshots[version]) or
                _counter(probe["rows"]) != _counter(rows)):
            _fail(request, actual, "historical snapshot isolation violated", version=version)
        counts["snapshotComparisons"] += 1
        counts["rowComparisons"] += 1
        certificates.append((version, probe["snapshot"]))
    counts.update(check_compactions(request, actual, lean, snapshots, historical_rows,
                                    certificates))
    certified = certify_snapshots(dict(commits=commits), certificates, lean)
    if certified.kind != "match":
        _fail(request, actual, "snapshot rejected by proved latest-reference checker",
              certification=certified.detail)
    counts.update(certified.detail)
    legal = lean.request(dict(commits=commits, legality=meanings))
    if "error" in legal or not legal["legal"]:
        _fail(request, actual, "emitted actions violate modeled writer obligations", legality=legal)
    counts["legalHistories"] += 1
    counts["ictCommits"] += check_timestamps(request, actual)
    if actual["checksums"] or actual.get("checkpoints"):
        checked = lean.request(dict(commits=commits,
            storage=dict(commitVersions=list(range(len(commits))),
                         checkpoints=actual.get("checkpoints", []),
                         checksums=actual["checksums"]),
            loads=[dict(targetVersion=len(commits) - 1, baseVersion=None)]))
        if "error" in checked:
            _fail(request, actual, "emitted checkpoint/checksum violates protocol contents",
                  validation=checked, checked=dict(counts))
        counts["checksums"] += len(actual["checksums"])
        counts["checkpoints"] += len(actual.get("checkpoints", []))
    return counts


def check_compactions(request, actual, lean, snapshots, historical_rows, certificates):
    """Validate persisted ranges and the real snapshot/rows used by subsequent writes.

    Compaction consumption is a coverage requirement selected by this experiment, rather than
    a protocol obligation. The existing Lean range validator checks emitted records against
    their exact committed prefix, including suppressing records from partial ranges.
    """
    requested = [(index, step["compactions"]) for index, step in
                 enumerate(request["writeProgram"]["steps"]) if "compactions" in step]
    groups, bases = actual.get("compactions", []), actual.get("writeBases", [])
    if len(groups) != len(requested) or len(bases) != len(requested):
        _fail(request, actual, "missing compaction production/base observations")
    counts = Counter()
    for (index, ranges), group, base in zip(requested, groups, bases):
        version = sum(outcome["committed"] for outcome in actual["outcomes"][:index])
        if (group.get("step") != index or base.get("step") != index or
                group.get("beforeVersion") != version or
                len(group.get("outputs", [])) != len(ranges)):
            _fail(request, actual, "compaction schedule changed")
        for expected, output in zip(ranges, group["outputs"]):
            if ("error" in output or any(output.get(key) != expected[key] for key in
                    ("startVersion", "endVersion"))):
                _fail(request, actual, "compaction production failed or changed range")
            checked = lean.request(dict(commits=actual["commits"][:version + 1],
                                        compactionCertificates=[output]))
            if checked.get("compactionChecks") != [True]:
                _fail(request, actual, "emitted compaction violates protocol range replacement",
                      validation=checked)
            counts["compactions"] += 1
            counts["recompactions"] += any(path.endswith(".compacted.json") for path in
                                           output.get("jsonReads", []))
        probe = base["probe"]
        if (canonical_snapshot(probe["snapshot"]) != canonical_snapshot(snapshots[version]) or
                _counter(probe["rows"]) != _counter(historical_rows[version])):
            _fail(request, actual, "compacted write base differs from protocol state/rows")
        consumed = any(path.endswith(".compacted.json") for path in probe.get("jsonReads", []))
        if request["writeProgram"].get("requireCompactionRead") and not consumed:
            _fail(request, actual, "coverage: write base did not consume a compacted segment")
        counts["compactedWriteBases"] += consumed
        counts.update(snapshotComparisons=1, rowComparisons=1)
        certificates.append((version, probe["snapshot"]))
    for probes in actual["probes"][1:]:
        counts["compactedReadProbes"] += sum(any(path.endswith(".compacted.json") for path in
            probe.get("jsonReads", [])) for probe in probes.values())
    return counts


def check_timestamps(request, actual):
    """Physical action order and captured wall-clock bounds check the protocol's max rule."""
    clocks = [actual["creationClock"]] + [o for o in actual["outcomes"] if o["committed"]]
    metadata, previous, count = {}, None, 0
    for version, (actions, clock) in enumerate(zip(actual["commits"], clocks)):
        metadata = next((a["metaData"] for a in actions if "metaData" in a), metadata)
        if metadata["configuration"].get("delta.enableInCommitTimestamps") != "true":
            previous = None
            continue
        if "commitInfo" not in actions[0]:
            _fail(request, actual, "enabled ICT commitInfo is not the first physical action")
        value = actions[0]["commitInfo"].get("inCommitTimestamp")
        if type(value) is not int or not -(2 ** 63) <= value < 2 ** 63:
            _fail(request, actual, "enabled ICT is not a signed long")
        lower = max(clock["started"], previous + 1) if previous is not None else clock["started"]
        upper = max(clock["finished"], previous + 1) if previous is not None else clock["finished"]
        if not lower <= value <= upper:
            _fail(request, actual, "ICT violates attempted-clock/previous+1 bounds",
                  version=version)
        previous = value
        count += 1
    return count


def fixture(word, profile="plain", artifacts=False):
    rows, steps = [], []
    for index, symbol in enumerate(word):
        if symbol == "append-a":
            step = dict(kind="append", rows=[None, 1, 1])
            rows += step["rows"]
        elif symbol == "append-b":
            step = dict(kind="append", rows=[-1, 0])
            rows += step["rows"]
        elif symbol == "empty":
            step = dict(kind="empty")
        elif symbol == "replace":
            step, rows = dict(kind="replace-all", rows=[2, None]), [2, None]
        elif symbol == "delete":
            step, rows = dict(kind="delete-all"), []
        elif symbol == "rearrange":
            step = dict(kind="rearrange", rows=list(reversed(rows)), dataChange=False)
        else:
            raise ValueError(symbol)
        step["transaction"] = dict(appId="writer", version=index)
        if artifacts:
            step["checkpoint"] = index % 2 == 0
            step["checksum"] = True
        steps.append(step)
    return dict(writeProgram=dict(properties=PROFILES[profile], steps=steps))


def cases(depth=2):
    for profile in PROFILES:
        alphabet = ("append-a", "append-b", "empty") if profile.startswith("append-only") \
            else ALPHABET
        for length in range(depth + 1):
            for word in itertools.product(alphabet, repeat=length):
                for artifacts in (False, True):
                    yield f"{profile}/{word}/{artifacts}", fixture(word, profile, artifacts)
    for profile in ("append-only", "append-only-ict"):
        for kind in ("delete-all", "replace-all"):
            request = fixture(("append-a",), profile)
            request["writeProgram"]["steps"].append(dict(kind=kind, rows=[0], expectRejection=True))
            yield f"rejection/{profile}/{kind}", request


def run(lean, kernel, depth=2, batch_sizes=(1, 1024), keep_going=False):
    counts = Counter()
    differences, examples = Counter(), {}
    for name, request in cases(depth):
        for batch in batch_sizes:
            request = dict(request, batchSize=batch)
            actual = kernel.request(request)
            try:
                counts.update(validate_trace(request, actual, lean))
            except SearchMismatch as error:
                error.evidence["case"] = name
                if not keep_going:
                    raise
                counts.update(error.evidence.get("checked", {}))
                reason = error.evidence["reason"]
                if "validation" in error.evidence:
                    reason += ": " + error.evidence["validation"]["error"]["message"]
                differences[reason] += 1
                counts["differences"] += 1
                if reason not in examples:
                    directory = FORMAL / ".harness-failures"
                    directory.mkdir(exist_ok=True)
                    path = directory / f"public-write-difference-{len(examples)}.json"
                    path.write_text(str(error) + "\n")
                    examples[reason] = str(path.relative_to(FORMAL))
            else:
                counts["matchingPrograms"] += 1
            counts["programs"] += 1
            if counts["programs"] % 100 == 0:
                print(json.dumps(dict(counts)), flush=True)
    return dict(depth=depth, profiles=list(PROFILES), alphabet=list(ALPHABET),
                batchSizes=list(batch_sizes), differencesByReason=dict(differences),
                examples=examples,
                readModes=["postCommit", "cold", "latest", "incremental", "originalBase"],
                **counts)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kernel", type=Path, default=DEFAULT_KERNEL)
    parser.add_argument("--depth", type=int, choices=range(4), default=2)
    parser.add_argument("--batch-sizes", type=int, nargs="+", default=[1, 1024])
    parser.add_argument("--report", type=Path)
    parser.add_argument("--keep-going", action="store_true")
    parser.add_argument("--replay", type=Path, help="replay a request or preserved failure trace")
    args = parser.parse_args()
    try:
        with Worker(FORMAL / ".lake/build/bin/delta-state") as lean, Worker(args.kernel) as kernel:
            if args.replay:
                saved = json.loads(args.replay.read_text())
                request = saved.get("request", saved)
                report = dict(validate_trace(request, kernel.request(request), lean))
            else:
                report = run(lean, kernel, args.depth, args.batch_sizes, args.keep_going)
    except SearchMismatch as error:
        directory = FORMAL / ".harness-failures"
        directory.mkdir(exist_ok=True)
        path = directory / "public-write-difference.json"
        path.write_text(str(error) + "\n")
        raise SystemExit(f"public write mismatch; replayable evidence: {path}") from error
    print(json.dumps(report, indent=2))
    if args.report:
        args.report.write_text(json.dumps(report, indent=2) + "\n")
    if report.get("differences"):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
