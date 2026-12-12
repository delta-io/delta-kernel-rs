#!/usr/bin/env python3
"""Physical row refinement of protocol replay, using independently encoded deletion vectors.

PROTOCOL.md Deletion Vectors defines zero-based deleted positions and requires readers to honor
them even when DV creation is disabled. Its appendix specifies the portable Roaring wrapper,
Z85 inline transport, and big-endian on-disk length/CRC. The linked RoaringFormatSpec supplies
container encoding. No Kernel encoder, action schema, or reconciliation implements this oracle.
"""

import argparse
from collections import Counter, defaultdict, deque
import copy
import itertools
import json
from pathlib import Path
import struct
import subprocess
import sys
import zlib

import harness
from invariant_cases import checkpoint, checksum


Z85 = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#"
FORMS = ("json", "v1", "v2-json", "v2-parquet")


def z85(data):
    """Encode whole 32-bit groups; inline sizeInBytes excludes zero alignment padding."""
    data += bytes((-len(data)) % 4)
    result = []
    for offset in range(0, len(data), 4):
        value = int.from_bytes(data[offset:offset + 4], "big")
        group = []
        for _ in range(5):
            value, digit = divmod(value, 85)
            group.append(Z85[digit])
        result.extend(reversed(group))
    return "".join(result)


def roaring32(indices, runs=False):
    """Encode standard array/bitset containers, or run containers, from sorted set members."""
    containers = defaultdict(list)
    for index in sorted(set(indices)):
        if not 0 <= index < 2 ** 32:
            raise ValueError("32-bit bucket member out of range")
        containers[index >> 16].append(index & 65535)
    entries = sorted(containers.items())
    use_runs = runs and bool(entries)
    if use_runs:
        header = struct.pack("<I", 12347 | ((len(entries) - 1) << 16))
        header += bytes([255] * (len(entries) // 8) +
                        ([(1 << (len(entries) % 8)) - 1] if len(entries) % 8 else []))
    else:
        header = struct.pack("<II", 12346, len(entries))
    header += b"".join(struct.pack("<HH", key, len(values) - 1) for key, values in entries)
    payloads = []
    for _, values in entries:
        if use_runs:
            intervals = []
            for _, group in itertools.groupby(enumerate(values), lambda item: item[1] - item[0]):
                members = [value for _, value in group]
                intervals.append((members[0], len(members) - 1))
            payloads.append(struct.pack("<H", len(intervals)) +
                            b"".join(struct.pack("<HH", *run) for run in intervals))
        elif len(values) <= 4096:
            payloads.append(b"".join(struct.pack("<H", value) for value in values))
        else:
            bits = bytearray(8192)
            for value in values:
                bits[value // 8] |= 1 << (value % 8)
            payloads.append(bytes(bits))
    if not use_runs or len(entries) >= 4:
        offset = len(header) + 4 * len(entries)
        for payload in payloads:
            header += struct.pack("<I", offset)
            offset += len(payload)
    return header + b"".join(payloads)


def dv_bytes(indices, runs=False):
    """Apply Delta's little-endian magic and portable 64-bit bucket envelope."""
    buckets = defaultdict(list)
    for index in sorted(set(indices)):
        if not 0 <= index < 2 ** 63:
            raise ValueError("DV index must fit a nonnegative signed long")
        buckets[index >> 32].append(index & (2 ** 32 - 1))
    return struct.pack("<IQ", 1681511377, len(buckets)) + b"".join(
        struct.pack("<I", key) + roaring32(values, runs) for key, values in sorted(buckets.items()))


def vectors(sets, location, runs=False):
    """Store distinct vectors inline or together in a relative-UUID file at real block offsets."""
    descriptors, files = [], []
    contents = bytearray([1])
    uuid = bytes.fromhex("00112233445566778899aabbccddeeff")
    for indices in sets:
        data = dv_bytes(indices, runs)
        descriptor = dict(storageType="i", pathOrInlineDv=z85(data),
                          sizeInBytes=len(data), cardinality=len(set(indices)))
        if location == "uuid":
            descriptor.update(storageType="u", pathOrInlineDv="dv" + z85(uuid),
                              offset=len(contents))
            contents += struct.pack(">I", len(data)) + data + struct.pack(">I", zlib.crc32(data))
        elif location != "inline":
            raise ValueError("unsupported DV fixture location")
        descriptors.append(descriptor)
    if location == "uuid":
        files.append(dict(path="dv/deletion_vector_00112233-4455-6677-8899-aabbccddeeff.bin",
                          bytes=list(contents)))
    return descriptors, files


def dv_id(descriptor):
    if descriptor is None:
        return None
    value = descriptor["storageType"] + descriptor["pathOrInlineDv"]
    return value if descriptor.get("offset") is None else value + "@" + str(descriptor["offset"])


def fixture(mask=5, form="json", location="inline", runs=False, mapping="none",
            reverse=False, profile="small"):
    """A seven-version history deletes by position, changes DV, disables creation, then restores.

    Actual file sizes are filled from a separate direct-Parquet description before constructing
    the artifacts. The resulting history and every artifact are checked independently by Lean.
    """
    rows = [None, -1, 1, 1, None, 2, 2, 0]
    positions = [0, 1, 3, 7]
    if profile == "boundary":
        rows = [None if i % 11 == 0 else i % 7 for i in range(65539)]
        positions = [0, 65535, 65536, 65538]
    elif profile == "dense":
        rows = [None if i % 11 == 0 else i % 7 for i in range(5003)]
        positions = list(range(len(rows)))
    elif profile != "small":
        raise ValueError("unknown row profile")
    deleted = {index for bit, index in enumerate(positions) if mask & (1 << (bit % 4))}
    other_deleted = set(range(len(rows))) - deleted
    descriptors, dv_files = vectors([deleted, other_deleted], location, runs)
    files = [dict(path="a.parquet", rows=rows, rowGroupSize=3 if profile == "small" else 4096),
             dict(path="b.parquet", rows=[None, 1, 1], rowGroupSize=2)]
    if mapping != "none":
        for file in files:
            file.update(columnName="col-1", fieldId=1)
    return dict(mask=mask, form=form, mapping=mapping, reverse=reverse,
                physicalRead=dict(files=files, dvFiles=dv_files), descriptors=descriptors,
                deletions={dv_id(descriptors[0]): sorted(deleted),
                           dv_id(descriptors[1]): sorted(other_deleted)})


def request_for(spec, physical, include_known_cleanup=False):
    """Bind independently measured file lengths and validate physical serialization fidelity."""
    validate_files(spec["physicalRead"], physical)
    sizes = {file["path"]: file["size"] for file in physical}
    first = harness.creation()
    protocol, metadata = first[0]["protocol"], first[1]["metaData"]
    form, mapping = spec["form"], spec["mapping"]
    if form.startswith("v2"):
        for field in ("readerFeatures", "writerFeatures"):
            protocol[field].append("v2Checkpoint")
    if mapping != "none":
        for field in ("readerFeatures", "writerFeatures"):
            protocol[field].append("columnMapping")
        metadata["configuration"].update({"delta.columnMapping.mode": mapping,
                                           "delta.columnMapping.maxColumnId": "1"})
        schema = json.loads(metadata["schemaString"])
        schema["fields"][0]["metadata"] = {"delta.columnMapping.id": 1,
                                            "delta.columnMapping.physicalName": "col-1"}
        metadata["schemaString"] = json.dumps(schema)

    def added(index, descriptor=None):
        file = spec["physicalRead"]["files"][index]
        action = harness.add_file(file["path"], dv=descriptor)
        action["add"].update(size=sizes[file["path"]], stats=json.dumps(
            dict(numRecords=len(file["rows"]), tightBounds=False)))
        return action

    def removed(action):
        result = harness.remove_file(action["add"])
        result["remove"].update(size=action["add"]["size"], extendedFileMetadata=True,
                                 partitionValues={})
        return result

    a, b = added(0), added(1)
    changed, changed_again = [added(0, descriptor) for descriptor in spec["descriptors"]]
    disabled = copy.deepcopy(first[1])
    if spec["mask"] % 2:
        disabled["metaData"]["configuration"]["delta.enableDeletionVectors"] = "false"
    else:
        disabled["metaData"]["configuration"].pop("delta.enableDeletionVectors")
    if mapping != "none":
        schema = json.loads(disabled["metaData"]["schemaString"])
        schema["fields"][0]["name"] = "renamed"
        disabled["metaData"]["schemaString"] = json.dumps(schema)
    commits = [first, [a, b], [removed(a), changed], [removed(changed), changed_again],
               [disabled], [removed(changed_again), a], [removed(a), removed(b)]]
    for commit in commits[1:]:
        commit.append(dict(commitInfo=dict(operation="WRITE")))
    root_rows = first + [removed(a), changed, b]
    storage = dict(commitVersions=list(range(7)), checkpoints=[], checksums=[])
    if form != "json":
        artifact = checkpoint(2, root_rows, form.startswith("v2"))
        if form == "v2-parquet":
            artifact.update(format="parquet", parts=[root_rows], sidecars=[])
        storage.update(commitVersions=list(range(2, 7)), checkpoints=[artifact])
    # Alternate optional field sets; neither omission nor a particular CRC strategy is required.
    if spec["mask"] % 3:
        storage["checksums"] = [checksum(2, root_rows, 7 if spec["mask"] % 3 == 2 else 0)]
    if spec["reverse"]:
        commits = [list(reversed(commit)) for commit in commits]
        for artifact in storage["checkpoints"]:
            artifact["parts"] = [list(reversed(part)) for part in artifact["parts"]]
            artifact["sidecars"] = [list(reversed(part)) for part in artifact.get("sidecars", [])]
    loads = [dict(targetVersion=target, baseVersion=None, crcReplay=policy)
             for target in range(2, 7) for policy in (False, True)]
    loads += [dict(targetVersion=target, baseVersion=base, crcReplay=policy)
              for base, target, policy in ((0, 3, True), (0, 6, True), (1, 2, True),
                                          (2, 3, False), (2, 3, True))]
    if include_known_cleanup or form == "json":
        loads += [dict(targetVersion=2, baseVersion=2, crcReplay=policy) for policy in (False, True)]
    loads += [dict(targetVersion=6, baseVersion=base, latest=True, crcReplay=True)
              for base in (None, 0, 2)]
    return dict(commits=commits, storage=storage, loads=loads,
                physicalRead=copy.deepcopy(spec["physicalRead"]), deletions=spec["deletions"])


def validate_files(program, observed):
    if not isinstance(observed, list) or len(observed) != len(program["files"]):
        raise harness.WorkerError("missing physical file descriptions")
    for supplied, decoded in zip(program["files"], observed):
        if supplied["path"] != decoded.get("path") or supplied["rows"] != decoded.get("rows"):
            raise harness.WorkerError("independent Parquet round trip changed fixture rows")
        if type(decoded.get("size")) is not int or decoded["size"] <= 0:
            raise harness.WorkerError("invalid physical file length")


def expected_rows(request, snapshot):
    """Refine Lean's live keys with authored physical rows and independent deleted positions."""
    files = {file["path"]: file for file in request["physicalRead"]["files"]}
    schema = snapshot["metadata"]["schema"]
    column = schema["fields"][0]["name"]
    rows = []
    for live in snapshot["activeFiles"]:
        file = files[live["path"]]
        deleted = set() if live["dvId"] is None else set(request["deletions"][live["dvId"]])
        rows.extend({column: value} for index, value in enumerate(file["rows"]) if index not in deleted)
    return rows


def read_certificate(request, snapshot, output, observed_snapshot=None):
    """Untrusted matching of observed values to distinct visible physical occurrences.

    Lean checks this evidence against the certified observed snapshot and decoded meanings. A missing or
    invented row leaves an incomplete certificate; matching duplicate values consumes different
    file positions. Output ordering is immaterial. This generator is outside the specification.
    """
    files = {file["path"]: file for file in request["physicalRead"]["files"]}
    column = snapshot["metadata"]["schema"]["fields"][0]["name"]
    candidates = defaultdict(deque)
    for live in snapshot["activeFiles"]:
        deleted = set() if live["dvId"] is None else set(request["deletions"][live["dvId"]])
        for index, value in enumerate(files[live["path"]]["rows"]):
            if index not in deleted:
                candidates[json.dumps(value)].append(
                    dict(path=live["path"], dvId=live["dvId"], index=index))
    values = [row.get(column) for row in output]
    if any(value is not None and type(value) is not int for value in values):
        raise harness.WorkerError("physical output must contain nullable integers")
    occurrences = []
    for value in values:
        matches = candidates[json.dumps(value)]
        if matches:
            occurrences.append(matches.popleft())
    return dict(version=snapshot["version"], rows=values, occurrences=occurrences,
                snapshot=snapshot if observed_snapshot is None else observed_snapshot)


def row_multiset(rows, fields):
    if not isinstance(rows, list) or any(not isinstance(row, dict) or set(row) - set(fields)
                                         for row in rows):
        raise harness.WorkerError("malformed or unexpected physical output columns")
    return Counter(json.dumps({field: row.get(field) for field in fields}, sort_keys=True)
                   for row in rows)


def compare(request, expected, actual, lean):
    result = harness.compare_inventory(request, expected, actual, lean)
    if result.kind != "match":
        return result
    validate_files(request["physicalRead"], actual.get("physicalFiles"))
    comparisons = checkpoint_loads = 0
    certificates, compared = [], []
    for index, (wanted, got) in enumerate(zip(expected["loads"], actual["loads"])):
        if "snapshot" not in got:
            continue
        reference = wanted["snapshot"]
        fields = [field["name"] for field in reference["metadata"]["schema"]["fields"]]
        rows = expected_rows(request, reference)
        model_rows = expected["physicalRows"][reference["version"]]
        column = fields[0]
        if Counter(json.dumps(row[column]) for row in rows) != Counter(map(json.dumps, model_rows)):
            raise harness.WorkerError("Lean indexed-row semantics disagrees with independent positions")
        agrees = row_multiset(rows, fields) == row_multiset(got.get("rows"), fields)
        certificate = read_certificate(request, reference, got["rows"], got["snapshot"])
        certificate["version"] = request["loads"][index]["targetVersion"]
        certificates.append(certificate)
        compared.append((index, rows, got["rows"], agrees))
        comparisons += 1
        checkpoint_loads += got["checkpointVersion"] is not None
    certified = lean.request({**request, "readCertificates": certificates})
    checks = certified.get("readChecks")
    if not isinstance(checks, list) or len(checks) != len(certificates) or any(
            type(accepted) is not bool for accepted in checks):
        raise harness.WorkerError(f"missing Lean read-certificate results: {certified}")
    for accepted, (index, wanted_rows, got_rows, agrees) in zip(checks, compared):
        if accepted != agrees:
            raise harness.WorkerError("proved checker and independent occurrence comparison disagree")
        if not accepted:
            return harness.Comparison("mismatch", dict(path="loads.rows", query=index,
                expected=wanted_rows, actual=got_rows, certificateAccepted=False))
    return harness.Comparison("match", {**result.detail, "rowComparisons": comparisons,
                                         "certifiedReads": len(checks),
                                         "checkpointLoads": checkpoint_loads})


def quick_loads(request):
    """Select physical boundary probes; the small-file matrix covers the wider load schedule."""
    return [query for query in request["loads"] if
            (query.get("baseVersion") is None and not query["crcReplay"] and
             query["targetVersion"] in (2, 4, 5)) or
            (query.get("baseVersion") == 2 and query["crcReplay"] and
             (query["targetVersion"] == 3 or query.get("latest")))]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kernel", type=Path, default=harness.ROOT / "target/debug/examples/protocol-observer")
    parser.add_argument("--batch-sizes", nargs="+", type=int, default=[1, 1024])
    parser.add_argument("--forms", nargs="+", choices=FORMS, default=FORMS)
    parser.add_argument("--mappings", nargs="+", choices=["none", "name", "id"], default=["none", "name", "id"])
    parser.add_argument("--profiles", nargs="+", choices=["small", "boundary", "dense"], default=["small"])
    mask_selection = parser.add_mutually_exclusive_group()
    mask_selection.add_argument("--exhaustive", action="store_true",
                                help="all 16 subsets of four selected positions")
    mask_selection.add_argument("--masks", nargs="+", type=int, choices=range(16),
                                help="selected four-bit deletion masks")
    parser.add_argument("--limit", type=int)
    parser.add_argument("--keep-going", action="store_true")
    parser.add_argument("--include-known-cleanup", action="store_true",
                        help="include pre-checkpoint same-version handles after prefix cleanup")
    parser.add_argument("--quick-loads", action="store_true",
                        help="use five cold/incremental/latest probes for large physical files")
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    counts = Counter()
    failures = []
    masks = range(16) if args.exhaustive else (args.masks or (0, 5, 10, 15))
    dimensions = itertools.product(args.profiles, masks, (False, True), ("inline", "uuid"),
                                    args.forms, args.mappings)
    described = {}
    with harness.Worker(args.kernel, timeout=120) as kernel, harness.Worker(
            harness.FORMAL / ".lake/build/bin/delta-state") as lean:
        for number, (profile, mask, runs, location, form, mapping) in enumerate(dimensions):
            if args.limit is not None and number >= args.limit:
                break
            spec = fixture(mask, form, location, runs, mapping, bool(mask % 2), profile)
            key = json.dumps(spec["physicalRead"]["files"], sort_keys=True)
            if key not in described:
                described[key] = kernel.request(dict(physicalRead={**spec["physicalRead"],
                    "describeOnly": True})).get("physicalFiles")
            request = request_for(spec, described[key], args.include_known_cleanup)
            if args.quick_loads:
                request["loads"] = quick_loads(request)
            expected = lean.request(request)
            if "invalid" in expected or "error" in expected:
                raise harness.WorkerError(f"invalid physical history/artifact: {expected}")
            counts["scenarios"] += 1
            for batch in args.batch_sizes:
                candidate = {**request, "batchSize": batch}
                actual = kernel.request(candidate)
                result = compare(candidate, expected, actual, lean)
                counts["runs"] += 1
                if result.kind != "match":
                    failure = dict(profile=profile, mask=mask, runs=runs, location=location,
                                   form=form, mapping=mapping, batchSize=batch, evidence=result.detail)
                    failures.append(failure)
                    path = harness.FORMAL / ".harness-failures" / f"physical-{len(failures)}.json"
                    path.parent.mkdir(exist_ok=True)
                    path.write_text(json.dumps(dict(request=candidate, expected=expected,
                                                    actual=actual, failure=failure), indent=2) + "\n")
                    print(f"Difference: {path}: {result.detail['path']}", file=sys.stderr)
                    if not args.keep_going:
                        print(json.dumps(dict(counts), sort_keys=True))
                        return 1
                else:
                    counts.update(result.detail)
            if counts["scenarios"] % 16 == 0:
                print(f"Checked {counts['runs']} runs, {counts['rowComparisons']} physical row comparisons",
                      file=sys.stderr)
    report = dict(contracts=["SnapshotOutput.Correct", "TableState.CorrectRead"],
        kernelRevision=subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=harness.ROOT, text=True).strip(),
        protocol=json.loads((harness.FORMAL / "protocol/source.json").read_text()),
        bounds=dict(profiles=args.profiles, masks=list(masks), forms=list(args.forms),
        mappings=args.mappings, batchSizes=args.batch_sizes, encodings=["array/bitset", "run"],
        locations=["inline", "relative-uuid"], includeKnownCleanup=args.include_known_cleanup,
        scenarioLimit=args.limit, quickLoads=args.quick_loads),
        counts=dict(counts), differences=len(failures),
        failures=failures)
    if args.report:
        args.report.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))
    return int(bool(failures))


if __name__ == "__main__":
    raise SystemExit(main())
