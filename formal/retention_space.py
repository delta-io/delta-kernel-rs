#!/usr/bin/env python3
"""Compare snapshots loaded after cleanup with Lean's time-aware checkpoint model."""

import argparse
from collections import Counter
from copy import deepcopy
import itertools
import json
from pathlib import Path
import time

import compaction_space
from harness import FORMAL, ROOT, Worker, add_file, canonical_snapshot, creation, remove_file
from invariant_cases import checkpoint, checksum

DAY = 86_400_000
RETENTION = 7 * DAY


def fixture(now, v2, retain_expired, compacted, crc, batch):
    created = creation()
    if v2:
        for key in ("readerFeatures", "writerFeatures"):
            created[0]["protocol"][key].append("v2Checkpoint")
    properties = created[1]["metaData"]["configuration"]
    properties["delta.deletedFileRetentionDuration"] = "interval 7 days"
    a, b, d = [add_file(f"{name}.parquet", index) for index, name in enumerate("abd")]
    expired, recent, removed_again = [remove_file(row["add"]) for row in (a, b, a)]
    expired["remove"]["deletionTimestamp"] = now - 30 * DAY
    recent["remove"]["deletionTimestamp"] = now - DAY
    removed_again["remove"]["deletionTimestamp"] = now - DAY + 2000
    commits = [created + [a, b, d, dict(txn=dict(appId="writer", version=1))],
               [expired], [recent], [deepcopy(a)], [removed_again]]
    rows = compaction_space.snapshot_rows(commits, 2)
    stored = checkpoint(2, rows if retain_expired else [
        row for row in rows if row.get("remove", {}).get("path") != "a.parquet"], v2)
    available = [2, 3, 4]
    queries = [dict(targetVersion=version) for version in available]
    queries += [dict(targetVersion=4, baseVersion=base, crcReplay=enabled)
                for base, enabled in itertools.product((2, 3), (False, True))]
    request = dict(commits=commits, batchSize=batch, loads=queries, storage=dict(
        commitVersions=available, checkpoints=[stored],
        checksums=[checksum(2, rows, 7)] if crc else []))
    if compacted:
        request["compactedCommits"] = [dict(startVersion=3, endVersion=4,
            actions=compaction_space.reconcile_rows(commits[3:5]))]
    certificates = [dict(checkpoint=stored, writtenAt=now, readAt=now,
        retentionMillis=RETENTION, targetVersion=query["targetVersion"],
        commitVersions=available) for query in queries]
    return request, dict(commits=commits, retentionCertificates=certificates)


def compare(request, expected, observed):
    checks = expected.get("retentionChecks", [])
    loads = observed.get("loads", [])
    if len(checks) != len(request["loads"]) or len(loads) != len(checks):
        raise ValueError("incomplete retention results")
    for query, check, got in zip(request["loads"], checks, loads):
        if not check["checkpointValid"] or check["snapshot"] is None:
            raise ValueError(f"checkpoint fixture failed Lean validation for {query}")
        if "error" in got or any(got.get(key) != value for key, value in query.items()):
            raise ValueError(f"unexpected snapshot load outcome: {got}")
        if not check["snapshotCheck"]:
            raise ValueError(f"retained snapshot rejected by the proved checker at {query}")
        if canonical_snapshot(got["snapshot"]) != canonical_snapshot(check["snapshot"]):
            raise ValueError(f"retained snapshot differs at {query}")
        if query.get("baseVersion") is None and got["checkpointVersion"] != 2:
            raise ValueError(f"cold read bypassed the cutoff checkpoint at {query}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kernel", type=Path,
                        default=ROOT / "target/debug/examples/protocol-observer")
    parser.add_argument("--output", type=Path, default=FORMAL / ".harness-failures/retention")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    counts = Counter()
    now = int(time.time() * 1000)
    with Worker(FORMAL / ".lake/build/bin/delta-state") as lean, Worker(args.kernel) as kernel:
        for knobs in itertools.product((False, True), repeat=5):
            v2, retain, compacted, crc, small_batch = knobs
            batch = 1 if small_batch else 1024
            request, certificate = fixture(now, v2, retain, compacted, crc, batch)
            actual = kernel.request(request)
            for entry, load in zip(certificate["retentionCertificates"], actual.get("loads", [])):
                if "snapshot" in load:
                    entry["observedSnapshot"] = load["snapshot"]
            expected = lean.request(certificate)
            try:
                compare(request, expected, actual)
            except ValueError as error:
                counts["failed"] += 1
                path = args.output / ("retention-" + "".join(str(int(flag)) for flag in knobs))
                path.with_suffix(".json").write_text(json.dumps(dict(
                    request=request, certificate=certificate, expected=expected,
                    actual=actual, reason=str(error)), indent=2) + "\n")
                print(f"{path.name}: {error}", flush=True)
            else:
                counts.update(inventories=1, loads=len(actual["loads"]))
                counts["compactedLoads"] += sum(any(path.endswith(".compacted.json")
                    for path in load["jsonReads"]) for load in actual["loads"])
    print(json.dumps(dict(counts), indent=2))
    return int(bool(counts["failed"]))


if __name__ == "__main__":
    raise SystemExit(main())
