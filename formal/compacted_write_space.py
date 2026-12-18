#!/usr/bin/env python3
"""Write real rows over compacted log segments, independently checking every emitted artifact.

The supported minor-compaction API and reference plan executor are adapter choices. Expected
range contents and table states come from the unchanged protocol model, not from Rust replay.
"""

import argparse
from collections import Counter
import itertools
import json
from pathlib import Path
import subprocess

from harness import FORMAL, Worker
from legality_space import SearchMismatch
import write_space


def cases(batch_sizes=(1, 1024)):
    for profile, artifact, first, last, batch in itertools.product(
            ("plain", "ict"), ("none", "crc", "checkpoint", "checkpoint-crc", "v2", "v2-crc"),
            ("append-a", "replace", "delete"), ("append-b", "replace", "delete", "rearrange"),
            batch_sizes):
        request = write_space.fixture(("append-a", "append-b", first, "append-a", last, "empty"),
                                      profile)
        request.update(declarative=True, batchSize=batch)
        program = request["writeProgram"]
        program["properties"] = {**program["properties"], "delta.feature.domainMetadata": "supported"}
        program["requireCompactionRead"] = True
        steps = program["steps"]
        # Metadata domains exercise suppression separately from physical row removal.
        steps[0]["domains"] = [dict(name="example.compacted", configuration="initial")]
        steps[2]["domains"] = [dict(name="example.compacted", removed=True)]
        steps[4]["domains"] = [dict(name="example.compacted", configuration="restored")]
        if "checkpoint" in artifact or "v2" in artifact:
            steps[0]["checkpoint"] = True  # Version 1 root; ranges stay strictly in its tail.
            schedule = {3: [(2, 3)], 5: [(4, 5), (2, 5)]}
        else:
            schedule = {2: [(0, 2)], 3: [(1, 3)], 5: [(3, 5), (0, 5)]}
        for index, ranges in schedule.items():
            steps[index]["compactions"] = [dict(startVersion=start, endVersion=end)
                                           for start, end in ranges]
        if "crc" in artifact:
            for step in steps:
                step["checksum"] = True
        # Checkpoint construction after writing over compactions is independently decoded too.
        if "checkpoint" in artifact or "v2" in artifact:
            steps[-1]["checkpoint"] = True
        if "v2" in artifact:
            program["properties"]["delta.checkpointPolicy"] = "v2"
            for step in steps:
                if step.get("checkpoint"):
                    step["checkpointSpec"] = "v2"
        yield f"{profile}-{artifact}-{first}-{last}-b{batch}", request


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kernel", type=Path, default=write_space.DEFAULT_KERNEL)
    parser.add_argument("--batch-sizes", type=int, nargs="+", default=[1, 1024])
    parser.add_argument("--limit", type=int)
    parser.add_argument("--output", type=Path,
                        default=FORMAL / ".harness-failures/compacted-writes")
    args = parser.parse_args()
    if any(size < 1 for size in args.batch_sizes) or (args.limit is not None and args.limit < 0):
        parser.error("batch sizes must be positive and limit nonnegative")
    args.output.mkdir(parents=True, exist_ok=True)
    counts, failures = Counter(), Counter()
    with Worker(FORMAL / ".lake/build/bin/delta-state") as lean, Worker(args.kernel) as kernel:
        for name, request in itertools.islice(cases(args.batch_sizes), args.limit):
            actual = kernel.request(request)
            try:
                counts.update(write_space.validate_trace(request, actual, lean))
            except SearchMismatch as error:
                counts.update(error.evidence.get("checked", {}))
                failures[error.evidence["reason"]] += 1
                (args.output / f"failure-{name}.json").write_text(str(error) + "\n")
            else:
                counts["matchingPrograms"] += 1
            counts["programs"] += 1
            if counts["programs"] % 20 == 0:
                print(json.dumps(dict(counts)), flush=True)
    report = dict(counts=counts, failures=failures,
        bounds=dict(batchSizes=args.batch_sizes, limit=args.limit, steps=6,
                    profiles=["plain", "ict"],
                    artifacts=["none", "crc", "checkpoint", "checkpoint-crc", "v2", "v2-crc"]),
        kernelRevision=subprocess.check_output(["git", "rev-parse", "HEAD"],
            cwd=FORMAL.parent, text=True).strip())
    (args.output / "summary.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))
    return int(bool(failures))


if __name__ == "__main__":
    raise SystemExit(main())
