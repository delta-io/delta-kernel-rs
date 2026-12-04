#!/usr/bin/env python3
"""Certify public CDF reads of independent Parquet and transaction-log fixtures."""

import argparse
from collections import Counter
from copy import deepcopy
from datetime import datetime, timezone
import itertools
import json
from pathlib import Path

import compaction_space
from harness import FORMAL, ROOT, Worker, add_file, creation, remove_file
from invariant_cases import checkpoint


def history(profile, shared_cdc=False):
    commits = [creation()]
    commits[0][0]["protocol"]["writerFeatures"].append("changeDataFeed")
    config = commits[0][1]["metaData"]["configuration"]
    config["delta.enableChangeDataFeed"] = "true"
    if profile != "filesystem":
        commits[0][0]["protocol"]["writerFeatures"].append("inCommitTimestamp")
    if profile == "ict":
        config["delta.enableInCommitTimestamps"] = "true"

    names = ["a.parquet", "b.parquet", "c.parquet", "d.parquet", "e.parquet"]
    a, b, c, d, e = [add_file(name) for name in names]
    data_files = [dict(path=name, rows=rows) for name, rows in zip(
        names, ([1, 1, None], [1, 1, 4], [1, 1, 4], [5, 5, None], [6]))]
    for action, file in zip((a, b, c, d, e), data_files):
        action["add"]["stats"] = json.dumps(dict(numRecords=len(file["rows"])))

    def cdc(path, rows):
        return dict(cdc=dict(path=path, partitionValues={}, size=1, dataChange=False)), dict(
            path=path, rows=[dict(_change_type=kind, id=value) for kind, value in rows])

    update, updates = cdc("_change_data/update.parquet", [
        ("update_preimage", None), ("update_postimage", 4)])
    insert_path = "e.parquet" if shared_cdc else "_change_data/insert.parquet"
    insert, inserts = cdc(insert_path, [("insert", 6)])
    if shared_cdc:
        # The same physical file supplies the Add and CDC actions for a pure insert.
        data_files.pop()
    removed_b = remove_file(b["add"])
    removed_b["remove"]["dataChange"] = False
    c["add"]["dataChange"] = False
    commits.extend(([a], [remove_file(a["add"]), b, update], [removed_b, c],
                    [remove_file(c["add"]), d], [e, insert]))

    modified = [1_600_000_000_000 + version * 1000 for version in range(len(commits))]
    if profile == "enablement":
        metadata = deepcopy(commits[0][1])
        metadata["metaData"]["configuration"].update({
            "delta.enableInCommitTimestamps": "true",
            "delta.inCommitTimestampEnablementVersion": "2",
            "delta.inCommitTimestampEnablementTimestamp": str(modified[2] + 1),
        })
        commits[2].append(metadata)
    for version, rows in enumerate(commits):
        info = {"operation": "WRITE"}
        if profile == "ict" or (profile == "enablement" and version >= 2):
            info["inCommitTimestamp"] = modified[version] + 1
        rows.insert(0, dict(commitInfo=info))
    return dict(commits=commits, commitFileTimestamps=modified, changeData=dict(
        modificationTimes=modified, dataFiles=data_files, cdcFiles=[updates, inserts]))


def configure(request, form, compacted):
    commits = request["commits"]
    first = 2 if form.endswith("cleanup") else 0
    v2 = form.startswith("v2")
    roots = []
    if form != "json":
        if v2:
            protocol = next(row["protocol"] for row in commits[0] if "protocol" in row)
            for key in ("readerFeatures", "writerFeatures"):
                protocol[key].append("v2Checkpoint")
        roots.append(checkpoint(2, compaction_space.snapshot_rows(commits, 2), v2))
    request["storage"] = dict(commitVersions=list(range(first, len(commits))), checkpoints=roots)
    request["changeData"]["observations"] = [
        dict(startVersion=start, endVersion=end)
        for start, end in itertools.combinations_with_replacement(range(first, len(commits)), 2)
    ]
    if compacted:
        start, end = (3 if first else 1), 5
        request["compactedCommits"] = [dict(startVersion=start, endVersion=end,
            actions=compaction_space.reconcile_rows(commits[start:end + 1]))]
    return request


def with_sizes(request, sizes):
    for commit in request["commits"]:
        for row in commit:
            for key in ("add", "cdc"):
                if key in row:
                    row[key]["size"] = sizes[row[key]["path"]]


def decode_timestamp(value):
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    elapsed = dt - datetime(1970, 1, 1, tzinfo=timezone.utc)
    if elapsed.microseconds % 1000:
        raise ValueError("submillisecond CDF timestamp")
    return elapsed.days * 86_400_000 + elapsed.seconds * 1000 + elapsed.microseconds // 1000


def certify(request, response, lean):
    wanted = request["changeData"]["observations"]
    observations = response.get("observations", [])
    if len(observations) != len(wanted):
        raise ValueError(f"missing CDF observations: {response}")
    decoded = []
    for query, observed in zip(wanted, observations):
        if any(observed.get(key) != value for key, value in query.items()) or "error" in observed:
            raise ValueError(f"CDF range failed: {observed}")
        rows = [dict(row, _commit_timestamp=decode_timestamp(row["_commit_timestamp"]))
                for row in observed["rows"]]
        decoded.append(dict(query, rows=rows))
    proof_input = dict(commits=request["commits"], changeData=dict(request["changeData"],
                       observations=decoded))
    checks = lean.request(proof_input)
    if checks.get("changeReadChecks") != [True] * len(decoded):
        raise ValueError(f"unexpected CDF rows: {checks}")
    return Counter(ranges=len(decoded), rows=sum(len(entry["rows"]) for entry in decoded))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kernel", type=Path,
                        default=ROOT / "target/debug/examples/protocol-observer")
    parser.add_argument("--output", type=Path, default=FORMAL / ".harness-failures/change-data")
    args = parser.parse_args()
    args.output.mkdir(exist_ok=True, parents=True)
    totals = Counter()
    with Worker(FORMAL / ".lake/build/bin/delta-state") as lean, Worker(args.kernel) as kernel:
        for profile, shared_cdc in itertools.product(
                ("filesystem", "ict", "enablement"), (False, True)):
            base = history(profile, shared_cdc)
            description = dict(base, changeData=dict(base["changeData"], describeOnly=True))
            with_sizes(base, kernel.request(description)["fileSizes"])
            for form, compacted, batch in itertools.product(
                    ("json", "v1", "v2-cleanup"), (False, True), (1, 1024)):
                name = f"{profile}-shared{shared_cdc}-{form}-compacted{compacted}-batch{batch}"
                request = configure(deepcopy(base), form, compacted)
                request["batchSize"] = batch
                actual = kernel.request(request)
                try:
                    totals.update(certify(request, actual, lean))
                    totals["matched"] += 1
                except ValueError as error:
                    print(f"{name}: {error}", flush=True)
                    totals["failed"] += 1
                    (args.output / f"{name}.json").write_text(json.dumps(
                        dict(request=request, actual=actual, reason=str(error)), indent=2) + "\n")
    print(json.dumps(dict(totals), indent=2))
    return int(bool(totals["failed"]))


if __name__ == "__main__":
    raise SystemExit(main())
