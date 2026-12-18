#!/usr/bin/env python3
"""Search available whole-range replay partitions independently of a reader's selection policy."""

import argparse
from collections import Counter
import copy
import itertools
import json
from pathlib import Path

from harness import FORMAL, Worker, add_file, creation, descriptor, remove_file
from legality_space import SearchMismatch


def reconcile(commits):
    """Fixture producer retaining suppressing domain/file records; Lean validates its output."""
    entries = {}
    for actions in commits:
        for action in actions:
            name, value = next(iter(action.items()))
            if name == "commitInfo":
                continue
            if name in ("add", "remove"):
                key = "file", value["path"], json.dumps(value.get("deletionVector"), sort_keys=True)
            elif name == "txn":
                key = name, value["appId"]
            elif name == "domainMetadata":
                key = name, value["domain"]
            else:
                key = name,
            entries[key] = copy.deepcopy(action)
    return list(entries.values())


def history():
    plain = add_file("p=wrong/a.parquet", partition={"p": "actual"})
    changed = copy.deepcopy(plain)
    changed["add"]["deletionVector"] = descriptor(1)
    refreshed = copy.deepcopy(plain)
    refreshed["add"]["dataChange"] = False
    refreshed["add"]["stats"] = json.dumps({"numRecords": 10, "nullCount": {"id": 1}})
    domain = {"domainMetadata": dict(domain="example", configuration="old", removed=False)}
    deleted_domain = {"domainMetadata": dict(domain="example", configuration="old", removed=True)}
    return [creation(partitioned=True), [plain, domain, {"txn": dict(appId="writer", version=8)}],
            [refreshed], [remove_file(plain["add"]), changed], [deleted_domain],
            [{"txn": dict(appId="writer", version=2)}], [remove_file(changed["add"])]]


def fixture(commit_mask, range_mask, checkpoint=False):
    commits = history()
    intervals = [(0, 2), (2, 4), (4, 6), (1, 5)]
    ranges = [dict(startVersion=first, endVersion=last,
                   actions=reconcile(commits[first:last + 1]))
              for index, (first, last) in enumerate(intervals) if range_mask & (1 << index)]
    records = [action for action in reconcile(commits[:3])
               if not action.get("domainMetadata", {}).get("removed", False)]
    checkpoints = [dict(version=2, spec="v1", parts=[records])] if checkpoint else []
    return dict(commits=commits, compactedCommits=ranges,
        storage=dict(commitVersions=[v for v in range(7) if commit_mask & (1 << v)],
                     checkpoints=checkpoints),
        loads=[dict(targetVersion=v, baseVersion=None) for v in range(7)])


def reference_plans(request, target):
    """Walk the interval graph using an explicit stack, independently of recursive Lean fuel."""
    stored = request["storage"]
    versions = set(stored["commitVersions"])
    segments = [dict(kind="commit", startVersion=v, endVersion=v) for v in sorted(versions)]
    segments += [dict(kind="compacted", startVersion=r["startVersion"], endVersion=r["endVersion"])
                 for r in request["compactedCommits"]]
    roots = [(dict(kind="creation"), 0)]
    for index, checkpoint in enumerate(stored["checkpoints"]):
        roots.append((dict(kind="checkpoint", index=index, version=checkpoint["version"]),
                      checkpoint["version"] + 1))
    result = []
    for source, cursor in roots:
        stack = [(cursor, [])]
        while stack:
            cursor, plan = stack.pop()
            if cursor == target + 1:
                if not plan or target in versions:
                    result.append(dict(source=source, segments=plan))
                continue
            for segment in segments:
                if segment["startVersion"] == cursor and cursor <= segment["endVersion"] <= target:
                    stack.append((segment["endVersion"] + 1, plan + [segment]))
    # The codec avoids duplicating individual-commit paths when no compactions were supplied.
    return result if request["compactedCommits"] else []


def normalized_plans(plans):
    return Counter(json.dumps(plan, sort_keys=True) for plan in plans)


def run(lean, exhaustive=True):
    counts = Counter()
    masks = range(128) if exhaustive else (0, 1, 7, 21, 63, 85, 126, 127)
    for commit_mask, range_mask, checkpoint in itertools.product(masks, range(16), (False, True)):
        request = fixture(commit_mask, range_mask, checkpoint)
        actual = lean.request(request)
        if "error" in actual:
            raise SearchMismatch(dict(request=request, actual=actual))
        for query, observed in zip(request["loads"], actual["loads"]):
            expected = reference_plans(request, query["targetVersion"])
            if normalized_plans(expected) != normalized_plans(observed["plans"]):
                raise SearchMismatch(dict(request=request, query=query, expected=expected,
                                          actual=observed))
            counts["queries"] += 1
            counts["plans"] += len(expected)
            counts["compactedPlans"] += sum(any(s["kind"] == "compacted" for s in p["segments"])
                                             for p in expected)
        counts["inventories"] += 1
    return dict(versions=7, commitPresenceMasks=len(masks), compactedPresenceMasks=16,
                checkpointRoots=[None, 2], **counts)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--smoke", action="store_true")
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    try:
        with Worker(FORMAL / ".lake/build/bin/delta-state") as lean:
            report = run(lean, not args.smoke)
    except SearchMismatch as error:
        directory = FORMAL / ".harness-failures"
        directory.mkdir(exist_ok=True)
        (directory / "replay-partition-difference.json").write_text(str(error) + "\n")
        raise
    print(json.dumps(report, indent=2))
    if args.report:
        args.report.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
