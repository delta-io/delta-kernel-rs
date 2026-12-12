#!/usr/bin/env python3
"""Search bounded protocol histories and client schedules using the existing Lean oracle."""

import argparse
from collections import Counter
import copy
import itertools
import json
from pathlib import Path
import re
import subprocess
import sys

import harness
import invariant_cases
import migration_cases
import reader_cases

SHORT_FORMS = ("json", "json-crc-partial", "json-crc-complete", "v1-crc", "v2-crc")


def short_histories(depth):
    """Enumerate every length-depth word over the enabled one-file/transaction/domain alphabet.

    The fixed prefix creates a table and adds one immutable file. A live file may be refreshed or
    removed; an absent file may be restored with its original contents. Five independent choices
    are always enabled: empty, txn=0, txn=1, domain=set, and domain=remove. This tracks only action
    eligibility, never an expected snapshot. Lean computes every expected observation.
    """
    original = harness.add_file("a.parquet", 1)
    refreshed = copy.deepcopy(original)
    refreshed["add"]["dataChange"] = False
    refreshed["add"]["stats"] = json.dumps({"numRecords": 10, "minValues": {"id": 0},
        "maxValues": {"id": 0}, "nullCount": {"id": 0}})
    domain = {"domainMetadata": {"domain": "example.settings", "configuration": "set",
                                 "removed": False}}
    fixed = [("empty", []), ("txn-zero", [{"txn": {"appId": "writer", "version": 0}}]),
             ("txn-one", [{"txn": {"appId": "writer", "version": 1}}]),
             ("domain-set", [domain]),
             ("domain-remove", [{"domainMetadata": {**domain["domainMetadata"], "removed": True}}])]

    def visit(words, commits, live):
        if len(words) == depth:
            yield words, commits
            return
        choices = [(name, actions, live) for name, actions in fixed]
        choices += ([("refresh", [refreshed], True),
                     ("remove", [harness.remove_file(original["add"])], False)] if live else
                    [("restore", [original], True)])
        for name, actions, next_live in choices:
            # Commit provenance is arbitrary JSON in the protocol. It does not restrict which
            # legal actions can occur or change their latest-reference reconciliation semantics.
            rows = copy.deepcopy(actions) + [{"commitInfo": {"operation": "WRITE"}}]
            yield from visit(words + [name], commits + [rows], next_live)

    yield from visit([], [], True)


def short_cases(depth, forms=SHORT_FORMS):
    """Cross all bounded words with independent replay roots and CRC policies."""
    for words, suffix in short_histories(depth):
        for form in forms:
            first = harness.creation()
            if form == "v2-crc":
                for features in ("readerFeatures", "writerFeatures"):
                    first[0]["protocol"][features].append("v2Checkpoint")
            added = harness.add_file("a.parquet", 1)
            history = [first, [added, {"commitInfo": {"operation": "WRITE"}}], *suffix]
            storage = {"commitVersions": list(range(len(history))),
                       "checkpoints": [], "checksums": []}
            if form in ("v1-crc", "v2-crc"):
                storage["commitVersions"].remove(0)
                checkpoint = {"version": 1, "spec": "v1", "parts": [first + [added]]}
                if form == "v2-crc":
                    checkpoint.update({"spec": "v2", "format": "json", "metadataVersions": [1],
                                       "parts": [first], "sidecars": [[added]]})
                storage["checkpoints"] = [checkpoint]
            if form != "json":
                # The prefix is explicit, not produced by another reconciliation implementation.
                contents = {"numFiles": 1, "tableSizeBytes": added["add"]["size"],
                    "numProtocol": 1, "numMetadata": 1,
                    "protocol": first[0]["protocol"], "metadata": first[1]["metaData"]}
                if form != "json-crc-partial":
                    contents.update({"allFiles": [added["add"]], "setTransactions": [],
                                     "domainMetadata": []})
                storage["checksums"] = [{"version": 1, "contents": contents}]
            loads = [{"targetVersion": len(history) - 1, "baseVersion": base, "crcReplay": policy}
                     for base in (None, 1) for policy in (False, 0, 1, True)]
            yield "short-" + "-".join(words) + "-" + form, {
                "commits": history, "layout": "json", "storage": storage, "loads": loads}


def logical_histories(depth):
    """Enumerate two physical paths, each absent or live with one of three DV identities.

    Every change of a live path's logical identity removes its prior identity in the same
    commit. Physical file metadata stays fixed. Refresh provenance deliberately triggers optional
    CRC fallback so the known WRITE refresh overcount does not obscure file reconciliation.
    The tuple tracks enabled transitions only; Lean still computes the expected state.
    """
    files = [[harness.add_file(path, marker, None if dv == 0 else harness.descriptor(dv))
              for dv in range(3)] for path, marker in (("a.parquet", 1), ("b.parquet", 2))]

    def change(index, before, after):
        rows = [] if before == -1 else [harness.remove_file(files[index][before]["add"])]
        for row in rows:
            # Complete optional removal metadata allows net accounting on ordinary DV changes.
            row["remove"].update({"size": 101 + index, "partitionValues": {},
                                  "extendedFileMetadata": True})
        if after != -1:
            rows += [copy.deepcopy(files[index][after])]
        return rows

    def refresh(index, identity):
        row = copy.deepcopy(files[index][identity])
        row["add"].update({"dataChange": False, "tags": {"refreshed": "true"}})
        return row

    def visit(words, commits, identities):
        if len(words) == depth:
            yield words, commits
            return
        choices = [("empty", [], identities, "WRITE")]
        for index, before in enumerate(identities):
            name = "ab"[index]
            if before != -1:
                choices.append((name + "-refresh", [refresh(index, before)], identities,
                                "ANALYZE STATS"))
            for after in range(-1, 3):
                if after == before:
                    continue
                updated = tuple(after if slot == index else value
                                for slot, value in enumerate(identities))
                choices.append((f"{name}-{before}-to-{after}", change(index, before, after),
                                updated, "WRITE"))
        if -1 not in identities:
            swapped = tuple((identity + 1) % 3 for identity in identities)
            choices += [("pair-dv", sum((change(i, before, after)
                        for i, (before, after) in enumerate(zip(identities, swapped))), []),
                        swapped, "WRITE"),
                        ("pair-refresh", [refresh(i, value)
                         for i, value in enumerate(identities)], identities, "ANALYZE STATS")]
        for name, rows, updated, operation in choices:
            rows = copy.deepcopy(rows) + [{"commitInfo": {"operation": operation}}]
            yield from visit(words + [name], commits + [rows], updated)

    yield from visit([], [], (0, 1))


def logical_cases(depth):
    """Cross two-file/DV histories with independent JSON, V1, and V2-sidecar replay roots."""
    for words, suffix in logical_histories(depth):
        for form in ("json", "v1", "v2"):
            first = harness.creation()
            if form == "v2":
                for field in ("readerFeatures", "writerFeatures"):
                    first[0]["protocol"][field].append("v2Checkpoint")
            added = [harness.add_file("a.parquet", 1),
                     harness.add_file("b.parquet", 2, harness.descriptor(1))]
            history = [first, added + [{"commitInfo": {"operation": "WRITE"}}], *suffix]
            crc = {"version": 1, "contents": {"numFiles": 2, "tableSizeBytes": 203,
                "numProtocol": 1, "numMetadata": 1, "protocol": first[0]["protocol"],
                "metadata": first[1]["metaData"], "allFiles": [row["add"] for row in added],
                "setTransactions": [], "domainMetadata": []}}
            storage = {"commitVersions": list(range(len(history))),
                       "checkpoints": [], "checksums": [crc]}
            if form != "json":
                storage["commitVersions"].remove(0)
                checkpoint = {"version": 1, "spec": "v1", "parts": [first + added]}
                if form == "v2":
                    checkpoint.update({"spec": "v2", "format": "parquet",
                        "metadataVersions": [1], "parts": [first], "sidecars": [added]})
                storage["checkpoints"] = [checkpoint]
            loads = [{"targetVersion": len(history) - 1, "baseVersion": base, "crcReplay": policy}
                     for base in (None, 1) for policy in (False, 0, 1, True)]
            yield "logical-" + "-".join(words) + "-" + form, {
                "commits": history, "storage": storage, "loads": loads, "layout": "json"}


def declarative_cases(depth):
    """Check protocol reconciliation through metadata plans, paired with imperative controls.

    This changes only the Rust observation path. Expected state remains supplied by Lean. CRCs
    without allFiles and absent CRCs also exercise the physical checkpoint/commit plan sources.
    """
    for name, fixture in logical_cases(depth):
        for checksum_mode in ("none", "partial", "full"):
            request = copy.deepcopy(fixture)
            checksums = request["storage"]["checksums"]
            if checksum_mode == "none":
                checksums.clear()
            elif checksum_mode == "partial":
                del checksums[0]["contents"]["allFiles"]
            if depth == 0 and not name.endswith("-json"):
                # The pre-cleanup same-version handle contract has a separate diagnostic.
                request["loads"] = [query for query in request["loads"]
                                    if query["baseVersion"] is None]
            for enabled in (False, True):
                mode = "planned" if enabled else "imperative"
                yield f"declarative-{name}-crc-{checksum_mode}-{mode}", {
                    **copy.deepcopy(request), "declarative": enabled}


def checksum_writer_cases():
    """Check emitted CRCs and fresh reads across provenance, replay policy, and writer roots."""
    for name, fixture in short_cases(1):
        forms = [fixture]
        if name.endswith(("v1-crc", "v2-crc")):
            without_crc = copy.deepcopy(fixture)
            without_crc["storage"]["checksums"] = []
            forms.append(without_crc)
        for root, source in enumerate(forms):
            for operation in ("WRITE", "OPTIMIZE", "ANALYZE STATS", "OTHER"):
                for policy in (False, True):
                    for cached in (False, True):
                        request = copy.deepcopy(source)
                        request["commits"][-1][-1]["commitInfo"]["operation"] = operation
                        loads = [{"id": "control", "targetVersion": 2, "crcReplay": False}]
                        if cached:
                            loads += [{"id": "base", "targetVersion": 1}]
                        loads += [{"id": "write", "targetVersion": 2, "crcReplay": policy,
                                   "writeChecksum": True,
                                   **({"baseId": "base"} if cached else {})},
                                  {"id": "reload", "targetVersion": 2, "crcReplay": False}]
                        request["timeline"] = [{"publishedThrough": 2,
                                                "storage": request.pop("storage"), "loads": loads}]
                        request.pop("loads")
                        yield (f"writer-{name}-root-{root}-{operation.replace(' ', '-')}"
                               f"-replay-{policy}-cached-{cached}"), request


def permutation_cases():
    """Reorder atomic two-path DV changes across a checkpoint containing prior tombstones."""
    old = [harness.add_file("a.parquet", 1),
           harness.add_file("b.parquet", 2, harness.descriptor(1))]
    new = [harness.add_file("a.parquet", 1, harness.descriptor(2)),
           harness.add_file("b.parquet", 2)]

    def removes(files):
        rows = [harness.remove_file(file["add"]) for file in files]
        for row, file in zip(rows, files):
            row["remove"].update({"size": file["add"]["size"], "partitionValues": {},
                                  "extendedFileMetadata": True})
        return rows

    prior_removes, latest_removes = removes(old), removes(new)
    write = {"commitInfo": {"operation": "WRITE"}}
    for form in ("json", "v1", "v2"):
        first = harness.creation()
        if form == "v2":
            for field in ("readerFeatures", "writerFeatures"):
                first[0]["protocol"][field].append("v2Checkpoint")
        checkpoint = {"version": 2, "spec": "v1", "parts": [first + prior_removes + new]}
        if form == "v2":
            checkpoint.update({"spec": "v2", "format": "parquet", "metadataVersions": [2],
                "parts": [first], "sidecars": [prior_removes, new]})
        crc = {"version": 2, "contents": {"numFiles": 2, "tableSizeBytes": 203,
            "numProtocol": 1, "numMetadata": 1, "protocol": first[0]["protocol"],
            "metadata": first[1]["metaData"], "allFiles": [row["add"] for row in new],
            "setTransactions": [], "domainMetadata": []}}
        for reverse in (False, True):
            middle = prior_removes + new
            if reverse:
                middle = list(reversed(middle))
            for order, latest in enumerate(itertools.permutations(latest_removes + old)):
                history = [first, old + [write], middle + [write], list(latest) + [write]]
                storage = {"commitVersions": [0, 1, 2, 3] if form == "json" else [2, 3],
                           "checkpoints": [] if form == "json" else [checkpoint],
                           "checksums": [crc]}
                loads = [{"targetVersion": 3, "baseVersion": base, "crcReplay": policy}
                         for base in (None, 2) for policy in (False, 0, 1, True)]
                yield f"permutation-{form}-reverse-{reverse}-order-{order}", {
                    "commits": history, "storage": storage, "loads": loads, "layout": "json"}


def catalog_cases(versions):
    """Enumerate publication bounds, retained bases, targets, tail reuse, and checkpoint policy.

    Each update has a cold control using complete catalog references. The update can use complete
    references or just the newly ratified suffix already known to complement its cached prefix.
    Physical publication may be ahead of a stale catalog response, as the protocol explicitly
    requires readers to ignore those later files.
    """
    history = harness.catalog_history(versions)
    for version in range(1, versions):
        history[version] += [{"txn": {"appId": "writer", "version": versions - version}},
            {"domainMetadata": {"domain": "example.settings", "configuration": str(version),
                                "removed": version % 3 == 2}}]
    for base in range(versions):
        for before in range(base + 1):
            initial = {"id": "base", "targetVersion": base, "maxCatalogVersion": base,
                       "logTail": harness.staged_tail(range(before + 1, base + 1))}
            for bound in range(base, versions):
                for after in range(before, versions):
                    complete = harness.staged_tail(range(after + 1, bound + 1))
                    novel = harness.staged_tail(range(max(after, base) + 1, bound + 1))
                    for target in [*range(bound + 1), None]:
                        for tail_name, tail in (("complete", complete), ("novel", novel)):
                            for skip in (False, True):
                                if target is not None and target < base and (
                                        tail_name != "complete" or skip):
                                    continue
                                cold = {"id": "cold", "targetVersion": target,
                                        "maxCatalogVersion": bound, "logTail": complete}
                                update = {**cold, "id": "update", "baseId": "base",
                                          "logTail": tail, "skipCheckpoints": skip}
                                # builder_from is documented to update to a newer version.
                                # Historical reads remain cold controls, outside that API route.
                                loads = ([cold, update] if target is None or target >= base
                                         else [cold])
                                second = harness.catalog_stage(after, max(after, bound),
                                                               loads, latest=bound)
                                # Only commits through the catalog bound are authoritative.
                                second["storage"]["catalog"]["ratifiedVersions"] = list(
                                    range(after + 1, bound + 1))
                                name = (f"catalog-base-{base}-pub-{before}-{after}-bound-{bound}"
                                        f"-target-{target}-{tail_name}-skip-{int(skip)}")
                                yield name, {"commits": history, "layout": "json",
                                    "readerOnly": True, "timeline": [
                                        harness.catalog_stage(before, base, [initial]), second]}


def catalog_artifact_fixture(v2):
    """Add catalog authority to explicit, independently checked DV/transaction/domain fixtures."""
    history, records = copy.deepcopy(harness.incremental_fixture(v2))
    physical = {}
    for rows in history:
        for row in rows:
            if "add" in row:
                added = row["add"]
                original = physical.setdefault(added["path"], copy.deepcopy(added))
                for field in ("size", "modificationTime", "partitionValues"):
                    added[field] = copy.deepcopy(original[field])
    for rows in [*history, *records]:
        for row in rows:
            if "protocol" in row:
                for field in ("readerFeatures", "writerFeatures"):
                    if "catalogManaged" not in row["protocol"][field]:
                        row["protocol"][field].append("catalogManaged")
                if "inCommitTimestamp" not in row["protocol"]["writerFeatures"]:
                    row["protocol"]["writerFeatures"].append("inCommitTimestamp")
            if "metaData" in row:
                row["metaData"]["configuration"]["delta.enableInCommitTimestamps"] = "true"
    history = [[{"commitInfo": {"operation": "WRITE", "inCommitTimestamp": 1000 + version,
                "txnId": f"00000000-0000-0000-0000-{version:012}"}},
                *[row for row in rows if "commitInfo" not in row]]
               for version, rows in enumerate(history)]
    return history, records


def catalog_artifact_cases():
    """Cross delayed checkpoints and published/unpublished CRCs with catalog publication."""
    for form in ("v1", "v2"):
        history, records = catalog_artifact_fixture(form == "v2")
        for base in (1, 3, 6):
            for before in (0, base):
                for bound in (base, 8):
                    for after in sorted({before, (before + bound) // 2, bound}):
                        for crc_version in sorted({0, base, bound}):
                            for complete_crc in (False, True):
                                rows = records[crc_version]
                                live = [row["add"] for row in rows if "add" in row]
                                contents = {"numFiles": len(live),
                                    "tableSizeBytes": sum(file["size"] for file in live),
                                    "numProtocol": 1, "numMetadata": 1,
                                    "inCommitTimestampOpt": 1000 + crc_version,
                                    "protocol": next(row["protocol"] for row in rows
                                                     if "protocol" in row),
                                    "metadata": next(row["metaData"] for row in rows
                                                     if "metaData" in row)}
                                if complete_crc:
                                    for field, action in (("allFiles", "add"),
                                            ("setTransactions", "txn"),
                                            ("domainMetadata", "domainMetadata")):
                                        contents[field] = [row[action] for row in rows
                                                           if action in row]
                                crc = {"version": crc_version, "contents": contents}
                                for delayed in (False, True):
                                    if not delayed and crc_version > base:
                                        continue
                                    initial = {"id": "base", "maxCatalogVersion": base,
                                        "logTail": harness.staged_tail(range(before + 1, base + 1))}
                                    first = harness.catalog_stage(before, base, [initial])
                                    if not delayed:
                                        first["storage"]["checksums"] = [crc]
                                    loads = []
                                    for policy in (False, 0, 1, 2, True):
                                        for cached in (False, True):
                                            query = {"id": f"load-{policy}-{cached}",
                                                "maxCatalogVersion": bound, "crcReplay": policy,
                                                "logTail": harness.staged_tail(
                                                    range(after + 1, bound + 1))}
                                            if cached:
                                                query["baseId"] = "base"
                                            loads.append(query)
                                    second = harness.catalog_stage(after, bound, loads)
                                    second["storage"]["checksums"] = [crc]
                                    checkpoint = {"version": after, "spec": "v1",
                                                  "parts": [records[after]]}
                                    if form == "v2":
                                        checkpoint.update({"spec": "v2", "format": "parquet",
                                            "metadataVersions": [after],
                                            "parts": [[row for row in records[after]
                                                if "add" not in row and "remove" not in row]],
                                            "sidecars": [[row for row in records[after]
                                                          if "add" in row or "remove" in row]]})
                                    second["storage"]["checkpoints"] = [checkpoint]
                                    name = (f"maintenance-{form}-base-{base}-pub-{before}-{after}"
                                            f"-bound-{bound}-crc-{crc_version}"
                                            f"-complete-{int(complete_crc)}-delayed-{int(delayed)}")
                                    yield name, {"commits": history, "layout": "json",
                                        "readerOnly": True, "timeline": [first, second]}


def query_comparisons(request, lean, rust):
    """Observe once, compare every query, and retain later failures after an earlier mismatch."""
    if "timeline" in request:
        references = harness.timeline_references(request, lean)
        if isinstance(references, harness.Comparison):
            yield references
            return
        actual = rust.request(request)
        stages = actual.get("stages")
        if not isinstance(stages, list) or len(stages) != len(references):
            raise harness.WorkerError(f"invalid timeline response: {actual}")
        phases = []
        for index, (stage, reference, observed) in enumerate(
                zip(request["timeline"], references, stages)):
            if observed.get("publishedThrough") != stage["publishedThrough"]:
                raise harness.WorkerError("timeline publication identity changed")
            normalized, expected, facts = reference
            phases.append((index, normalized, expected, observed, facts))
    else:
        expected = lean.request(request)
        if "error" in expected:
            yield harness.Comparison("invalid", {"lean": expected})
            return
        actual = rust.request(request)
        phases = [(None, request, expected, actual, None)]
    plan_evidence = actual.get("planExecution")
    if request.get("declarative"):
        if not isinstance(plan_evidence, dict) or (
                plan_evidence.get("executor") != "sync-reference" or any(
                    type(plan_evidence.get(field)) is not int or plan_evidence[field] < 0
                    for field in ("queries", "nodes"))):
            raise harness.WorkerError("declarative observation lacks reference-executor evidence")
    elif plan_evidence is not None:
        raise harness.WorkerError("imperative control unexpectedly executed declarative plans")
    first_comparison = True
    for stage, normalized, expected, actual, facts in phases:
        queries, wanted, observed = normalized["loads"], expected.get("loads"), actual.get("loads")
        if not isinstance(wanted, list) or not isinstance(observed, list) or not (
                len(queries) == len(wanted) == len(observed)):
            raise harness.WorkerError(f"wrong number of query observations: {actual}")
        for index, (query, reference, observation) in enumerate(zip(queries, wanted, observed)):
            result = harness.compare_checksum_write(normalized, query, observation, lean)
            if result is None:
                result = harness.compare_inventory({**normalized, "loads": [query]},
                    {"loads": [reference]}, {"loads": [observation]}, lean)
            if result.kind == "match" and normalized.get("partitionScans"):
                difference, checks = reader_cases.check_partitions(normalized,
                    {"loads": [reference]}, {"loads": [observation]})
                result.detail["partitionChecks"] = checks
                if difference:
                    result = harness.Comparison("mismatch", difference)
            if facts is not None and any(observation.get(key) != facts[index][key]
                                         for key in ("id", "baseId")):
                result = harness.Comparison("mismatch", {"path": "timeline.identity",
                    "expected": facts[index], "actual": observation})
            if result.kind != "match":
                result.detail.update({"query": index, "stage": stage, "queryInput": query})
            else:
                result.detail["checkpointLoads"] = int(
                    observation.get("checkpointVersion") is not None)
            if first_comparison and plan_evidence is not None:
                result.detail["planExecutions"] = plan_evidence["queries"]
                result.detail["planNodes"] = plan_evidence["nodes"]
            first_comparison = False
            yield result


def first_difference(expected, actual, path="snapshot"):
    """Name the first differing field so unrelated state discrepancies stay distinguishable."""
    if type(expected) is not type(actual):
        return path
    if isinstance(expected, dict):
        if set(expected) != set(actual):
            return path + ".fields"
        for field in sorted(expected):
            if expected[field] != actual[field]:
                return first_difference(expected[field], actual[field], path + "." + field)
    elif isinstance(expected, list):
        if len(expected) != len(actual):
            return path + ".length"
        for left, right in zip(expected, actual):
            if left != right:
                return first_difference(left, right, path + "[]")
    return path


def failure_signature(result):
    """Group related symptoms while retaining representative inputs for human triage."""
    actual = result.detail.get("actual", {})
    if not isinstance(actual, dict):
        actual = {}
    error = actual.get("error", {})
    reported = error.get("reportedError", error)
    description = result.detail.get("validation", {}).get("message", error.get("message", ""))
    message = re.sub(r"\d+", "#", description.split(":")[0])
    query = result.detail.get("queryInput", {})
    base, target = query.get("baseVersion"), query.get("targetVersion")
    route = "cold" if base is None else (
        "same" if base == target else "forward" if base < target else "backward")
    path = result.detail.get("path", result.kind)
    if path == "loads.snapshot":
        wanted = result.detail["expected"]["snapshot"]
        observed = actual["snapshot"]
        reader_only = "tombstones" not in observed
        path += "." + first_difference(harness.canonical_snapshot(wanted, reader_only),
                                       harness.canonical_snapshot(observed, reader_only))
    return (path, reported.get("code"), message, route)


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--families", nargs="+",
                        choices=["short", "logical", "writer", "permutation", "catalog",
                                 "maintenance", "invariants", "migrations", "declarative", "reader",
                                 "dv-offset"],
                        default=["short", "catalog", "maintenance"])
    parser.add_argument("--depth", type=int, default=3)
    parser.add_argument("--short-forms", nargs="+", choices=SHORT_FORMS, default=list(SHORT_FORMS))
    parser.add_argument("--catalog-versions", type=int, default=5)
    parser.add_argument("--batch-sizes", type=int, nargs="+", default=[1])
    parser.add_argument("--reader-profiles", nargs="+", choices=list(reader_cases.PROFILES),
                        default=list(reader_cases.PROFILES))
    parser.add_argument("--reader-forms", nargs="+", choices=reader_cases.FORMS,
                        default=list(reader_cases.FORMS))
    parser.add_argument("--limit", type=int, help="limit schedules; the summary records this bound")
    parser.add_argument("--progress-every", type=int, default=100)
    parser.add_argument("--lean-binary", type=Path,
                        default=harness.FORMAL / ".lake/build/bin/delta-state")
    parser.add_argument("--kernel-binary", type=Path)
    parser.add_argument("--failures", type=Path,
                        default=harness.FORMAL / ".harness-failures/state-space")
    args = parser.parse_args()
    if args.depth < 0 or args.catalog_versions < 1 or any(size < 1 for size in args.batch_sizes):
        parser.error("depth must be nonnegative; versions and batch sizes must be positive")
    if args.limit is not None and args.limit < 1:
        parser.error("limit must be positive")
    return args


def main():
    args = arguments()
    kernel_binary = args.kernel_binary
    if kernel_binary is None:
        metadata = json.loads(subprocess.check_output(
            ["cargo", "metadata", "--locked", "--no-deps", "--format-version", "1"],
            cwd=harness.ROOT))
        kernel_binary = Path(metadata["target_directory"]) / "debug/examples/protocol-observer"
    totals, groups = Counter(), {}
    args.failures.mkdir(parents=True, exist_ok=True)
    with harness.Worker(args.lean_binary) as lean, harness.Worker(kernel_binary) as rust:
        for family in args.families:
            cases = {"short": lambda: short_cases(args.depth, args.short_forms),
                     "logical": lambda: logical_cases(args.depth),
                     "writer": checksum_writer_cases,
                     "permutation": permutation_cases,
                     "catalog": lambda: catalog_cases(args.catalog_versions),
                     "maintenance": catalog_artifact_cases,
                     "invariants": invariant_cases.cases,
                     "migrations": migration_cases.migration_cases,
                     "declarative": lambda: declarative_cases(args.depth),
                     "reader": lambda: reader_cases.cases(
                         args.reader_profiles, args.reader_forms),
                     "dv-offset": invariant_cases.dv_offset_cases}[family]()
            for name, fixture in cases:
                if args.limit is not None and totals["schedules"] >= args.limit:
                    break
                totals["schedules"] += 1
                totals[f"{family}Schedules"] += 1
                for batch in args.batch_sizes:
                    request = {**fixture, "batchSize": batch}
                    totals["runs"] += 1
                    if "declarative" in request:
                        totals["declarativeRuns" if request["declarative"] else
                               "imperativeControlRuns"] += 1
                    try:
                        comparisons = list(query_comparisons(request, lean, rust))
                    except harness.WorkerError as error:
                        saved = harness.save_failure(args.failures, f"{name}-batch-{batch}",
                            request, harness.Comparison("worker-error", {"error": str(error)}),
                            lean, rust, shrink=False)
                        raise harness.WorkerError(f"request saved at {saved}: {error}") from error
                    for result in comparisons:
                        totals["queries"] += 1
                        totals[result.kind] += 1
                        for metric in ("planExecutions", "planNodes", "partitionChecks"):
                            if metric in result.detail:
                                totals[metric] += result.detail[metric]
                        if result.kind == "match":
                            totals["checksumLoads"] += result.detail.get("checksumLoads", 0)
                            totals["advancedChecksums"] += result.detail.get("advancedChecksums", 0)
                            totals["checkpointLoads"] += result.detail.get("checkpointLoads", 0)
                            totals["certifiedSnapshots"] += result.detail.get("certifiedSnapshots", 0)
                            continue
                        signature = failure_signature(result)
                        if signature not in groups:
                            saved = harness.save_failure(args.failures, f"{name}-batch-{batch}",
                                request, result, lean, rust, shrink=False)
                            groups[signature] = {"signature": signature, "hits": 0,
                                                 "reproducer": str(saved)}
                            print(f"New symptom: {signature}; saved {saved}",
                                  file=sys.stderr, flush=True)
                        groups[signature]["hits"] += 1
                if args.progress_every and totals["schedules"] % args.progress_every == 0:
                    print(f"Searched {totals['schedules']} schedules; {totals['queries']} queries; "
                          f"{totals['mismatch']} differences in {len(groups)} symptom groups",
                          file=sys.stderr, flush=True)
    summary = {"bounds": {"families": args.families, "depth": args.depth,
                          "shortForms": args.short_forms,
                          "catalogVersions": args.catalog_versions, "batchSizes": args.batch_sizes,
                          "readerProfiles": args.reader_profiles, "readerForms": args.reader_forms,
                          "scheduleLimit": args.limit}, "counts": dict(totals),
               "symptomGroups": list(groups.values())}
    (args.failures / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2))
    return 1 if groups else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, harness.WorkerError, subprocess.CalledProcessError) as error:
        print(f"state-space search error: {error}", file=sys.stderr)
        sys.exit(2)
