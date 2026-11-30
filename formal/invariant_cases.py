"""Protocol-derived invariants exercised through the independent Lean oracle.

Cases change replay partitioning and optional representations, not their expected semantics.
Checkpoint/CRC records are explicit fixtures that Lean validates against the commit history.
No implementation code is used to choose the expected state.
"""

import copy
import itertools

import harness


def checkpoint(version, rows, v2):
    """Represent the same explicit reconciled records using either checkpoint specification."""
    value = {"version": version, "spec": "v1", "parts": [copy.deepcopy(rows)]}
    if v2:
        value.update({"spec": "v2", "format": "json", "metadataVersions": [version],
            "parts": [[row for row in rows if "add" not in row and "remove" not in row]],
            "sidecars": [[row for row in rows if "add" in row or "remove" in row]]})
    return value


def checksum(version, rows, mask):
    """Serialize selected optional CRC fields from independently validated fixture records."""
    added = [row["add"] for row in rows if "add" in row]
    contents = {"numFiles": len(added), "tableSizeBytes": sum(row["size"] for row in added),
        "numProtocol": 1, "numMetadata": 1,
        "protocol": next(row["protocol"] for row in rows if "protocol" in row),
        "metadata": next(row["metaData"] for row in rows if "metaData" in row)}
    for bit, field, action in ((0, "allFiles", "add"), (1, "setTransactions", "txn"),
                                (2, "domainMetadata", "domainMetadata")):
        if mask & (1 << bit):
            contents[field] = [row[action] for row in rows if action in row]
    return {"version": version, "contents": copy.deepcopy(contents)}


def dv_offset_cases():
    """Exercise absent/zero/nonzero offsets as distinct protocol reconstruction identities.

    DV Derived Fields omits the @ suffix exactly when offset is absent. The default physical
    byte offset does not erase this identity distinction. These are log-metadata tests; no DV
    blob is decoded and no claim about physical bitmap equivalence is made.
    """
    for (before, after), form, crc, reverse in itertools.product(
            itertools.permutations((None, 0, 16), 2), ("json", "v1", "v2"),
            ("none", "partial", "full"), (False, True)):
        first = harness.creation()
        if form == "v2":
            for features in ("readerFeatures", "writerFeatures"):
                first[0]["protocol"][features].append("v2Checkpoint")

        def added(offset):
            descriptor = harness.descriptor(1)
            if offset is None:
                descriptor.pop("offset")
            else:
                descriptor["offset"] = offset
            return harness.add_file("a.parquet", 1, descriptor)

        def removed(row):
            value = harness.remove_file(row["add"])
            value["remove"].update({"extendedFileMetadata": True,
                                     "size": row["add"]["size"], "partitionValues": {}})
            return value

        old, new = added(before), added(after)
        write = {"commitInfo": {"operation": "WRITE"}}
        history = [first, [old, write], [removed(old), new, write], [removed(new), old, write]]
        rows = first + [old]
        if reverse:
            history = [list(reversed(commit)) for commit in history]
            rows = list(reversed(rows))
        storage = {"commitVersions": [0, 1, 2, 3] if form == "json" else [1, 2, 3],
                   "checkpoints": [] if form == "json" else [checkpoint(1, rows, form == "v2")],
                   "checksums": [] if crc == "none" else [checksum(1, rows, 7 if crc == "full" else 0)]}
        loads = [{"targetVersion": target, "baseVersion": base, "crcReplay": policy}
                 for target, base in ((2, None), (3, None), (2, 1), (3, 1), (3, 2))
                 for policy in (False, True)]
        yield f"dv-offset-{before}-to-{after}-{form}-{crc}-reverse{int(reverse)}", {
            "commits": history, "layout": "json", "storage": storage, "loads": loads}


def provenance_cases():
    """Arbitrary provenance must not alter file/metadata reconciliation.

    Commit Provenance Information permits arbitrary valid JSON. These tables do not enable
    in-commit timestamps or catalog management, so neither feature adds provenance obligations.
    Both normal and CRC-assisted replay must still observe the same table state.
    """
    values = [("write", {"operation": "WRITE"}), ("custom", {"operation": "OTHER"}),
        ("number", {"operation": 3}), ("object", {"operation": {"name": "custom"}}),
        ("array", {"operation": ["custom"]}), ("boolean", {"operation": False}),
        ("null", {"operation": None}), ("extension", {"custom": {"steps": [1, 2]}}),
        ("timestamp-string", {"inCommitTimestamp": "custom provenance"}),
        ("timestamp-object", {"inCommitTimestamp": {"custom": True}})]
    for form, (name, provenance), file_action in itertools.product(
            ("json", "v1", "v2"), values, (False, True)):
        first = harness.creation()
        if form == "v2":
            for field in ("readerFeatures", "writerFeatures"):
                first[0]["protocol"][field].append("v2Checkpoint")
        added = harness.add_file("a.parquet", 1)
        rows = first + [added]
        changed = harness.add_file("b.parquet", 2) if file_action else copy.deepcopy(first[1])
        if not file_action:
            changed["metaData"]["description"] = "updated"
        history = [first, [added, {"commitInfo": {"operation": "WRITE"}}],
                   [changed, {"commitInfo": copy.deepcopy(provenance)}]]
        storage = {"commitVersions": [0, 1], "checkpoints": [],
                   "checksums": [checksum(1, rows, 7)]}
        if form != "json":
            storage["checkpoints"] = [checkpoint(1, rows, form == "v2")]
        loads = [{"id": "cold", "targetVersion": 2, "crcReplay": False}]
        loads += [{"id": f"from-{base}-budget-{policy}", "baseId": base,
                   "targetVersion": 2, "crcReplay": policy}
                  for base in ("base", "base-crc") for policy in (False, 0, 1, True)]
        yield f"provenance-{form}-{name}-files-{int(file_action)}", {
            "commits": history, "layout": "json", "timeline": [
                {"publishedThrough": 1, "storage": storage, "loads": [
                    {"id": "base", "targetVersion": 1, "crcReplay": False},
                    {"id": "base-crc", "targetVersion": 1, "crcReplay": True}]},
                {"publishedThrough": 2, "storage": {**copy.deepcopy(storage),
                    "commitVersions": [0, 1, 2]}, "loads": loads}]}


def replay_fixture(v2, removal_sizes):
    """Explicit latest-wins, domain resurrection, and distinct-file replacement history."""
    first = harness.creation()
    if v2:
        for field in ("readerFeatures", "writerFeatures"):
            first[0]["protocol"][field].append("v2Checkpoint")
    a, b, c, d, e = [harness.add_file(f"{name}.parquet", index)
                     for index, name in enumerate("abcde", 1)]
    remove_a, remove_b = harness.remove_file(a["add"]), harness.remove_file(b["add"])
    if removal_sizes:
        for removed, added in ((remove_a, a), (remove_b, b)):
            removed["remove"].update({"size": added["add"]["size"],
                "partitionValues": {}, "extendedFileMetadata": True})
    a10, a3, a_minus1 = [{"txn": {"appId": "alpha", "version": version}}
                        for version in (10, 3, -1)]
    b20, b4 = [{"txn": {"appId": "beta", "version": version}} for version in (20, 4)]
    initial, updated, restored = [{"domainMetadata": {"domain": "example.settings",
        "configuration": value, "removed": False}} for value in ("initial", "updated", "restored")]
    removed = {"domainMetadata": {**updated["domainMetadata"], "removed": True}}
    other = {"domainMetadata": {"domain": "example.other", "configuration": "untouched",
                                "removed": False}}
    other_removed = {"domainMetadata": {**other["domainMetadata"], "removed": True}}
    metadata2, metadata3 = copy.deepcopy(first[1]), copy.deepcopy(first[1])
    metadata2["metaData"]["name"] = "version two"
    metadata3["metaData"]["description"] = "version three"
    history = [first + [a10, b20, initial, other], [a, b, a3, updated],
        [remove_a, c, b4, removed, metadata2], [remove_b, d, a_minus1, restored, metadata3],
        [], [e, other_removed]]
    for version in (1, 2, 3, 5):
        history[version].append({"commitInfo": {"operation": "WRITE"}})
    records = [first + [a10, b20, initial, other],
        first + [a, b, a3, b20, updated, other],
        [first[0], metadata2, remove_a, b, c, a3, b4, other],
        [first[0], metadata3, remove_a, remove_b, c, d, a_minus1, b4, restored, other],
        [first[0], metadata3, remove_a, remove_b, c, d, a_minus1, b4, restored, other],
        [first[0], metadata3, remove_a, remove_b, c, d, e, a_minus1, b4, restored]]
    return history, records


def replay_partition_cases():
    """Splitting replay, adding optional artifacts, and valid cleanup preserve table state.

    Action Reconciliation requires the latest transaction value even when it decreases and
    suppresses removed domains until a later restoration. Checkpoints represent that same
    state; CRC optional fields cannot change it. Cleanup retains its covering checkpoint and
    anchor JSON, as required by Metadata Cleanup. Missing Remove sizes are protocol-permitted.
    """
    forms = (("json", False), ("v1", False), ("v1", True), ("v2", False), ("v2", True))
    for (form, cleanup), mask, sizes, delayed in itertools.product(
            forms, (0, 1, 2, 4, 7), (False, True), (False, True)):
        history, records = replay_fixture(form == "v2", sizes)
        checkpoints, checksums, stages, floor = [], [], [], 0
        for version in range(len(history)):
            if version in ((2, 4) if delayed else (1, 3)):
                root = version - int(delayed)
                checksums.append(checksum(root, records[root], mask))
            if form != "json" and version in (3, 5):
                root = version - 1
                checkpoints.append(checkpoint(root, records[root], form == "v2"))
                if cleanup:
                    floor = root
            loads = [{"id": f"seed-{version}", "targetVersion": version, "crcReplay": False}]
            for base in range(version):
                for policy in (False, 0, 1, 2, True):
                    loads.append({"id": f"at-{version}-from-{base}-budget-{policy}",
                        "baseId": f"seed-{base}", "targetVersion": version, "crcReplay": policy})
            for policy in (False, True):
                base = "seed-0" if version == 0 else f"chain-{version - 1}-{policy}"
                loads.append({"id": f"chain-{version}-{policy}", "baseId": base,
                              "crcReplay": policy})
            # Retain CRC source JSON for independent artifact validation; prune other old logs.
            stored = sorted(set(range(floor, version + 1)) |
                            {crc["version"] for crc in checksums})
            stages.append({"publishedThrough": version, "storage": {
                "commitVersions": stored,
                "checkpoints": copy.deepcopy(checkpoints), "checksums": copy.deepcopy(checksums)},
                "loads": loads})
        yield (f"replay-partition-{form}-cleanup-{int(cleanup)}-fields-{mask}"
               f"-remove-sizes-{int(sizes)}-delayed-{int(delayed)}"), {
                   "commits": history, "layout": "json", "timeline": stages}


def cases():
    """Exercise independently stated protocol invariants over provenance and replay roots."""
    yield from provenance_cases()
    yield from replay_partition_cases()
