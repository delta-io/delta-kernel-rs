#!/usr/bin/env python3
"""Bounded writer-law search with explicit logical rows and an independent protocol oracle.

This tests the modeled writer obligations, not SQL/Parquet decoding or Rust write rejection.
Only accepted histories are sent to the Rust snapshot observer, with legality transport removed.
"""

import argparse
from collections import Counter
import copy
import itertools
import json
from pathlib import Path

from harness import FORMAL, Worker, add_file, compare_request, creation
from harness import descriptor, remove_file


FEATURES = ["deletionVectors", "domainMetadata", "appendOnly", "checkConstraints", "invariants"]
CLIENT = {"readerVersion": 3, "writerVersion": 7,
          "readerFeatures": ["deletionVectors"], "writerFeatures": FEATURES}
ALPHABET = ("empty", "add-a", "add-b", "refresh-a", "remove-a", "remove-b",
            "remove-a-false", "compact-a-b", "compact-b-a", "dv-change", "dv-rearrange",
            "mixed-loss", "positive-check", "append-only")
ROW_PROFILES = {
    "same": ([1, 1], [1, 1], [1, 1]),
    "multiplicity": ([1, 1], [1], [1]),
    "values": ([1, 1], [1, 2], [1]),
    "nullable": ([None, 1], [None, 1], [1]),
}


class SearchMismatch(AssertionError):
    """A replayable disagreement with its complete request and both observations."""

    def __init__(self, evidence):
        self.evidence = evidence
        super().__init__(json.dumps(evidence, indent=2))


def file_key(value):
    """Protocol logical identity; absent offsets remain distinct from an explicit zero."""
    dv = value.get("deletionVector")
    identity = None if dv is None else (
        dv["storageType"], dv["pathOrInlineDv"], dv.get("offset"))
    return value["path"], identity


def _action_key(name, value):
    if name in ("add", "remove"):
        return "file", file_key(value)
    if name == "txn":
        return "txn", value["appId"]
    if name == "domainMetadata":
        return "domain", value["domain"]
    return name,


def _constraint(name, row):
    if name == "true":
        return True
    if name == "false":
        return False
    if name == "null" or row is None:
        return None
    if name == "positive":
        return row > 0
    if name == "nonnegative":
        return row >= 0
    raise ValueError(f"constraint outside finite vocabulary: {name}")


def _rows_satisfy(constraints, rows):
    return all(_constraint(name, row) is True for row in rows for name in constraints)


def _can_write(client, protocol):
    reader, writer = protocol["minReaderVersion"], protocol["minWriterVersion"]
    rf, wf = protocol.get("readerFeatures"), protocol.get("writerFeatures")
    declared = ((rf is not None) == (reader == 3) and
                (wf is not None) == (writer == 7) and
                (reader != 3 or writer == 7) and set(rf or []) <= set(wf or []))
    return (declared and 0 < reader <= client["readerVersion"] and
            0 < writer <= client["writerVersion"] and
            set(rf or []) <= set(client["readerFeatures"]) and
            set(wf or []) <= set(client["writerFeatures"]))


def _supported(protocol, feature, introduced):
    version = protocol["minWriterVersion"]
    if version == 7:
        return feature in protocol.get("writerFeatures", [])
    return introduced <= version <= 6


def reference(request):
    """Evaluate the selected PROTOCOL.md clauses using dictionaries and row Counters.

    The dictionary is updated as one candidate version; failures retain the old dictionary.
    Constraint creation checks the old rows, including rows removed in the candidate version.
    False-marked actions must have zero net logical-row change, including duplicate counts.
    """
    spec = request["legality"]
    rows = {file_key(file): file["rows"] for file in spec["files"]}
    metadata = {item["version"]: item for item in spec["metadata"]}
    state, current_requirements, versions = {}, {}, []

    def logical(entries):
        return [row for name, value in entries.values() if name == "add"
                for row in rows[file_key(value)]]

    def finish(error=None):
        result = {"legal": error is None, "acceptedVersions": versions,
                  "version": len(versions) - 1 if versions else None, "rows": logical(state)}
        if error is not None:
            result["rejection"] = error
        return result

    for version, actions in enumerate(request["commits"]):
        actions = [(name, value) for action in actions for name, value in action.items()
                   if name != "commitInfo"]
        keys = [_action_key(name, value) for name, value in actions]
        file_paths = [[value["path"] for name, value in actions if name == kind]
                      for kind in ("add", "remove")]
        if len(set(keys)) != len(keys) or any(len(set(p)) != len(p) for p in file_paths):
            return finish({"kind": "structural", "version": version,
                           "reason": "DeltaProtocol.ModelError.conflictingActions"})
        candidate = dict(state)
        candidate.update((key, action) for key, action in zip(keys, actions))
        live_paths = [value["path"] for name, value in candidate.values() if name == "add"]
        if (("protocol",) not in candidate or ("metaData",) not in candidate or
                len(live_paths) != len(set(live_paths))):
            return finish({"kind": "structural", "version": version,
                           "reason": "DeltaProtocol.ModelError.invalidState"})
        protocol = candidate[("protocol",)][1]
        old_protocol = state.get(("protocol",), (None, None))[1]
        req = metadata[version] if any(name == "metaData" for name, _ in actions) \
            else current_requirements
        failed = []

        def require(name, valid):
            if not valid:
                failed.append(name)

        require("readsBefore", old_protocol is None or _can_write(spec["client"], old_protocol))
        require("writesAfter", _can_write(spec["client"], protocol))
        if old_protocol is not None:
            def retained(feature, names):
                return feature in names or (feature == "typeWidening" and
                    not req.get("typeWideningPropertyPresent", False) and
                    not req.get("typeChangesPresent", False))
            require("transition",
                old_protocol["minReaderVersion"] <= protocol["minReaderVersion"] and
                old_protocol["minWriterVersion"] <= protocol["minWriterVersion"] and
                all(retained(f, protocol.get(field, [])) for field in
                    ("readerFeatures", "writerFeatures") for f in old_protocol.get(field, [])))
        require("metadataSupported",
            (not req.get("checks") or _supported(protocol, "checkConstraints", 3)) and
            (not req.get("invariants") or _supported(protocol, "invariants", 2)))
        require("appendOnly", not (req.get("appendOnly", False) and
            _supported(protocol, "appendOnly", 2)) or not any(
                name == "remove" and value["dataChange"] for name, value in actions))
        domains = [value["domain"] for name, value in actions if name == "domainMetadata"]
        require("domainFeature", not domains or (protocol["minWriterVersion"] == 7 and
            "domainMetadata" in protocol.get("writerFeatures", [])))
        require("domainAuthority", all(not d.startswith("delta.") or
            d in (spec.get("authority") or []) for d in domains))
        checks, invariants = req.get("checks", []), req.get("invariants", [])
        require("existingChecks", _rows_satisfy(checks, logical(state)))
        require("addedRows", all(_rows_satisfy(checks, rows[file_key(value)])
            for name, value in actions if name == "add"))
        inserted = next(item["rows"] for item in spec["insertions"] if item["version"] == version)
        require("insertedRows", _rows_satisfy(invariants, inserted))
        unchanged = dict(state)
        for name, value in actions:
            if name not in ("add", "remove") or not value["dataChange"]:
                unchanged[_action_key(name, value)] = name, value
        require("dataUnchanged", Counter(logical(unchanged)) == Counter(logical(state)))
        if failed:
            return finish({"kind": "writer", "version": version, "obligations": failed})
        state, current_requirements = candidate, req
        versions.append({"version": version, "rows": logical(state)})
    return finish()


def normalized(result):
    """Row order is immaterial; retain multiplicities, version, and all rejection obligations."""
    result = copy.deepcopy(result)
    for observation in [result, *result.get("acceptedVersions", [])]:
        observation["rows"] = dict(Counter(json.dumps(r) for r in observation["rows"]))
    return result


def with_insertions(request):
    """Supply insertion meanings for these fixtures' declared write intents.

    Refreshes/rearrangements insert nothing. A true DV replacement deletes existing rows;
    a true Add of a new physical path inserts its rows, even if values occur in other files.
    This fixture interpretation is separate from the protocol checker, and is not a general
    way to recover write provenance from an arbitrary log.
    """
    rows = {file_key(file): file["rows"] for file in request["legality"]["files"]}
    live, insertions = {}, []
    for version, actions in enumerate(request["commits"]):
        inserted = []
        for action in actions:
            if "add" not in action or not action["add"]["dataChange"]:
                continue
            value = action["add"]
            key = file_key(value)
            if key in live:
                continue
            contents = rows[key]
            previous = [row for old in live if old[0] == key[0] for row in rows[old]]
            if key[1] is not None and previous:
                inserted.extend((Counter(contents) - Counter(previous)).elements())
            else:
                inserted.extend(contents)
        insertions.append({"version": version, "rows": inserted})
        for action in actions:
            if "remove" in action:
                live.pop(file_key(action["remove"]), None)
        for action in actions:
            if "add" in action:
                live[file_key(action["add"])] = True
    request["legality"]["insertions"] = insertions
    return request


def fixture(word=(), profile="same"):
    a_rows, b_rows, dv_rows = ROW_PROFILES[profile]
    prefix = creation()
    prefix[0]["protocol"]["writerFeatures"] = list(FEATURES)
    files = [add_file("a.parquet"), add_file("b.parquet"),
             add_file("a.parquet", dv=descriptor(1))]
    files[2]["add"]["deletionVector"]["cardinality"] = len(a_rows) - len(dv_rows)
    # Keep physical-file metadata constant across refreshes and DV incarnations.
    for file, contents in zip(files, (a_rows, b_rows, a_rows)):
        file["add"]["stats"] = json.dumps({"numRecords": len(contents)})
    metadata = [{"version": 0}]
    commits = [prefix]
    for version, symbol in enumerate(word, 1):
        a, b, dv = copy.deepcopy(files)

        def false(action):
            next(iter(action.values()))["dataChange"] = False
            return action

        actions = {
            "empty": [], "add-a": [a], "add-b": [b], "refresh-a": [false(copy.deepcopy(a))],
            "remove-a": [remove_file(a["add"])], "remove-b": [remove_file(b["add"])],
            "remove-a-false": [false(remove_file(a["add"]))],
            "compact-a-b": [false(remove_file(a["add"])), false(copy.deepcopy(b))],
            "compact-b-a": [false(remove_file(b["add"])), false(copy.deepcopy(a))],
            "dv-change": [remove_file(a["add"]), dv],
            "dv-rearrange": [false(remove_file(a["add"])), false(copy.deepcopy(dv))],
            "mixed-loss": [false(remove_file(a["add"])), b],
        }
        if symbol in ("positive-check", "append-only"):
            payload = copy.deepcopy(prefix[1]["metaData"])
            payload["name"] = f"metadata-{version}"
            item = {"version": version}
            if symbol == "positive-check":
                item["checks"] = ["positive"]
                payload["configuration"]["delta.constraints.positive"] = "id > 0"
            else:
                item["appendOnly"] = True
                payload["configuration"]["delta.appendOnly"] = "true"
            metadata.append(item)
            commits.append([{"metaData": payload}])
        else:
            commits.append(actions[symbol])
    meanings = [{**copy.deepcopy(file["add"]), "rows": contents}
                for file, contents in zip(files, (a_rows, b_rows, dv_rows))]
    return with_insertions({"commits": commits, "legality": {
        "client": copy.deepcopy(CLIENT), "metadata": metadata, "files": meanings}})


def bounded_cases(depth):
    for profile in ROW_PROFILES:
        for length in range(depth + 1):
            for word in itertools.product(ALPHABET, repeat=length):
                yield f"{profile}/{'/'.join(word) or 'creation'}", fixture(word, profile)


def _curated_cases():
    """Interactions not supplied by the bounded file/metadata alphabet."""
    for name in ("true", "false", "null", "positive", "nonnegative"):
        for row in (None, -1, 0, 1):
            for kind in ("checks", "invariants"):
                request = fixture(("add-a",))
                request["legality"]["files"][0]["rows"] = [row]
                request["legality"]["metadata"][0][kind] = [name]
                yield f"{kind}/{name}/{row}", request
    # CHECK creation checks old data even if this same commit removes the invalid rows.
    request = fixture(("add-a", "positive-check"), "nullable")
    request["commits"][2].append(remove_file(request["commits"][1][0]["add"]))
    yield "check-creation-removes-invalid-old-rows", request
    for authority in (None, [], ["delta.clustering"], ["delta.other"]):
        for domain in ("example", "delta.clustering"):
            request = fixture()
            request["legality"]["authority"] = authority
            request["commits"].append([{"domainMetadata": {
                "domain": domain, "configuration": "{}", "removed": True}}])
            yield f"domain/{domain}/{authority}", request
    request = fixture(("add-a",))
    request["commits"][1] *= 2
    yield "duplicate-add", request
    request = fixture(("add-a",))
    request["commits"][1].append(remove_file(request["commits"][1][0]["add"]))
    yield "same-key-add-remove", request
    for field in ("readerFeatures", "writerFeatures"):
        request = fixture(("add-a",))
        request["legality"]["client"][field] = []
        yield f"client-missing-{field}", request
    for feature in ("checkConstraints", "invariants", "domainMetadata", "appendOnly"):
        request = fixture(("add-a", "positive-check"))
        request["commits"][0][0]["protocol"]["writerFeatures"].remove(feature)
        request["legality"]["metadata"][0]["invariants"] = ["true"]
        request["commits"][2].append({"domainMetadata": {
            "domain": "example", "configuration": "{}", "removed": False}})
        yield f"missing-feature/{feature}", request
    for property_present, changes_present in itertools.product((False, True), repeat=2):
        request = fixture()
        initial = request["commits"][0][0]["protocol"]
        initial["readerFeatures"].append("typeWidening")
        initial["writerFeatures"].append("typeWidening")
        request["legality"]["client"]["readerFeatures"].append("typeWidening")
        request["legality"]["client"]["writerFeatures"].append("typeWidening")
        after = copy.deepcopy(initial)
        after["readerFeatures"].remove("typeWidening")
        after["writerFeatures"].remove("typeWidening")
        request["commits"].append([{"protocol": after}])
        request["legality"]["metadata"][0].update({
            "typeWideningPropertyPresent": property_present, "typeChangesPresent": changes_present})
        yield f"type-removal/{property_present}/{changes_present}", request
    request = fixture()
    after = copy.deepcopy(request["commits"][0][0]["protocol"])
    after["writerFeatures"].remove("appendOnly")
    request["commits"].append([{"protocol": after}])
    yield "forbidden-feature-removal", request
    request = fixture()
    request["commits"].append([{"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}])
    yield "protocol-version-decrease", request
    for operation in ("refresh-a", "add-b", "dv-change", "compact-a-b"):
        request = fixture(("add-a", "empty", operation))
        for file in request["legality"]["files"]:
            file["rows"] = [0, 0]
        metadata = copy.deepcopy(request["commits"][0][1]["metaData"])
        metadata["name"] = "new-invariant"
        request["commits"][2] = [{"metaData": metadata}]
        request["legality"]["metadata"].append({"version": 2, "invariants": ["positive"]})
        if operation == "dv-change":
            request["legality"]["files"][2]["rows"] = [0]
            request["legality"]["files"][2]["deletionVector"]["cardinality"] = 1
            request["commits"][3][1]["add"]["deletionVector"]["cardinality"] = 1
        yield f"new-invariant/{operation}", request


def curated_cases():
    """Attach explicit insertion meanings after each targeted fixture mutation."""
    for name, request in _curated_cases():
        yield name, with_insertions(request)


def run(depth, lean, kernel=None, layouts=("json",), batch_sizes=(1, 1024), progress_every=500):
    counts = Counter()
    rejected = Counter()
    for name, request in itertools.chain(bounded_cases(depth), curated_cases()):
        expected, actual = reference(request), lean.request(request)
        if "error" in actual or normalized(expected) != normalized(actual):
            raise SearchMismatch({"case": name, "request": request,
                "expected": expected, "actual": actual})
        counts["histories"] += 1
        counts["accepted" if actual["legal"] else "rejected"] += 1
        if not actual["legal"]:
            reason = actual["rejection"]
            rejected.update(reason.get("obligations", [reason["kind"]]))
        # Raw fixtures can test Rust reads. They do not exercise Rust's write validation,
        # SQL evaluator, or physical row contents. Curated semantic fixtures stay model-only.
        if kernel is not None and actual["legal"] and name.split("/")[0] in ROW_PROFILES:
            raw = {"commits": request["commits"]}
            for layout, batch in itertools.product(layouts, batch_sizes):
                observation_request = {**raw, "layout": layout, "batchSize": batch}
                comparison = compare_request(observation_request, lean, kernel)
                if comparison.kind != "match":
                    raise SearchMismatch({"case": name, "request": observation_request,
                        "comparison": comparison.__dict__})
                counts["rustReadComparisons"] += 1
                counts["rustReadPaths"] += 7 if "crc" in layout else 4
                versions = len(raw["commits"])
                if "checkpoint" in layout:
                    versions -= versions // 2
                counts["rustSnapshotComparisons"] += versions * (6 if "crc" in layout else 3) + 1
        if progress_every and counts["histories"] % progress_every == 0:
            print(json.dumps(dict(counts)), flush=True)
    return {"depth": depth, "alphabetSize": len(ALPHABET), "rowProfiles": list(ROW_PROFILES),
            **counts, "rejectionsByObligation": dict(rejected),
            "rustLayouts": list(layouts) if kernel is not None else [],
            "rustBatchSizes": list(batch_sizes) if kernel is not None else []}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--depth", type=int, default=2, choices=range(0, 5))
    parser.add_argument("--lean", type=Path, default=FORMAL / ".lake/build/bin/delta-state")
    parser.add_argument("--kernel", type=Path)
    parser.add_argument("--batch-sizes", type=int, nargs="+", default=[1, 1024])
    parser.add_argument("--layouts", nargs="+", default=["json"],
                        choices=["json", "crc", "checkpoint", "checkpoint-crc"])
    parser.add_argument("--report", type=Path)
    parser.add_argument("--failures", type=Path, default=FORMAL / ".harness-failures")
    args = parser.parse_args()
    if any(size < 1 for size in args.batch_sizes):
        parser.error("batch sizes must be positive")
    try:
        with Worker(args.lean) as lean:
            if args.kernel:
                with Worker(args.kernel) as kernel:
                    report = run(args.depth, lean, kernel, args.layouts, args.batch_sizes)
            else:
                report = run(args.depth, lean)
    except SearchMismatch as error:
        args.failures.mkdir(parents=True, exist_ok=True)
        path = args.failures / "legality-difference.json"
        path.write_text(str(error) + "\n")
        (args.failures / "legality-request.json").write_text(
            json.dumps(error.evidence["request"], indent=2) + "\n")
        raise SystemExit(f"legality mismatch; evidence saved to {path}") from error
    print(json.dumps(report, indent=2))
    if args.report:
        args.report.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
