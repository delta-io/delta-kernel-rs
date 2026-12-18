#!/usr/bin/env python3
"""Finite column-writer search derived from the pinned protocol, independently of Rust.

Explicit semantic inputs represent SQL results and actual writes. This is model checking, not
physical schema/SQL refinement or evidence that a Rust writer accepts/rejects these operations.
"""

import argparse
from collections import Counter
import copy
import itertools
import json
from pathlib import Path

from harness import FORMAL, Worker, add_file
import legality_space as base

FEATURES = ("generatedColumns", "allowColumnDefaults", "identityColumns")
LONG_MIN, LONG_MAX = -(2 ** 63), 2 ** 63 - 1


def fixture():
    request = base.fixture(("empty", "empty"))
    for feature in FEATURES:
        request["commits"][0][0]["protocol"]["writerFeatures"].append(feature)
        request["legality"]["client"]["writerFeatures"].append(feature)
    request["legality"]["columnWrites"] = {
        "metadata": [dict(version=0, **requirements())],
        "commits": [dict(version=v, rows=[], defaults=[], addedColumns=[], identities=[])
                    for v in range(3)]}
    return request


def requirements(**changes):
    value = dict(generated=[], defaults=[], variantDefaultsNull=True, identities=[])
    value.update(changes)
    return value


def set_metadata(request, version, value):
    """Attach explicit meanings to a distinct metadata action, including watermark updates."""
    columns = request["legality"]["columnWrites"]
    columns["metadata"] = [m for m in columns["metadata"] if m["version"] != version]
    columns["metadata"].append(dict(version=version, **value))
    if version:
        payload = copy.deepcopy(request["commits"][0][1]["metaData"])
        payload["name"] = f"column-metadata-{version}"
        request["commits"][version].append({"metaData": payload})
        request["legality"]["metadata"].append({"version": version})


def write_rows(request, version, values, data_change=True):
    """Fixture intent writes a fresh file; it does not recover intent from arbitrary Add actions."""
    request["legality"]["columnWrites"]["commits"][version]["rows"] = values
    if not values:
        return
    action = add_file(f"written-{version}.parquet")
    action["add"].update(dataChange=data_change, stats=json.dumps({"numRecords": len(values)}))
    request["commits"][version].append(action)
    request["legality"]["files"].append(dict(action["add"], rows=values))
    request["legality"]["insertions"][version]["rows"] = values if data_change else []


def _long(value):
    return LONG_MIN <= value <= LONG_MAX


def identity_allowed(before, after, write):
    """Set/arithmetical oracle: no recursive generation or Lean watermark fold is reused."""
    config = (after["start"], after["step"], after["allowExplicitInsert"])
    old_mark = before["highWaterMark"] if before else None
    new_mark = after["highWaterMark"]
    values = [c["value"] for c in write["generated"]]
    if (not after["step"] or not all(_long(v) for v in config[:2]) or
            any(not _long(v) for v in values + write["explicitValues"]) or
            any(v is not None and not _long(v) for v in (old_mark, new_mark))):
        return False
    if before and config != (before["start"], before["step"], before["allowExplicitInsert"]):
        return False
    if after["allowExplicitInsert"]:
        # The detailed sequence/freshness rules are in the protocol's disabled-explicit branch.
        return True
    if write["explicitValues"] or len(set(values)) != len(values):
        return False
    if any(c["value"] != after["start"] + c["index"] * after["step"]
           for c in write["generated"]):
        return False
    if old_mark is not None and any(
            (v <= old_mark if after["step"] > 0 else v >= old_mark) for v in values):
        return False
    all_marks = values + ([] if old_mark is None else [old_mark])
    expected = (max(all_marks) if after["step"] > 0 else min(all_marks)) if all_marks else None
    return expected == new_mark


def _evaluate(name, row):
    return {"identity": row, "null": None, "zero": 0,
            "negate": -row if row is not None else None}[name]


def _column_failures(before, after, protocol, write, old_rows):
    failures = []

    def require(name, valid):
        if not valid:
            failures.append(name)

    version = protocol["minWriterVersion"]
    features = protocol.get("writerFeatures", [])
    require("supported",
        (not after["generated"] or (4 <= version <= 6 or
            version == 7 and "generatedColumns" in features)) and
        (not after["defaults"] or (version == 7 and "allowColumnDefaults" in features)) and
        (not after["identities"] or (version == 6 or
            version == 7 and "identityColumns" in features)))
    require("generated", all(row == _evaluate(rule, row)
        for row in write["rows"] for rule in after["generated"]))
    require("defaults", all(a["written"] == (
        a["explicit"] if a["request"] == "explicit" else a["evaluated"])
        for a in write["defaults"]))
    require("newColumns", not set(write["addedColumns"]) & set(after["defaults"]))
    require("variantDefaults", after["variantDefaultsNull"])
    old = {i["name"]: i for i in before["identities"]}
    writes = {i["name"]: i for i in write["identities"]}
    require("identities", all(identity_allowed(old.get(i["name"]), i, writes[i["name"]])
        for i in after["identities"]))
    require("identityFreshness", all(i["allowExplicitInsert"] or all(
        c["value"] not in old_rows for c in writes[i["name"]]["generated"])
        for i in after["identities"]))
    return failures


def reference(request):
    """Evaluate each atomic version; a column failure retains every preceding observation."""
    columns = request["legality"]["columnWrites"]
    metadata = {m["version"]: m for m in columns["metadata"]}
    writes = {w["version"]: w for w in columns["commits"]}
    current, protocol = requirements(), None
    previous = {"legal": True, "acceptedVersions": [], "version": None, "rows": []}
    for version, actions in enumerate(request["commits"]):
        prefix = dict(request, commits=request["commits"][:version + 1])
        structural = base.reference(prefix)
        if not structural["legal"]:
            return structural
        after = metadata[version] if any("metaData" in a for a in actions) else current
        protocol = next((a["protocol"] for a in actions if "protocol" in a), protocol)
        failures = _column_failures(current, after, protocol, writes[version], previous["rows"])
        if failures:
            return dict(previous, legal=False, rejection={
                "kind": "columns", "version": version, "obligations": failures})
        current, previous = after, structural
    return previous


def identity_fixture(start, step, seed, indices, proposed="correct"):
    request = fixture()
    config = dict(name="id", start=start, step=step, allowExplicitInsert=False)
    mark = None if seed is None else start + seed * step
    for version, threshold in ((0, None), (1, mark)):
        req = requirements()
        req["identities"] = [dict(config, highWaterMark=threshold)]
        set_metadata(request, version, req)
        candidates = [] if version == 0 or seed is None else [dict(index=seed, value=mark)]
        request["legality"]["columnWrites"]["commits"][version]["identities"] = [
            dict(name="id", generated=candidates, explicitValues=[])]
        write_rows(request, version, [c["value"] for c in candidates])
    candidates = [dict(index=k, value=start + k * step) for k in indices]
    marks = [c["value"] for c in candidates] + ([] if mark is None else [mark])
    final = (max(marks) if step > 0 else min(marks)) if marks else None
    if proposed == "missing":
        final = None
    elif proposed == "wrong":
        final = 99 if final is None else final + 1
    req = requirements()
    req["identities"] = [dict(config, highWaterMark=final)]
    set_metadata(request, 2, req)
    request["legality"]["columnWrites"]["commits"][2]["identities"] = [
        dict(name="id", generated=candidates, explicitValues=[])]
    write_rows(request, 2, [c["value"] for c in candidates])
    return request


def cases(depth=3):
    for start, step, seed in itertools.product((-1, 0, 1), (-2, -1, 0, 1, 2), (None, 0, 2)):
        for length in range(depth + 1):
            for indices in itertools.product(range(4), repeat=length):
                for proposed in ("correct", "missing", "wrong"):
                    name = f"identity/{start}/{step}/{seed}/{indices}/{proposed}"
                    yield name, identity_fixture(start, step, seed, indices, proposed)
    for rule, row in itertools.product(("identity", "null", "zero", "negate"), (None, -1, 0, 1)):
        request = fixture()
        request["legality"]["columnWrites"]["metadata"][0]["generated"] = [rule]
        write_rows(request, 1, [row])
        yield f"generated/{rule}/{row}", request
    for request_kind, explicit, evaluated, written in itertools.product(
            ("omitted", "default", "explicit"), (None, 1), (None, 42), (None, 1, 42)):
        request = fixture()
        request["legality"]["columnWrites"]["metadata"][0]["defaults"] = ["id"]
        request["legality"]["columnWrites"]["commits"][1]["defaults"] = [dict(
            request=request_kind, explicit=explicit, evaluated=evaluated, written=written)]
        yield f"default/{request_kind}/{explicit}/{evaluated}/{written}", request


def run(lean, depth=3):
    counts, rejected = Counter(), Counter()
    for name, request in cases(depth):
        expected, actual = reference(request), lean.request(request)
        if base.normalized(expected) != base.normalized(actual):
            raise base.SearchMismatch(dict(case=name, request=request,
                                           expected=expected, actual=actual))
        counts["histories"] += 1
        counts["accepted" if actual["legal"] else "rejected"] += 1
        if not actual["legal"]:
            rejected.update(actual["rejection"]["obligations"])
    return dict(depth=depth, starts=[-1, 0, 1], steps=[-2, -1, 0, 1, 2],
                seedIndices=[None, 0, 2], candidateIndices=[0, 1, 2, 3],
                proposedWatermarks=["correct", "missing", "wrong"], **counts,
                rejectionsByObligation=dict(rejected), rustWriteComparisons=0)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--depth", type=int, choices=range(4), default=3)
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    try:
        with Worker(FORMAL / ".lake/build/bin/delta-state") as lean:
            report = run(lean, args.depth)
    except base.SearchMismatch as error:
        directory = FORMAL / ".harness-failures"
        directory.mkdir(exist_ok=True)
        path = directory / "column-difference.json"
        path.write_text(str(error) + "\n")
        raise SystemExit(f"column mismatch; replayable evidence: {path}") from error
    print(json.dumps(report, indent=2))
    if args.report:
        args.report.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
