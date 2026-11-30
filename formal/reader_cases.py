"""Protocol-derived partition pruning checks, outside the Lean reconciliation model.

Partition Value Serialization defines empty strings as null for every type. Column Mapping
requires physical names in log partition maps, including after a logical rename. The checker
requires every matching live file and permits conservative extras; it does not prescribe a
client's pruning strategy. The bounded generators cover finite scalar values, not SQL generally.
"""

import copy
import itertools
import json

import harness
from invariant_cases import checkpoint, checksum


def partition_value(file, metadata, column):
    """Decode the selected top-level partition using only the protocol metadata and raw map."""
    fields = metadata.get("schema", {}).get("fields", [])
    field = next((field for field in fields if field["name"] == column), None)
    physical = column
    kind = "string" if field is None else field["type"]
    if metadata.get("configuration", {}).get("delta.columnMapping.mode") in ("name", "id"):
        physical = field["metadata"]["delta.columnMapping.physicalName"]
    value = file["partitionValues"].get(physical)
    if value is None or value == "":
        return None
    if kind in ("integer", "long"):
        return int(value)
    if kind == "double":
        return float(value)
    if kind == "boolean":
        if value not in ("true", "false"):
            raise ValueError(f"invalid protocol boolean partition: {value}")
        return value == "true"
    if kind != "string":
        raise ValueError(f"partition checker does not support {kind}")
    return value


def evaluates(predicate, file, metadata):
    """Evaluate the supported predicate fragment with SQL's three-valued null semantics."""
    op = predicate["op"]
    if op in ("and", "or"):
        values = [evaluates(child, file, metadata) for child in predicate["children"]]
        if op == "and":
            return False if False in values else None if None in values else True
        return True if True in values else None if None in values else False
    value = partition_value(file, metadata, predicate.get("column", "p"))
    if op == "isNull":
        return value is None
    if op == "eq":
        return None if value is None else value == predicate["value"]
    raise ValueError(f"unknown partition predicate: {op}")


def check_partitions(request, expected, actual):
    """Reject missing matches, non-live output, duplicate files, or missing scan evidence."""
    checks = 0
    predicates = request.get("partitionScans", [])
    for wanted, got in zip(expected["loads"], actual.get("loads", [])):
        if not isinstance(wanted.get("snapshot"), dict) or "snapshot" not in got:
            continue
        live = wanted["snapshot"]["activeFiles"]
        metadata = wanted["snapshot"].get("metadata", {})
        observed = got.get("partitionScans", [])
        if len(observed) != len(predicates):
            return {"path": "partitions.count", "actual": observed}, checks
        encode = lambda value: json.dumps(value, sort_keys=True)
        all_files = set(map(encode, live))
        for predicate, scanned in zip(predicates, observed):
            if scanned["predicate"] != predicate:
                return {"path": "partitions.identity", "actual": scanned}, checks
            matches = {encode(file) for file in live if evaluates(predicate, file, metadata) is True}
            paths = ["files", "parallelFiles"] if request.get("parallelScans") else ["files"]
            for path in paths:
                if path not in scanned:
                    raise harness.WorkerError(f"missing partition scan output {path}")
                selected = list(map(encode, scanned[path]))
                if not matches <= set(selected) <= all_files or len(selected) != len(set(selected)):
                    return {"path": f"partitions.{path}", "predicate": predicate,
                        "required": sorted(matches), "allowed": sorted(all_files),
                        "actual": selected}, checks
                checks += 1
    return None, checks


PROFILES = {
    "string": ("string", ["north", "a/b= c%雪", None]),
    "empty": ("string", ["", None, "__HIVE_DEFAULT_PARTITION__"]),
    "integer": ("integer", ["-2147483648", "2147483647", None, ""]),
    "long": ("long", ["-9223372036854775808", "9223372036854775807", None, ""]),
    "boolean": ("boolean", ["false", "true", None, ""]),
    "double": ("double", ["-0.5", "1.25", None, ""]),
    "multi": ("long", ["-1", "1", None]),
}


FORMS = ("json", "v1", "v2", "crc-partial", "crc-full", "v1-parsed", "v2-parsed")


def cases(profiles=None, forms=FORMS):
    """Cross mapping, scalar values, two partition columns, roots, and action/sidecar order.

    Each history has creation, several Adds, an atomic DV replacement (plus logical rename in
    mapped tables), then removal/append. Checkpoints represent version 1 explicitly. Reversed
    fixtures change action and checkpoint row order while preserving the same logical history.
    """
    for profile, mode, form, reverse in itertools.product(
            PROFILES if profiles is None else profiles, ("none", "name", "id"),
            forms, (False, True)):
        kind, values = PROFILES[profile]
        first = harness.creation(partitioned=True)
        protocol, metadata = first[0]["protocol"], first[1]["metaData"]
        schema = json.loads(metadata["schemaString"])
        schema["fields"][1]["type"] = kind
        if profile == "multi":
            schema["fields"].append({"name": "q", "type": "boolean", "nullable": True,
                                     "metadata": {}})
            metadata["partitionColumns"].append("q")
        if mode != "none":
            for features in ("readerFeatures", "writerFeatures"):
                protocol[features].append("columnMapping")
            metadata["configuration"].update({"delta.columnMapping.mode": mode,
                "delta.columnMapping.maxColumnId": str(len(schema["fields"]))})
            for index, field in enumerate(schema["fields"], 1):
                field["metadata"] = {"delta.columnMapping.id": index,
                    "delta.columnMapping.physicalName": f"col-{index}"}
        if form.startswith("v2"):
            for features in ("readerFeatures", "writerFeatures"):
                protocol[features].append("v2Checkpoint")
        if form.endswith("parsed"):
            metadata["configuration"]["delta.checkpoint.writeStatsAsStruct"] = "true"
        metadata["schemaString"] = json.dumps(schema)
        physical = {field["name"]: field["metadata"].get(
            "delta.columnMapping.physicalName", field["name"]) for field in schema["fields"]}
        added = []
        for index, value in enumerate(values):
            partitions = {physical["p"]: value}
            if profile == "multi":
                partitions[physical["q"]] = ("true", None, "false")[index]
            added.append(harness.add_file(f"p=misleading/{index}.parquet", index,
                                          partition=partitions))
        renamed = copy.deepcopy(first[1])
        column = "p"
        if mode != "none":
            column = "renamed"
            changed_schema = copy.deepcopy(schema)
            changed_schema["fields"][1]["name"] = column
            renamed["metaData"]["schemaString"] = json.dumps(changed_schema)
            renamed["metaData"]["partitionColumns"][0] = column
        renamed["metaData"]["description"] = "after atomic replacement"
        replacement = copy.deepcopy(added[0])
        replacement["add"]["deletionVector"] = harness.descriptor(1)

        def remove(row):
            result = harness.remove_file(row["add"])
            result["remove"].update({"extendedFileMetadata": True, "size": row["add"]["size"],
                                     "partitionValues": copy.deepcopy(row["add"]["partitionValues"])})
            return result

        extra = harness.add_file("p=misleading/new.parquet", 9,
                                  partition=copy.deepcopy(added[0]["add"]["partitionValues"]))
        history = [first, added, [remove(added[0]), replacement, renamed],
                   [remove(added[1]), extra]]
        rows = first + added
        root = checkpoint(1, list(reversed(rows)) if reverse else rows, form.startswith("v2"))
        if form.startswith("v2"):
            root["sidecars"] = [[row] for row in (reversed(added) if reverse else added)]
        if form.endswith("parsed"):
            # These declarations control the independent Arrow writer only. The model receives
            # the original action payloads; it does not implement a physical checkpoint codec.
            root["parsedPartitionFields"] = [{"name": physical[field["name"]],
                "type": field["type"]} for field in schema["fields"]
                if field["name"] in metadata["partitionColumns"]]
        if reverse:
            history = [list(reversed(commit)) for commit in history]
        predicates = [{"op": "eq", "column": column, "type": kind, "value": (
            int(value) if kind in ("long", "integer") else float(value) if kind == "double"
            else value == "true" if kind == "boolean" else value)}
            for value in values if value is not None and (value != "" or kind == "string")]
        predicates.append({"op": "isNull", "column": column})
        if profile == "multi":
            q = {"op": "eq", "column": "q", "type": "boolean", "value": True}
            predicates += [q, {"op": "isNull", "column": "q"},
                {"op": "and", "children": [predicates[0], q]},
                {"op": "or", "children": [predicates[1], q]}]
        # Cached bases precede the rename; all observed targets use the final logical name.
        loads = [{"targetVersion": target, "baseVersion": base, "crcReplay": policy}
                 for target, base in ((2, None), (3, None), (2, 1), (3, 1), (3, 2))
                 for policy in (False, True)]
        stored_checkpoint = form.startswith(("v1", "v2"))
        storage = {"commitVersions": [1, 2, 3] if stored_checkpoint else [0, 1, 2, 3],
                   "checkpoints": [root] if stored_checkpoint else [],
                   "checksums": [checksum(1, rows, 7 if form == "crc-full" else 0)]
                                if form.startswith("crc-") else []}
        yield f"reader-{profile}-{mode}-{form}-reverse{int(reverse)}", {
            "commits": history, "layout": "json", "readerOnly": True,
            "partitionScans": predicates, "storage": storage, "loads": loads}
