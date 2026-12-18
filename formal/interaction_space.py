#!/usr/bin/env python3
"""Search new action histories and independent artifact arrival/cleanup schedules.

PROTOCOL.md Add/Remove, Action Reconciliation, Version Checksum, Checkpoints and Metadata Cleanup
define the transitions and representations. Generator bookkeeping proposes fixtures only: Lean
validates every artifact and supplies all expected snapshots. No Kernel source defines semantics.
"""

import argparse
from collections import Counter
import copy
import hashlib
import json
from pathlib import Path
import random
import re
import subprocess
import sys

import harness
from invariant_cases import checkpoint, checksum
import state_space


def enabled(identities):
    """Choose legal next file actions; each live path has exactly one logical identity."""
    choices = [("metadata", identities)]
    for slot, before in enumerate(identities):
        prefix = "ab"[slot]
        if before is None:
            choices.append((prefix + ":restore", tuple(
                0 if index == slot else value for index, value in enumerate(identities))))
        else:
            choices.append((prefix + ":refresh", identities))
            choices.append((prefix + ":remove", tuple(
                None if index == slot else value for index, value in enumerate(identities))))
            for after in range(3):
                if after != before:
                    choices.append((f"{prefix}:dv-{after}", tuple(
                        after if index == slot else value
                        for index, value in enumerate(identities))))
    if None not in identities:
        choices.append(("pair:dv", tuple((value + 1) % 3 for value in identities)))
    return choices


def words(depth):
    """Enumerate enabled words independently of replay outputs or artifact schedules."""
    def visit(prefix, identities):
        if len(prefix) == depth:
            yield tuple(prefix)
            return
        for symbol, after in enabled(identities):
            yield from visit(prefix + [symbol], after)

    yield from visit([], (0, 1))


def selected_words(count, depth, seed):
    """Sample reproducibly, retaining explicit multi-step boundary histories first."""
    if depth < 4:
        raise ValueError("interaction histories require at least four steps")
    motifs = [
        ("a:refresh", "a:remove", "a:restore", "a:dv-1"),
        ("a:dv-1", "a:refresh", "a:dv-2", "a:dv-0"),
        ("pair:dv", "b:remove", "a:refresh", "b:restore"),
        ("a:remove", "b:dv-2", "a:restore", "pair:dv"),
        ("metadata", "a:dv-2", "metadata", "a:refresh"),
        ("b:remove", "b:restore", "b:refresh", "b:dv-2"),
    ]
    selected = [word + ("metadata",) * (depth - 4) for word in motifs]
    if count <= len(selected):
        return selected[:count]
    # Reservoir sampling avoids materializing the exponentially growing word space.
    reservoir = []
    rng = random.Random(seed)
    required = set(selected)
    seen = 0
    for word in words(depth):
        if word in required:
            continue
        seen += 1
        if len(reservoir) < count - len(selected):
            reservoir.append(word)
        else:
            index = rng.randrange(seen)
            if index < len(reservoir):
                reservoir[index] = word
    rng.shuffle(reservoir)
    return selected + reservoir


def action_key(row):
    """Untrusted artifact-construction keys; fixture contents are separately checked in Lean."""
    name, value = next(iter(row.items()))
    if name in ("add", "remove"):
        dv = value.get("deletionVector")
        identity = None if dv is None else (dv["storageType"], dv["pathOrInlineDv"],
                                            dv.get("offset"))
        return "file", value["path"], identity
    if name == "txn":
        return name, value["appId"]
    if name == "domainMetadata":
        return name, value["domain"]
    return name,


def fixture(word, variant=0):
    """Compose file changes with decreasing transactions, domain removal and metadata changes.

    Paths and physical sizes are immutable. Refreshes change optional statistics, not row counts.
    DV replacement removes the previous logical file atomically; action order is varied. The
    returned records are untrusted checkpoint/CRC candidates, never expected Rust observations.
    """
    first = harness.creation(partitioned=bool(variant & 1))
    for field in ("readerFeatures", "writerFeatures"):
        first[0]["protocol"][field].append("v2Checkpoint")
    partition = {"p": "north"} if variant & 1 else {}
    files = [[harness.add_file(path, slot + 1,
               None if identity == 0 else harness.descriptor(identity),
               {"p": "south"} if slot and variant & 1 else partition)
              for identity in range(3)]
             for slot, path in enumerate(("a.parquet", "b.parquet"))]
    for choices in files:
        for action in choices:
            action["add"]["stats"] = json.dumps(dict(numRecords=10, tightBounds=False))
    identities = (0, 1)
    domain_value = "initial"
    domain = lambda value, removed=False: {"domainMetadata": dict(
        domain="example.settings", configuration=value, removed=removed)}
    initial = [files[0][0], files[1][1], {"txn": dict(appId="writer", version=9)},
               domain("initial"), {"commitInfo": dict(operation="WRITE")}]
    commits, records, retained = [first, initial], [], {}

    def retain(rows):
        for row in rows:
            if "commitInfo" not in row:
                retained[action_key(row)] = copy.deepcopy(row)
        return [copy.deepcopy(row) for row in retained.values()
                if not row.get("domainMetadata", {}).get("removed", False)]

    records.extend((retain(first), retain(initial)))

    def remove(slot, identity, step):
        value = harness.remove_file(files[slot][identity]["add"])
        if (variant + step) % 3 == 0:
            value["remove"].update(extendedFileMetadata=True,
                size=files[slot][identity]["add"]["size"],
                partitionValues=files[slot][identity]["add"]["partitionValues"])
        elif (variant + step) % 3 == 1:
            value["remove"]["extendedFileMetadata"] = False
        return value

    for step, symbol in enumerate(word):
        after = dict(enabled(identities))[symbol]
        rows = []
        slots = range(2) if symbol == "pair:dv" else (() if symbol == "metadata" else
                                                       ("ab".index(symbol[0]),))
        for slot in slots:
            before, new = identities[slot], after[slot]
            if symbol.endswith(":refresh"):
                action = copy.deepcopy(files[slot][before])
                action["add"]["dataChange"] = False
                action["add"]["tags"] = {"refresh": str(step)}
                # DV writer requirements mandate numRecords on every DV-bearing Add.
                if before == 0 and (step + variant) % 2:
                    action["add"].pop("stats")
                rows.append(action)
            else:
                if before is not None:
                    rows.append(remove(slot, before, step))
                if new is not None:
                    rows.append(copy.deepcopy(files[slot][new]))
        if symbol == "metadata":
            metadata = copy.deepcopy(first[1])
            metadata["metaData"]["description"] = f"metadata-{step}"
            rows.append(metadata)
        removed = step % 3 == 1
        if not removed:
            domain_value = f"step-{step}"
        rows += [{"txn": dict(appId="writer" if step % 2 == 0 else "other",
                              version=(7, 2, -1, 0, 1, 3)[step % 6])},
                 domain(domain_value, removed=removed)]
        operation = ("WRITE", "OPTIMIZE", "ANALYZE STATS", "OTHER")[variant % 4]
        rows.append({"commitInfo": dict(operation=operation)})
        if (step + variant) % 2:
            rows.reverse()
        commits.append(rows)
        records.append(retain(rows))
        identities = after
    return commits, records


def artifact(version, rows, form):
    """Use V1 classic or V2 JSON/Parquet with inline files or two file sidecars.

    Multipart naming requires an independent Spark-hash materializer and is forbidden when
    v2Checkpoint is enabled (PROTOCOL.md Multi-part checkpoint). It is excluded here.
    """
    value = checkpoint(version, rows, form.startswith("v2"))
    if form == "v2-parquet-inline":
        value.update(parts=[copy.deepcopy(rows)], sidecars=[], format="parquet")
    elif form.startswith("v2"):
        files = value["sidecars"][0]
        value["sidecars"] = [files[::2], files[1::2]]
        value["format"] = "parquet" if form == "v2-parquet" else "json"
    return value


def schedule(commits, records, form, mask, arrival, cleanup, budget, stale_hint=False):
    """Vary roots/arrival independently while preserving checkpoint anchor JSON and later logs.

    Old acceleration artifacts can disappear at cleanup. New artifacts may arrive without a new
    commit. All required dependencies are raw/cold controls, so a failing accelerated query cannot
    prevent later queries from being observed. Budgets are test-adapter inputs, not protocol rules.
    """
    middle, target = 3, len(commits) - 1
    old_cp, new_cp = artifact(1, records[1], form), artifact(middle, records[middle], form)
    old_crc = checksum(1, records[1], mask)
    new_crc = checksum(middle, records[middle], mask ^ 7)
    stages = []

    def stage(through, cps, crcs, loads, floor=0, hint=None):
        storage = dict(commitVersions=list(range(floor, through + 1)),
                       checkpoints=copy.deepcopy(cps), checksums=copy.deepcopy(crcs))
        if hint is not None:
            storage["lastCheckpoint"] = hint
        stages.append(dict(publishedThrough=through, storage=storage, loads=loads))

    stage(1, [], [], [dict(id="original", targetVersion=1, crcReplay=False)])
    stage(1, [old_cp], [old_crc], [dict(id="seed", targetVersion=1, crcReplay=False)])
    # Both bases exist before the next checkpoint; the same history sees different arrival order.
    stage(middle, [old_cp], [old_crc], [dict(id="middle", targetVersion=middle, crcReplay=False),
        dict(id="advance-before", baseId="seed", targetVersion=middle, crcReplay=budget)])
    if arrival == "crc-first":
        stage(middle, [old_cp], [old_crc, new_crc], [dict(id="crc-arrival",
            baseId="seed", targetVersion=middle, crcReplay=budget)])
    cps = [old_cp, new_cp]
    crcs = [old_crc, new_crc] if arrival == "crc-first" else [old_crc]
    # A stale hint still describes the older retained classic checkpoint accurately.
    hint = dict(version=1, size=len(records[1])) if stale_hint and form == "v1" else None
    stage(middle, cps, crcs, [dict(id="adopted", targetVersion=middle, crcReplay=False),
        dict(id="advance-after", baseId="seed", targetVersion=middle, crcReplay=budget),
        dict(id="before-cleanup-noop", baseId="middle", targetVersion=middle, crcReplay=budget)],
        hint=hint)
    if arrival == "checkpoint-first":
        crcs.append(new_crc)
        stage(middle, cps, crcs, [dict(id="late-crc", baseId="adopted",
            targetVersion=middle, crcReplay=budget)], hint=hint)
    if cleanup:
        cps, crcs = [new_cp], [new_crc]
        if hint is not None:
            hint = dict(version=middle, size=len(records[middle]))
        stage(middle, cps, crcs, [dict(id="old-handle-noop", baseId="middle",
            targetVersion=middle, crcReplay=budget), dict(id="cleanup-cold",
            targetVersion=middle, crcReplay=False)], middle, hint)
    loads = [dict(id="cold-final", targetVersion=target, crcReplay=False),
             dict(id="latest-final", crcReplay=budget)]
    for base in ("original", "seed", "middle", "adopted"):
        loads.append(dict(id=f"final-{base}", baseId=base,
                          targetVersion=target, crcReplay=budget))
    stage(target, cps, crcs, loads, middle if cleanup else 0, hint)
    # The complete-tail checksum arrives after callers have already reached the final version.
    final_crc = checksum(target, records[target], (mask + 3) % 8)
    crcs = [*crcs, final_crc]
    stage(target, cps, crcs, [dict(id="final-crc-arrival", baseId="adopted",
        targetVersion=target, crcReplay=budget), dict(id="final-cold-crc",
        targetVersion=target, crcReplay=False)], middle if cleanup else 0, hint)
    return dict(commits=commits, layout="json", timeline=stages)


def cases(count=128, depth=4, seed=0, schedules=4):
    forms = ("v1", "v2-parquet-inline", "v2-json", "v2-parquet")
    for number, word in enumerate(selected_words(count, depth, seed)):
        commits, records = fixture(word, number % 4)
        for variation in range(schedules):
            mask = (number + variation * 3) % 8
            cleanup = bool((number // 4 + variation) & 1)
            arrival = "crc-first" if (number // 8 + variation // 2) % 2 else "checkpoint-first"
            budget = (0, 1, 2, True)[variation % 4]
            form = forms[(number + variation) % 4]
            request = schedule(commits, records, form, mask, arrival, cleanup, budget,
                               stale_hint=number % 7 == 0)
            facts = dict(word=list(word), form=form, crcMask=mask, arrival=arrival,
                         cleanup=cleanup, budget=budget, variant=number % 4)
            yield f"history-{number}-{form}-mask-{mask}-cleanup-{int(cleanup)}", request, facts


def metric_deltas(result):
    """Retain signed metric differences so undercounts do not disappear into known overcounts."""
    message = result.detail.get("actual", {}).get("error", {}).get("message", "")
    match = re.fullmatch(r"CRC file metrics disagree with reconciled live files: "
        r"CRC reports (\d+) files and (\d+) bytes; replay has (\d+) files and (\d+) bytes", message)
    if match is None:
        return None
    files, size, live_files, live_size = map(int, match.groups())
    return dict(numFiles=files - live_files, tableSizeBytes=size - live_size)


def symptom_family(result):
    """Recognize recorded symptoms, without claiming that their root causes are identical.

    Grouping never changes the comparison outcome or exit status. Keep unfamiliar symptoms for
    triage, including other same-version failures and other CRC-related errors.
    """
    actual = result.detail.get("actual", {})
    message = actual.get("error", {}).get("message", "")
    query = result.detail.get("queryInput", {})
    if result.detail.get("path") == "loads.available":
        deltas = metric_deltas(result)
        if deltas is not None and deltas["numFiles"] > 0 and deltas["tableSizeBytes"] > 0:
            return "known-crc-metric-symptom"
        if (actual.get("id") == "old-handle-noop" and actual.get("buildSucceeded") is True
                and query.get("baseVersion") == query.get("targetVersion")
                and "not found" in message.lower()):
            return "known-cached-cleanup-contract-question"
    return "untriaged"


def run(args):
    totals, groups, histories, inventory_states = Counter(), {}, set(), set()
    coverage = Counter()
    args.output.mkdir(parents=True, exist_ok=True)
    journal_path = args.output / "mismatches.jsonl"
    with (harness.Worker(args.lean) as lean, harness.Worker(args.kernel, timeout=120) as rust,
          journal_path.open("w") as journal):
        for name, request, facts in cases(args.histories, args.depth, args.seed, args.schedules):
            history_key = json.dumps(request["commits"], sort_keys=True)
            histories.add(hashlib.sha256(history_key.encode()).hexdigest())
            for stage in request["timeline"]:
                inventory_states.add(hashlib.sha256(json.dumps(stage["storage"],
                    sort_keys=True).encode()).hexdigest())
            totals["schedules"] += 1
            coverage.update(["cleanup" if facts["cleanup"] else "retained", facts["form"],
                             facts["arrival"], f"crcMask-{facts['crcMask']}"])
            coverage[f"schedule-{facts['form']}-{facts['arrival']}-"
                     f"cleanup-{int(facts['cleanup'])}"] += 1
            for batch in args.batch_sizes:
                candidate = dict(request, batchSize=batch)
                try:
                    results = list(state_space.query_comparisons(candidate, lean, rust))
                except harness.WorkerError as error:
                    saved = harness.save_failure(args.output, name + f"-batch-{batch}",
                        candidate, harness.Comparison("worker-error", {"error": str(error)}),
                        lean, rust, shrink=False)
                    raise harness.WorkerError(f"request saved at {saved}: {error}") from error
                totals["runs"] += 1
                for result in results:
                    totals["queries"] += 1
                    totals[result.kind] += 1
                    if result.kind == "match":
                        for metric in ("certifiedSnapshots", "checksumLoads", "advancedChecksums",
                                       "checkpointLoads"):
                            totals[metric] += result.detail.get(metric, 0)
                        continue
                    if result.kind == "invalid":
                        raise harness.WorkerError(
                            f"invalid generated fixture {name}: {result.detail}")
                    signature = state_space.failure_signature(result)
                    family = symptom_family(result)
                    totals[family] += 1
                    deltas = metric_deltas(result)
                    journal.write(json.dumps(dict(case=name, batchSize=batch, facts=facts,
                        family=family, metricDeltas=deltas, result=result.detail)) + "\n")
                    journal.flush()
                    key = json.dumps((family, signature))
                    if key not in groups:
                        path = harness.save_failure(args.output, name + f"-batch-{batch}",
                            candidate, result, lean, rust, shrink=False)
                        groups[key] = dict(family=family, signature=signature, hits=0,
                            firstMetricDeltas=deltas,
                            reproducer=path.name, firstCase=facts)
                        print(f"{family}: {signature}; saved {path.name}",
                              file=sys.stderr, flush=True)
                    groups[key]["hits"] += 1
            if args.progress_every and totals["schedules"] % args.progress_every == 0:
                print(f"{len(histories)} histories, {totals['schedules']} schedules, "
                      f"{totals['queries']} queries, {totals['mismatch']} differences / "
                      f"{len(groups)} symptoms", file=sys.stderr, flush=True)
    report = dict(kernelRevision=subprocess.check_output(["git", "rev-parse", "HEAD"],
        cwd=harness.ROOT, text=True).strip(),
        protocol=json.loads((harness.FORMAL / "protocol/source.json").read_text()),
        bounds=dict(histories=args.histories, depth=args.depth, seed=args.seed,
                    schedulesPerHistory=args.schedules, batchSizes=args.batch_sizes),
        counts=dict(totals, distinctHistories=len(histories),
                    distinctStorageInventories=len(inventory_states)),
        coverage=dict(coverage), mismatchJournal=journal_path.name,
        symptomGroups=list(groups.values()),
        untriagedSymptomGroups=sum(group["family"] == "untriaged" for group in groups.values()))
    (args.output / "summary.json").write_text(json.dumps(report, indent=2) + "\n")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--histories", type=int, default=128)
    parser.add_argument("--depth", type=int, choices=range(4, 7), default=4)
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--schedules", type=int, choices=range(1, 5), default=4)
    parser.add_argument("--batch-sizes", nargs="+", type=int, default=[1, 1024])
    parser.add_argument("--progress-every", type=int, default=32)
    parser.add_argument("--kernel", type=Path,
        default=harness.ROOT / "target/debug/examples/protocol-observer")
    parser.add_argument("--lean", type=Path,
        default=harness.FORMAL / ".lake/build/bin/delta-state")
    parser.add_argument("--output", type=Path,
        default=harness.FORMAL / ".harness-failures/interactions")
    args = parser.parse_args()
    if (args.histories < 1 or any(batch < 1 for batch in args.batch_sizes)
            or args.progress_every < 0):
        parser.error("histories and batch sizes must be positive; progress interval nonnegative")
    report = run(args)
    print(json.dumps(report, indent=2))
    return int(bool(report["symptomGroups"]))


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, ValueError, harness.WorkerError, subprocess.CalledProcessError) as error:
        print(f"interaction search error: {error}", file=sys.stderr)
        raise SystemExit(2)
