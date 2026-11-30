# Log compaction replay and partition coverage

**Historical experiment.** These measurements use revision `90400e1d` and the older disabled
imperative writer. See the [upstream rebase campaign](log-compaction-upstream.md) for supported
reads and `Snapshot::compact_log` writes at `1748070c`. The two writer defects below do not
reproduce through that newer supported writer's targeted probes.

The bounded search found two correctness defects in the dormant compaction writer: a partial
range can lose an expired file tombstone or a removed domain, exposing state from before the
range. A separate partition-pruning failure also reproduces without compaction.

Kernel revision: `90400e1d283977758f7015826d799677861b7c61`. Protocol revision:
`283a5c547ad1b8f34edb077bf1df5a4fea9ab945`. No GitHub issue or comment was created.

## Experimental activation and independent expectations

[#2337](https://github.com/delta-io/delta-kernel-rs/issues/2337) disables compaction reading and
writing. The [activation patch](../experiments/enable-log-compaction.patch) restores only the
commented listing branch and writer constructor in a separate experimental worktree. Automatic
compaction scheduling remains disabled. The primary worktree's Kernel sources remain unchanged.
The patch's listing hunk also applies after upstream's debug-to-trace logging change; this
applicability check does not update the revision or results of the experimental campaign below.

The [Python search](../compaction_space.py) supplies histories and alternate range representations.
The unchanged Lean worker validates those representations and computes expected snapshot state.
It does not obtain expectations from Kernel. The
[Rust adapter](../../test-utils/examples/protocol-observer/compaction.rs) also invokes the public
compaction writer, atomically publishes its selected rows, and reports their exact contents.

The protocol's Log Compaction Files and Action Reconciliation sections require range replacement
to preserve reconciliation. Existing Lean theorem `reconcile_compacted_range` proves this from
**every prior action map**. File and domain tombstones in a partial range can suppress entries in
that prior map. A checkpoint projection, which represents the whole prefix, cannot simply be
reused as a partial-range compaction projection.

Canonical JSON commits remain available. Reading compactions is optional, and tests never require
compaction-only reconstruction. Per-load `jsonReads` records JSON handler read requests, including
selected `.compacted.json` names; listing a file alone does not count. These are requested-input
observations, not physical I/O byte measurements.

## Reduced writer failures

### Expired Remove resurrects a file from an earlier partition

The [reproducer](compaction-expired-remove.json) has this history:

| Version | Actions |
| --- | --- |
| 0 | Protocol, metadata, Add `a.parquet`, partition `p=north`. |
| 1 | Remove `a.parquet`, `deletionTimestamp=1600000000000` (2020). |
| 2 | Add `b.parquet`, partition `p=south`. |

Compacting **[1,2]** emits only the Add for B. Replaying version 0 followed by that output returns
both A and B. Raw replay returns only B. `p = 'north'` consequently returns the deleted A.
Both cold loading and advancing a snapshot cached at version 0 reproduce the difference.

The default deleted-file retention makes this 2020 timestamp expired. Expiry can omit a tombstone
from a checkpoint's vacuum projection, but must not make its Add live again when compacting a later
range. The failure occurs with and without optional Remove partition/size metadata, and on both
partitioned and unpartitioned tables. A future-dated Remove control passes. B keeps the generated
file nonempty, so the zero-size compaction-file handling does not hide the defect.

### Removed domain exposes an earlier configuration

The [reproducer](compaction-removed-domain.json) writes domain `example.removed = "old"` at
version 0, removes it at version 1, and adds B at version 2. Compacting **[1,2]** omits the removed
domain action. Loading through that file returns `"old"`; raw replay correctly reports absence.
This failure has no retention-clock dependency.

The protocol explicitly says removed domains suppress earlier configurations. Omitting them from
checkpoint output is safe because earlier history is replaced; a partial range must retain that
suppression. The generated range is independently rejected by the Lean representation validator,
and the observed domain getter demonstrates the actual state difference.

The 16 minimal probes include eight repeated domain variants to cross the same partition/Remove
axes as file probes. Twelve failing probes represent these two defect classes, not twelve bugs.
The wider writer campaign finds the domain failure in 16 of 120 schedules. Other rejected writer
representations are recorded separately; representation rejection alone is not counted as an
additional observable defect.

## Partition-null failure on unchanged Kernel

The [plain-JSON reproducer](empty-partition-is-null.json) adds three files with partition values
`""`, JSON null, and `"north"`. An unfiltered scan returns all three. `p IS NULL` returns only the
JSON-null file, losing the empty-string file.

Partition Value Serialization says: "An empty string for any type translates to a `null`
partition value." The supplemental predicate check applies that rule to Lean's reconciled live
files. It allows conservative extra live files but rejects lost matches, duplicates, or files
outside the live set. SQL predicates and Rust scan APIs remain outside core Lean.

[#2793](https://github.com/delta-io/delta-kernel-rs/issues/2793) tracks the same empty-string/null
symptom for the `partitionValues_parsed` checkpoint path. This reproducer uses plain JSON and no
checkpoint, so the issue's checkpoint-specific reachability description does not cover the full
observed scope. All 240 affected search schedules also fail their raw-log predicate control.
They are not attributed to log compaction.

Read-only searches for compaction, expired Removes, tombstones, and domains found no exact issue
for the two writer counterexamples. #2337 is their general coverage tracker. This is a scoped
search, not a claim that every existing issue was audited.

## Search bounds and measured results

The main product has six-version histories across three partition-value profiles, optional Remove
metadata, null/DV identity replacement, batch sizes 1 and 1024, and six interval configurations.
Configurations include whole-prefix and partial ranges, adjacent/overlapping/nested ranges,
shared starts, targets inside a range, and cached bases inside a range. Replay roots include JSON,
V1 checkpoint, V2 JSON manifest with Parquet sidecars, and partial/full CRCs. Domain removal and
restoration, metadata changes, and transaction values are also observed.

| Campaign | Schedules | Snapshot loads | Result |
| --- | ---: | ---: | --- |
| Independently validated compacted files | 720 | 10,944 | No replay-state differences. |
| Every single interval and interval pair | 240 | 3,840 | No differences. |
| Wider public compaction writer | 120 | 1,824 | 16 domain-resurrection schedules. |
| Minimal writer probes | 16 | 32 | Two defect classes described above. |
| Distributed metadata scans | 60 | 912 | No differences. |
| Distributed scans with valid prefix cleanup | 120 | 1,824 | No differences. |
| Unchanged Kernel, compaction disabled | 30 | 456 | Correctly ignores compacted files. |

The main campaign additionally executed 1,824 raw-control loads, 34,128 predicate checks before
the first per-schedule predicate failure, and 5,208 loads requesting compacted inputs. Its 240
predicate-failing schedules all have the same failure in their raw controls; there are zero
compaction-specific predicate differences.

The interval sweep uses one partitioned DV history with JSON roots, all 15 valid intervals and
all 105 pairs of distinct intervals, at both batch sizes. It performs 15,360 predicate checks and
2,526 loads requesting compacted inputs. This closes interval-placement gaps in the curated
six-configuration product without claiming to enumerate arbitrary histories.

The distributed cleanup campaign executes 14,592 predicate checks and 3,024 worker groups. It
serializes the sequential scan state, reverses sidecar order, and processes file groups using
freshly deserialized worker states. Workers run locally in sequence; this checks partitioned
execution and transport, not concurrent execution or remote storage. V2 fixtures split file
actions across sidecars. Cleanup retains checkpoint 2 and its anchor JSON, removes the earlier
JSON prefix, and removes compactions starting at or before the checkpoint cutoff.

Machine-readable counts and run bounds are in [log-compaction-results.json](log-compaction-results.json).
These are bounded products of explicit histories, not exhaustive protocol verification. Typed
partition columns, column mapping, multipart checkpoint hashing, arbitrary engine batch splits,
cloud storage, data rows, and physical DV contents remain outside this campaign. Incremental CRC
replay may continue using raw commits, as allowed by the protocol; this is not evidence that every
CRC path consumes compactions.

## Reproduction

Build the ordinary Lean worker using the instructions in [the formal README](../README.md).
Create an isolated worktree at the revision above, apply the activation patch there, and copy
`test-utils/Cargo.toml`, `test-utils/examples/protocol-observer.rs`, and its adjacent
`protocol-observer/` module directory from this worktree. Build its observer with a distinct
`CARGO_TARGET_DIR`; retain a separate unmodified observer for controls.

Set `compaction_observer` to the experimental executable and run from the primary repository:

```sh
python3 formal/compaction_space.py --kernel-binary "$compaction_observer"
python3 formal/compaction_space.py --kernel-binary "$compaction_observer" --probes-only
python3 formal/compaction_space.py --kernel-binary "$compaction_observer" --writer --limit 120
python3 formal/compaction_space.py --kernel-binary "$compaction_observer" --interval-sweep
python3 formal/compaction_space.py --kernel-binary "$compaction_observer" \
  --parallel --cleanup --limit 120
python3 formal/compaction_space.py --kernel-binary "$compaction_observer" \
  --replay formal/diagnostics/compaction-expired-remove.json
```

Use `--output` to keep campaigns in separate directories. A discovered mismatch or writer-output
rejection exits 1 after preserving diagnostics; worker/fixture failures exit 2. The main campaign
currently exits 1 for the empty-string pruning defect even though its replay-state checks pass.
Replaying `empty-partition-is-null.json` against the ordinary observer also exits 1.

Validation passed the Python driver tests, observer checks with declarative plans enabled,
workspace formatting, linting, and documentation. The Lean core and its theorem statements were
not changed to find these failures.
