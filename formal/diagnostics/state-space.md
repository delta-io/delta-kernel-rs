# Bounded state-space search and CRC refresh overcount

The search found incorrect CRC file totals after an existing logical file is added again to
refresh its statistics. The discrepancy affects both incremental CRC loading and checksum
writing. These are conformance findings against the pinned protocol; no production Rust fix is
included here.

Observed on 2026-11-08 against base `d03a0d7b97023fec4b0beb5ca2321e4645c1b734`, with the local
observer additions in this branch. Core Lean semantics did not change to detect this finding.
The public Rust example was rechecked on 2026-11-09 after rebasing to
`90400e1d283977758f7015826d799677861b7c61`: full-history and incremental checksum writing still
persist two files / 964 bytes for one 482-byte file; the control safely declines the write.
This recheck used batch size 1024 and does not rerun the full campaigns recorded below.

## Reduced history and required result

The history creates a table at version 0, adds `a.parquet` at version 1, and refreshes that same
logical file at version 2. Both Adds have size 101, modification time 1001, identical partition
values, and ten records. The second Add has `dataChange=false` and richer statistics. No physical
file is replaced. The metadata ID is a UUID. Both file commits carry operation `WRITE`.

Three protocol rules determine the result:

- [Add File and Remove File](../protocol/PROTOCOL.md#add-file-and-remove-file) explicitly permits
  recommitting an existing `(path, DV unique ID)` to update metadata. The latest statistics and
  other information replace earlier values.
- [Commit Provenance Information](../protocol/PROTOCOL.md#commit-provenance-information) permits
  arbitrary valid JSON in `commitInfo`. Operation names do not change reconciliation semantics.
- [Version Checksum File](../protocol/PROTOCOL.md#version-checksum-file) defines `numFiles` after
  action reconciliation and `tableSizeBytes` as the sizes of live Adds.

The table at version 2 therefore has one live file and 101 bytes. The existing inductive
`reconcile_lookup_latest` theorem and replacement lemmas explain why the second Add replaces
the first. The JSON adapter computes totals from the resulting live-file collection.

## Observed behavior

| Case | Result |
| --- | --- |
| Valid CRC at 1; load 2 with incremental replay disabled | One file, 101 bytes. |
| Same CRC; load 2 with incremental replay enabled | Public file statistics report two files, 202 bytes; scan reconciliation has one file, 101 bytes. |
| Write checksum 2 after advancing CRC 1 | Write succeeds and persists `numFiles=2`, `tableSizeBytes=202`. |
| Write checksum 2 from plain JSON history, with no prior CRC and replay disabled | Also persists two files, 202 bytes. |
| Write checksum 2 from a V1 or V2 checkpoint at 1 | Also persists two files, 202 bytes. |
| Fresh load after the incorrect CRC is written, with incremental replay disabled | Consumes the incorrect at-version totals. |
| Change the refresh operation to `OPTIMIZE` | Same discrepancy. |
| Change it to `ANALYZE STATS` or `OTHER` | Loading falls back correctly; checksum writing may decline the best-effort write. No incorrect totals observed. |

The reduced load and writer cases reproduce at batch sizes 1, 2, and 1024. Cold and cached-forward
routes reproduce in the generated matrix. The initial load fixture uses an independently supplied
correct CRC at version 1; it does not depend on Kernel producing that CRC.

The observer's `CRC file metrics disagree with reconciled live files` error is its own assertion
over public statistics and reconciled scan metadata. Kernel successfully builds the snapshot;
this is not Kernel rejecting the table or reporting a Delta catalog condition. For writes, the
observer captures the actual persisted CRC bytes before making that assertion. Python passes
those bytes to the existing independent Lean checksum validator, which rejects the totals.
The later fresh load runs even when the writer's snapshot observation reports the discrepancy.

Reproduce after building the executables:

```sh
python3 formal/harness.py --no-build --no-shrink --batch-sizes 1 2 1024 --keep-going \
  --replay formal/diagnostics/crc-refresh-overcount.json
python3 formal/harness.py --no-build --no-shrink --batch-sizes 1 2 1024 --keep-going \
  --replay formal/diagnostics/crc-refresh-persisted.json
python3 formal/harness.py --no-build --no-shrink --batch-sizes 1 2 1024 --keep-going \
  --replay formal/diagnostics/crc-refresh-full-replay.json
```

The expected exit status is 1 while the defect remains. The first fixture runs its passing
disabled-replay control first. Writer fixtures run a passing control, write, then fresh read.
Their primary mismatch is `timeline.writtenChecksum`, independent of the observer assertion.

An independent [Rust example](../../test-utils/examples/crc-refresh-overcount.rs) creates a real
Parquet file, publishes the protocol-valid commits, and calls only public Kernel APIs. Its scan
returns one file, 482 bytes, and ten rows; both full-history checksum writing and incremental
advancement persist two files / 964 bytes. A fresh snapshot consumes the incorrect CRC. Both
paths reproduce at batch sizes 1, 2, and 1024. The `ANALYZE STATS` control safely declines the
checksum write at each batch size. Run from the repository root:

```sh
cargo run --locked -p test_utils --example crc-refresh-overcount -- full 1
cargo run --locked -p test_utils --example crc-refresh-overcount -- incremental 1
cargo run --locked -p test_utils --example crc-refresh-overcount -- control 1
```

The first two intentionally exit 1 when the final check detects the incorrect persisted totals;
the control exits 0. The file size is measured at runtime and may differ with Parquet versions.
This example does not depend on Lean or the differential harness.

Filed [#3858](https://github.com/delta-io/delta-kernel-rs/issues/3858) with complete Rust source,
output, and pinned protocol citations after the independent reproduction. The
[issue coverage audit](issue-coverage.md) records the broader open/closed duplicate search and
explains why the related CRC issues do not describe this failure.

## Declared search bounds

[`state_space.py`](../state_space.py) reuses the independent Lean oracle and Rust observer. It
compares every query, including queries after an earlier mismatch, and saves concrete inputs
for each new symptom group. Grouping supports triage; it does not prove a shared root cause.

- `short`: a fixed creation/Add prefix followed by every enabled word of the requested length.
  The alphabet includes empty commits, two transaction values, domain set/remove, live-file
  refresh/removal, and restoration of an absent file. There are 325 three-operation words and
  2,183 four-operation words. Immutable file metadata is retained across restoration.
- `logical`: two immutable physical paths, each absent or live with no DV or one of two DV IDs.
  Enabled transitions remove, restore, refresh, or atomically replace a logical identity.
  Two-file DV changes and refreshes also occur in one commit. There are 115 two-operation words
  and 1,179 three-operation words. Refreshes use `ANALYZE STATS` to exercise optional CRC fallback
  while avoiding the known provenance-dependent overcount.
- `catalog`: enumerate cached bases, old/new publication bounds, catalog bounds, targets,
  complete/novel staged tails, and checkpoint policy over a bounded history. Backward requests
  use cold controls because the Rust incremental builder documents updates to newer versions.
  This API restriction is not a Lean protocol rule.
- `maintenance`: delay V1/V2 checkpoints and partial/full CRCs around catalog ratification and
  physical publication. ICT-enabled CRC fixtures contain the required `inCommitTimestampOpt`.
- `writer`: seven one-operation words across JSON, partial/full CRC, V1, and V2 roots; four
  operation labels; disabled/unlimited CRC replay; cold/cached-forward writes; and fresh reads.
  The checkpoint variants also run without any prior CRC. Each request has its own storage.
- `permutation`: all 24 orders of an atomic four-action, two-path DV replacement, crossed with
  forward/reverse order of its preceding replacement and JSON/V1/V2 replay roots. The checkpoint
  at version 2 contains both live Adds and tombstones for their prior DV identities; version 3
  restores the earlier identities. This exercises the protocol's unordered-commit rule and
  tombstone suppression across batch boundaries.

Fixtures that create new DVs set `delta.enableDeletionVectors=true` before creation, as required
by [Deletion Vectors](../protocol/PROTOCOL.md#deletion-vectors). The corpus and generated histories
also check UUID table IDs and preserve physical file metadata across logical replacements.

Completed campaigns:

| Bounds | Queries | Result |
| --- | ---: | --- |
| Three-operation `short`, five representations, plus five-version `catalog`; batch 1 | 18,712 | 17,964 match; 728 CRC metric differences; 20 known #3851 staged-tail differences. |
| Four-operation `short`, partial CRC and V2 roots; batch 1 | 34,928 | 32,244 match; 2,684 CRC metric differences, split equally between cold and forward routes. |
| Catalog maintenance; batch 1 | 5,896 | All match; 1,732 CRC uses, 236 advances, 4,180 checkpoint selections. |
| Two-operation `logical` plus `writer`; batches 1 and 1024 | 11,008 | 10,784 match; 112 invalid emitted CRCs and 112 subsequent fresh-load metric differences. Logical cases all match. |
| Atomic DV permutations; batches 1, 2, 3, and 1024 | 4,608 | All match; 2,304 CRC advances and 3,072 checkpoint selections. |
| Three-operation `logical`; batch 1024 | 28,296 | All match; 7,074 CRC advances and 18,864 checkpoint selections. |

The reviewed three-operation/catalog campaign consumed 1,872 CRCs, including advances. The
four-operation campaign recorded 6,048 successful CRC advances and 16,122 checkpoint selections.
Counts overlap and include controls; they are not numbers of distinct bugs or disjoint states.
A later campaign ran 328 layout/batch combinations from 44 histories: 12 corrected corpus cases
and 32 generated histories starting at seed 20000, with 24 commits and batches 1 and 1024.
It matched 320 runs and found eight CRC overcount differences: seeds 20004, 20005, 20009, and 20023
at both batches. Removing the redundant Add at version 15, 13, 14, or 3 respectively makes every
affected run pass. Lean confirms all snapshots remain identical under those removals, so these
failures are further instances of the existing CRC finding rather than additional bug reports.

An earlier catalog-maintenance attempt omitted required ICT fields and consumed no CRCs; it is
excluded from the evidence above. An earlier catalog enumeration included unsupported backward
incremental API calls; those were removed before the reviewed campaign. An interrupted random
campaign that reused paths with changed physical metadata is also excluded.
The logical, permutation, and catalog-maintenance campaigns above were rerun after correcting
the DV enablement property. Earlier runs without that property are excluded. The older curated
corpus and incremental fixtures were also corrected to use UUIDs and immutable physical files.

Example searches:

```sh
python3 formal/state_space.py --families short catalog --depth 3 --catalog-versions 5
python3 formal/state_space.py --families short --depth 4 \
  --short-forms json-crc-partial v2-crc
python3 formal/state_space.py --families maintenance
python3 formal/state_space.py --families logical writer --depth 2 --batch-sizes 1 1024
python3 formal/state_space.py --families permutation --batch-sizes 1 2 3 1024
```

Searches with known discrepancies intentionally exit 1. Machine-readable bounds, counts, and
representative inputs are saved under `formal/.harness-failures/`. No expected state is computed
by the Python eligibility trackers. The search remains limited to modeled snapshot metadata;
it does not inspect actual data/DV file contents or establish conformance for all protocol states.
