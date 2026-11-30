# Public writes and physical row conformance

This campaign creates real tables and writes nullable-long Parquet data through public Rust APIs.
It uses the pinned [PROTOCOL.md](../protocol/PROTOCOL.md), rather than Kernel implementation rules,
to check emitted representations and observed effects. The tested revision is
`074aebc7599eb98bd326c2c265e48984912701ad`, with the uncommitted observer/specification in this branch.

`write_space.py` enumerates words over append-A, append-B, empty commit, replace-all, delete-all,
and a row-preserving rearrangement. Appends include duplicate values, NULL, negative and zero
values. Profiles are ordinary, in-commit timestamps, append-only, and append-only with timestamps.
Append-only words use append/empty; four additional programs attempt forbidden live-file removals.
Artifact production is enabled or disabled, and batch sizes are 1 and 1024. Requested row
multisets come from the operations, independently of emitted actions and Lean's reconciliation.

Every program checks:

- Post-commit, cold pinned, latest, incremental-from-previous, and incremental-from-original reads,
  plus cold reads of every historical version. Both selected state and actual rows are compared.
- Emitted Add sizes, physical Parquet row counts, and supplied nullable-long statistics. Tight
  extrema/null counts must be exact; wide bounds may be conservative.
- Modeled writer legality using independently decoded physical rows. Rearrangements preserve
  duplicate row multiplicities. Expected append-only rejections retain the prior state and version.
- Persisted data/log bytes remain unchanged after later writes or rejected operations.
- Actual checksum JSON and classic V1 checkpoint Parquet bytes against the independent history.
  Checksum histograms and DV metrics are checked when supplied, without requiring optional fields.
- Enabled ICT provenance is physically first, is a signed long, and satisfies captured clock/max
  bounds. This is physical harness evidence; upgrade and timestamp-travel semantics remain open.

CI uses depth two. The [final passing run](public-writes-latest-results.json) covers 456 programs,
800 successful writes, eight expected rejections, 5,752 state comparisons, 5,752 actual row
comparisons, 396 emitted CRCs, 216 emitted V1 checkpoints and 628 ICT commits. All five read modes
are included. There were no differences.

The [depth-three run](public-writes-results.json) covers all 2,400 programs. There are 1,872 fully
matching programs and 528 occurrences of the single checkpoint discrepancy below. Its counters
include 29,016 state/row comparisons for the fully matching programs only. Every failing program
passed the preceding row/state checks, but those comparisons are not included in its counters.
This earlier run used four read modes; the subsequently added latest-read mode is checked by the
final depth-two run and reduced reproduction. No second failure category was found. A failed
artifact validation does not certify that artifact, even when its preceding row comparisons passed.

## V1 checkpoints preserve Remove statistics

The reduced [complete trace](checkpoint-remove-statistics.json) uses two writes:

1. Append rows `[NULL, 1, 1]` in a real Parquet file.
2. Delete all rows and write a classic V1 checkpoint.

The emitted checkpoint contains a Remove for the deleted file with non-null `stats`, including
`numRecords`, `nullCount`, and extrema. The [checkpoint clause](../protocol/PROTOCOL.md#checkpoints-1)
states that the checkpoint Remove struct does not contain `stats` and `tags`; these fields belong
only in JSON commits. This is a producer representation discrepancy. The observed rows and
snapshot state in the reduced trace agree with the requested delete; no data-loss claim follows.

The standalone [Rust example](../../test-utils/examples/checkpoint-remove-statistics.rs) creates
the table, appends the physical file, deletes it and checkpoints through public APIs. It decodes
the checkpoint with Parquet/Arrow independently of Kernel reconciliation and needs no Lean/Python:

```sh
cargo run --locked -p test_utils --example checkpoint-remove-statistics -- 1
cargo run --locked -p test_utils --example checkpoint-remove-statistics -- 1024
```

Both batch sizes reproduce non-null `remove.stats` and exit 1. Before deletion, the example
observes three rows; the post-delete and fresh checkpointed snapshots both return zero rows.
The example passes targeted Clippy. [Issue #3936](https://github.com/delta-io/delta-kernel-rs/issues/3936)
contains the full source, observed output and pinned protocol citation.

The oracle previously compared opaque payloads exactly and would reject valid omission of these
fields. `CheckpointProjection.lean` now gives a key-preserving payload projection and a universal
tail-composition proof. The codec applies that projection to JSON history and separately rejects
non-null checkpoint copies. The correct-omission and incorrect-retention cases have regressions.
The new finding follows a newly modeled protocol clause; it was not detected by the old checker.

Reproduce after building the observer and Lean executable:

```sh
python3 formal/write_space.py --replay formal/diagnostics/checkpoint-remove-statistics.json \
  --kernel target/debug/examples/protocol-observer
```

Expected current result: exit 1, with `checkpoint Remove records must omit stats and tags` in the
saved validation evidence. To continue the complete finite campaign after differences:

```sh
python3 formal/write_space.py --depth 3 --batch-sizes 1 1024 --keep-going \
  --kernel target/debug/examples/protocol-observer --report /tmp/public-writes.json
```

GitHub searches across all issue states on 2026-11-12 found no exact preexisting report for
checkpoint Remove statistics. Initial searches used `checkpoint stats` (11 results),
`checkpoint tags` (0), and `remove stats` (0). Before filing #3936, focused searches covered
`checkpoint remove stats`, `"tombstone" "checkpoint"`, and `"checkpoint" "tags"`.
Issues #2197 and #2832 concern Add statistics; #76 concerns skipping tombstones on reads, and
#2767 concerns splitting V2 sidecar actions. None describes this physical writer discrepancy.
This search is not proof that no differently worded report exists.

The fixture has one nonpartitioned nullable-long column and no physical DVs. It does not establish
general SQL/schema/feature correctness, retention cleanup, crash behavior, or concurrent commits.
The separate finite column-law search still supplies explicit generated/default/identity meanings;
this campaign does not turn those into physical Rust write-validation evidence.
