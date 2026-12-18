# Declarative snapshots and composed read certificates

Recorded on 2026-11-12 at Kernel revision `074aebc7599eb98bd326c2c265e48984912701ad`, with the
uncommitted specification and harness in this branch. The normative source remains the pinned
[PROTOCOL.md](../protocol/PROTOCOL.md): Action Reconciliation, Checkpoints, Version Checksum File
Schema, and the DV reader requirements. No Kernel implementation defines the core semantics.

## Contract and useful proofs

`SnapshotResult` in [Snapshot.lean](../DeltaProtocol/Snapshot.lean) requires unique output keys and
exactly the latest retained, projected action at every possible key. Projection and retention
follow reconciliation, so a discarded removal cannot resurrect an older Add. The definition
does not choose a loading algorithm, cache, checkpoint, CRC, or traversal order.

- `SnapshotResult.unique` derives permutation equality of any two correct representations.
  `SnapshotOutput.totals_unique` then derives identical file counts and byte totals, including
  full versus incremental builds. A refreshed Add cannot contribute a second file.
- `SnapshotResult.of_reconstruction` reuses the inductive root/tail witnesses for creation,
  checkpoints, supplied CRC fields, and represented whole-range tails. An omitted CRC field
  provides no witness for that namespace. `of_projected_checkpoint` also handles permitted
  checkpoint payload omission through an arbitrary suffix.
- `SnapshotResult.same_live_files` derives the live-file domain required by reads.
  `reads_sound` transfers a correct read of observed records to the authoritative history.

[SnapshotCertificate.lean](../Conformance/SnapshotCertificate.lean) implements a finite map check.
Its equivalence proof uses the independently proved latest-reference law, checks the union of
history/output keys, and proves both sides absent outside that support. It rejects missing,
extra, stale, or duplicate records and wrong target/required totals. A generated expected snapshot
is not a premise of this check.

The JSON adapter submits actual Rust snapshots with targets obtained from requested queries.
Physical row certificates also carry those actual snapshots. A missing or rejected snapshot
cannot fall back to canonical generated files. `snapshot_and_rows_sound` in
[Physical.lean](../Conformance/Physical.lean) composes the two checkers into correct reads of the
authoritative history. The row checker handles duplicate values and arbitrary output order.

## Bounded runs

All runs below passed with zero differences. Counts refer to observed executions, not distinct
table states or complete protocol coverage. Earlier read-only certificates are separate evidence.

| Campaign | Bounds | Accepted snapshot checks | Composed row checks |
| --- | --- | ---: | ---: |
| [Ordinary replay](snapshot-certified-replay-results.json) | Corpus plus 16 seeded 12-commit histories; 300 layout/batch runs; JSON/checkpoint/CRC combinations; batches 1/2/1024 | 9,657 | — |
| [Independent storage](snapshot-certified-storage-results.json) | 163 histories, 489 runs, 9,864 queries; V1/V2, partial/full CRCs, missing/complete roots and retained commit masks | 7,908 | — |
| [Incremental timelines](snapshot-certified-incremental-results.json) | 32 histories, 64 runs, 26,056 queries; JSON/V1/V2, evolving CRCs, cleanup, cached/chained/original-base updates; batches 1/1024 | 25,462 | — |
| [Public writes](snapshot-certified-writes-results.json) | 456 programs, 800 successful writes, eight expected rejections; five current-read modes plus historical reads; 396 CRCs and 216 V1 checkpoints | 5,752 | — |
| [Physical small rows](snapshot-and-rows-results.json) | Mask 5, both DV encodings/locations, all four roots, mapping none/name/id, batches 1/1024; 48 scenarios, 96 runs | 1,776 | 1,776 |
| [Physical container boundary](snapshot-and-rows-boundary-results.json) | One V1, array/bitset, inline-DV scenario with 65,539 rows; mapping none, batch 1024; five selected loads | 5 | 5 |
| Total recorded checks | Campaigns overlap in modeled operations | 50,560 | 1,781 |

The incremental run includes 10,882 skipped-version updates, 5,944 chained updates, 5,088 updates
after cleanup, and 4,752 crossing checkpoints. These categories overlap. Its 594 required
rejections receive no successful-output certificate. The storage run also has 381 missing-anchor
queries where either rejection or the correct projected snapshot is permitted; only actual
successful outputs contribute to its certificate count.

A separate reader-path smoke run passed all 720 queries and 3,600 partition checks across 36
string/multi-column schedules, JSON/V1-parsed/V2-parsed roots, and batches 1/1024. Its query
comparisons also require snapshot acceptance; those checks are excluded from the recorded total
above. General predicate-pruning semantics remain outside these proofs.

No new distinct Kernel defect was found in this campaign. Previous findings are preserved in the
[issue audit](issue-coverage.md) and [public-write report](public-writes.md). The known cached
same-version handle after cleanup remains opt-in and is excluded from passing physical schedules.

## Validation and reproduction

The full Lean build and transitive axiom audit pass, as do 133 Python tests, all four observer
tests, pinned protocol/error-catalog checks, inventory checks, Rust formatting, observer-target
Clippy, and workspace documentation. The architecture test keeps core imports independent of
adapters. Fault tests reject namespace corruption, wrong totals/targets, lost duplicate rows,
forged occurrences, missing checker results, and correct rows paired with a corrupt snapshot.
They also corrupt both expected and actual ordinary outputs to verify that agreement cannot
bypass the snapshot checker.

The later [interaction-campaign recheck](interactions.md) passes observer-target and workspace
Clippy with all features, workspace documentation, and 139 Python tests in this checkout. The
133-test count above records the earlier snapshot campaign.

From the repository root, after building Lean and the Rust observer:

```sh
python3 -m unittest discover -s formal -p 'test_*.py'
python3 formal/harness.py --no-build --cases 16 --commits 12
python3 formal/harness.py --no-build --storage-only
python3 formal/harness.py --no-build --incremental-only --cases 4 --commits 12 \
  --batch-sizes 1 1024
python3 formal/write_space.py --depth 2 --batch-sizes 1 1024 \
  --kernel target/debug/examples/protocol-observer
python3 formal/physical_space.py --masks 5 --batch-sizes 1 1024 \
  --kernel target/debug/examples/protocol-observer
python3 formal/physical_space.py --profiles boundary --masks 5 --forms v1 --mappings none \
  --limit 1 --quick-loads --batch-sizes 1024 --kernel target/debug/examples/protocol-observer
python3 formal/state_space.py --families reader --reader-profiles string multi \
  --reader-forms json v1-parsed v2-parsed --batch-sizes 1 1024
cargo clippy --locked -p test_utils --example protocol-observer \
  --features delta_kernel/check-constraints-in-dev -- -D warnings
cargo test --locked -p test_utils --example protocol-observer \
  --features delta_kernel/check-constraints-in-dev
```

## Remaining assumptions

The specification-to-prose mapping still requires human review. The checker proves selected
decoded snapshot observations, not all action payload fields or commit provenance. The concrete
adapter retains nonexpired fixture tombstones, omits removed domains, and optionally selects a
reader-only view. General retention policy and timestamp resolution require separate refinement.
Snapshot availability, catalog authority and artifact contents retain their existing witnesses
and harness checks; successful-output certification does not prove a discovery strategy correct.

JSON decoding/projection, physical Parquet/DV interpretation, SQL/type semantics and storage
publication/durability are explicit assumptions. Public-write rows are independently compared
with requested effects; this campaign certifies their snapshots, while the composed occurrence
theorem is exercised by the separate physical fixtures. Untested Rust executions and all remaining
protocol features are not universally verified. See [CONFORMANCE.md](../CONFORMANCE.md).
