# Incremental snapshot diagnostics

These requests preserve differences discovered while extending coverage. They are separate from
the passing matrix. Their expected observations remain supplied by Lean.

The [interaction search](interactions.md) combines longer file/transaction/domain/metadata
histories with independent artifact schedules. It retains known failures and records every
mismatch, while requiring the proved snapshot certificate for successful comparisons.

The [snapshot certification campaign](snapshot-certification.md) checks actual returned snapshots
against a proved declarative contract and composes them with physical row certificates. Its
passing runs and proof assumptions are recorded separately from the preserved failures below.

The [public-write campaign](public-writes.md) adds physical Parquet rows, emitted checkpoints/CRCs,
clock bounds and cold/incremental/historical reads. It preserves a new V1 checkpoint producer
discrepancy: non-null Remove statistics remain in checkpoint Parquet bytes after a delete.
The [whole-range replay campaign](replay-partitions.md) separately checks all exact compacted-range
partitions in 4,096 bounded storage inventories, with no disagreements.

The [finite writer-law campaign](writer-legality.md) records a passing bounded search over legal
and illegal histories, with independently supplied rows/constraints and accepted-history Rust
reads across JSON/checkpoint/CRC layouts. It distinguishes coverage and fixture defects from
new Kernel bugs.

The [open-issue reproductions](github-issues.md) record additional catalog/incremental discovery,
publication, freshness, replay-boundary, stale-hint, and maximum-version findings. That page
distinguishes logical availability from supplemental API assertions.

The [bounded state-space search](state-space.md) found a CRC refresh overcount, including incorrect
persisted checksum totals. It records reduced load/writer reproducers, controls, search bounds,
and the distinction between an observer assertion and Kernel rejecting a table.

The [protocol invariant campaign](protocol-invariants.md) tests replay partitioning, latest-wins
updates, optional artifacts, and provenance. It records a separate local CRC-assisted loading
failure for arbitrary JSON provenance, with a public-API Rust reproducer.

The [CCv2 migration campaign](ccv2-migrations.md) checks authority changes, asynchronous ordinary
publication, and the published downgrade boundary before filesystem successors. It distinguishes
protocol representation laws from the maintainer-supplied migration sequence and live UC behavior.

The [declarative metadata search](declarative-plans.md) checks unfiltered live-file reconciliation
through Kernel-produced plans and the test-only sync executor, with independent Lean expectations
and paired imperative controls. It does not cover a connector's native plan execution.

The [log compaction search](log-compaction.md) exercises dormant compaction paths in an isolated
worktree. It records partial-range file/domain resurrection, partition pruning controls, and
distributed sidecar replay, while leaving supported Kernel behavior and the Lean core unchanged.

The [reader state-space campaign](reader-state-space.md) extends the pruning checks to typed and
multi-column partitions, mapping modes, logical renames, and parsed checkpoint columns. It also
reruns atomic DV action permutations on a newer upstream revision.

The [GitHub coverage audit](issue-coverage.md) maps every reproduced finding to existing issues,
distinguishes related CRC work from an exact match, and keeps the cached-handle contract question
separate from confirmed defects.

## A cached same-version handle after cleanup

[`incremental-noop-after-cleanup.json`](incremental-noop-after-cleanup.json) publishes versions
0–3, loads a snapshot at 3, then independently installs checkpoint 3 and removes JSON commits 0–2.
The checkpoint's anchor JSON remains. The resulting storage has a valid reconstruction of 3.

Observed locally on 2026-11-08:

| Query | Result |
| --- | --- |
| Cold load of 3 | Succeeds through checkpoint 3. |
| Existing handle explicitly pinned to 3 | File-not-found while reading deleted JSON commit 2. |
| Unpinned refresh of that handle | Succeeds at 3 through checkpoint 3. |
| Advance the original handle after publishing 4 | Succeeds at 4. |
| Advance the refreshed handle to latest | Succeeds at 4. |

The same-version API path reuses the cached snapshot, including its older storage references.
The protocol specifies reconstructible table state; it does not specify the lifetime of a Rust
snapshot object. Determining whether this should be an implementation fix or an explicit caller
contract remains open. The reproducer records the actual read failure without assigning a Delta
catalog condition to it.

Run from the repository root after building the executables:

```sh
python3 formal/harness.py --no-build --batch-sizes 1 --no-shrink \
  --replay formal/diagnostics/incremental-noop-after-cleanup.json
```

The current result is exit 1 with `loads.available` at stage 1, query 1. A future fix should make
the request match without changing its expected state. Driver tests verify that Lean accepts the
fixture and requires success for all its cold, cached, refreshed, and advancing loads.

The [column-writer campaign](column-writes.md) adds protocol-derived generated/default/identity
obligations, unordered identity-batch induction, and 11,527 independent finite comparisons.
It found no new Kernel bug and performs no Rust write comparisons. Its inputs explicitly supply
SQL results, actual writes, and live column meanings.
