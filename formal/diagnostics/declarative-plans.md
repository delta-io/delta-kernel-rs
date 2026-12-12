# Protocol conformance through declarative metadata plans

The plan algebra is Kernel-specific. Its unfiltered live-file result still has a protocol
contract: reconcile Add/Remove actions by logical file identity and retain the latest live Adds.
The `declarative` search family tests that result against the existing Lean oracle. It adds no
plan definitions, executor behavior, or Rust API details to core Lean.

## Executor and comparison

`DefaultEngine` does not supply a plan executor. The optional
[`declarative` observer adapter](../../test-utils/examples/protocol-observer/declarative.rs)
delegates ordinary I/O to that engine and attaches Kernel's test-only `SyncPlanExecutor` for
local plan execution. This is a reference executor, not a connector's native query engine.

For every loaded snapshot the observer:

1. Executes the ordinary metadata scan.
2. Builds and executes `declarative_metadata_scan_plan`.
3. Compares the normalized file observations from both paths, retaining duplicates.
4. Supplies the planned file observations to the existing Lean comparison, alongside the
   independently observed protocol, metadata, tombstones, transactions, domains, and totals.

The file observation includes path, derived DV identity, size, modification time, partition
values, and parsed JSON statistics. Other Add fields are not compared. The plan output uses
the default JSON statistics options, with no predicate.

Each planned fixture has an identical imperative-only control. The Rust worker also reports
successful query-plan execution and node counts. The search requires that evidence, rejects
unexpected plan execution in controls, and counts each worker response once. Counts include
checkpoint-shape inspection queries and repeated plan-node instances; they are not distinct
operators or a measure of complete plan coverage.

## Bounded histories

The existing two-file eligibility generator supplies legal action words. Each physical path can
be absent or live with no DV or one of two DV identities. Enabled transitions remove, restore,
recommit, or atomically replace an identity; both paths can change in one commit. Physical file
metadata stays immutable. Lean alone computes reconciled states and validates all artifacts.

The family crosses:

- JSON, V1 checkpoint, and V2 Parquet checkpoint with sidecar roots.
- Absent CRCs, CRCs without `allFiles`, and full CRCs.
- Cold loads and advances from a snapshot cached before checkpoint installation and cleanup.
- Disabled, zero-commit, one-commit, and unlimited incremental CRC replay.
- Planned observations and imperative controls, at engine batch sizes 1 and 1024.

Batch sizes vary `DefaultEngine` reads and snapshot construction; the sync reference executor
uses its own batching. This does not establish plan correctness under arbitrary batch splitting.

Recommits use `ANALYZE STATS` provenance so the separately reproduced CRC refresh overcount
does not obscure plan reconciliation. This operation name is a test routing choice, not a
protocol reconciliation rule. When depth is zero, checkpoint cases omit pre-cleanup same-version
handles; their contract question is retained in the [separate diagnostic](README.md).

Build the optional observer and run from the repository root:

```sh
cargo build --locked -p test_utils --example protocol-observer \
  --features declarative-plans,delta_kernel/vendored-protoc
python3 formal/state_space.py --families declarative --depth 2 --batch-sizes 1 1024 \
  --failures formal/.harness-failures/declarative
```

The search uses the usual built Lean worker. `vendored-protoc` supplies the compiler needed by
Kernel's plan feature. An observer built without `declarative-plans` rejects planned requests
explicitly; it cannot silently fall back to the imperative path.

## Results

Tested on 2026-11-09 against Kernel `90400e1d283977758f7015826d799677861b7c61`:

| Bound | Schedules | Planned/control runs | Compared loads | Result |
| --- | ---: | ---: | ---: | --- |
| One suffix transition | 198 | 198 / 198 | 3,168 | All match. |
| Two suffix transitions | 2,070 | 2,070 / 2,070 | 33,120 | All match. |

The one-step search executed 3,718 query plans and 23,298 plan-node instances. Its machine-readable
summary is in `formal/.harness-failures/declarative-depth1-90400e1d/summary.json`.

The two-step search executed 40,710 query plans and 250,010 plan-node instances. Its comparisons
split evenly between 16,560 planned loads and 16,560 imperative controls. It recorded 5,520 CRC
advances and 22,080 checkpoint selections, including controls, with no invalid fixtures or
differences. Its summary is in
`formal/.harness-failures/declarative-depth2-90400e1d/summary.json`.

Validation also passed the 57 Python driver tests, four Rust observer tests with the optional
feature enabled, a default-feature observer build check, workspace formatting/linting, and
workspace documentation. Core Lean files remain unchanged.

## Limits

This verifies finite unfiltered metadata observations through the planner and reference executor
together. A failure needs triage between the planner, executor, and adapter. Shared Kernel
execution helpers mean agreement with the imperative control alone is insufficient; the Lean
comparison remains the independent protocol expectation.

Arbitrary relational operators, protobuf transport, optimizer rewrites, native connector
execution, output-option combinations, richer schemas, partitioned tables, and catalog migration
plans remain outside this campaign. There is no claim to verify data rows or actual DV contents.

Predicate pruning needs a separate no-false-negative oracle: two correct planners may retain
different extra files. Exact equality of their selected file sets would overconstrain that
protocol obligation. Declarative transaction commits are unimplemented at this revision, so the
family makes no write-conformance claim. No new GitHub issue was filed.
