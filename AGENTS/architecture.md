# Source navigation

This file helps contributors find implementation boundaries. It does not define public API
contracts or retell the connector workflow. Use the
[user guide](https://docs.delta.io/kernel/rust/) for introductions and connector workflows, and
[rustdoc](https://docs.rs/delta_kernel/latest/delta_kernel/) for API usage and behavior.
Source comments are authoritative for implementation gotchas, pitfalls, invariants, and low-level
design decisions. This map provides entry points and broader design context.

## Find the owning module

| Task | Start here | Related implementation |
|------|------------|------------------------|
| Load or refresh a snapshot | `kernel/src/snapshot/` | `log_segment/`, `crc/` |
| Build or execute a read | `kernel/src/scan/` | `log_replay/`, `actions/deletion_vector.rs` |
| Read changes between versions | `kernel/src/incremental_scan/`, `kernel/src/table_changes/` | `log_replay/` |
| Create or modify a table | `kernel/src/transaction/` | `committer/`, `partition/` |
| Write checkpoints or CRCs | `kernel/src/checkpoint/`, `kernel/src/crc/` | `actions/` |
| Implement engine capabilities | `kernel/src/lib.rs`, `kernel/src/engine/` | `default-engine/src/` |
| Change connector-driven execution | `kernel/src/coroutine/` | `kernel/src/committer/` |
| Change schemas or expressions | `kernel/src/schema/`, `kernel/src/expressions/` | `transforms/` |
| Change error types or propagation | `kernel/src/error.rs`, `kernel/src/lib.rs` | API result and iterator aliases |
| Change protocol feature checks | `kernel/src/table_features/` | `table_configuration.rs`, `actions/` |
| Work on catalog-managed tables | `kernel/src/committer/` | `delta-kernel-unity-catalog/` |

Search for the public type or operation before assuming these entry points are exhaustive. Module
layouts change more often than their ownership boundaries.

## Boundaries that matter in implementation work

Kernel handles the Delta protocol; connectors handle execution, distribution, and data flow.

```text
Compute engine (Spark, Flink, DuckDB, Polars, ...)
  -> Delta connector (implements the compute engine's data source API)
    -> Delta Kernel (protocol logic)
      -> Engine trait (I/O and computation boundary)
        -> DefaultEngine or a custom engine
          -> Storage and computation runtime
```

- Most operations delegate I/O and computation to `Engine`. The declarative JSON writer and the
  filesystem committer's declarative commit path use
  [coroutine channels](../kernel/src/coroutine/mod.rs) instead.
- For those writes, keep plan construction and commit logic in the async `_with_channel` body.
  The workflow and synchronous entry points share it. The
  [plan executor adapter](../kernel/src/coroutine/kernel/engine.rs) serves requests for the
  synchronous entry points. Keep executor calls in that adapter.
- Declarative scans, single-part checkpoint reconstruction, and minor log compaction share
  `action_reconciliation::plan` replay. `ActionSet` selects source schemas, required-leaf filters,
  and replay identities. `MetadataPlanner` normalizes each source before replay; scans prune before
  reconciliation and checkpoints apply retention afterward. Non-file-only V2 source reads skip
  sidecars. `Snapshot::compact_log` replays a published commit interval without retention and writes
  the compacted file through the engine's plan executor.
