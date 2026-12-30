# Checkpointing

A **checkpoint** records the state of a Delta table at a specific version. Readers can
start there and skip earlier JSON commits. V1 stores the state in a single Parquet file.
V2 can move file actions into separate Parquet files called **sidecars**.

## When to checkpoint

Kernel does not checkpoint automatically. Your application decides when to trigger one.
The table property `delta.checkpointInterval` controls the recommended frequency. You can
read it via `snapshot.table_properties().checkpoint_interval`, which returns an
`Option<NonZero<u64>>` representing the number of commits between checkpoints (e.g., 10
means checkpoint every 10 commits).

## The simple path: `Snapshot::checkpoint()`

The easiest way to write a checkpoint is the convenience method on `Snapshot`:

```rust,no_run
# extern crate delta_kernel;
# extern crate delta_kernel_default_engine;
# use std::sync::Arc;
# use delta_kernel_default_engine::DefaultEngine;
# use delta_kernel_default_engine::storage::store_from_url;
use delta_kernel::checkpoint::CheckpointSpec;
# use delta_kernel::snapshot::CheckpointWriteResult;
# use delta_kernel::Snapshot;
# fn main() -> delta_kernel::Result<()> {
# let url = delta_kernel::try_parse_uri("/tmp/table")?;
# let engine = DefaultEngine::builder(store_from_url(&url)?).build();
let snapshot = Snapshot::builder_for(url).build(&engine)?;
let (result, new_snapshot) = snapshot.checkpoint(&engine, &CheckpointSpec::default())?;
match result {
    CheckpointWriteResult::Written => println!("Checkpoint written"),
    CheckpointWriteResult::AlreadyExists => println!("Checkpoint already exists"),
}
# Ok(())
# }
```

`checkpoint()` takes a `&SnapshotRef` (i.e., `&Arc<Snapshot>`) and returns a
`delta_kernel::Result<(CheckpointWriteResult, SnapshotRef)>`. The returned `SnapshotRef` reflects
the new checkpoint when `Written`, or the original snapshot when `AlreadyExists`.

Kernel reads the log, reconciles actions, writes the checkpoint, and updates the
`_last_checkpoint` hint unless the snapshot already observed a newer hint.

### Choosing the format

`CheckpointSpec::default()` follows the table policy and stores file actions inline.
Kernel writes V2 when the table supports the `v2Checkpoint` feature and sets
`delta.checkpointPolicy` to `v2`. A classic or unset policy selects V1 even when the
table supports V2.

Pass `&CheckpointSpec::V1` to write V1 on a V2 table. This leaves the policy unchanged
for future writes. When migrating a caller that previously passed `None`, check the
policy on V2-capable tables. The old default selected V2 on feature support alone.

To split file actions into sidecars when the policy selects V2, pass
`V2CheckpointOptions::with_sidecars(None)`. The default target is 50,000 actions
per sidecar. A batch can take the file over that target. V1 ignores the sidecar options.

```rust,no_run
# extern crate delta_kernel;
# use delta_kernel::{Engine, Result};
# use delta_kernel::snapshot::SnapshotRef;
use delta_kernel::checkpoint::{CheckpointSpec, V2CheckpointOptions};
# fn write(snapshot: &SnapshotRef, engine: &dyn Engine) -> Result<()> {
let options = V2CheckpointOptions::with_sidecars(None);
let spec = CheckpointSpec::UseCheckpointPolicy(options);
let (result, updated_snapshot) = snapshot.checkpoint(engine, &spec)?;
# Ok(())
# }
```

> [!NOTE]
> `checkpoint()` calls `ParquetHandler::write_parquet_file` to write the checkpoint and
> `StorageHandler::head` to retrieve its metadata. The `DefaultEngine` implements both.
> If you use a custom engine, make sure it provides working implementations of both.

## After a commit

The most common time to checkpoint is right after a successful commit. The post-commit
snapshot gives you a checkpoint-ready `SnapshotRef`:

```rust,ignore
let committed = match txn.commit(&engine, &FileSystemCommitter)? {
    CommitResult::Committed(c) => c,
    _ => panic!("unexpected result"),
};

if let Some(snapshot) = committed.post_commit_snapshot() {
    snapshot.checkpoint(&engine, &CheckpointSpec::default())?;
}
```

> [!WARNING]
> For catalog-managed tables, you must
> [publish](../catalog_managed/writing.md) the commit before checkpointing.
> `create_checkpoint_writer(&engine)` returns an error if the snapshot is not published.

## The custom path: `CheckpointWriter`

If you need control over how the checkpoint file is written, use the lower-level
`CheckpointWriter` API. `create_checkpoint_writer(&engine)` consumes an `Arc<Snapshot>`:

```rust,ignore
// 1. Create a CheckpointWriter from a snapshot (consumes the Arc<Snapshot>)
let writer = snapshot.create_checkpoint_writer(&engine)?;

// 2. Get the path where the checkpoint should be written
let checkpoint_path = writer.checkpoint_path()?;

// 3. Get the checkpoint data as an ActionReconciliationIterator
let checkpoint_data = writer.checkpoint_data(&engine)?;
let state = checkpoint_data.state();

// 4. Write data to storage (engine-specific).
//    You must fully consume the iterator and write all data.
let lazy_data = checkpoint_data
    .map(|r| r.and_then(|f| f.apply_selection_vector()));
// ... write lazy_data to checkpoint_path in your own way ...

// 5. Get file metadata (size, modification time, etc.)
let file_meta = engine.storage_handler().head(&checkpoint_path)?;

// 6. Build LastCheckpointHintStats from the now-exhausted iterator state.
//    Use 0 for num_sidecars on V1 checkpoints or V2 checkpoints without sidecars.
let state = Arc::into_inner(state)
    .ok_or_else(|| KernelError::internal_error("checkpoint state Arc still has other references"))?;
let last_checkpoint_stats = LastCheckpointHintStats::from_reconciliation_state(
    state,
    file_meta.size,
    0, // num_sidecars
)?;

// 7. Finalize. Writes the _last_checkpoint hint file.
writer.finalize(&engine, &last_checkpoint_stats)?;
```

The key requirement is that the data iterator must be **fully consumed** before building
the `LastCheckpointHintStats`. `LastCheckpointHintStats::from_reconciliation_state` returns
an error if the iterator has not been exhausted. Because `finalize()` reads the action
counts from the stats struct rather than from the iterator, you build the stats first and
then pass them to `finalize()`.

### Format selection for custom writers

`create_checkpoint_writer` chooses V2 whenever the table supports `v2Checkpoint`.
Otherwise it writes V1. Use `Snapshot::checkpoint` to follow `delta.checkpointPolicy`
or request sidecars.

## Deciding when to checkpoint

After a successful commit, `CommittedTransaction` exposes a `PostCommitStats` struct through
`post_commit_stats()`. You can use these stats to decide whether to trigger a checkpoint or
other maintenance operations.

`PostCommitStats` has two fields:

| Field | Meaning |
|-------|---------|
| `commits_since_checkpoint` | Number of commits since the last checkpoint. Commit 0 counts as a checkpoint. |
| `commits_since_log_compaction` | Number of commits since the last log compaction or checkpoint. A checkpoint resets this counter too. |

The typical pattern is to check `commits_since_checkpoint` against the table's
`delta.checkpointInterval` property and checkpoint when the threshold is reached:

```rust,ignore
let committed = match txn.commit(&engine, &FileSystemCommitter)? {
    CommitResult::Committed(c) => c,
    _ => panic!("unexpected result"),
};

let stats = committed.post_commit_stats();
let interval = committed
    .post_commit_snapshot()
    .map(|s| {
        s.table_properties()
            .checkpoint_interval
            .map(|n| n.get())
            .unwrap_or(10)
    })
    .unwrap_or(10);

if stats.commits_since_checkpoint >= interval {
    if let Some(snapshot) = committed.post_commit_snapshot() {
        snapshot.checkpoint(&engine, &CheckpointSpec::default())?;
    }
}
```

See [Version Checksums](./version_checksums.md) for the recommended full
post-commit pattern that includes writing a CRC file before checkpointing.

## Log compaction

Log compaction aggregates an inclusive range of commit JSON files into a compacted file,
reducing the number of files Kernel reads when planning scans. Kernel automatically
selects available compactions for scans that fit the target version and checkpoint boundaries
when the table does not enable adaptive metadata. Snapshot reconstruction from a storage listing
uses original commits and checkpoints. Kernel skips empty compactions discovered through storage
listing. A snapshot hint can supply an empty compaction for a range with no surviving actions.

Keep the original commits: commit-level APIs such as Change Data Feed and timestamp lookup
still need them.

> [!NOTE]
> Writes are supported only with `declarative-plans`, via `Snapshot::compact_log()`,
> and require an engine with a plan executor. `Snapshot::log_compaction_writer()` still
> returns an error, and `should_compact()` returns `false`.
> See [issue #2337](https://github.com/delta-io/delta-kernel-rs/issues/2337) for tracking.

## What's next

- [Version Checksums](./version_checksums.md) for writing CRC files after every commit
- [Appending Data](../writing/append.md) to learn about writing data and committing
- [Catalog-Managed Tables](../catalog_managed/overview.md) to understand publishing
  commits for catalog-managed tables
