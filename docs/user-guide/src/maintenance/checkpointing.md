# Checkpointing

A **checkpoint** records the table state at a specific version so readers can skip earlier
JSON commits. V1 stores that state in a single Parquet file. V2 can store file actions in
separate Parquet files called sidecars and reference them from a Parquet or JSON root.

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
use delta_kernel::checkpoint::{
    CheckpointMode, CheckpointOutcome, CheckpointSpec, V2CheckpointOptions,
};
# use delta_kernel::Snapshot;
# fn main() -> delta_kernel::Result<()> {
# let url = delta_kernel::try_parse_uri("/tmp/table")?;
# let engine = DefaultEngine::builder(store_from_url(&url)?).build();
let snapshot = Snapshot::builder_for(url).build(&engine)?;
let spec = CheckpointSpec::UseCheckpointPolicy(V2CheckpointOptions {
    mode: CheckpointMode::PreferIncremental,
    ..V2CheckpointOptions::with_sidecars(None)
});
let result = snapshot.checkpoint(&engine, &spec)?;
match result.outcome {
    CheckpointOutcome::Written => println!("Checkpoint written"),
    CheckpointOutcome::AlreadyExists => println!("Checkpoint already exists"),
    CheckpointOutcome::Skipped(reason) => println!("Skipped checkpoint for {reason}"),
}
let new_snapshot = result.snapshot;
# Ok(())
# }
```

Kernel writes V2 when the table supports the `v2Checkpoint` feature and sets
`delta.checkpointPolicy` to `v2`. Otherwise, Kernel writes a full classic V1 checkpoint and ignores
all V2 options, including the construction mode. If you're migrating from the previous API, check
the policy on V2-capable tables before relying on sidecars. The previous API selected V2 on feature
support alone.

Use `V2CheckpointOptions::default()` for inline file actions. The example enables sidecars
with the default target of 50,000 file actions per sidecar. Set `V2CheckpointOptions::naming` to
`V2CheckpointNaming::UuidJson` or `V2CheckpointNaming::UuidParquet` for a UUID root.
The default root name is classic and all sidecars use Parquet.
The default engine buffers the entire JSON root before upload. For large checkpoints,
enable sidecars or use a Parquet root to limit memory use.

- `Full` rewrites the checkpoint, including any inherited sidecars.
- `PreferIncremental` tries to reuse all inherited sidecars. If reuse is ineligible,
  Kernel finishes a full checkpoint and records the reason in `result.report.fallback`.
- `IncrementalOnly` returns `Skipped(reason)` if V2 reuse is ineligible, including for inline
  V2 output. The attempt can leave unreferenced tail sidecars for metadata cleanup.

To request V1 regardless of table policy, use `CheckpointSpec::ForceV1`. This performs
full construction. `CheckpointSpec::default()` follows policy and defaults to full inline
construction.

The sizing hint controls newly written sidecars. `SidecarOptions::max_sidecar_age`
controls reuse and defaults to 24 hours. Kernel caps a configured age at the smaller
checkpoint/log retention minus six hours. Both retentions must be at least 48 hours
for reuse. The margin assumes stable retention settings and accurate timestamps.

For a consolidation recommendation, read the summary and pass the same sidecar options
that the writer will use. The helper performs no additional I/O, considers base counts
only, and returns `Full` or `PreferIncremental`. It recommends full construction when
packing could approximately halve the sidecar count. Writer eligibility checks still apply.

For structured collation statistics, Kernel compares the schema selected from the first active
tail Add with the base sidecar schema. A mismatch declines reuse. A tail without active Adds
can retain the inherited statistics schema.

```rust,no_run
# extern crate delta_kernel;
# use delta_kernel::{Engine, SnapshotRef};
use delta_kernel::checkpoint::{
    CheckpointMode, CheckpointSpec, SidecarOptions, V2CheckpointOptions,
};
# fn checkpoint(snapshot: &SnapshotRef, engine: &dyn Engine) -> delta_kernel::Result<()> {
let sidecar_options = SidecarOptions::default();
let summary = snapshot.reader().get_checkpoint_summary(engine)?;
let mode = CheckpointMode::recommend(summary.as_deref(), &sidecar_options);
let spec = CheckpointSpec::UseCheckpointPolicy(V2CheckpointOptions {
    sidecars: Some(sidecar_options),
    mode,
    ..Default::default()
});
snapshot.checkpoint(engine, &spec)?;
# Ok(())
# }
```

A successful write returns an updated snapshot. A skip or an existing checkpoint returns
the original snapshot. I/O failures propagate as errors. Custom engines need the appropriate
Parquet and JSON writers and `StorageHandler::head` for size verification.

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

The lower-level `create_checkpoint_writer` selects the format from feature support alone.
Use `Snapshot::checkpoint` to honor `delta.checkpointPolicy` and configure V2 naming.

| Table feature | Checkpoint format |
|---------------|-------------------|
| No `v2Checkpoint` | Classic V1 single-file checkpoint |
| `v2Checkpoint` supported | Classic-named V2 checkpoint with a `checkpointMetadata` action |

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
        use delta_kernel::checkpoint::CheckpointMode;
        snapshot.checkpoint(&engine, &delta_kernel::checkpoint::CheckpointSpec::default())?;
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
