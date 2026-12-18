# Writing: the commit and publish flow

To write to a catalog-managed table, you follow the same transaction pattern as a
filesystem-managed table. The difference is that your catalog `Committer` stages, ratifies,
and publishes commits through the catalog instead of writing directly to the filesystem.

Before reading this page, make sure you understand [Catalog-managed tables](./overview.md).

## The write lifecycle

A catalog-managed write has four phases:

```text
1. LOAD SNAPSHOT
   Catalog client resolves the table and fetches recent commits.
   Build snapshot with Snapshot::builder_for(path).with_log_tail(commits).build()

2. COMMIT
   Transaction generates actions. Committer stages them to _staged_commits/.
   Committer calls the catalog API to ratify the staged commit.

3. HANDLE RESULT
   Committed: get post-commit snapshot, proceed to publish.
   Conflict: check the winning commits, for example with `occ::detect_conflicts`. If none
   conflicts, start the next attempt after them and retry. This needs
   `Committer::get_winning_commits`. Without it, `commit` returns
   `KernelError::ConflictWinnersUnavailable`. For when the transaction is not committed, see the
   `Committer::commit` contract and [Implementing a catalog committer](committer.md).
   Retryable: transient I/O error, retry.

4. PUBLISH
   Copy staged commits from _staged_commits/ to _delta_log/ as published delta files.
   Returns a new snapshot with all commits marked as published.
```

## Phase 1: Load a snapshot

Your catalog client resolves the table, fetches credentials and recent commits, then
builds a snapshot. See [Reading catalog-managed tables](./reading.md) for the full
details.

```rust,ignore
// Catalog client resolves table name -> path + credentials + commits
let (path, credentials, commits, latest_version) = catalog_client.load_table(table_name)?;

// Build snapshot with log tail and cap at the catalog-ratified version
let snapshot = Snapshot::builder_for(path)
    .with_max_catalog_version(latest_version)
    .with_log_tail(commits)
    .build(&engine)?;
```

## Phase 2: Create a transaction and commit

To check conflicts with [optimistic concurrency control (OCC)](https://docs.rs/delta_kernel_default_engine/latest/delta_kernel_default_engine/occ/),
enable the `occ` feature of `delta_kernel_default_engine` and provide a `PlanExecutor`. Build
`TxnInputs` from the same snapshot as the transaction. Record your reads and staged changes before
`commit()`, and keep the read declaration and staging inputs for a retry.

Build a transaction, stage the written files' metadata, and pass your catalog's
`Committer` to `commit()`.

```rust,ignore
let committer = MyCatalogCommitter::new(catalog_client.clone(), table_id.clone());
let mut txn = snapshot
    .update_table(
        UpdateTableOperation::Custom("INSERT".to_string()),
        "my-app/1.0",
        /* data_change */ true,
    )
    .build(&engine)?;

// Drive your Parquet writer from the write context, then stage the resulting file metadata. See the
// [Appending data](../writing/append.md) how-to for the full Parquet-writing flow.
// This example writes to an unpartitioned table. For a partitioned table, call
// with_partition_values(...) before build().
let write_state = txn.write_state()?;
let write_context = write_state.write_context_builder().build()?;
// ... use write_context to produce add_metadata: Box<dyn EngineData>
//     matching txn.add_files_schema() ...
txn.stage_file_additions(add_metadata);

// Commit the transaction. Kernel invokes committer.commit() internally; Phase 3
// handles the result.
let commit_result = txn.commit(&engine, &committer)?;
```

`commit()` only borrows the committer, so you can pass the same instance to `publish()` in Phase 3.

The `?` on `txn.commit(&engine, &committer)?` only propagates non-recoverable errors. Successful
commits, conflicts, and retryable I/O errors arrive as the three variants of
`CommitResult` in the match below. A conflict also leaves through `?` as
`KernelError::ConflictWinnersUnavailable` when Kernel cannot list the winners. Everything else
(auth errors, catalog protocol errors, etc.) bubbles out directly.

When `txn.commit()` runs, Kernel:

1. Assembles the actions: a leading `CommitInfo`, any Protocol/Metadata updates
   this transaction makes (absent on steady-state appends), and Add/Remove file
   actions.
2. Verifies that the committer you passed is a catalog committer. Kernel rejects
   `FileSystemCommitter` for catalog-managed tables.
3. Calls `committer.commit(engine, actions, commit_metadata)`.

Your committer then:

1. Writes the actions to `_staged_commits/<version>.<uuid>.json`.
2. Calls the catalog API to ratify the staged commit.
3. Returns `CommitResponse::Committed` or `CommitResponse::Conflict`.

## Phase 3: Handle the result

On success, `CommittedTransaction` provides the commit version and a **post-commit
snapshot** that reflects the newly committed state.

For a conflict, check the winners first, for example with `occ::detect_conflicts`. After
`NoConflict`, call `into_snapshot` on the same conflict view used for the check. Build the next
transaction from the returned snapshot, stage the changes again, and commit it with your
committer. Call `Reads::for_next_attempt` on the reads you checked, passing the returned
snapshot. Use the result to rebuild `TxnInputs`.
Alternatively, rescan and recompute the transaction and its reads.

Check whether the first attempt landed before retrying, with the app ID check that `ConflictView`
describes. If it landed, treat the write as committed. If
`KernelError::ConflictWinnersUnavailable` prevents conflict checks, load a fresh catalog snapshot
and recompute the write only after confirming the first attempt failed.

```rust,ignore
use delta_kernel::transaction::CommitResult;

match commit_result {
    CommitResult::Committed(committed) => {
        let version = committed.commit_version();
        // post_commit_snapshot() returns an Option. For catalog-managed
        // commits today, Kernel returns Some. The Option exists for
        // incremental-development paths (e.g., table creation). Treat a
        // None as an error rather than silently skipping publish, so the
        // problem surfaces loudly if the invariant ever changes.
        let post_commit = committed
            .post_commit_snapshot()
            .ok_or_else(|| KernelError::generic("missing post-commit snapshot"))?;

        // Proceed to publish (Phase 4). commit() only borrowed the committer.
        let published_snapshot = post_commit.publish(&engine, &committer)?;
    }
    CommitResult::Conflicted(conflicted) => {
        // Another writer already committed at this version. Run the landed check on the first
        // winner (see `ConflictView`). Then check `conflicted.winners()`, with the `winner_*`
        // plans, before you rebase. Without your own checks, run the whole operation again on
        // a fresh snapshot.
        // For example, `occ::detect_conflicts` returns `NoConflict` when no winner conflicts.
        check_winners(&conflicted)?; // Your conflict checks.
        // `into_snapshot` builds the snapshot at the last winner. The next transaction holds
        // none of this transaction's changes, so stage them again, including
        // `with_transaction_id` if the first attempt set one.
        let snapshot = conflicted.into_snapshot(&engine)?;
        let committer = MyCatalogCommitter::new(catalog_client, table_id);
        let mut next_txn = snapshot
            .update_table(
                UpdateTableOperation::Custom("INSERT".to_string()),
                "my-app/1.0",
                /* data_change */ true,
            )
            .build(&engine)?;
        // Write the data again as in Phase 2, add the new files, and commit `next_txn`.
        // Handle its result as in this match.
        let new_add_metadata = /* write the data again, as in Phase 2 */;
        next_txn.stage_file_additions(new_add_metadata);
        let next_result = next_txn.commit(&engine, &committer)?;
    }
    CommitResult::Retryable(retryable) => {
        // Transient I/O error. `retryable.error` gives the underlying cause;
        // `retryable.transaction` is the original transaction: call
        // `commit(&engine, &committer)` on it again without rebasing. Kernel
        // reaches this arm only for `KernelError::IOError`
        // variants; return other error kinds as-is rather than disguising
        // them as IOError to force retry. If the retried call conflicts, `commit`
        // returns `KernelError::CommitOutcomeUnknown`: check whether the earlier call landed.
    }
    _ => return Err(KernelError::generic("unknown commit result").into()),
}
```

> [!NOTE]
> The `winner_*` plans need the `declarative-plans` feature.

## Phase 4: Publish

Call `Snapshot::publish()` on the post-commit snapshot (shown in Phase 3 above) to
make ratified commits visible as normal delta files and to unlock maintenance
operations. `Snapshot::publish()`:

1. Finds all unpublished catalog commits in the snapshot's log segment.
2. Validates that the table is catalog-managed and the committer is a catalog committer.
3. Builds a `PublishMetadata` containing the list of `CatalogCommit` entries to publish.
4. Delegates to `committer.publish(engine, publish_metadata)`, which copies each staged
   commit from `_staged_commits/` to `_delta_log/<version>.json`.
5. Replaces staged references for commits known to be published, reading the published files'
   metadata from storage, and returns the updated snapshot.

Use the returned snapshot for reads after staged commit files are removed. The
input snapshot keeps its original paths.

Publishing matters because:

- It makes commits visible to filesystem-based readers.
- It enables maintenance operations such as checkpointing, which can only
  operate on published versions.
- It reduces the number of commits the catalog needs to store and serve.

## Maintenance operations

Once commits are published, you can perform maintenance operations on the published
snapshot:

```rust,ignore
// Checkpoint the published snapshot. checkpoint() returns
// (CheckpointWriteResult, SnapshotRef): the first element is an enum reporting
// whether a checkpoint was written or one already existed, and the second is
// the snapshot with the updated log segment.
let (_checkpoint_result, _post_checkpoint_snapshot) =
    published_snapshot.checkpoint(&engine)?;
```

> [!NOTE]
> Maintenance operations on catalog-managed tables are subject to extra rules:
> Kernel requires published versions, and the managing catalog controls which
> operations a client may run.

For a complete Unity Catalog example, see
[Writing to Unity Catalog tables](../unity_catalog/writing.md).

## What's next

- [Implementing a catalog committer](./committer.md): how to build a `Committer` for
  your catalog.
- [Reading catalog-managed tables](./reading.md): how to provide catalog commits for
  snapshot construction.
- [Appending data](../writing/append.md): the basics of writing data with Kernel.
