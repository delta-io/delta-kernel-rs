# Writing to Unity Catalog tables

<!-- Page type: How-to -->
<!-- Crates: delta-kernel-unity-catalog, unity-catalog-delta-client-api, unity-catalog-delta-rest-client -->

To write to a Unity Catalog-managed Delta table, you create a `UCCommitter`, build a transaction,
pass the committer to `Transaction::commit()`, and then publish the staged commit to make it
visible in `_delta_log/`.

Before reading this page, make sure you understand the generic
[catalog-managed write lifecycle](../catalog_managed/writing.md) and the
[Unity Catalog Integration overview](./overview.md).

> [!NOTE]
> This page uses the `delta-kernel-unity-catalog` and
> `unity-catalog-delta-rest-client` crates. All code examples use
> `rust,ignore` because they require these external crates.

## Set up the client and resolve the table

Use `UCDeltaTableClient` to load the table, fetch read-write credentials, and send ratification
requests. Pass the same client to `UCCommitter`.

```rust,ignore
use std::sync::Arc;
use unity_catalog_delta_client_api::Operation;
use unity_catalog_delta_rest_client::{ClientConfig, LoadTableClient, UCDeltaTableClient};

let config = ClientConfig::build("my-workspace.cloud.databricks.com", token).with_additional_user_agent([("MyConnector", "1.0")]).build()?;
let uc_table_client = Arc::new(UCDeltaTableClient::new(config)?);

// Load the table: metadata + inline log tail
let resp = uc_table_client
    .load_table("my_catalog", "my_schema", "my_table")
    .await?;
let table_uri = url::Url::parse(&resp.metadata.location)?;

// Fetch read-write credentials for the table's cloud storage
let creds = uc_table_client
    .get_table_credentials("my_catalog", "my_schema", "my_table", Operation::ReadWrite)
    .await?;
```

For the full details on building an engine from vended credentials, see
[Reading UC Tables](./reading.md).

## Load a snapshot from the load_table response

Build the Snapshot from the `load_table` response. Pass it to
`snapshot_builder_from_load_table` to get a `SnapshotBuilder` with the log tail
and max catalog version already applied, then call `build`.

```rust,ignore
use delta_kernel_unity_catalog::snapshot_builder_from_load_table;

let snapshot = snapshot_builder_from_load_table(&resp)?.build(&engine)?;
```

The returned `Snapshot` reflects all ratified commits the catalog knows about,
including those that haven't been published to `_delta_log/` yet.

## Create a `UCCommitter` and a transaction

`UCCommitter` implements Kernel's `Committer` trait. It stages the commit to
`_staged_commits/`, then submits it to the UC `update_table` API for Unity
Catalog to ratify. Construct it with the commit client and the table's
three-part name plus its table ID.

```rust,ignore
use delta_kernel::transaction::UpdateTableOperation;
use delta_kernel_unity_catalog::UCCommitter;
use unity_catalog_delta_client_api::TableIdentifier;

let table_id = resp.metadata.table_uuid.clone();
let committer = UCCommitter::new(
    uc_table_client.clone(),
    table_id.clone(),
    TableIdentifier::new("my_catalog", "my_schema", "my_table"),
);
let mut txn = snapshot.clone()
    .update_table(
        UpdateTableOperation::Custom("INSERT".to_string()),
        "my-app/1.0",
        /* data_change */ true,
    )
    .build(&engine)?;
```

`UCCommitter` requires a multi-threaded tokio runtime. The default Kernel
engine already uses tokio, so this is compatible as long as you use the
multi-threaded runtime (the default for `#[tokio::main]`).

> [!WARNING]
> `UCCommitter` validates that every commit targets a catalog-managed table
> with in-commit timestamps enabled. It rejects the commit if the table is
> missing the `catalogManaged`, `vacuumProtocolCheck`, or `inCommitTimestamp`
> writer features, if `delta.enableInCommitTimestamps` is not `"true"`, or if
> `io.unitycatalog.tableId` does not match the committer's `table_id`. Tables
> created through [Creating UC Tables](./creating_tables.md) satisfy all of
> these automatically.

## Write data

From this point, writing data works the same as any Kernel transaction. Get the
write context, write Parquet files to the table's storage location, and add the
resulting file metadata to the transaction.

This example writes to an unpartitioned table. For a partitioned table, call
`with_partition_values(...)` before `build()`.

```rust,ignore
let write_state = txn.write_state()?;
let write_context = write_state.write_context_builder().build()?;
// ... write Parquet files using write_context ...
txn.stage_file_additions(file_metadata);
```

See [Appending Data](../writing/append.md) for the full details on writing
Parquet files and staging their metadata.

## Commit and handle the result

Call `txn.commit()` with the committer to stage the commit and ratify it through UC.

```rust,ignore
use delta_kernel::KernelError;
use delta_kernel::transaction::CommitResult;

match txn.commit(&engine, &committer)? {
    CommitResult::Committed(committed) => {
        let version = committed.commit_version();
        let post_commit_snapshot = committed
            .post_commit_snapshot()
            .expect("post-commit snapshot");
        // Proceed to publish (next step)
    }
    CommitResult::Conflicted(conflicted) => {
        // Another writer committed this version first. Check the winners
        // (`conflicted.winners()`) before you write again. `conflicted.into_snapshot(&engine)`
        // builds the snapshot at the last winner.
    }
    CommitResult::Retryable(retryable) => {
        // Transient I/O or server error after the UC HTTP client's own retry
        // budget was exhausted. Retry `retryable.transaction`. If the retried commit call
        // conflicts, `commit` returns `CommitOutcomeUnknown`. Check the table before you
        // write again.
    }
    _ => return Err(KernelError::generic("unknown commit result").into()),
}
```

The REST client automatically retries transport-level failures (HTTP 5xx, connection errors)
according to the retry knobs on `ClientConfigBuilder`. See [Client configuration and
retries](./overview.md#client-configuration-and-retries).  Once that budget is exhausted,
`UCCommitter` surfaces the failure as `CommitResult::Retryable`. Retries, including starting from a
fresh snapshot after a conflict, are the connector's responsibility. `UCCommitter` does not retry
commits itself.

`UCCommitter` lists the winning commits from the published log and the catalog's ratified staged
commits. When a commit conflicts, `commit` returns `CommitResult::Conflicted` with a
`ConflictView`. If the listing fails, `commit` returns `KernelError::ConflictWinnersUnavailable`.
The [Creating UC Tables](./creating_tables.md) page shows how to match this error. A conflict at
version 0 (a table creation race) returns this error too, because `UCCommitter` does not list the
winners of version 0. Check the table for the winning commits before you write again. If the UC
client replays a commit request, the first winner can be your own commit. For the mitigation, see
the [`ConflictView` rustdoc](https://docs.rs/delta_kernel/latest/delta_kernel/transaction/struct.ConflictView.html).

Under the hood, `UCCommitter::commit` does two things for versions >= 1:

1. Writes the transaction's actions to
   `_delta_log/_staged_commits/<version>.<uuid>.json`
2. Submits the staged commit to the UC `update_table` API, where Unity Catalog
   ratifies it

Version 0 (table creation) takes a different path: `UCCommitter` writes
`_delta_log/00000000000000000000.json` directly and skips the `update_table` API.
See [Creating UC Tables](./creating_tables.md) for the creation flow and
[the catalog-managed write lifecycle](../catalog_managed/writing.md) for the
generic ratification flow.

> [!WARNING]
> For existing-table writes, `UCCommitter` rejects protocol, table-metadata, and clustering-column
> changes. This blocks both standalone ALTER TABLE and schema evolution during writes, regardless
> of `data_change`. It also rejects attempts to upgrade a path-based table to catalog-managed or
> downgrade a catalog-managed table to path-based. Attempting any of these returns an error.

## Publish staged commits

After a successful commit, publish the staged commit so it becomes visible as a
normal delta file in `_delta_log/`. Without publishing, only catalog-aware
readers can see the commit.

```rust,ignore
// Reuse the committer from the commit step: `commit()` only borrowed it.
let published_snapshot = post_commit_snapshot
    .publish(&engine, &committer)?;
```

Publishing copies each staged commit from `_staged_commits/<version>.<uuid>.json`
to `_delta_log/<version>.json`. If a published file already exists (from a
previous publish attempt), the copy is silently skipped.

## Report commit metrics

After a successful commit, report commit metrics to the catalog. For a
catalog-managed table, the catalog owns table maintenance, not your connector.
Unity Catalog uses the per-commit metrics you report to decide when to schedule
OPTIMIZE and VACUUM.

> [!NOTE]
> Support for the metrics endpoint depends on the catalog. Some catalogs accept
> reported metrics; others, including the open-source Unity Catalog server, do
> not implement it yet and return a 404. Treat the report as best-effort: a
> failure never affects commit correctness.

You supply the counts the write engine observed. The row counts and the
file-size histogram are only known to your engine. File and byte counts are
derivable from the commit's add and remove actions.

The catalog requires the commit version on every report, and reads it from
`file_size_histogram.commit_version`. Set it to the version your commit
produced. When you have no size distribution to report, send a histogram with
empty bins that carries only the version.

```rust,ignore
use unity_catalog_delta_client_api::{CommitReport, FileSizeHistogram};

let report = CommitReport {
    num_files_added: 3,
    num_bytes_added: 4096,
    num_rows_inserted: Some(1000),
    file_size_histogram: FileSizeHistogram {
        commit_version,
        ..Default::default()
    },
    ..Default::default()
};

// table_id comes from the load_table response (metadata.table_uuid).
if let Err(e) = uc_table_client
    .report_metrics("my_catalog", "my_schema", "my_table", &table_id, report)
    .await
{
    eprintln!("metrics report failed (non-fatal): {e}");
}
```

## Post-publish maintenance

Once commits are published, you can checkpoint the table:

```rust,ignore
published_snapshot.checkpoint(&engine, None)?;
```

Checkpointing requires published commits. If you skip the publish step,
checkpointing fails because it can only operate on published versions.

## Complete example

```rust,ignore
use std::sync::Arc;
use delta_kernel::KernelError;
use delta_kernel::transaction::{CommitResult, UpdateTableOperation};
use delta_kernel_unity_catalog::{snapshot_builder_from_load_table, UCCommitter};
use unity_catalog_delta_client_api::{Operation, TableIdentifier};
use unity_catalog_delta_rest_client::{ClientConfig, LoadTableClient, UCDeltaTableClient};

// 1. Set up the client
let config = ClientConfig::build("my-workspace.cloud.databricks.com", token).with_additional_user_agent([("MyConnector", "1.0")]).build()?;
let uc_table_client = Arc::new(UCDeltaTableClient::new(config)?);

// 2. Load the table and fetch read-write credentials
let resp = uc_table_client
    .load_table("my_catalog", "my_schema", "my_table")
    .await?;
let table_uri = url::Url::parse(&resp.metadata.location)?;
let table_id = resp.metadata.table_uuid.clone();
let creds = uc_table_client
    .get_table_credentials("my_catalog", "my_schema", "my_table", Operation::ReadWrite)
    .await?;

// 3. Build engine with vended credentials. `build_engine_with_credentials` is
//    a connector-owned helper, not part of the library. See Step 4 of
//    [Reading UC Tables](./reading.md) for the full expansion.
let engine = build_engine_with_credentials(&table_uri, &creds)?;

// 4. Build a Snapshot from the load_table response
let snapshot = snapshot_builder_from_load_table(&resp)?.build(&engine)?;

// 5. Create transaction with UCCommitter
let committer = UCCommitter::new(
    uc_table_client.clone(),
    table_id.clone(),
    TableIdentifier::new("my_catalog", "my_schema", "my_table"),
);
let mut txn = snapshot.clone()
    .update_table(
        UpdateTableOperation::Custom("INSERT".to_string()),
        "my-app/1.0",
        /* data_change */ true,
    )
    .build(&engine)?;

// 6. Write data
let write_state = txn.write_state()?;
let write_context = write_state.write_context_builder().build()?;
// ... write Parquet files using write_context ...
txn.stage_file_additions(file_metadata);

// 7. Commit, publish, and checkpoint
match txn.commit(&engine, &committer)? {
    CommitResult::Committed(committed) => {
        let post_commit_snapshot = committed
            .post_commit_snapshot()
            .expect("post-commit snapshot");

        // Publish staged commits to _delta_log/
        let published_snapshot = post_commit_snapshot
            .publish(&engine, &committer)?;

        // Checkpoint the published snapshot
        published_snapshot.checkpoint(&engine, None)?;
    }
    CommitResult::Conflicted(_) => { /* another writer committed first */ }
    CommitResult::Retryable(_) => { /* retry the commit */ }
    _ => return Err(KernelError::generic("unknown commit result").into()),
}
```

## What's next

- [Creating UC Tables](./creating_tables.md) for creating a brand-new
  UC-managed table before you can write to it
- [Catalog-managed write lifecycle](../catalog_managed/writing.md) for the
  generic commit and publish flow
- [Appending Data](../writing/append.md) for the details of writing Parquet
  files and collecting file metadata
- [Reading UC Tables](./reading.md) for resolving tables and loading snapshots
