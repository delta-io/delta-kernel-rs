# Creating Unity Catalog tables

<!-- Page type: How-to -->
<!-- Crates: delta-kernel-unity-catalog, unity-catalog-delta-rest-client, unity-catalog-delta-client-api -->

To create a new Unity Catalog-managed Delta table, you register the table with
your UC server to obtain a table ID and storage location, write a version 0
Delta log commit with the required catalog-managed properties, and then send a
second set of properties back to UC to finalize registration.

Before reading this page, make sure you understand
[Creating a Table](../writing/create_table.md) and the
[Unity Catalog Integration overview](./overview.md).

## Prerequisites

- A three-part table name, Delta schema, and target storage location.
- A `UCDeltaTableClient` (from `unity-catalog-delta-rest-client`).

Create one client to use throughout the table-creation workflow:

```rust,ignore
use std::sync::Arc;
use unity_catalog_delta_rest_client::{ClientConfig, UCDeltaTableClient};

let config = ClientConfig::build(&endpoint, &token)
    .with_additional_user_agent([("MyConnector", "1.0")])
    .build()?;
let uc_client = Arc::new(UCDeltaTableClient::new(config)?);
```

## Step 1: Reserve the table in Unity Catalog

Call `UCDeltaTableClient::create_staging_table`. UC allocates a table ID and storage location and
returns temporary credentials for the initial commit.

```rust,ignore
use unity_catalog_delta_client_api::CreateStagingTableRequest;

let staging_info = uc_client
    .create_staging_table("my_catalog", "my_schema", CreateStagingTableRequest {
        name: "my_table".to_string(),
    })
    .await?;
let table_id = staging_info.table_id;
let table_uri = staging_info.location;
```

## Step 2: Collect the disk-bound properties

```rust,ignore
use delta_kernel_unity_catalog::get_required_properties_for_disk;

let disk_props = get_required_properties_for_disk(&table_id);
```

The returned map has exactly eight entries: four `delta.feature.*` signals that enable the required
table features, three companion config properties that kernel does not write itself, and the UC
table ID.

| Key | Value |
|-----|-------|
| `delta.feature.catalogManaged` | `supported` |
| `delta.feature.vacuumProtocolCheck` | `supported` |
| `delta.feature.v2Checkpoint` | `supported` |
| `delta.feature.deletionVectors` | `supported` |
| `delta.enableDeletionVectors` | `true` |
| `delta.checkpoint.writeStatsAsStruct` | `true` |
| `delta.checkpoint.writeStatsAsJson` | `true` |
| `io.unitycatalog.tableId` | the UC-assigned table ID |

> [!NOTE]
> The map intentionally omits the `inCommitTimestamp` feature and
> `delta.enableInCommitTimestamps=true`. Kernel's `create_table()` auto-enables
> both when it sees the `catalogManaged` feature.

## Step 3: Build and commit the version 0 transaction

```rust,ignore
use delta_kernel::transaction::create_table::create_table;
use delta_kernel::transaction::CommitResult;
use delta_kernel::{Error, KernelError};
use delta_kernel_unity_catalog::UCCommitter;
use unity_catalog_delta_client_api::{Operation, TableIdentifier};

// Build the engine over the staging storage location using the staging credentials
// (`staging_info.storage_credentials`). `build_engine_with_credentials` is a connector-owned
// helper; see Step 4 of [Reading UC Tables](./reading.md#step-4-build-an-engine-with-vended-credentials).
let engine = build_engine_with_credentials(&table_uri, &staging_info.storage_credentials)?;

// Build the create-table transaction with the disk-bound properties. `UCCommitter::new` takes the
// commit client plus the table's UC-assigned id and its three-part name.
let committer = UCCommitter::new(
    uc_client.clone(),
    table_id.clone(),
    TableIdentifier::new("main", "default", "my_table"),
);
let create_txn = create_table(
    table_uri.as_str(), Arc::new(schema), "MyApp/1.0", /* data_change */ true,
)
    .with_table_properties(disk_props)
    .build(&engine)?;

let commit_result = match create_txn.commit(&engine, &committer) {
    Ok(result) => result,
    Err(Error::Kernel(error))
        if matches!(
            error.without_backtrace(),
            KernelError::ConflictWinnersUnavailable { .. }
        ) =>
    {
        // `UCCommitter` lists no winners for version 0, so a create-table conflict reaches
        // this arm instead of `CommitResult::Conflicted`. Delete the UC reservation and fail,
        // or fall through to read the existing table.
        return Err("table already exists".into());
    }
    Err(error) => return Err(error.into()),
};

let post_commit_snapshot = match commit_result {
    CommitResult::Committed(committed) => committed
        .post_commit_snapshot()
        .cloned()
        .expect("post-commit snapshot is always populated for create table"),
    CommitResult::Retryable(_) => {
        return Err("version 0 commit failed with a transient error; retry".into());
    }
    _ => return Err(KernelError::generic("unknown commit result").into()),
};
```

On version 0, `UCCommitter` writes `_delta_log/00000000000000000000.json`
directly and skips the `update_table` API.

## Step 4: Build the create-table request for UC

`build_uc_create_table_request` reads the post-commit version 0 snapshot and produces a typed
`CreateTableRequest` to send to UC's create-table endpoint. Each part of the request maps to a
distinct typed field, so the same information is never duplicated across fields:

```rust,ignore
use delta_kernel_unity_catalog::build_uc_create_table_request;

let create_req = build_uc_create_table_request(&post_commit_snapshot, &engine, "my_table")?;
```

- `columns` carries the serialized table schema, and `partition_columns` the partition column names.
- `protocol` is a typed field holding the min reader and writer versions and the reader and writer
  feature names (for a freshly created UC table this is at least `catalogManaged`,
  `vacuumProtocolCheck`, and `inCommitTimestamp`). Features are not flattened into `properties`.
- `domain_metadata` carries the `delta.clustering` and `delta.rowTracking` domains verbatim when
  present. UC ignores any other domain.
- `properties` is the table's metadata configuration as-is, such as `io.unitycatalog.tableId`,
  `delta.enableInCommitTimestamps`, and any user-supplied custom properties. Protocol and clustering
  data live in their own fields above, not here.

> [!NOTE]
> `build_uc_create_table_request` requires a version 0 snapshot with an in-commit timestamp. The
> `post_commit_snapshot` from Step 3 satisfies both.
>
> The companion config properties from `get_required_properties_for_disk`
> (`delta.enableDeletionVectors`, `delta.checkpoint.writeStatsAsStruct`,
> `delta.checkpoint.writeStatsAsJson`) round-trip from the committed metadata into `properties`
> automatically. `build_uc_create_table_request` also sets `delta.checkpointPolicy=v2` in the request
> body, which kernel's CREATE TABLE rejects as a table property and so cannot round-trip from disk.

## Step 5: Finalize the table in Unity Catalog

Call `UCDeltaTableClient::create_table` with the request from Step 4 to register the table. It returns
the registered table as a `LoadTableResponse`.

```rust,ignore
uc_client
    .create_table("my_catalog", "my_schema", create_req)
    .await?;
```

## Clustered tables

Chain `with_data_layout` on the create-table builder:

```rust,ignore
use delta_kernel::transaction::data_layout::DataLayout;

let create_txn = create_table(
    table_uri.as_str(), Arc::new(schema), "MyApp/1.0", /* data_change */ true,
)
    .with_table_properties(disk_props)
    .with_data_layout(DataLayout::clustered(["region"]))
    .build(&engine)?;
```

`build_uc_create_table_request` forwards the committed `delta.clustering` domain verbatim into the
request's domain metadata. Its `clusteringColumns` paths are physical column names when column
mapping is enabled, matching what the table committed.

## What's next

- [Writing to UC Tables](./writing.md) for the version >= 1 write flow that
  follows table creation.
- [Reading UC Tables](./reading.md) for the read flow.
- [Creating a Table](../writing/create_table.md) for the generic Kernel
  create-table APIs.

## See also

- [Catalog-Managed Tables: Overview](../catalog_managed/overview.md) for
  staged / ratified / published commit terminology.
- [Implementing a Catalog Committer](../catalog_managed/committer.md) for the
  `Committer` trait behind `UCCommitter`.
