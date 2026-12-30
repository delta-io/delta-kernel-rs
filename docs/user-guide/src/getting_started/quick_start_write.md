# Quick Start: Writing a Table

In this tutorial, you will create a new Delta table, write data to it, and read it back.
It builds on the concepts from [Quick Start: Reading a Table](./quick_start_read.md).

## Setup

Create a new project and add dependencies:

```sh
cargo new delta_write_example
cd delta_write_example
```

Writing data requires `tokio` because the default engine's Parquet writer is async:

```sh
cargo add delta_kernel -F internal-api
cargo add delta_kernel_default_engine -F rustls
cargo add tokio -F rt-multi-thread -F macros
```

## Write the code

Replace `src/main.rs` with the following:

Filename: src/main.rs

```rust,no_run
# extern crate delta_kernel;
# extern crate delta_kernel_default_engine;
# extern crate tokio;
use std::sync::Arc;

use delta_kernel::arrow::array::{Int32Array, RecordBatch, StringArray};
use delta_kernel::arrow::util::pretty::print_batches;
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use delta_kernel::engine::arrow_data::{ArrowEngineData, EngineDataArrowExt as _};
use delta_kernel_default_engine::storage::store_from_url;
use delta_kernel_default_engine::DefaultEngine;
use delta_kernel::schema::{DataType, StructField, StructType};
use delta_kernel::transaction::create_table::create_table;
use delta_kernel::transaction::{CommitResult, UpdateTableOperation};
use delta_kernel::{KernelError, KernelResult, Result, Snapshot};

#[tokio::main]
async fn main() -> KernelResult<(), Box<dyn std::error::Error>> {
    let table_path = std::env::args()
        .nth(1)
        .expect("usage: delta_write_example <TABLE_DIR>");
    let url = delta_kernel::try_parse_uri(&table_path)?;

    // Build the engine
    let engine = DefaultEngine::builder(store_from_url(&url)?).build();

    // 1. Create the table
    let schema = Arc::new(StructType::try_new(vec![
        StructField::not_null("id", DataType::INTEGER),
        StructField::nullable("name", DataType::STRING),
    ])?);

    let result = create_table(url.as_str(), schema.clone(), "quick-start/1.0", /* data_change */ true)
        .build(&engine)?
        .commit(&engine, &FileSystemCommitter)?;
    if !result.is_committed() {
        return Err("table creation did not commit".into());
    }
    println!("Created table at {url}");

    // 2. Write data
    let snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;

    let mut txn = snapshot
        .update_table(
            UpdateTableOperation::Custom("INSERT".to_string()),
            "quick-start/1.0",
            /* data_change */ true,
        )
        .build(&engine)?;

    // Build an Arrow RecordBatch
    let arrow_schema: delta_kernel::arrow::datatypes::Schema =
        schema.as_ref().try_into_arrow()?;
    let batch = RecordBatch::try_new(
        Arc::new(arrow_schema),
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec!["Alice", "Bob", "Charlie"])),
        ],
    )?;

    // Write Parquet and stage its metadata for the commit
    let write_state = txn.write_state()?;
    let write_context = write_state.write_context_builder().build()?;
    let data = ArrowEngineData::new(batch);
    let file_metadata = engine
        .write_parquet(&data, &write_context)
        .await?;
    txn.stage_file_additions(file_metadata);

    // Commit
    match txn.commit(&engine, &FileSystemCommitter)? {
        CommitResult::Committed(committed) => {
            println!("Committed version {}", committed.commit_version());
        }
        CommitResult::Conflicted(_) => {
            panic!("unexpected conflict on a brand new table");
        }
        CommitResult::Retryable(retry) => {
            panic!("commit failed with retryable error: {}", retry.error);
        }
        _ => return Err(KernelError::generic("unknown commit result").into()),
    }

    // 3. Read it back
    let snapshot = Snapshot::builder_for(url).build(&engine)?;
    let scan = snapshot.scan_builder().build()?;
    let batches: Vec<RecordBatch> = scan
        .execute(Arc::new(engine))?
        .map(|data| -> Result<RecordBatch> {
            Ok(data?.try_into_record_batch()?)
        })
        .collect::<Result<Vec<_>>>()?;
    print_batches(&batches)?;

    Ok(())
}
```

## Step by step

### 1. Create the table

```rust,ignore
let schema = Arc::new(StructType::try_new(vec![
    StructField::not_null("id", DataType::INTEGER),
    StructField::nullable("name", DataType::STRING),
])?);

let result = create_table(url.as_str(), schema.clone(), "quick-start/1.0", /* data_change */ true)
    .build(&engine)?
    .commit(&engine, &FileSystemCommitter)?;
if !result.is_committed() {
    return Err("table creation did not commit".into());
}
```

`create_table` returns a builder. You provide:
- The table path
- A schema (using kernel's `StructType`)
- An engine info string (identifies your application)

`.commit()` takes the engine and a `Committer`. A successful creation writes version 0 of the
table with the initial Protocol and Metadata actions. For local filesystem tables, use
`FileSystemCommitter`. For catalog-managed tables, provide your own committer.
[Catalog-Managed Tables](../catalog_managed/overview.md) covers that topic.

### 2. Write data

The write flow has four parts:

**Start a transaction:**
```rust,ignore
let mut txn = snapshot
    .update_table(
        UpdateTableOperation::Custom("INSERT".to_string()),
        "quick-start/1.0",
        /* data_change */ true,
    )
    .build(&engine)?;
```

**Build your data as an Arrow RecordBatch and wrap it:**
```rust,ignore
let arrow_schema: delta_kernel::arrow::datatypes::Schema =
    schema.as_ref().try_into_arrow()?;
let batch = RecordBatch::try_new(
    Arc::new(arrow_schema),
    vec![
        Arc::new(Int32Array::from(vec![1, 2, 3])),
        Arc::new(StringArray::from(vec!["Alice", "Bob", "Charlie"])),
    ],
)?;
let data = ArrowEngineData::new(batch);
```

**Write the Parquet file and collect file metadata:**
```rust,ignore
let write_state = txn.write_state()?;
let write_context = write_state.write_context_builder().build()?;
let file_metadata = engine
    .write_parquet(&data, &write_context)
    .await?;
txn.stage_file_additions(file_metadata);
```

`write_state()` captures the transaction's table-wide write configuration.
`write_context_builder().build()` binds that state into a `BoundWriteContext` with the target
directory, schema, and stats configuration.
`write_parquet` writes a Parquet file and returns metadata (path, size, stats) that the
transaction needs. `stage_file_additions` stages that metadata for the commit.

**Commit:**
```rust,ignore
match txn.commit(&engine, &FileSystemCommitter)? {
    CommitResult::Committed(committed) => { /* success */ }
    CommitResult::Conflicted(_) => { /* another writer won */ }
    CommitResult::Retryable(retry) => { /* transient error, retry */ }
    _ => return Err(KernelError::generic("unknown commit result").into()),
}
```

Only `CommitResult::Committed` confirms that your files are part of a new table version.

## Run it

```sh
mkdir -p /tmp/my_delta_table
cargo run -- /tmp/my_delta_table
```

Expected output:

```text
Created table at file:///tmp/my_delta_table
Committed version 1
+----+---------+
| id | name    |
+----+---------+
| 1  | Alice   |
| 2  | Bob     |
| 3  | Charlie |
+----+---------+
```

## What's next

- [Creating a Table](../writing/create_table.md) covers table properties, partition columns, and more.
- [Appending Data](../writing/append.md) covers writing to existing tables and retry logic.
