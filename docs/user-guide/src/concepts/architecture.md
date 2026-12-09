# Architecture overview

Delta Kernel implements the Delta Lake protocol for connectors. Your connector uses Kernel to
read table versions and commit changes. You choose how to read files and process data through
the `Engine` trait.

## Terminology

Before diving in, here are the key terms used throughout this guide:

- **Compute engine** is a data processing framework like Apache Spark, Apache Flink, DuckDB,
  Polars, or DataFusion. Each defines its own DataSource API for reading and writing tables
  (e.g., Spark's DataSourceV2, Flink's Source/Sink APIs).

- **Connector** is the integration layer between a compute engine and Delta tables. It
  implements the compute engine's DataSource API (Table, Scan, Writer, etc.) and uses Delta
  Kernel to fulfill those interfaces. For example, a Spark connector can use Kernel when
  implementing Spark's `ScanBuilder` and `PartitionReader` interfaces.

- **Delta Kernel** is the library (this project). It implements the Delta protocol and
  exposes APIs (`Snapshot`, `Scan`, `Transaction`) that connectors use. It never does I/O
  directly.

- **Engine trait** defines how Kernel requests I/O and computation. Your connector can use
  `DefaultEngine` or supply an implementation that uses your storage and data formats.

## Layered design

The diagram shows how Kernel uses handlers to read files and evaluate expressions. With the
experimental `declarative-plans` feature, your connector can also supply a `PlanExecutor` to run
plans built by Kernel. See [The Engine trait](./engine_trait.md#capability-boundaries).

```text
 ┌────────────────────────────────────────────┐
 │           Compute Engine                   │
 │   (Spark, Flink, DuckDB, Polars, ...)      │
 └──────────────────┬─────────────────────────┘
                    │  calls DataSource API
 ┌──────────────────▼──────────────────────────┐
 │         Your Delta Connector                │
 │                                             │
 │  Implements the compute engine's DataSource │
 │  API and uses Kernel to fulfill it          │
 └──────────────────┬──────────────────────────┘
                    │  calls Kernel APIs
 ┌──────────────────▼──────────────────────────┐
 │            Delta Kernel (core logic)        │
 │                                             │
 │  Snapshot · Scan · Transaction · Log Replay │
 │  Data Skipping · Predicate Pushdown         │
 │  Protocol Compliance · Table Features       │
 └──────────────────┬──────────────────────────┘
                    │  calls into
 ┌──────────────────▼──────────────────────────┐
 │           Engine trait (abstraction)        │
 │                                             │
 │  EvaluationHandler · StorageHandler         │
 │  JsonHandler · ParquetHandler               │
 └──────────────────┬─────────────────────────┘
                    │  implemented by
 ┌──────────────────▼──────────────────────────┐
 │     DefaultEngine  (or your custom engine)  │
 │                                             │
 │  Arrow-based evaluation · object_store I/O  │
 └──────────────────┬──────────────────────────┘
                    │
 ┌──────────────────▼──────────────────────────┐
 │              Storage                        │
 │   (Local FS, S3, GCS, Azure, HDFS, ...)     │
 └─────────────────────────────────────────────┘
```

**Kernel** contains all Delta protocol logic: log replay, data skipping,
schema enforcement, table features, and transaction coordination. It never does I/O directly.

**Your connector** implements your compute engine's DataSource API and calls kernel APIs
(`Snapshot`, `Scan`, `Transaction`) to do the Delta work. The kernel handles the protocol;
your connector controls execution, distribution, and data flow. See
[Building a Connector](../connector/overview.md) for details.

## Key types

### Snapshot

A `Snapshot` is an immutable view of a Delta table at a specific version. It is the entry point
for everything: reading, writing, and inspecting table metadata.

```rust,ignore
let snapshot = Snapshot::builder_for("/path/to/table")
    .build(&engine)?;                // returns Arc<Snapshot>

let snapshot_v5 = Snapshot::builder_for("/path/to/table")
    .at_version(5)
    .build(&engine)?;

println!("Version: {}", snapshot.version());
println!("Schema: {:?}", snapshot.schema());
```

From a snapshot you can:
- Read the table schema and properties
- Build a `Scan` to read data
- Start a `Transaction` to write data
- Create a checkpoint

### Scan

A `Scan` reads data from a table. It is built from a snapshot via `ScanBuilder`:

```rust,ignore
let scan = snapshot
    .scan_builder()
    .with_schema(my_schema)           // column selection (optional)
    .with_predicate(my_predicate)     // filter pushdown (optional)
    .build()?;
```

For a scan that uses the Engine's handlers, choose how much work to do in your connector.

**Simple path.** `execute()` does everything for you:

```rust,ignore
for data in scan.execute(engine)? {
    let batch = data?.try_into_record_batch()?;
    // process batch
}
```

**Advanced path.** `scan_metadata()` gives you control over parallelism:

```rust,ignore
for metadata in scan.scan_metadata(engine)? {
    let metadata = metadata?;
    // Each ScanMetadata contains the files to read
    // and per-file transforms to apply.
    // You can distribute these across threads or workers.
}
```

Use `scan_metadata()` to distribute file reads across workers in your connector. See
[Building a Connector](../connector/overview.md) for details.

### Transaction

A `Transaction` writes data to a table. It is built from a snapshot:

```rust,ignore
let mut txn = snapshot                              // Arc<Snapshot>
    .update_table(
        UpdateTableOperation::Custom("INSERT".to_string()),
        "my-app/1.0",
        /* data_change */ true,
    )
    .build(&engine, Box::new(FileSystemCommitter::new()))?;

// Write Parquet files, then register their metadata.
txn.add_files(file_metadata);

// Commit atomically
match txn.commit(&engine)? {
    CommitResult::Committed(c) => println!("v{}", c.commit_version()),
    CommitResult::Conflicted(_) => { /* handle conflict */ }
    CommitResult::Retryable(_) => { /* retry */ }
}
```

The `file_metadata` argument is an `EngineData` batch that matches
`txn.add_files_schema()`, not raw file paths. See
[Appending data](../writing/append.md) for the full pattern, including how to
build that batch from Parquet write results.

> [!NOTE]
> `update_table(operation, engine_info, data_change)` requires all three values for update
> transactions. Create-table constructors also require `data_change`, but fix the operation to
> `"CREATE TABLE"`. These values cannot be changed after construction.

For a standalone schema change, use `UpdateTableOperation::AlterTable` with `data_change = false`.
To evolve the schema while writing or rewriting data files, use the data operation, such as
`UpdateTableOperation::Write`, and queue the schema changes on the same builder. See
[ALTER TABLE versus schema evolution](../writing/alter_table.md#alter-table-versus-schema-evolution).

See [Quick Start: Writing a Table](../getting_started/quick_start_write.md) for a complete example.

## How a read works

When you call `scan.execute(engine)`, here is what happens internally:

```text
1. LOG REPLAY (kernel)
   Read delta log commits via engine.json_handler() and checkpoint
   parquet files (including parquet sidecars) via engine.parquet_handler().
   Determine the set of active files for this table version.

2. DATA SKIPPING (kernel)
   If a predicate was provided, evaluate file-level statistics
   (min/max values, null counts) to skip files that cannot match.
   This happens via engine.evaluation_handler().

3. FILE READING (engine)
   For each remaining file, read the Parquet data via
   engine.parquet_handler().read_parquet_files().

4. TRANSFORM (kernel + engine)
   Apply per-file transformations: partition value injection,
   column mapping, deletion vectors. Produces the final logical
   data that your connector consumes.
```

Kernel selects the files to read and determines how to transform their rows. The Engine reads
the files and evaluates the expressions Kernel supplies.

## How a write works

```text
1. START TRANSACTION (kernel)
   Create a Transaction from a snapshot. The snapshot pins the
   table version you're writing against.

2. WRITE DATA (engine / your code)
   Write Parquet files using the engine. Collect file metadata
   (path, size, statistics) and register it with the transaction
   via add_files().

3. COMMIT (kernel + committer)
   The kernel assembles the commit actions (CommitInfo, Add files,
   etc.) and hands them to the Committer. For filesystem tables,
   the Committer writes a JSON delta file atomically. For
   catalog-managed tables, it goes through the catalog.

4. HANDLE RESULT
   CommittedTransaction: success.
   ConflictedTransaction: another writer committed first.
   RetryableTransaction: transient I/O error, safe to retry.
```

## EngineData: staying engine-agnostic

The kernel never assumes your data is Arrow. Instead, it uses the `EngineData` trait, an
opaque interface that any engine can implement. The kernel accesses data through visitor
callbacks, not by inspecting columns directly.

```text
 Kernel                          Engine
 ──────                          ──────
 "I need columns [path, size]"
       ──────────────────>
                                 "Here are GetData accessors
                                  for those columns"
       <──────────────────
 Visits rows via GetData
```

The `DefaultEngine` implements `EngineData` with `ArrowEngineData` (wrapping Arrow
`RecordBatch`). If you use the default engine, you can convert back to `RecordBatch`
with the `EngineDataArrowExt` trait. If you build a custom engine, you implement
`EngineData` for your own columnar format.

See [The Engine Trait](./engine_trait.md) for more on how this works.

## Crate structure

The project is organized into several crates:

| Crate | Description |
|-------|-------------|
| `delta_kernel` | Delta protocol logic, table operations, and the `Engine` trait |
| `delta_kernel_default_engine` | `DefaultEngine`, built on Arrow, Tokio, and `object_store` |
| `delta_kernel_ffi` | C/C++ Foreign Function Interface for cross-language integration |
| `delta_kernel_derive` | Procedural macros for internal code generation |
| `delta_kernel_unity_catalog` | Unity Catalog integration for catalog-managed tables (see [Unity Catalog Integration](../unity_catalog/overview.md)) |
| `unity_catalog_delta_client_api` | Trait definitions for Unity Catalog client implementations |
| `unity_catalog_delta_rest_client` | REST-based Unity Catalog client built on the client API |
| `acceptance` | Delta Acceptance Tests (DAT) validation suite |
| `test_utils` | Shared test utilities |
| `feature_tests` | Feature flag compatibility tests |

## What's next

- [The Engine Trait](./engine_trait.md) explains the `Engine` abstraction and its handlers in detail.
- [Building a Scan](../reading/building_a_scan.md) walks through reading data from a Delta table.
- [Building a Connector](../connector/overview.md) describes how to integrate Kernel with a compute engine.

## See also

- [Schema and Types](./schema_and_types.md) for Kernel's type system.
- [Appending Data](../writing/append.md) for a complete write example.
