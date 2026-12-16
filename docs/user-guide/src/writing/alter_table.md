# Altering a table

To change an existing Delta table's schema or table properties, you configure an existing-table
transaction and commit it. A standalone ALTER commit updates metadata without rewriting data files.
The same builder also supports schema evolution and property updates alongside a write.

Before reading this page, make sure you understand
[Creating a Table](./create_table.md) and
[Appending Data](./append.md).

## ALTER TABLE versus schema evolution

Use **ALTER TABLE** for a standalone, metadata-only change. For example, you can add a nullable
column or set table properties without writing or removing data files.
`UpdateTableOperation::AlterTable` records `ALTER TABLE` as the operation.

Use **SCHEMA EVOLUTION** to change the schema while writing or rewriting data files in the same
transaction. For example, you can add a nullable column and append rows containing values for that
column atomically.

The `dataChange` flag indicates whether file actions change the table's logical data.
Pass it explicitly when you construct the builder. The table shows typical workflows.

| Transaction Component | ALTER TABLE | SCHEMA EVOLUTION |
|--------|------------------------|---------------------------------|
| Operation | `UpdateTableOperation::AlterTable` | The data operation, such as `UpdateTableOperation::Write` |
| Schema or property changes | At least one required | Optional, queued alongside the data operation |
| Data-file changes | None staged | Staged on the built transaction |
| `data_change` constructor argument | `false` | `true` if records change; `false` otherwise |

Both workflows use `UpdateTableTransactionBuilder`. You queue schema operations and property updates
before `build()`; Kernel validates and applies them during `build()`. For schema evolution, you
stage data-file changes on the returned `Transaction`, whose `WriteState` uses the evolved schema.

`ALTER TABLE` requires `dataChange = false`. Kernel checks this at `build()` and retains a defensive
check at `commit()`. Commit validation also rejects staged file additions, removals, and
deletion-vector updates, including empty or fully unselected batches. Staged manifest writes are
also rejected.
The supplied value cannot be changed and is preserved even when no file batches are staged.

For a rewrite that preserves logical data, select the data operation, such as
`UpdateTableOperation::Optimize`, and pass `false` to `update_table()`.

> [!NOTE]
> The supported operations are adding columns and making columns nullable. Other schema operations
> (drop column, rename, type changes) are not yet available through the
> transaction builder.
>
> On a column mapping table, you can instead give the complete target schema to
> `with_schema`. It is experimental and needs the `schema-diff` feature. It cannot be combined
> with `add_column` or other incremental schema changes. See its rustdoc for the changes that it
> accepts.

## Adding a column

Suppose your table has the canonical schema `name STRING, age INTEGER, city
STRING` with rows for Alice, Bob, and Carol, and you want to add a `country`
column. The flow is:

1. Load a `Snapshot` of the table.
2. Call `snapshot.update_table(UpdateTableOperation::AlterTable, "my-app/1.0", false)` to get an
   `UpdateTableTransactionBuilder`.
3. Call `add_column()` with the new field.
4. Call `build()` to produce a `Transaction`.
5. Call `commit()` to atomically apply the schema change.

```rust,no_run
# extern crate delta_kernel;
# extern crate delta_kernel_default_engine;
# use delta_kernel::committer::FileSystemCommitter;
# use delta_kernel_default_engine::DefaultEngine;
# use delta_kernel_default_engine::storage::store_from_url;
# use delta_kernel::schema::{DataType, StructField};
# use delta_kernel::transaction::{CommitResult, UpdateTableOperation};
# use delta_kernel::Snapshot;
# fn example() -> delta_kernel::Result<()> {
# let url = delta_kernel::try_parse_uri("/tmp/table")?;
# let engine = DefaultEngine::builder(store_from_url(&url)?).build();
// 1. Load a snapshot of the existing table.
let snapshot = Snapshot::builder_for(url).build(&engine)?;

// 2. Build and commit an alter-table transaction that adds a new column.
let result = snapshot
    .update_table(UpdateTableOperation::AlterTable, "my-app/1.0", /* data_change */ false)
    .add_column(StructField::nullable("country", DataType::STRING))
    .build(&engine, Box::new(FileSystemCommitter::new()))?
    .commit(&engine)?;

match result {
    CommitResult::Committed(committed) => {
        println!("Schema altered at version {}", committed.commit_version());
    }
    _ => eprintln!("alter table did not succeed"),
}
# Ok(())
# }
```

After this commit, the table schema has four fields. Existing rows for Alice,
Bob, and Carol read back `NULL` for `country`. New writes can populate the
column by including it in the `RecordBatch` they pass to
`engine.write_parquet()`.

If the table declares CHECK constraints, acknowledge that your connector enforces them before you
commit. See [Check constraints](./check_constraints.md) for the acknowledgement.

## Validation rules

`add_column()` checks the new field at `build()` time. If any rule is violated,
`build()` returns an error and no commit is attempted.

| Rule | Why |
|------|-----|
| The field name must not already exist (case-insensitive) | Delta column names are unique within a struct. |
| The field must be nullable | Existing files do not contain the new column. They read back `NULL`, which would violate a `NOT NULL` constraint. |
| The table must support writes | Tables with unsupported writer features cannot be altered. |
| The evolved schema must not require protocol features the table does not enable | For example, adding a `VARIANT` column to a table without the `variantType` feature fails unless the same transaction passes `("delta.feature.variantType", "supported")`. `timestampNtz` is the exception: adding a `TIMESTAMP_NTZ` column enables it in the same commit. |
| Column mapping tables must be protocol-valid | When column mapping is enabled, Kernel assigns or preserves column-mapping IDs and physical names for the added column and updates `delta.columnMapping.maxColumnId`. |

> [!NOTE]
> Kernel rejects schema changes at `build()` when `icebergCompatV2`, `icebergCompatV3`, or
> `allowColumnDefaults` is enabled, or when the table has generated columns. This restriction
> applies to both workflows, regardless of the transaction operation or `dataChange` value.

## Chaining multiple operations

`add_column()` can be called more than once to add several columns in a single
commit. The operations are applied in order, and the resulting schema is
validated as a whole before the commit is constructed:

```rust,ignore
let result = snapshot
    .update_table(UpdateTableOperation::AlterTable, "my-app/1.0", /* data_change */ false)
    .add_column(StructField::nullable("country", DataType::STRING))
    .add_column(StructField::nullable("postal_code", DataType::STRING))
    .build(&engine, Box::new(FileSystemCommitter::new()))?
    .commit(&engine)?;
```

Building an `UpdateTableOperation::AlterTable` transaction without a schema operation or property
update returns an error. The unified builder performs this check at runtime because other
operations may combine schema evolution with data-file actions.

## Setting table properties

Call `with_table_properties_added` to merge key/value pairs into the table's metadata configuration.
Ordinary application properties (keys that do not start with `delta.`) are stored with their
original casing. Recognized config-only `delta.*` keys, such as `delta.checkpointInterval`,
`delta.logRetentionDuration`, `delta.setTransactionRetentionDuration`, or
`delta.parquet.format.version`, are matched case-insensitively, rewritten to their canonical form,
and value-validated. Repeated calls merge. Two entries for the same `delta.*` key in one call
(including exact duplicates and case variants) are rejected.

Feature-enabling properties (for example `delta.enableChangeDataFeed` or
`delta.enableDeletionVectors`) are accepted and may upgrade the protocol when the property turns a
feature on. Kernel checks the resulting properties, so a property already stored on the table whose
feature the protocol lacks, such as `delta.enableDeletionVectors=true`, gains support on the next
metadata change. Unknown `delta.*` keys and CHECK constraints are rejected. Re-setting a property to
its current value still counts as an `ALTER TABLE` change.

These transitions need a rewrite or backfill, so Kernel rejects them on existing tables: enabling or
disabling row tracking; any column-mapping mode change; enabling or disabling IcebergCompatV1, V2,
or V3; enabling or disabling IcebergNativeV4; enabling or disabling `icebergWriterCompatV1` or
`icebergWriterCompatV3`; and disabling ICT on a `catalogManaged` table.

To enable a feature without a matching property, pass `delta.feature.<name>` set to `supported`,
for example `("delta.feature.deletionVectors", "supported")`. Only features that CREATE TABLE also
accepts through feature signals are allowed, and the signal is applied to the protocol only. Other
values, unknown features, and rejected features fail the build. Signals cannot be combined with a
blind append. Feature signals cannot bypass the existing-table toggle rejections above.

`delta.enableVariantShredding=true` also enables the `variantShredding` and `variantType`
features, unless `variantShredding` or `variantShredding-preview` is already in the protocol. A
`delta.feature.variantShredding=supported` signal adds the same features but leaves shredded writes
disabled until the property is set.
Listing `iceberg` in `delta.universalFormat.enabledFormats` requires `delta.enableIcebergCompatV2`
or `delta.enableIcebergCompatV3` to already be `true`, and both cannot be enabled together.
Adding `hudi` to an existing table is rejected.

Kernel rejects any `delta.feature.catalogManaged` signal on an existing table.

```rust,ignore
let result = snapshot
    .update_table(UpdateTableOperation::AlterTable, "my-app/1.0", /* data_change */ false)
    .with_table_properties_added([
        ("app.owner", "analytics"),
        ("delta.checkpointInterval", "10"),
        ("delta.enableChangeDataFeed", "true"),
    ])
    .build(&engine, Box::new(FileSystemCommitter::new()))?
    .commit(&engine)?;
```

Call `with_table_properties_removed` to drop application properties. Only non-`delta.*` keys may be
removed; removing a missing key is not an error. Adding and removing the same key in one
transaction is rejected.

```rust,ignore
let result = snapshot
    .update_table(UpdateTableOperation::AlterTable, "my-app/1.0", /* data_change */ false)
    .with_table_properties_removed(["app.owner"])
    .build(&engine, Box::new(FileSystemCommitter::new()))?
    .commit(&engine)?;
```

You can combine property updates with schema operations in one `ALTER TABLE` commit, or set
properties on a data-changing write.

## Evolving a schema while writing

Select a data operation, such as `UpdateTableOperation::Write`, rather than `AlterTable` when the
same transaction evolves the schema and writes files. Choose `data_change` based on whether the
logical data changes, not merely whether files are written. Kernel applies the schema operations
during `build()`, so the transaction's `WriteState` uses the evolved schema.

```rust,ignore
let mut transaction = snapshot
    .update_table(UpdateTableOperation::Write, "my-app/1.0", /* data_change */ true)
    .add_column(StructField::nullable("country", DataType::STRING))
    .build(&engine, Box::new(FileSystemCommitter::new()))?;

let write_state = transaction.write_state()?;
let write_context = write_state.write_context_builder().build()?;
// Write files using the evolved schema, add their metadata, and commit.
```

## What's next

- [Appending Data](./append.md) walks through writing data to the evolved
  table.
- [Creating a Table](./create_table.md) covers creating a new table with the
  schema you want from the start.
- [Schemas and Data Types](../concepts/schema_and_types.md) describes
  Kernel's type system in detail.
