# FFI (C/C++ integration)

The `delta_kernel_ffi` crate exposes delta-kernel-rs to C and C++ through a stable FFI
boundary. It uses [cbindgen](https://github.com/mozilla/cbindgen) to generate header
files (`.h` and `.hpp`) at build time. This matters because it lets you build a
[connector](../connector/overview.md) in any language that can call C functions, not
only Rust.

## Building the FFI crate

The crate can be built as a shared library (`cdylib`) or static library (`staticlib`):

```bash
# Shared library (e.g. libdelta_kernel_ffi.so / .dylib / .dll)
cargo build -p delta_kernel_ffi --release

# Generated headers are written to target/ffi-headers/
# - delta_kernel_ffi.h   (C)
# - delta_kernel_ffi.hpp (C++)
```

### Feature flags

| Feature | Default | Description |
|---------|---------|-------------|
| `default-engine-rustls` | yes | Includes the `DefaultEngine` with rustls TLS |
| `default-engine-native-tls` | no | Includes the `DefaultEngine` with native TLS (instead of rustls) |
| `arrow` | yes | Enables Arrow integration (selects `arrow-60` by default) |
| `arrow-60` | yes | Pin to Arrow 60 explicitly (enabled transitively by `arrow`) |
| `arrow-59` | no | Pin to Arrow 59 explicitly |
| `delta-kernel-unity-catalog` | no | Enables Unity Catalog integration for catalog-managed tables |
| `tracing` | no | Enables tracing/logging support via `tracing-subscriber` |

> **Note:** You must enable exactly one of `default-engine-rustls` or
> `default-engine-native-tls`. The `default-engine-base` feature contains
> shared implementation details and is not meant to be enabled directly.

## The handle system

Objects that cross the FFI boundary are wrapped in **handles**. These are opaque pointers
that carry ownership semantics. There are two kinds:

- **Exclusive handles** (`Box`-like) represent exclusive ownership. Dropping the handle
  drops the underlying object. These are neither `Copy` nor `Clone`.
- **Shared handles** (`Arc`-like) represent shared ownership. Dropping the handle only
  drops the underlying object if it was the last reference.

Every handle has a corresponding `free_*` function. Call it to release a handle that you haven't
passed to a consuming function.
For example, `free_engine`, `free_snapshot`, `free_scan`, `free_update_table_txn`.

Several FFI functions _consume_ their handle arguments, including when they return an error. After
calling such a function, don't use or free the consumed handles. A consuming setter returns a
replacement handle only on success. Each function's safety documentation states which inputs it
borrows and which it consumes.

## Core API surface

The FFI mirrors the Rust API. A typical read flow looks like (no transaction
is needed for reads):

```text
get_default_engine()        ->  Handle<SharedExternEngine>
        |
get_snapshot_builder()      ->  Handle<ExclusiveSnapshotBuilder>
        |
snapshot_builder_build()    ->  Handle<SharedSnapshot>
        |
      scan()                ->  Handle<SharedScan>
        |
scan_metadata_iter_init()   ->  Handle<SharedScanMetadataIterator>
        |
  (read parquet, apply transforms, apply selection vectors)
```

A typical write flow:

```text
get_default_engine()  ->  Handle<SharedExternEngine>
        |
new_update_table_txn_builder(snapshot, operation, engine_info, data_change, engine)
    -> ExternResult<Handle<ExclusiveUpdateTableTransactionBuilder>>
        |
update_table_txn_builder_build() -> Handle<ExclusiveUpdateTableTransaction>
        |
    update_table_txn_add_files()
        |
    update_table_txn_commit() -> Handle<ExclusiveCommittedTransaction>
```

For more control over scans, you can use the scan builder API instead of the
convenience `scan()` function:

```text
scan_builder()                ->  Handle<ExclusiveScanBuilder>
        |
scan_builder_with_predicate() ->  Handle<ExclusiveScanBuilder>
        |
scan_builder_with_schema()    ->  Handle<ExclusiveScanBuilder>
        |
scan_builder_with_stats()     ->  ExternResult<Handle<ExclusiveScanBuilder>>
        |
scan_builder_with_partition_values()
                              ->  Handle<ExclusiveScanBuilder>
        |
scan_builder_build()          ->  Handle<SharedScan>
```

### Public FFI functions

The tables below group the stable FFI functions by purpose. Unless noted,
each function is available with the default feature flags. For the full,
authoritative list and signatures, consult the generated
`delta_kernel_ffi.h` header.

**Engine creation**

| Function | Purpose |
|----------|---------|
| `get_default_engine` | Create an engine from a table path with default options |
| `get_engine_builder` / `builder_with_option` / `builder_build` | Create an engine with custom storage options |
| `builder_with_multithreaded_executor` | Configure the builder to use a multi-threaded tokio executor |
| `builder_with_io_concurrency` | Configure read-path I/O concurrency (buffer size and batch size) for the JSON and Parquet handlers |
| `get_plan_executor` | Create a callback-backed plan executor without retention (`declarative-plans`) |
| `get_plan_executor_with_retention` | Register execution and retention callbacks for declarative commits (`declarative-plans`) |
| `get_plan_based_engine` | Consume an executor handle to create an engine with plan-backed I/O (`declarative-plans`) |
| `free_plan_executor` | Release an executor handle that was not consumed by an engine (`declarative-plans`) |
| `free_engine` | Release the engine handle |

Builder `with_*` functions consume their input handle and return the updated handle on success.
Replace the input handle with the result; on error, the builder has been dropped. `build` and
`free` also consume the builder.

**Snapshots**

| Function | Purpose |
|----------|---------|
| `get_snapshot_builder` | Create a snapshot builder from a table path |
| `get_snapshot_builder_from` | Create a snapshot builder incrementally from an existing snapshot |
| `snapshot_builder_with_version` | Pin the snapshot to a specific table version |
| `snapshot_builder_with_incremental_crc_replay` | Set the stale CRC replay mode for fresh or incremental builds (`Disabled`, `UpToCommits`, or `Unlimited`) |
| `snapshot_builder_with_log_tail` | Provide a log tail for catalog-managed tables |
| `snapshot_builder_with_max_catalog_version` | Bound the snapshot to the version the catalog has ratified |
| `snapshot_builder_with_checkpoint_search_batch_size` | Set how many versions each backward checkpoint-search listing covers |
| `snapshot_builder_build` | Consume the builder and produce the snapshot |
| `free_snapshot_builder` / `free_snapshot` | Release snapshot-related handles |

**Snapshot inspection**

Use these on a `Handle<SharedSnapshot>` to read table metadata, protocol, and
partition columns without building a scan.

| Function | Purpose |
|----------|---------|
| `version` | Return the version number of a snapshot |
| `snapshot_timestamp` | Return the snapshot's commit timestamp (milliseconds since epoch) |
| `snapshot_table_root` | Return the table root URL as an engine-allocated string |
| `logical_schema` | Return the table's logical schema as a `Handle<SharedSchema>` |
| `snapshot_visit_metadata` | Invoke one callback with the complete metadata action as a borrowed `FfiMetadata`. Copy any values you keep before the callback returns |
| `snapshot_get_protocol` | Clone the protocol into a `Handle<SharedProtocol>` |
| `get_partition_column_count` / `get_partition_columns` | Count partition columns and iterate their names as a `StringSliceIterator` |
| `string_slice_next` / `free_string_slice_data` | Iterate and release a `StringSliceIterator` (e.g. returned by `get_partition_columns`) |
| `get_app_id_version` | Look up the last committed transaction version for an `app_id` (the read side of [idempotent writes](../writing/idempotent_writes.md)) |
| `free_protocol` / `free_schema` | Release the corresponding handles |

**Schema and protocol visitors**

Kernel exposes schemas, protocols, and metadata through visitor callbacks so
the engine can materialize them into its own types without Kernel allocating
engine-owned memory.

| Function | Purpose |
|----------|---------|
| `visit_schema` | Walk a `SharedSchema` by invoking per-field callbacks on an `EngineSchemaVisitor` |
| `visit_protocol` | Invoke a `visit_versions` callback, then a `visit_feature` callback per reader/writer feature |
| `visit_string_map` / `get_from_string_map` | Iterate or look up entries in an opaque `CStringMap` (used by scan-metadata partition values) |

See [Visitor callbacks](#visitor-callbacks) below for the pattern.

**Schema construction (projection pushdown)**

The build-side counterpart to `visit_schema`: per-field callbacks that let the
engine construct a Kernel `StructType` from its own type system (for example,
to pass to `scan_builder_with_schema`). Every field function takes a nullable
`const EngineMetadata*` descriptor: an opaque engine-owned value plus a synchronous callback that
inserts the field's metadata into a Kernel-owned `CMetadataMap`. A null descriptor means the field
has no metadata. Kernel copies incoming keys and values; it doesn't retain the descriptor or
borrowed slices. Don't retain the callback's state.

| Function | Purpose |
|----------|---------|
| `visit_field_byte` / `visit_field_short` / `visit_field_integer` / `visit_field_long` / `visit_field_float` / `visit_field_double` / `visit_field_boolean` | Build a numeric or boolean primitive `StructField` |
| `visit_field_void` | Build a void primitive `StructField` |
| `visit_field_string` / `visit_field_binary` / `visit_field_date` / `visit_field_timestamp` / `visit_field_timestamp_ntz` | Build a string, binary, or date/time primitive `StructField` |
| `visit_field_decimal` | Build a decimal `StructField` with explicit precision and scale |
| `visit_field_interval_year_month` | Build an interval field with its exact `FfiIntervalYearToMonthType` qualifier |
| `visit_field_geometry` / `visit_field_geography` | Build a geospatial `StructField` (geometry with a CRS; geography with a CRS and edge-interpolation algorithm) |
| `visit_field_struct` / `visit_field_array` / `visit_field_map` / `visit_field_variant` | Build a complex `StructField` (struct, array, map, or variant) from previously created field or struct IDs |
| `visit_metadata_value` | Insert a UTF-8 value tagged with `CMetadataValueKind` into the active field metadata map |

**Reading (scans)**

| Function | Purpose |
|----------|---------|
| `scan` | Create a scan with optional predicate and projection (convenience function) |
| `scan_builder` / `scan_builder_with_predicate` / `scan_builder_with_schema` / `scan_builder_with_stats` / `scan_builder_with_partition_values` / `scan_builder_build` | Build a scan incrementally and configure predicate, projection, stats, and partition-value output |
| `scan_logical_schema` / `scan_physical_schema` / `scan_table_root` | Inspect the scan's logical/physical read schemas and table root |
| `scan_metadata_iter_init` / `scan_metadata_next` | Iterate over scan metadata (per-file lists, deletion vectors, transforms) |
| `scan_metadata_next_arrow` / `free_scan_metadata_arrow_result` | Pull the next scan-metadata batch as an Arrow `RecordBatch` and release it (requires `default-engine-base`) |
| `visit_scan_metadata` | Invoke a callback for each scan file in a `SharedScanMetadata` batch |
| `selection_vector_from_scan_metadata` | Materialize the per-row selection bitmap from a scan-metadata batch |
| `selection_vector_from_dv` / `row_indexes_from_dv` | Materialize a selection bitmap or row-index array from a `DvInfo` |
| `get_transform_for_row` | Look up the per-file transform expression for a given row in a scan-metadata batch |
| `free_scan` / `free_scan_builder` / `free_scan_metadata` / `free_scan_metadata_iter` / `free_bool_slice` / `free_row_indexes` | Release scan-related handles and allocations |

**Engine data and Arrow interop**

Rows marked `(requires default-engine-base)` are only compiled when that
feature is enabled; the rest are always available.

| Function | Purpose |
|----------|---------|
| `engine_data_length` | Return the row count of an `ExclusiveEngineData` batch |
| `get_engine_data` | Import Arrow C Data Interface array + schema into an `ExclusiveEngineData` (requires `default-engine-base`) |
| `get_raw_arrow_data` | Export an `ExclusiveEngineData` batch as Arrow C Data Interface structs (requires `default-engine-base`) |
| `read_result_next` / `free_read_result_iter` | Iterate a scan's parquet read iterator and release it |
| `free_engine_data` | Drop a single `ExclusiveEngineData` batch |
| `read_parquet_file` | Directly read a single parquet file via the engine's parquet handler |

> **Warning:** `get_raw_engine_data` is always exported (regardless of feature
> flags) but unimplemented. It calls `todo!()` and will panic. Do not use it.

**Writing (transactions)**

Both modes share the update builder and committed result. After build, use only the
functions for the returned handle type, including its release function. The
`update_table_txn_*` functions that take a transaction handle require an imperative update.

| Function | Purpose |
|----------|---------|
| `new_update_table_txn_builder` | Create a builder from a snapshot, typed operation, required connector name/version, and `data_change` |
| `update_table_txn_builder_with_correlation_id` | Attach a correlation identifier to transaction metrics |
| `new_update_table_txn_builder_with_custom_operation` | Create a builder from a snapshot, connector-defined operation, required connector name/version, and `data_change` |
| `update_table_txn_builder_with_operation_parameters` | Replace the operation parameters recorded in `commitInfo` |
| `update_table_txn_builder_with_operation_metrics` / `update_table_txn_with_operation_metrics` | Set metrics before writing or replace them with write-time results |
| `update_table_txn_builder_with_commit_info` / `update_table_txn_with_commit_info` | Set connector commit information before or after build (imperative only) |
| `update_table_txn_builder_with_transaction_id` | Add an `(app_id, version)` pair for idempotent writes (see [Idempotent Writes](../writing/idempotent_writes.md)) |
| `update_table_txn_builder_with_blind_append` | Assert blind-append semantics before `build()` |
| `update_table_txn_builder_add_column` / `update_table_txn_builder_add_column_at` / `update_table_txn_builder_set_nullable` | Configure schema evolution before `build()` |
| `update_table_txn_builder_with_domain_metadata` / `update_table_txn_builder_with_domain_metadata_removed` | Add or remove user domain metadata |
| `update_table_txn_builder_build` / `update_table_txn_builder_build_with_committer` | Consume the builder and produce an imperative transaction |
| `update_table_txn_builder_build_declarative` / `update_table_txn_builder_build_declarative_with_committer` | Build a declarative update with the filesystem or a supplied committer (`declarative-plans`) |
| `free_update_table_txn_builder` | Release a builder without building it |
| `update_table_txn_with_domain_metadata` / `update_table_txn_with_domain_metadata_removed` | Add or remove late-bound domain metadata on a built transaction |
| `update_table_txn_add_files` | Append file-level write metadata to the transaction |
| `update_table_txn_remove_files` | Stage the files selected by a scan-metadata batch for removal |
| `update_table_txn_commit` | Commit the transaction and return a committed-transaction handle |
| `free_update_table_txn` | Release the transaction handle without committing |
| `committed_transaction_version` / `committed_transaction_post_commit_snapshot` | Inspect a committed transaction without consuming it. The returned snapshot is independently owned |
| `free_committed_transaction` | Release the committed-transaction handle |

**Declarative updates (`declarative-plans`)**

Set transaction IDs and domain metadata on the builder or any time before commit,
including after writing files. Each application ID and domain may appear only
once across both stages.

Borrow the built transaction to obtain the write state and statistics schema.
These reflect schema changes, including physical column names generated by
Kernel. Pass an empty collation list for ordinary statistics.

Staging borrows the transaction mutably. If validation fails, correct the input
and retry on the same handle. Previously staged relations remain intact.
Setters and commit consume the transaction even on error. After a successful
setter, continue with the replacement handle.

For each commit, use `get_plan_executor_with_retention` to register callbacks with
a separate relation store. The engine can be shared across commits. Both callbacks
must support general relational queries. The retention callback receives a name
for debugging and returns an owned ID from `allocate_kernel_string`. Use distinct,
non-empty IDs for staged and retained relations in the same store.

Pass the executor directly to `declarative_update_table_txn_commit`, which borrows
it. After the call returns, including on error, call `free_plan_executor` and
release that commit's relations and callback context. Keep any shared inputs alive
until their last user finishes.

**Connector-owned commits**

To control the final write, call `get_declarative_callback_committer` and pass its
handle to `update_table_txn_builder_build_declarative_with_committer`. The build
consumes both the builder and the committer even on error. Use `free_committer`
only if you discard the committer before building. Each successful setter carries
the callback and its context into the replacement transaction. Keep both alive
until commit or free returns, or a consuming call fails without a replacement.

The callback borrows the commit metadata, retained IDs and a shared
`delta.kernel.schema.StructType` protobuf until it returns. Resolve the IDs in
the commit executor's store and write the relations in order, starting with `commitInfo`.
For path-based tables, create the published file atomically without overwriting it.

For [catalog-managed tables](../catalog_managed/overview.md), set `catalog_managed`
to true. Write the file at `staged_commit_path` and ask the catalog to ratify that
same file. Wait for ratification before reporting success or publishing the file.
You can return the ratified staged URL immediately. Return the published URL only
after you've published every version through this one in order.

Return the committed file metadata, a conflict at the requested version or an
error through `FfiCommitResult`. Kernel takes ownership of URL and error message
handles created with `allocate_kernel_string`. If the outcome is uncertain, check
the table state before retrying.

| Function | Purpose |
|----------|---------|
| `declarative_update_table_txn_write_state` | Get owned write state for writing files with the effective schema |
| `declarative_update_table_txn_stats_schema_with_collations` | Get the schema for the `stats` field, including any requested collation bounds |
| `declarative_update_table_txn_with_transaction_id` | Add an `(app_id, version)` pair before commit |
| `declarative_update_table_txn_with_domain_metadata` | Set user domain metadata before commit |
| `declarative_update_table_txn_with_domain_metadata_removed` | Remove a user domain while preserving its configuration in a tombstone |
| `declarative_update_table_txn_with_operation_metrics` | Replace operation metrics |
| `declarative_update_table_txn_with_row_tracking_high_water_mark` | Set the row-tracking high-water mark |
| `declarative_update_table_txn_stage_file_additions_ref` | Stage a retained relation by ID and full schema, including typed statistics and optional `tags` and `clusteringProvider` |
| `declarative_update_table_txn_commit` | Commit the staged relations |
| `free_declarative_update_table_txn` | Discard an uncommitted declarative update |

**Write context and file writing**

Use a `BoundWriteContext` to learn where to write parquet files and what schema to
write. For unpartitioned writes, one context serves the whole transaction.
For partitioned writes, create one context per partition by passing a
`PartitionValueMap` to `update_table_txn_get_partitioned_write_context`.

For distributed writes, both write-state accessors borrow the transaction and return an owned
`SharedWriteState` that remains valid after the transaction is committed or freed. Encode it on the
driver with `write_state_encode`, decode it on workers running the same Kernel version with
`write_state_decode`, and create one `ExclusiveWriteContextBuilder` per output partition.
Builders and built contexts retain their own state reference, so callers may free the original
state after creating them.

Use [`get_write_dir`](https://docs.rs/delta_kernel_ffi/latest/delta_kernel_ffi/fn.get_write_dir.html)
and append your own `<uuid>.parquet` filename. If column mapping or `delta.randomizeFilePrefixes`
is enabled, each call generates a random directory prefix. Reuse the file URL for the data write
and its metadata. Otherwise Kernel returns a Hive-style directory for a partitioned table or the
table root for an unpartitioned table. To get the table root directly, use `get_write_path`.

| Function | Purpose |
|----------|---------|
| `update_table_txn_write_state` | Borrow a transaction and return owned, immutable write state |
| `write_state_encode` / `write_state_decode` | Transport write state between processes using the same Kernel version |
| `partition_value_map_new` / `free_partition_value_map` | Allocate or release the logical partition values passed to a partitioned write |
| `partition_value_map_insert_*` | Insert typed partition values; `partition_value_map_insert_null` accepts `FfiTypeDescriptor`, preserving year-month qualifiers while representing day-time intervals by family only |
| `write_context_builder` | Borrow write state and create a builder that retains its own state reference |
| `write_context_builder_with_partition_values` / `write_context_builder_with_physical_partition_values` | Bind logical or physical partition values |
| `write_context_builder_with_row_tracking_columns` / `write_context_builder_build` | Bind row-tracking columns and build the context |
| `get_write_state_stats_columns` | Visit physical columns that require statistics |
| `free_write_state` / `free_write_context_builder` | Release unused owned handles |
| `update_table_txn_get_unpartitioned_write_context` | Get a `SharedWriteContext` covering all rows in the transaction |
| `update_table_txn_get_partitioned_write_context` | Get a `SharedWriteContext` for one partition (requires a `PartitionValueMap`) |
| `get_write_dir` | Generate the directory URL for a data file |
| `get_write_path` | Return the table root URL from a `SharedWriteContext` (engines append their own subdirectory and filename) |
| `get_write_schema` | Return the logical (user-facing) write schema from a `SharedWriteContext` |
| `free_write_context` | Release the write-context handle |

**Domain metadata**

| Function | Purpose |
|----------|---------|
| `get_domain_metadata` | Look up the configuration string for a specific domain on a snapshot |
| `visit_domain_metadata` | Iterate all domain metadata entries on a snapshot |
| `visit_clustering_columns` | Visit logical and physical clustering columns with `FfiTypeDescriptor` values that preserve decimal parameters and year-month qualifiers; day-time intervals retain only the family |

**Table creation**

| Function | Purpose |
|----------|---------|
| `new_create_table_txn_builder` | Create a builder from a path, schema, engine info, and `data_change` |
| `create_table_txn_builder_with_table_property` | Add a table property to the builder |
| `create_table_txn_builder_with_correlation_id` | Attach a correlation identifier to transaction metrics |
| `create_table_txn_builder_with_operation_parameters` | Replace the operation parameters recorded in `commitInfo` |
| `create_table_txn_builder_with_operation_metrics` / `create_table_txn_with_operation_metrics` | Set metrics before writing or replace them with write-time results |
| `create_table_txn_builder_with_commit_info` / `create_table_txn_with_commit_info` | Set connector commit information before writing or before commit |
| `create_table_txn_builder_with_transaction_id` | Add an `(app_id, version)` pair to the create commit |
| `create_table_txn_builder_with_domain_metadata` / `create_table_txn_with_domain_metadata` | Add domain metadata before writing or before commit |
| `create_table_txn_builder_with_partition_columns` / `create_table_txn_builder_with_clustering_columns` | Configure the table's data layout before `build()` |
| `create_table_txn_builder_build` | Consume the builder and produce a create-table transaction using the default (filesystem) committer |
| `create_table_txn_builder_build_with_committer` | Consume the builder and produce a create-table transaction with a custom committer |
| `create_table_txn_get_unpartitioned_write_context` | Get a `SharedWriteContext` to stage initial data files during table creation |
| `create_table_txn_add_files` | Register file metadata for initial data being written alongside the CREATE TABLE commit |
| `create_table_txn_commit` | Commit the create-table transaction |
| `free_create_table_txn_builder` | Release a create-table builder handle (before it is consumed by `create_table_txn_builder_build*`) |
| `free_create_table_txn` | Release a create-table transaction handle (after build, before commit) |

All transaction-builder constructors require a `data_change` boolean before the engine handle.
Kernel uses this value for file actions and preserves it through empty commits. It cannot be
changed on a builder or transaction. Use `true` for logical data changes and `false` for
metadata-only changes or rewrites that preserve logical data. Build validation rejects
`ALTER TABLE` with `true` and blind append with `false`; commit validation checks staged files.

**Commit ranges**

Read a range of raw commits. Mirrors the Rust `CommitRange` API.

| Function | Purpose |
|----------|---------|
| `commit_range_builder_for` | Create a commit range builder from a table path and start version |
| `commit_range_builder_with_end_version` / `commit_range_builder_with_log_tail` / `commit_range_builder_with_max_catalog_version` | Bound the range and supply the catalog log tail for catalog-managed tables |
| `commit_range_builder_with_commit_range_validation` / `commit_range_builder_with_fail_on_data_loss` | Relax build-time validation and choose whether the commit-files iterator fails on missing versions |
| `commit_range_builder_build` | Consume the builder and produce a `SharedCommitRange` |
| `commit_range_builder_into_commit_files` | Consume a path-based builder with validation disabled to list commit files once in ascending order. Advance with `commit_range_commit_files_next` and release with `free_commit_files_iter`. |
| `commit_range_commits` / `commit_range_commits_with_snapshot` / `commit_range_commits_next` | Iterate commits as `SharedCommitAction` handles; requires a range built with commit range validation |
| `free_commit_range_builder` / `free_commit_range` / `free_commit_action` / `free_commit_actions_iter` / `free_commit_files_iter` | Release commit-range handles |

**Change data feed (table changes)**

Incremental log reads for change data feed. Mirrors the Rust
[`TableChanges`](../reading/change_data_feed.md) API. The entire `table_changes`
module is gated behind the `default-engine-base` feature.

| Function | Purpose |
|----------|---------|
| `table_changes_from_version` | Open a `TableChanges` from `start_version` to the latest |
| `table_changes_between_versions` | Open a `TableChanges` between `start_version` and `end_version` (inclusive) |
| `table_changes_start_version` / `table_changes_end_version` | Read the requested start/end versions |
| `table_changes_schema` / `table_changes_table_root` | Inspect the CDF schema and table root |
| `table_changes_scan` | Apply an optional predicate and produce a `SharedTableChangesScan` |
| `table_changes_scan_logical_schema` / `table_changes_scan_physical_schema` / `table_changes_scan_table_root` | Inspect the resulting scan |
| `table_changes_scan_execute` | Produce an iterator of CDF data |
| `scan_table_changes_next` | Pull the next `*mut ArrowFFIData` batch from the CDF iterator; the engine must release each non-null batch via `free_arrow_ffi_data` |
| `free_table_changes` / `free_table_changes_scan` / `free_scan_table_changes_iter` | Release CDF-related handles |

> [!WARNING]
> `scan_table_changes_next` returns `*mut ArrowFFIData` (a heap-allocated
> Arrow C Data Interface batch). C callers must release each non-null result
> with `free_arrow_ffi_data` exactly once. This is an ABI-breaking change
> from earlier releases that used a different return shape, so connectors
> upgrading across that boundary need to update both the type and the
> cleanup path.

**Checkpointing**

| Function | Purpose |
|----------|---------|
| `checkpoint_snapshot` | Write a checkpoint for the given snapshot |

**Unity Catalog integration**

Requires the `delta-kernel-unity-catalog` feature. Lets the engine provide a
catalog-aware committer without implementing the committer trait from scratch.

| Function | Purpose |
|----------|---------|
| `get_uc_commit_client` | Wrap an engine-provided `CCommit` callback in a `SharedFfiUCCommitClient` |
| `get_uc_committer` | Produce a `MutableCommitter` bound to a specific `table_id`, ready to pass to `update_table_txn_builder_build_with_committer` |
| `free_uc_commit_client` / `free_uc_committer` | Release the corresponding handles |

**Log compaction**

Requires the `declarative-plans` feature and an engine from `get_plan_based_engine`. See
[log compaction](../maintenance/checkpointing.md#log-compaction) for the Rust workflow.

| Function | Purpose |
|----------|---------|
| `snapshot_compact_log` | Write a minor log compaction (`<start>.<end>.compacted.json`) for a version range and report the written file's metadata to a callback |

**Expressions and predicates**

Kernel's expression system is exposed through two parallel surfaces:

- **Build** (engine AST -> Kernel expression): the engine calls
  `visit_engine_expression` / `visit_engine_predicate`, providing an
  engine-side iterator. From inside that callback, the engine uses the
  `visit_expression_*` / `visit_predicate_*` builder functions to append
  Kernel-side nodes (columns, literals, operators) into an internal
  `KernelExpressionVisitorState`. The final handle is a `SharedExpression` or
  `SharedPredicate`.
- **Walk** (Kernel expression -> engine type): the engine calls
  `visit_expression` / `visit_predicate`, supplying an `EngineExpressionVisitor`
  struct whose function pointers Kernel invokes as it traverses the tree.

Most engines need only one of the two surfaces.

| Function | Purpose |
|----------|---------|
| `visit_engine_expression` / `visit_engine_predicate` | Build a Kernel `SharedExpression` / `SharedPredicate` from an engine-side AST (Build surface) |
| `visit_expression` / `visit_predicate` | Walk a Kernel expression or predicate with an `EngineExpressionVisitor` (Walk surface) |
| `visit_expression_ref` / `visit_predicate_ref` | Walk a pre-interned expression or predicate reference (Walk surface) |
| `visit_expression_literal_null` | Build a typed-null expression from `FfiTypeDescriptor`, preserving decimal parameters and year-month qualifiers while representing day-time intervals by family only |
| `visit_expression_literal_interval_year_month` | Build a year-month interval literal with an explicit `FfiIntervalYearToMonthType` qualifier |
| `visit_expression_column` / `visit_expression_struct` / `visit_expression_plus` / other `visit_expression_literal_*` | Builder functions the engine calls from inside `visit_engine_expression` to construct Kernel expression nodes; see `delta_kernel_ffi.h` for the full list |
| `visit_predicate_eq` / `visit_predicate_and` / `visit_predicate_or` / ... | Builder functions the engine calls from inside `visit_engine_predicate` to construct Kernel predicate nodes |
| `visit_expression_unknown` / `visit_predicate_unknown` | Builder helpers that bridge an opaque engine operator through Kernel unchanged |
| `visit_kernel_opaque_expression_op_name` / `visit_kernel_opaque_predicate_op_name` | Inspect the name of an opaque op carried through by the above |
| `new_expression_evaluator` / `evaluate_expression` / `free_expression_evaluator` | Compile and invoke an expression against an `EngineData` batch |
| `expressions_are_equal` / `predicates_are_equal` | Compare two expressions or predicates for structural equality |
| `free_kernel_expression` / `free_kernel_predicate` / `free_kernel_opaque_expression_op` / `free_kernel_opaque_predicate_op` | Release the corresponding handles |

**Tracing**

Enable Kernel's internal `tracing` instrumentation. Requires the `tracing`
feature flag. Call at most one of these during a process lifetime; later
calls return `false`.

| Function | Purpose |
|----------|---------|
| `enable_log_line_tracing` | Forward each log line to a `TracingLogLineFn` callback |
| `enable_formatted_log_line_tracing` | Forward fully formatted log lines to a `TracingLogLineFn` callback |
| `enable_event_tracing` | Forward structured `TracingEvent` records instead of log lines |

**Common utilities**

| Function | Purpose |
|----------|---------|
| `allocate_kernel_string` | Create a Kernel-owned string from a `KernelStringSlice` |
| `allocate_kernel_bytes` | Create a Kernel-owned byte buffer from a `KernelBytesSlice` |

## Visitor callbacks

Several FFI entry points take a visitor struct (for example,
`EngineSchemaVisitor` for `visit_schema`, `EngineExpressionVisitor` for
`visit_expression`) or individual callbacks (as in `snapshot_visit_metadata`).
The pattern is the same in every case:

1. You allocate a context (a `NullableCvoid` you own) that the callbacks can
   write into. Kernel does not interpret this value.
2. You fill in one callback per node kind. Kernel invokes the callbacks
   passing the context plus node-specific arguments (names, types, literal
   values, child handles). For tree-structured inputs (schemas, expressions,
   predicates), callbacks fire in depth-first order; for flat inputs (e.g.
   `snapshot_visit_metadata`), the callback fires once.
3. When `visit_*` returns, the context holds your engine-side representation.

Callbacks run synchronously on the same thread that called `visit_*`. Strings
passed to callbacks (`KernelStringSlice`) are borrowed for the duration of the
call. Copy them if you need to retain them beyond the callback.

## Error handling

Kernel functions that can fail return an `ExternResult<T>`, which is a tagged union:

```c
// C representation (simplified)
typedef enum { Ok, Err } ExternResultTag;
typedef struct {
    ExternResultTag tag;
    union {
        T ok;
        EngineError* err;
    };
} ExternResult;
```

You provide an `allocate_error` callback when creating the engine. Kernel calls this
callback to allocate error objects in your memory space whenever an operation fails.
Because the engine allocates these errors, the engine is also responsible for freeing
them. Kernel returns the error pointer immediately and does not retain it.

The `EngineError` struct contains a `FFIKernelError` enum that classifies the error type
(e.g., `GenericError`, `FileNotFoundError`, `InvalidUrlError`). The error message
string passed to `allocate_error` is only valid for the duration of the callback, so
you must copy it if you need to keep it.

## C examples

The repository ships four runnable C examples under
[`ffi/examples/`](https://github.com/delta-io/delta-kernel-rs/tree/main/ffi/examples).
Each is a complete program that links against `delta_kernel_ffi` and
exercises a different slice of the API.

| Example | Demonstrates |
|---------|--------------|
| [`read-table`](https://github.com/delta-io/delta-kernel-rs/tree/main/ffi/examples/read-table) | The full read path: schema visiting, scan-metadata iteration, and Arrow data handling. Pass `-a` to switch from the callback-based scan-metadata path to the Arrow batch-mode path (`scan_metadata_next_arrow`). |
| [`read-table-changes`](https://github.com/delta-io/delta-kernel-rs/tree/main/ffi/examples/read-table-changes) | Reading a [change data feed](../reading/change_data_feed.md) using `table_changes_*` and consuming `ArrowFFIData` batches from `scan_table_changes_next`. |
| [`create-table`](https://github.com/delta-io/delta-kernel-rs/tree/main/ffi/examples/create-table) | Creating a new Delta table via the `new_create_table_txn_builder` / `create_table_txn_builder_build` / `create_table_txn_commit` flow. |
| [`write-table`](https://github.com/delta-io/delta-kernel-rs/tree/main/ffi/examples/write-table) | Appending data to an existing table via the `update_table_txn_builder_*` / `update_table_txn_add_files` / `update_table_txn_commit` flow. |

The high-level flow in the `read-table` example:

```c
// 1. Create an engine
ExternResultHandleSharedExternEngine engine_res =
    get_default_engine(table_path, allocate_error);

// 2. Build a snapshot
ExternResultHandleExclusiveSnapshotBuilder builder_res =
    get_snapshot_builder(table_path, engine);
ExternResultHandleSharedSnapshot snap_res =
    snapshot_builder_build(builder);

// 3. Create a scan
ExternResultHandleSharedScan scan_res =
    scan(snap, engine, NULL, NULL);

// 4. Iterate over scan metadata and read data
// ... (see the full example for details)

// 5. Clean up
free_scan(the_scan);
free_snapshot(snap);
free_engine(engine);
```

## What's next

- [Building a Connector](../connector/overview.md): implementing a custom engine in
  Rust
- [The Engine Trait](../concepts/engine_trait.md): understanding the engine interface
  that the FFI wraps
