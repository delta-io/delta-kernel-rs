# delta-kernel-rs ffi

This crate provides a C foreign function interface (ffi) for delta-kernel-rs.

## Source layout

Snapshot builders live in [`src/snapshot/builder.rs`](src/snapshot/builder.rs), with typed hint bindings
in [`src/snapshot/hint/`](src/snapshot/hint/). Snapshot accessors live in
[`src/lib.rs`](src/lib.rs). See the [source layout guidance](AGENTS.md#source-layout) for module
organization conventions.

## Selecting scan statistics

Pass `FfiStatsOptions` to `scan_builder_with_stats` to choose JSON output, indexed structured
statistics, or logical column paths through `StructColumns` and `AllStructWithExtraIndexed`.
The setter replaces previous statistics options, borrows the engine and options, and copies column
paths before returning. It consumes the builder on success and error.

`FfiStatsOptions` is now a tagged union rather than a scalar enum. The setter takes a pointer to
the options and an engine handle, and returns an `ExternResult`. This changes the C ABI: rebuild
connectors against the regenerated headers and update their calls together with the native library.

## Listing commit files

To list commit files in ascending order, create a path-based builder, disable validation with
`commit_range_builder_with_commit_range_validation(builder, false)`, and pass the builder to
`commit_range_builder_into_commit_files`. Advance the iterator with `commit_range_commit_files_next`.
Release it with `free_commit_files_iter`, including when you stop early.

## Building an update transaction

Connectors configure transaction intent on a builder and use the built transaction for
write-dependent information and staged actions. Every `update_table_txn_builder_with_*` function
consumes its builder handle and returns a replacement on success, so callers must overwrite the old
handle. On error, the builder is dropped. Don't use or free the old handle. Transaction builder,
setter, and commit calls borrow the engine handle. The caller retains ownership.

```c
HandleSharedSnapshot snapshot = /* unwrap(snapshot_builder_build(...)) */;
HandleExclusiveUpdateTableTransactionBuilder builder =
    unwrap(new_update_table_txn_builder(
        snapshot, KernelUpdateTableOperationWrite, slice("my-engine/1.0"),
        /* data_change */ true, engine));

HandleExclusiveUpdateTableTransaction txn = unwrap(update_table_txn_builder_build(builder, engine));
/* Write files, then call update_table_txn_add_files(txn, metadata). */
txn = unwrap(update_table_txn_with_operation_metrics(txn, &metrics, engine));
HandleExclusiveCommittedTransaction committed = unwrap(update_table_txn_commit(txn, engine));
uint64_t version = committed_transaction_version(&committed);
free_committed_transaction(committed);
```

Here `slice` and `unwrap` stand for the connector's usual `KernelStringSlice` and `ExternResult`
helpers.

The update operation, engine info, and `data_change` are required at construction and cannot be changed.
For connector-defined names, use
`new_update_table_txn_builder_with_custom_operation(snapshot, name, engine_info, data_change, engine)`.
Both constructors validate UTF-8 before retaining the snapshot and borrow all inputs.
The create-table constructor also requires `data_change` before the engine handle.

Use `data_change = true` for logical data changes and `false` for metadata-only changes or
data-preserving rewrites. Build validation rejects `KernelUpdateTableOperationAlterTable` with
`true` and blind append with `false`. Configure schema operations before building in both
standalone ALTER TABLE and schema-evolution transactions. See
[ALTER TABLE versus schema evolution](../docs/user-guide/src/writing/alter_table.md).

The typed constructor returns an `ExternResult`, not a bare builder handle. When migrating from
setter-based configuration, update constructor calls and rebuild C/C++ connectors against the
generated headers. The typed constructor's parameters and return type are not ABI-compatible.
The `update_table_txn_builder_with_operation`, `update_table_txn_builder_with_custom_operation`,
and `update_table_txn_builder_with_engine_info` setters are removed.

Create-table connectors use the same shape: call `new_create_table_txn_builder`, apply
`create_table_txn_builder_with_*` functions, then call `create_table_txn_builder_build`. Application
transaction identifiers are available on both builders. Metadata removals are update-only. Nested
schema changes use `update_table_txn_builder_add_column_at` and
`update_table_txn_builder_set_nullable` with segmented `FfiColumnName` paths. A snapshot returned
by `committed_transaction_post_commit_snapshot` is independently owned and must be released with
`free_snapshot`.

`create_table_txn_builder_with_clustering_columns` accepts `FfiColumnNameArray`, with each column
represented by literal UTF-8 field-name segments. This supports nested paths and preserves dots
inside field names. It replaces the flat string-array and count arguments, changing the C ABI.
Rebuild connectors against the generated headers and update their calls together with the native
library. Partition columns remain top-level names.

The Rust builders share a generic `TransactionBuilder<T>` implementation, but the C API uses
distinct create-table and update-table handles and function families. Shared setters call the
common Rust implementation; custom setters remain specific to their transaction type. No generic
type parameters or builder state cross the C boundary.

## Building

### Building Kernel and Headers
You can build static and shared-libraries, as well as the include headers by running:

```sh
cargo build [--release]
```

For additional features like tracing support, use:

```sh
cargo build [--release] --features tracing
```

This will place libraries in the root `target` dir (`../target/[debug,release]` from the directory containing this README), and headers in `../target/ffi-headers`. In that directory there will be a `delta_kernel_ffi.h` file, which is the C header, and a `delta_kernel_ffi.hpp` which is the C++ header.

## Examples

This crate provides two main examples demonstrating different aspects of the FFI:

### 1. Read Table Example (`examples/read-table`)

This example shows how to read data from a Delta table using the FFI. It demonstrates:
- Opening and reading Delta tables
- Schema inspection
- Data retrieval with optional Arrow integration

To build and run this example (after building the ffi as above):

```sh
cd examples/read-table
mkdir build
cd build
cmake ..
make
./read_table ../../../../kernel/tests/data/table-with-dv-small
```

Available CMake options include:
```bash
# turn on VERBOSE mode (default is off) - print more diagnostics
$ cmake -DVERBOSE=yes ..
# turn off PRINT_DATA (default is on) - see below
$ cmake -DPRINT_DATA=no ..
```

By default this has a dependency on
[`arrow-glib`](https://github.com/apache/arrow/blob/main/c_glib/README.md). You can read install
instructions for your platform [here](https://arrow.apache.org/install/).

If you don't want to install `arrow-glib` you can run the above `cmake` command as:

```sh
cmake -DPRINT_DATA=no ..
```

and the example will only print out the schema of the table, not the data.

The [UDT annotation test instructions](examples/read-table/README.md#udt-annotation-tests) describe
building the Rust library with `udt-in-dev` and enabling CMake's `UDT_IN_DEV=ON` option to run the
schema round-trip test.

### 2. Visit Expression Example (`examples/visit-expression`)

This example demonstrates how to work with Delta expressions through the FFI:
- Expression parsing and traversal
- Expression visitor pattern implementation
- Testing expression functionality

To build and run this example:

```sh
cd examples/visit-expression
mkdir build
cd build
cmake ..
make
./visit_expression
```

## Testing

The examples include comprehensive testing capabilities:

### Running Tests

The read-table and read-table-changes tests use tables from the modern DAT corpus. Run
`cargo build -p acceptance` from the repository root to download the pinned corpus into
`acceptance/workloads/` before running these tests.

After building an example, you can run the associated tests:

```sh
# For read-table example
cd examples/read-table/build
make test

# For visit-expression example
cd examples/visit-expression/build
make test
```

### Test Scripts

The examples use test scripts located in the `tests/` directory:
- `tests/read-table-testing/run_test.sh` - Tests table reading functionality
- `tests/test-expression-visitor/run_test.sh` - Tests expression visitor functionality

These scripts validate the output against expected results and provide detailed diagnostics.

## C/C++ Extension (VSCode)

By default the VSCode C/C++ Extension does not use any defines flags. You can open `settings.json` and set the following line:
```
    "C_Cpp.default.defines": [
        "DEFINE_DEFAULT_ENGINE_BASE",
        "DEFINE_SYNC_ENGINE"
    ]
```

## Error allocation

Register both error callbacks by passing a pointer to `ErrorAllocators` to engine constructors.
Builders and engines copy the table, so the table itself need only live through registration.
Callback code and connector context must remain valid for every call, including concurrent calls
when the engine is shared. Standalone FFI functions borrow an allocator table directly.

Kernel errors provide `KernelErrorInfo` (numeric code, message, and source messages). Delta errors
provide `DeltaErrorInfo` (condition, optional SQLSTATE, named parameters, message, optional
construction-site backtrace, and source messages). Configure capture through Rust's environment
settings before the first capture; see
[`DeltaError::backtrace`](https://docs.rs/delta_kernel/latest/delta_kernel/error/struct.DeltaError.html#method.backtrace).
Kernel error messages retain their existing rendering, including any backtrace wrapper; Delta
errors expose their backtrace separately from the catalog message.

After the commit-file iterator has yielded a commit, an observed gap uses `MissingVersionError`.
The first line of its `KernelErrorInfo.message` is `Expected commit version <expected>, but the next
available commit is <observed>.` Both placeholders are unsigned 64-bit decimal integers. The
observed successor can be beyond the requested end. A backtrace can follow on subsequent lines.

Callbacks must copy any information they retain after returning, including the borrowed diagnostic
strings and arrays. Each callback returns a connector-owned error object as `void*`, or NULL if
allocation fails. `ExternResult::Err` returns that pointer unchanged; the connector frees it.
Callbacks must not unwind across FFI. See `examples/common/kernel_utils.c` for both callbacks and
their shared registration table.

Rebuild bindings against the generated headers and supply both callbacks. Changes to the
`KernelErrorInfo` or `DeltaErrorInfo` C layouts require rebuilding native libraries and bindings
together.
