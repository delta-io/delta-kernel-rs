# Testing reference

Test readability conventions, setup guidance, and shared helpers. Read this file before writing or
changing tests or test helpers.

## Test readability

New or substantially changed nontrivial tests must describe each phase with a comment immediately
before the corresponding code:

```rust
// GIVEN: <the starting state and conditions relevant to the behavior being tested>
// WHEN: <the operation or state transition being tested>
// THEN: <the expected observable result or invariant the assertions verify>
```

A test is nontrivial when understanding its behavior requires following unusual setup, branching,
multiple state transitions, or non-obvious assertions. Short tests whose phases and purpose are
obvious may omit these comments. Lifecycle tests may repeat `WHEN`/`THEN` pairs.

Write enough detail that the comments alone explain the scenario. For example,
`// THEN: the payload and optional backtrace retain their original allocations.` explains an
ownership contract; `// THEN: check the result.` does not.

## Building the table under test

Consider `TestTableBuilder` (`test_utils::table_builder`) to build the table under test.
Unlike `create_table`, which builds a single create transaction with a given set of features and
data layout, the builder *builds up* a multi-version table: data files written across many
commits, plus checkpoints, CRC files, a stale/missing `_last_checkpoint` hint, or post-cleanup
logs. So when a test needs a populated table history in a specific state, the builder is often a
good fit, composing `LogState`, `FeatureSet`, `DataLayoutConfig`, and `TableConfig` through the
real kernel write path so the table is protocol-correct by construction. Load a snapshot at any
`VersionTarget` with the `build_snapshot!` macro. For coverage across many table states, the
`default_sweep` cross-product template
(`LogState x FeatureSet x (DataLayoutConfig, TableConfig) x VersionTarget`: data layout and table
config are bundled into one axis to avoid a cartesian explosion), or a per-axis template with
your own `#[values]`, can help; see `kernel/tests/integration/cross_product/mod.rs`. Drop to
lower-level setup like `test_table_setup` (or hand-rolled `add_commit`, or `LocalMockTable` in
kernel unit tests) only when necessary: e.g. for states the builder cannot express, such as
corrupt or malformed logs.

## `add_commit` and table URLs

`add_commit` takes a `table_root` string and resolves it to an absolute object-store path. The
`table_root` must be a proper URL string with a trailing slash (e.g. `"memory:///"`,
`"file:///tmp/my_table/"`). Pass URL strings to `add_commit` and `Snapshot::builder_for`, which
accept `impl AsRef<str>`; `read_actions_from_commit` and `test_read` take `&Url`. When using local
storage, use an un-prefixed store (`LocalFileSystem::new()`) with a `file:///` URL string. Do NOT
use `LocalFileSystem::new_with_prefix()` with `add_commit`: `add_commit` already resolves the full
path from the URL, so the prefix causes double-nesting. For in-memory tests, use `InMemory::new()`
with `"memory:///"`. ALWAYS use the same `table_root` URL string for both `add_commit` (writing log
files) and `Snapshot::builder_for` (reading the table). ALWAYS include a trailing slash in
directory URLs to ensure correct path joining.

## Common test helpers

Before writing a custom helper, check this curated list and the locations below.
This list is non-exhaustive: when in doubt, browse the source files directly
(`test-utils/src/lib.rs`, `kernel/tests/integration/common/`,
`kernel/tests/integration/<topic>/mod.rs`).

**Arrow construction (from `delta_kernel::arrow`)**

- `arrow::array::new_null_array(&arrow_type, n)`: Arrow array of `n` nulls of any Arrow
  type. Prefer this over per-type `Int32Array::from(vec![None as Option<i32>])` builders.
- `engine::arrow_conversion::TryIntoArrow`:
  `(&kernel_data_type).try_into_arrow()` for `DataType`,
  `(&kernel_struct_type).try_into_arrow()` for `StructType` -> Arrow `Schema`.

**Handler access and overrides (from `delta_kernel::engine`, with `test-utils`)**

- Do not assert on handler access (calls to `Engine::*_handler()`) because that produces brittle
  tests. Kernel declares no invariants about handler access, and some `Engine`-based entry points
  access handlers even when they perform no I/O.
- `CountingEngine`: delegates to an inner engine and counts actual handler method invocations.
  Choose `new_no_io` / `new_only_storage_io` / `new` based on what the final assertion would be
  (if any). The first two assert on drop. Midpoint checks can also call `assert_no_io` /
  `assert_only_storage_io` regardless of which constructor was used.
- `CountingReporter` / `CapturingReporter`: assert on logical operations that kernel reports as
  metrics (counts, or full event payloads for `CapturingReporter`). For snapshot test setup, see
  [`install_thread_local_metrics_reporter`](../test-utils/src/counting_reporter.rs).
- `DelegatingEngine`: override selected handlers while delegating the rest to an inner engine.
  See the type's rustdoc for override and executor selection behavior.

**Engine + table setup (from `test_utils`)**

- `test_table_setup()` / `test_table_setup_mt()`: engine + temp table path. Use the `_mt`
  variant under `#[tokio::test(flavor = "multi_thread")]`. Tests that call
  `snapshot.checkpoint()` require it (see Common Gotchas in `AGENTS.md`).
- `engine_store_setup(table_name, local_directory)`: returns
  `(store, engine, table_location)` when a test needs direct object-store access.
- `setup_test_tables(...)`: multiple pre-built tables for read/scan tests.

**Table creation in tests**

- `test_utils::table_builder::TestTableBuilder` (and the `test_table(...)` shorthand): see
  [Building the table under test](#building-the-table-under-test).
- Prefer the kernel `create_table` builder
  (`delta_kernel::transaction::create_table::create_table`) when you need a single bespoke
  table rather than `TestTableBuilder`'s composed states. It exercises the same path connectors
  use and auto-derives the protocol from the schema and feature flags.
- `test_utils::create_table` (a JSON helper that hand-rolls protocol + metadata) is older
  but still needed when the kernel builder cannot enable a particular feature combination.

**Schema fixtures**

- `test_utils`: `nested_schema`, `schema_with_type`, `nested_schema_with_type`,
  `multi_schema_with_type`, `top_level_ntz_schema` / `nested_ntz_schema` /
  `multiple_ntz_schema`, `top_level_variant_schema` / `nested_variant_schema` /
  `multiple_variant_schema`.
- `kernel/tests/integration/create_table/mod.rs`: `simple_schema`, `partition_test_schema`.

**Commit + read helpers (from `test_utils`)**

- `add_commit`, `add_staged_commit`: write a JSON commit at a given version.
- `read_actions_from_commit`: read raw JSON actions from a specific local-file commit. Use
  this instead of hand-rolled `serde_json` parsing.
- `test_read`: full-scan read of a table; use for round-trip assertions.
- `into_record_batch`: convert `Box<dyn EngineData>` to Arrow `RecordBatch`.

**Log-path fixtures (from `delta_kernel::test_support`, also re-exported by `test_utils`)**

- `delta_path_for_version`, `staged_commit_path_for_version`, `create_log_path`: construct
  published/staged paths and log descriptors without I/O. Enable Kernel's `test-utils` feature
  and a supported Arrow feature for the matching object-store path type. See the helpers' rustdoc
  for metadata defaults and examples.

**Assertion helpers (from `test_utils`)**

- `assert_schema_has_field(schema, &["a".into(), "b".into()])`: assert a (possibly nested)
  field path.
- `assert_result_error_with_message(result, "needle")`: assert an error contains a
  substring.

**If a name here doesn't match what's in code:** the list may have drifted from a rename.
Run `rg '^pub (fn|async fn)' test-utils/src/lib.rs` to discover the current public surface,
and update this section in your PR. The same pattern works for
`kernel/tests/integration/common/write_utils.rs`.
