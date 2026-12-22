# Changelog

## [v0.32.0](https://github.com/delta-io/delta-kernel-rs/tree/v0.32.0/) (2026-12-16)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.31.0...v0.32.0)

### 🏗️ Breaking changes

1. Replace the removed two-phase scan APIs ([#4469]).
   - Use `Scan::scan_metadata`, or enable `declarative-plans` and let your executor parallelize
     `declarative_metadata_scan_plan`. Remove `parallel_scan_metadata`, its public phase-state
     types, and `ScanType` / `ScanMetadataCompleted.scan_type` handling.
     `scan::log_replay::ScanLogReplayProcessor` is now crate-private. There is no wire-compatible
     replacement for `SerializableScanState`.
2. Update transaction and history error handling ([#4261], [#4403]).
   - `Transaction::write_state`, `BoundWriteContextBuilder::build`, and `get_earliest_commit` now
     return `delta_kernel::Result`, not `KernelResult`. Update explicit wrapper signatures and
     handle `Error::Delta` as well as `Error::Kernel`. `LogHistoryError::Internal.source` now boxes
     the top-level `Error`.
   - Migrated transaction/partition validation failures use Delta conditions instead of prior
     Kernel variants and messages. An empty parsed history listing without ratified commits reports
     `DELTA_PATH_DOES_NOT_EXIST`. Match conditions rather than parsing old error strings; not every
     failure has migrated to a Delta condition.
3. Execute declarative checkpoints through the writer ([#4168], [#3976]).
   - With `declarative-plans`, replace `declarative_checkpoint_plan` plus caller execution with
     `writer.write_declarative_checkpoint(engine)?`. It writes and validates V1 output, then
     atomically writes `_last_checkpoint`; do not execute a second write. Supply an executor with
     atomic byte-write support and handle the top-level error. A hint failure can leave the
     checkpoint file behind: inspect/reload state before retrying, rather than assuming rollback.
     Hint publication is skipped if the writer's snapshot already records a newer hint; this is
     not a fresh check for concurrent hint updates.
4. Remove calls to the experimental public declarative transaction stub ([#4304]).
   - `Transaction::commit_declarative` is now crate-private while its validation is completed.
     Use imperative transactions; enabling `internal-api` does not restore this entry point.
     The separate feature-gated `Committer::commit_declarative` hook remains available.
5. Refresh fixed scan-row schemas and positional visitors ([#4125]).
   - `fileConstantValues` appends nullable `dataChange`. Derive layouts from `scan_row_schema()`
     and preserve nulls. This is the replayed Add action's stored value, not an immutable file
     property or the transaction's write intent.
6. Update metric event matching and snapshot reports ([#4361], [#4353], [#4134]).
   - The exhaustive `MetricEvent` enum adds `PublishCompleted` and
     `DeclarativeCheckpointWriteCompleted`, even without declarative execution enabled.
     `SnapshotBuildSuccess` and `SnapshotBuildFailure` gain `checkpoint_hint_outcome`; update full
     construction/destructuring. Publication counters alone do not establish successful publication.
7. Adapt independently versioned Unity Catalog consumers ([#4344], [#4450], [#4346], [#4467]).
   - Replace `UCUpdateTableRestClient` with `UCDeltaTableClient`. Import `LoadTableClient` for
     `load_table`, pass borrowed `&str` names, and handle API errors rather than REST errors.
     Custom `UCCommitter<C>` clients must implement both `UpdateTableClient` and `LoadTableClient`.
   - Update exhaustive API `Error` matches for service-unavailable, invalid-request, and confirmed
     commit-version-conflict variants. These crates retain their own release/version lines.
8. Replace removed expression/scalar Serde implementations ([#4469]).
   - Direct Serde bounds and JSON transport/persistence for expressions, predicates, scalar values,
     struct patches, and `DecimalType` need a connector-owned representation. Declarative executors
     can use the protobuf representation where supported, with explicit version/node handling;
     there is no default-feature drop-in replacement. `DataType`, `StructType`, and `ColumnName`
     serialization remain. Replace `CastOptions::is_default()` with
     `options == CastOptions::default()`; `MapToStructOptions::is_default()` remains available.
9. Identify Parquet batches by provenance, not input position ([#4444]).
   - `ParquetHandler::read_parquet_files` no longer guarantees cross-file order; batches may
     interleave across files. Per-file row/batch order and file boundaries remain intact. Request
     `_file` with `MetadataColumnSpec::FilePath`, and impose ordering when needed rather than
     zipping batches with the input file list. The default engine emits files in open-completion
     order.
10. Move retained-plan execution onto `PlanExecutor` and pass engines to declarative committers
    ([#4445], [#4502]).
    - Under `declarative-plans`, replace `ScopedPlanExecutor`, `ScopedSyncPlanExecutor`, and
      `get_scoped()` with `PlanExecutor::execute_and_retain` and explicit lifetime management.
      The default implementation is unsupported: provide an override when retaining relations.
      Keep underlying data valid until all consuming plans finish; dropping a `RelationRef`
      does not itself guarantee release.
    - `Committer::commit_declarative` now takes `&dyn Engine`, not a scoped executor. Update calls
      and overrides, obtaining the executor through `engine.require_plan_executor()` before commit
      side effects. Engine handlers and executor must resolve URLs to the same backend; repeated
      executor access must retain visibility of previously retained relations.
11. Update declarative write builders, executor translations, and protobuf bindings ([#4431],
    [#4335]).
    - Call `write_json(inputs, WriteJson::new(path).with_overwrite(...).with_ordered(...))`.
      Replace `WriteJson.schema` with `write_schema` / `output_schema`; optional `stats_agg`
      adds ordered aggregate fields after file metadata. Compute JSON and Parquet write statistics
      before creating/replacing the destination, so aggregate failure cannot leave a commit file.
      Align JSON input fields at every nesting level: previously accepted nested reordering is now
      rejected. Input schemas must also agree in nullability and metadata.
    - Honor optional `WriteParquet` compression and data-page settings. Preserve absence separately
      from a present unspecified/unknown protobuf enum, which must be rejected. Regenerate bindings
      for `WriteJsonNode.write_schema`, its output/stat fields, and top-level `StatsAgg` names.
12. Handle new expression/plan variants and structured CAST protobuf ([#4343], [#4263], [#4356]).
    - Update exhaustive `Expression` matches for `Map`, and feature-gated plan `Operator` matches
      for `InnerJoin`. The Arrow map evaluator currently supports only STRING keys and values.
      `InnerJoin` is a null-safe, unique-key join, not a general many-to-many SQL join.
    - Protobuf CAST is a structured node instead of an unknown-expression string; update consumers
      for child, target type, and Safe/Strict mode, rejecting unknown modes. Unknown-field tolerance
      alone does not make an executor semantically compatible.
13. Regenerate FFI headers and bindings for changed C layouts ([#3991], [#4469], [#4134],
    [#4353], [#4361]).
    - Replace numeric null-type tags and separate decimal parameters with `FfiTypeDescriptor` in
      both expression visitor directions, `ClusteringColumnVisitor`, and
      `partition_value_map_insert_null`. Initialize the active union payload; an invalid Rust enum
      tag is undefined behavior, not a recoverable unknown tag.
    - Rebuild metric consumers for the changed by-value `MetricEvent` union and nested snapshot /
      scan payloads. Old headers are not ABI-compatible with this library.
14. Consume a range builder for FFI commit-file listings ([#4386]).
    - Replace `commit_range_commit_files(range, engine)` with
      `commit_range_builder_into_commit_files(builder)`. Use an ascending path-based builder with
      range validation disabled. The builder is consumed on success and error: do not reuse/free it.
      Handle lazy errors from `commit_range_commit_files_next` and always free the iterator,
      including on early exit; the first iteration error is terminal.
    - With Rust `internal-api`, replace `CommitRange::commit_files` with the ascending builder's
      `with_commit_range_validation(false).into_commit_files(engine)`. Set `with_end_version` for
      fixed bounds. Listing is lazy, does not pin latest up front, and exhaustion does not establish
      that missing endpoints exist. Normal validated range APIs are unchanged.
15. Replace `test-utils`' removed `PanicEngine` with `CountingEngine` ([#4032]).
    - Supply an inner `Arc<dyn Engine>` and choose `new_no_io` or `new_only_storage_io` as needed.
      These check delegated handler operations, including evaluation/plan operations, not handler
      accessor calls. Account for assertion/drop-time checks rather than accessor-time panics.

### 🚀 Features / new APIs

1. Decode built-in Delta actions from struct rows ([#3968])
2. Add partition-value checks to the internal declarative precommit plan ([#4142])
3. Serialize safe and strict cast expressions ([#4356])
4. Recover missing checkpoint hints while preserving the observed/requested tip; fail rather than
   silently rolling back when required history is unavailable. Fresh snapshots need a complete
   checkpoint or contiguous original history from zero, not compaction files alone ([#4134])
5. Execute V1 checkpoint plans with last checkpoint hints ([#4168])
6. Add experimental `CommitRange::commit_summaries` and `Snapshot::table_state` behind
   `declarative-cdf-in-dev` (implies `declarative-plans`), not a complete CDF reader. Supply
   same-table state at `start_version - 1`, or `None` for start zero; unknown facts stay optional
   ([#4341])
7. Expose stored add dataChange in scan metadata rows ([#4125])
8. Implement internal declarative transaction commits; public transactions remain imperative
   ([#4304])
9. Detect fields that move to a different parent in SchemaDiff ([#4328])
10. Expose experimental FFI commit summaries behind `declarative-cdf-in-dev`, which implies
    `declarative-plans`; this is not complete CDF execution ([#4342])
11. Support geospatial writes behind `geo-type-in-dev`; geospatial partitions remain unsupported
    ([#3756])
12. Recognize released/dev adaptiveMetadata and icebergNativeV4 names for snapshot loading only;
    recognition does not enable scans or writes ([#3988])
13. Stream commit file listings from a range builder ([#4386])
14. Stream grouped Parquet reads through the Hadoop plan executor ([#4439])
15. Add validated commit discovery with log tails ([#4098])
16. Add internal AMT `clusteringProvider` decoding groundwork; production table metadata field-ID
    wiring remains pending (#4049) ([#4061])
17. Add typed map expressions ([#4343])
18. Support empty clustering keys. With `internal-api`, extend CREATE clustering system metadata
    through `transform_clustering_metadata`, preserving physical keys and their order ([#4099])
19. Let opaque predicates skip files with collation bounds ([#4009])
20. Report declarative checkpoint write metrics ([#4353])
21. Add physical options to single-file parquet writes ([#4335])
22. Report `snapshot.publish` metrics ([#4361])
23. Add a null-safe, unique-key `InnerJoin` plan operator under `declarative-plans` ([#4263])
24. Add FFI `snapshot_compact_log` under `declarative-plans`; requires an engine plan executor
    ([#4360])
25. Add ungated `delta_kernel::file_namer::FileNamer`, shared by writers and executor tasks
    ([#4339])
26. Relax cross-file ordering for ParquetHandler::read_parquet_files ([#4444])
27. Trace checkpoint stats projection for file listings ([#4388])
28. Expose typed collation statistics schemas ([#4253]). Connectors compute collation bounds and
    conservative opaque rewrites; built-in comparisons stay binary. Bounds are not output
    `stats_parsed` or declarative metadata-plan pruning.
29. Add unity catalog table-loading client trait ([#4450])
30. Migrate transaction validation failures to delta errors ([#4261])
31. Return aggregate statistics from WriteJson ([#4431])
32. Classify confirmed uc commit version conflicts ([#4346])
33. Discover filesystem winning commits; the new committer method defaults to unsupported and
    does not automatically rebase or retry a transaction ([#4347])
34. Add ungated `WinningCommit` / `WinningCommits` root exports and UC winning-commit discovery
    ([#4467])
35. Add clustering-provider validation to the internal declarative precommit path ([#4420])
36. Add `with_schema` behind `schema-diff` for mapped target schemas retaining every existing
    column/ID; support reorder and nullability relaxation ([#4329]). Accept nullable column
    additions with caller-supplied fresh mapping IDs and physical names, raising `maxColumnId`.
    Drops, renames, type changes, and defaults or generated annotations on added fields remain
    unsupported. Callers must avoid historically used physical names; Kernel checks only the
    current schema and row-tracking names ([#4465])
37. With `default-engine-base`, share an FFI runtime using `get_multithreaded_task_executor` and
    `builder_with_task_executor`. Retain the executor through configured builders, engines, and
    derived handles, then `free_task_executor` at controlled shutdown. The last runtime-reference
    release must occur off executor threads and outside any Tokio async context ([#4251])
38. Decode `FileMeta` from `StructData` / `Scalar`, with an ungated `ToSchema` implementation.
    Its field is `lastModified`; rename plan output's `last_modified` before typed decoding
    ([#3976])
39. Support opt-in `#[schema_snake_case]` across schema/struct-data derives; default camelCase is
    unchanged ([#4233]). Reverse derive accepts `#[allow_null_container_values]` for dropping null
    entries from native non-null-valued string maps, preserving absent optional maps. Typed engine
    rows can retain null string-map values when the native value type permits them ([#3968]).

### 🐛 Bug Fixes

1. Preserve native errors for compacted snapshot hints ([#4363])
2. Read the footer of classic-named checkpoints ([#4384])
3. Parse column mapping mode case-insensitively ([#4379])
4. Catch panics in remaining fallible FFI exports ([#4451])
5. Inherit a null AMT leaf firstRowId only for live entries ([#4106])
6. Classify empty history listings as missing paths ([#4403])
7. Use snake_case parquet field names for AMT content entries ([#4233])
8. Use checked sum in incremental CRC file count / bytes ([#4366])
9. Return one IN result per row for a literal in a literal array ([#4364])

### 📚 Documentation

1. Clarify input guarantees for kernel-produced plans ([#4355])
2. Fix timestamp literal documentation [NFC]  ([#4144])
3. Clarify API naming and rustdoc conventions ([#4498])

### ⚡ Performance

1. Skip building the variant schema for non-variant parquet fields ([#4434])
2. Skip filtering when CASE WHEN selects all remaining rows ([#4436])
3. Build one AMT leaf entry converter per read ([#4438])

### 🚜 Refactor

1. Consume typed plan outputs in checkpoint and precommit ([#3976])
2. Move declarative transactions into module directory ([#4362])
3. Bundle checkpoint read options into CheckpointReadOptions ([#3857])
4. Remove ScopedPlanExecutor and clarify lifetime management ([#4445])
5. Consolidate unity catalog rest clients ([#4344])
6. Remove cross-file order assumption from AMT leaf reader ([#4442])
7. Use nullable type descriptors across FFI ([#3991])
8. Ignore AMT manifest deletion vector positions past the leaf end ([#4426])
9. Mark manifest DV removals and select AMT entries with expressions ([#3893])
10. Extract retention interval parsing ([#4483])
11. Describe AMT root and leaf manifest reads with one ManifestKind ([#4181])
12. Rename the types of SchemaDiff ([#4411])
13. Pass engines to declarative committers; see the migration guidance above ([#4502])

### 🧪 Testing

1. Add CountingEngine and remove PanicEngine ([#4032])

### ⚙️ Chores/CI

1. Import the unified kernel to this repository ([#4358])
2. Enable verified merge queue result reuse ([#4423])
3. Add error validity reviewer to kernel ai review ([#4377])
4. Remove two-phase distributed log replay ([#4469])
5. Introduce ast-grep for local lint fixes ([#4479])
6. Add ast-grep rewrite for test error assertions ([#4496])
7. Add Unified Kernel JMH benchmark suite ([#4499])
8. Route incremental review patches by role and report input sizes ([#4506])
9. Prioritize AI review history and report omitted findings ([#4507])
10. Select trusted review guidance from changed paths ([#4508])
11. Add opt-in verification of resolved AI review feedback before automated approval ([#4257])
12. Run Unified Kernel JMH benchmarks alongside Rust from `/bench`, with combined regression
    reporting ([#4501])


[#4032]: https://github.com/delta-io/delta-kernel-rs/pull/4032
[#4257]: https://github.com/delta-io/delta-kernel-rs/pull/4257
[#3968]: https://github.com/delta-io/delta-kernel-rs/pull/3968
[#3976]: https://github.com/delta-io/delta-kernel-rs/pull/3976
[#4358]: https://github.com/delta-io/delta-kernel-rs/pull/4358
[#4142]: https://github.com/delta-io/delta-kernel-rs/pull/4142
[#4362]: https://github.com/delta-io/delta-kernel-rs/pull/4362
[#4356]: https://github.com/delta-io/delta-kernel-rs/pull/4356
[#4363]: https://github.com/delta-io/delta-kernel-rs/pull/4363
[#4134]: https://github.com/delta-io/delta-kernel-rs/pull/4134
[#4168]: https://github.com/delta-io/delta-kernel-rs/pull/4168
[#4341]: https://github.com/delta-io/delta-kernel-rs/pull/4341
[#4125]: https://github.com/delta-io/delta-kernel-rs/pull/4125
[#4355]: https://github.com/delta-io/delta-kernel-rs/pull/4355
[#4304]: https://github.com/delta-io/delta-kernel-rs/pull/4304
[#4384]: https://github.com/delta-io/delta-kernel-rs/pull/4384
[#4144]: https://github.com/delta-io/delta-kernel-rs/pull/4144
[#3857]: https://github.com/delta-io/delta-kernel-rs/pull/3857
[#4328]: https://github.com/delta-io/delta-kernel-rs/pull/4328
[#4342]: https://github.com/delta-io/delta-kernel-rs/pull/4342
[#3756]: https://github.com/delta-io/delta-kernel-rs/pull/3756
[#3988]: https://github.com/delta-io/delta-kernel-rs/pull/3988
[#4386]: https://github.com/delta-io/delta-kernel-rs/pull/4386
[#4439]: https://github.com/delta-io/delta-kernel-rs/pull/4439
[#4379]: https://github.com/delta-io/delta-kernel-rs/pull/4379
[#4451]: https://github.com/delta-io/delta-kernel-rs/pull/4451
[#4106]: https://github.com/delta-io/delta-kernel-rs/pull/4106
[#4098]: https://github.com/delta-io/delta-kernel-rs/pull/4098
[#4445]: https://github.com/delta-io/delta-kernel-rs/pull/4445
[#4061]: https://github.com/delta-io/delta-kernel-rs/pull/4061
[#4344]: https://github.com/delta-io/delta-kernel-rs/pull/4344
[#4343]: https://github.com/delta-io/delta-kernel-rs/pull/4343
[#4423]: https://github.com/delta-io/delta-kernel-rs/pull/4423
[#4099]: https://github.com/delta-io/delta-kernel-rs/pull/4099
[#4377]: https://github.com/delta-io/delta-kernel-rs/pull/4377
[#4009]: https://github.com/delta-io/delta-kernel-rs/pull/4009
[#4353]: https://github.com/delta-io/delta-kernel-rs/pull/4353
[#4403]: https://github.com/delta-io/delta-kernel-rs/pull/4403
[#4335]: https://github.com/delta-io/delta-kernel-rs/pull/4335
[#4361]: https://github.com/delta-io/delta-kernel-rs/pull/4361
[#4263]: https://github.com/delta-io/delta-kernel-rs/pull/4263
[#4434]: https://github.com/delta-io/delta-kernel-rs/pull/4434
[#4233]: https://github.com/delta-io/delta-kernel-rs/pull/4233
[#4360]: https://github.com/delta-io/delta-kernel-rs/pull/4360
[#4339]: https://github.com/delta-io/delta-kernel-rs/pull/4339
[#4442]: https://github.com/delta-io/delta-kernel-rs/pull/4442
[#4444]: https://github.com/delta-io/delta-kernel-rs/pull/4444
[#3991]: https://github.com/delta-io/delta-kernel-rs/pull/3991
[#4469]: https://github.com/delta-io/delta-kernel-rs/pull/4469
[#4388]: https://github.com/delta-io/delta-kernel-rs/pull/4388
[#4436]: https://github.com/delta-io/delta-kernel-rs/pull/4436
[#4426]: https://github.com/delta-io/delta-kernel-rs/pull/4426
[#4253]: https://github.com/delta-io/delta-kernel-rs/pull/4253
[#4450]: https://github.com/delta-io/delta-kernel-rs/pull/4450
[#3893]: https://github.com/delta-io/delta-kernel-rs/pull/3893
[#4261]: https://github.com/delta-io/delta-kernel-rs/pull/4261
[#4431]: https://github.com/delta-io/delta-kernel-rs/pull/4431
[#4346]: https://github.com/delta-io/delta-kernel-rs/pull/4346
[#4366]: https://github.com/delta-io/delta-kernel-rs/pull/4366
[#4347]: https://github.com/delta-io/delta-kernel-rs/pull/4347
[#4467]: https://github.com/delta-io/delta-kernel-rs/pull/4467
[#4420]: https://github.com/delta-io/delta-kernel-rs/pull/4420
[#4438]: https://github.com/delta-io/delta-kernel-rs/pull/4438
[#4483]: https://github.com/delta-io/delta-kernel-rs/pull/4483
[#4364]: https://github.com/delta-io/delta-kernel-rs/pull/4364
[#4479]: https://github.com/delta-io/delta-kernel-rs/pull/4479
[#4496]: https://github.com/delta-io/delta-kernel-rs/pull/4496
[#4499]: https://github.com/delta-io/delta-kernel-rs/pull/4499
[#4506]: https://github.com/delta-io/delta-kernel-rs/pull/4506
[#4329]: https://github.com/delta-io/delta-kernel-rs/pull/4329
[#4507]: https://github.com/delta-io/delta-kernel-rs/pull/4507
[#4508]: https://github.com/delta-io/delta-kernel-rs/pull/4508
[#4465]: https://github.com/delta-io/delta-kernel-rs/pull/4465
[#4501]: https://github.com/delta-io/delta-kernel-rs/pull/4501
[#4181]: https://github.com/delta-io/delta-kernel-rs/pull/4181
[#4411]: https://github.com/delta-io/delta-kernel-rs/pull/4411
[#4251]: https://github.com/delta-io/delta-kernel-rs/pull/4251
[#4502]: https://github.com/delta-io/delta-kernel-rs/pull/4502
[#4498]: https://github.com/delta-io/delta-kernel-rs/pull/4498


## [v0.31.0](https://github.com/delta-io/delta-kernel-rs/tree/v0.31.0/) (2026-12-04)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.30.0...v0.31.0)


### 🏗️ Breaking changes

1. Build Kernel with Rust 1.95 or newer ([#3805]), ([#3793])
    - Update the compiler in builds and CI. Kernel moved from Rust edition 2021 to 2024.
2. Propagate `delta_kernel::Result` through snapshot, scan, and transaction callers ([#3827]),
   ([#3862]), ([#3964])
    - Snapshot construction, scan execution, deletion-vector reads, and affected commit and
      change-data-feed APIs can return `Error::Delta` as well as `Error::Kernel`. Update enclosing
      signatures and iterator item types when propagating errors.
    - Classify failures by Delta condition. For example, a missing table at the latest version
      yields `DELTA_PATH_DOES_NOT_EXIST`, and a missing required log file can yield
      `DELTA_LOG_FILE_NOT_FOUND`. Inspect the source chain for an underlying Kernel error.
3. Update result iterator signatures ([#3662])
    - Replace `KernelResultIteratorStatic<T>` with `Box<dyn KernelResultIterator<T>>` and
      `KernelResultIterator<'a, T>` with `Box<dyn KernelResultIterator<T> + 'a>`. Apply the same
      change to `ResultIterator` for streams that yield the top-level error. Unboxed streams can use
      `impl KernelResultIterator<T>` or `impl ResultIterator<T>`. Custom iterator implementations
      must satisfy `Send`.
4. Honor the exclusive upper bound on storage listings ([#3776])
    - Add `end: Option<&Url>` to `StorageHandler::list_from` and any override of
      `list_from_with_cancellation`. Pass `None` for the previous unbounded listing. With
      `Some(end)`, yield only entries whose percent-decoded URL paths sort strictly before `end`.
5. Read snapshot metadata through `SnapshotReader` ([#3654])
    - Replace `snapshot.get_timestamp(engine)` with `snapshot.reader().get_timestamp(engine)`. Move
      `get_app_id_version`, `get_domain_metadata`, and `get_row_tracking_high_water_mark` to the
      reader in the same way.
6. Update snapshot hints and catalog version handling ([#3591]), ([#3938])
    - Remove matches on `SnapshotHintError::LatestVersionConflict`. An explicit-version read can use
      its hint when the catalog supplies a newer maximum version. Supply the maximum catalog version
      for a latest catalog-managed read or when passing staged paths via `with_log_tail`.
    - C callers constructing `FfiSnapshotHint` must initialize `checkpoint_type`. Use
      `NoneFfiSelectedCheckpointType` when unknown. Zero-initializing this field produces an invalid
      payload. With `internal-api`, pass `None` to the new checkpoint-type argument of
      `SnapshotHint::try_new` when unknown.
7. Account for destination metadata reads when publishing catalog commits ([#3837]), ([#3927])
    - `Snapshot::publish` returns a snapshot whose commit references and exported hint point to the
      published files. Kernel calls `StorageHandler::head` on those files, including
      already-published commits. If that lookup fails after publication, retry with the original
      snapshot.
8. Update commit-range and change-data-feed callers ([#3669]), ([#3839])
    - `CommitRangeBuilder::build` consumes the builder. Create a fresh builder for each range.
    - `TableChanges::try_new` accepts `impl AsRef<str>`. Pass an existing `Url` directly if a
      previous `.into()` call now has an ambiguous target type. Local table paths must resolve to an
      existing directory.
9. Obtain `ScanMetadata` batches from the scan ([#3912])
    - Replace external `ScanMetadata` struct literals with batches returned by
      `Scan::scan_metadata`. The batch records the source of `partitionValues_parsed` in a private
      field. Read it with `partition_values_source()`.
10. Update field metadata maps and struct scalar construction ([#3593]), ([#4045])
    - `StructField::metadata` uses `MetadataKey` keys. Convert string keys with `.into()` when
      inserting directly. Existing `&str` lookups still work.
    - Pass a `SchemaRef` to `StructData::try_new`. `StructData::fields()` returns an iterator. Use
      `data.schema().field_at_index(i)` when you need a field by position.
11. Carry the qualifier in year-month and day-time intervals ([#3529]), ([#3791])
    - Match `PrimitiveType::IntervalYearMonth(qualifier)` and
      `PrimitiveType::IntervalDayTime(qualifier)`. Their scalar variants now hold
      `IntervalYearMonthData` and `IntervalDayTimeData`. Read the signed count with `months()` or
      `micros()`.
    - Construct values with `Scalar::interval_year_month(months, qualifier)?` or
      `Scalar::interval_day_time(micros, qualifier)?`. The count must represent whole units of the
      qualifier's least significant field. Update serialized scalar payloads to include `ty`
      alongside `months` or `micros`.
12. Handle the `file` schema variant ([#3486])
    - Add an arm for `DataType::File` to exhaustive matches even when the connector does not enable
      `fileType-preview` on its tables. The FFI schema visitor exposes the file's physical struct.
13. Validate collation annotations and preserve collation-aware filtering ([#3522]), ([#3424])
    - Handle `ColumnMetadataKey::Collations` in exhaustive matches. CREATE and ALTER require
      `__COLLATIONS` paths to identify strings and identifiers to use unversioned `Provider.Name`
      form. Omit the default `SPARK.UTF8_BINARY` annotation.
    - Kernel evaluates string predicates with binary semantics. For collated columns, pass a pruning
      predicate that retains every possible match and apply the original collation-aware row filter
      in the connector.
14. Handle new expression and predicate variants ([#2611]), ([#3883]), ([#3884]), ([#3891]),
    ([#4028])
    - Extend exhaustive matches to handle `Expression::CaseWhen`,
      `Predicate::MumblingBitmapContains`, `UnaryPredicateOp::HasUriScheme`,
      `UnaryExpressionOp::UriEncodeFileLocation`, `UnaryExpressionOp::MapLen`, and
      `BinaryPredicateOp::MapHasKey`.
    - Add the `visit_case_when`, `visit_has_uri_scheme`, `visit_uri_encode_file_location`,
      `visit_map_len`, and `visit_map_has_key` callbacks to `EngineExpressionVisitor`. CASE WHEN
      supplies ordered lists of conditions and results, plus a single ELSE expression.
15. Update JSON and cast expressions ([#3859]), ([#3890])
    - Use `UnaryExpressionOp::TO_JSON` for the previous millisecond timestamp precision. Match
      `ToJson { full_precision_timestamps }` in Rust and accept the new precision flag in the FFI
      `visit_to_json` callback. Complete `CastExpression` literals need
      `options: CastOptions::default()` for safe casts.
16. Preserve NULL root structs during expression evaluation ([#4026]), ([#4068])
    - `ParseJson` of a SQL NULL or JSON `null` yields a NULL struct. When expanding a NULL root
      struct into output columns, custom evaluators must propagate NULL to every child and return an
      error if an output field is non-nullable.
17. Update table property literals and validate CREATE and UPDATE inputs ([#3581]), ([#3962]),
    ([#3984])
    - Add `enable_iceberg_native_v4` and `file_type_write_location` to complete `TableProperties`
      literals, or use `..Default::default()`. Include `..` in patterns that ignore the new fields.
    - CREATE now checks write support and canonicalizes recognized `delta.*` keys
      case-insensitively. Supply valid values and a single spelling per key in a batch. Mixed-case
      feature signals now enable the feature.
    - Use a single lowercase interval such as `interval 7 days` for retention properties. CREATE and
      updates that set either duration require log retention to be at least deleted-file retention.
    - With `adaptive-metadata-in-dev`, enable Iceberg native V4 on CREATE with
      `delta.enableIcebergNativeV4=true`. A `supported` feature signal alone can fail the
      write-support check. Choose compatible table properties and widen `BYTE` or `SHORT` columns to
      a supported type.
18. Use typed or unreserved update operation names ([#3778]), ([#3823])
    - Replace `UpdateTableOperation::Custom("REORG".into())` with `UpdateTableOperation::Reorg`.
      Custom operation names recognized by Kernel's checksum replay policy are reserved.
19. Validate files staged for a commit ([#3150]), ([#3418])
    - Stage at most one Add and one Remove per path. An Add and a Remove for the same path must have
      different deletion-vector IDs. Use `without_dedup_validation` only when the connector enforces
      these rules.
    - When row tracking is enabled, provide nonnegative `baseRowId` and `defaultRowCommitVersion`
      for removed files and deletion-vector updates.
20. Create and write tables with generated columns ([#3684]), ([#3685])
    - CREATE rejects top-level fields with `delta.generationExpression` metadata. Use another Delta
      writer to create a table with generated columns.
    - For writes to an existing table, discover the generated columns with `generated_columns()`,
      compute omitted values, and validate the expressions for every written row. Call
      `ack_generated_columns()` before `write_state` or commit.
21. Update Rust and C metric reporters ([#4234]), ([#4124]), ([#3972]), ([#4116])
    - Read shared IDs through `event.context()` in Rust or `ctx` in C payloads. Copy any borrowed C
      strings before the callback returns. `CrcReadFailure` carries a payload with a reason, and
      snapshot-build, log-segment, and protocol/metadata failures include elapsed time.
    - Custom JSON and Parquet handlers must allocate a `MetricId` when a read starts and pass it to
      `emit_json_read_completed` or `emit_parquet_read_completed` when the iterator finishes or
      drops.
22. Extend exhaustive `MetricEvent` matches ([#3160]), ([#3824]), ([#3825]), ([#3989])
    - Handle checkpoint-hint reads, checkpoint and checksum write successes and failures, and
      `ScanPlanGenerationCompleted`. Rebuild C bindings for the new event and payload layouts.
23. Rebuild FFI bindings with separate Kernel and Delta error allocators ([#3758]), ([#4006])
    - Replace the single error allocator with an `ErrorAllocators` table. Its Kernel and Delta
      callbacks receive borrowed `KernelErrorInfo` or `DeltaErrorInfo` and return a connector-owned
      pointer in `ExternResult::Err`. Copy any diagnostics you retain, including source messages and
      the optional Delta backtrace. Regenerate headers and rebuild C callers.
24. Visit snapshot metadata through its borrowed FFI view ([#3723])
    - Replace `snapshot_get_metadata`, `visit_metadata`, and `free_metadata` with
      `snapshot_visit_metadata`. Read the configuration and format options from the borrowed
      `FfiMetadata` view and copy anything you retain before the callback returns.
25. Pass scan statistics and clustering columns as paths over FFI ([#3649]), ([#3730])
    - Pass the engine and a pointer to `FfiStatsOptions` to `scan_builder_with_stats` and handle its
      `ExternResult`. The input builder is consumed even on error.
    - Pass `FfiColumnNameArray` to `create_table_txn_builder_with_clustering_columns`. Supply nested
      names as arrays of literal path segments for both APIs.

### Experimental and internal API migration

- With `declarative-plans`, implement `EngineData::is_null` with one logical null flag per row,
for the selected column itself. Do not combine ancestor null masks; callers must check parent structs separately. C callers must pass `FfiPlanExecutorCapabilities` to
  `get_plan_executor`. Pass `Full` to retain declarative protocol and metadata replay, or `IoOnly`
  for imperative replay ([#3959]), ([#3977]).
- Extend declarative executors for `Operator::PrefixSum`, `Operator::WriteParquet`, and
  `Agg::FirstNonNull`. Seed prefix sums with `start` (zero by default) and pass `None` to
  `PlanBuilder::prefix_sum` for that default. Aggregate `SUM` requires a `LONG` operand ([#3105]),
  ([#3803]), ([#3822]), ([#3928]).
- Replace the parallel `SemiJoin` probe and build key arrays with `keys: Vec<JoinKey>`. Each pair
  must have matching supported types. Update protobuf consumers to read `SemiJoinNode.keys` at field
  4 and regenerate serialized join plans ([#4184]).
- With `internal-api`, pass a cancellation-aware engine to log-replay and listing helpers that
  previously accepted a separate token. Replace `ParsedLogPath::try_from` with `ParsedLogPath::new`,
  which returns `Option` ([#3659]), ([#3664]).
- With `adaptive-metadata-in-dev`, standalone V1 and V2 checkpoints are rejected for
  adaptive-metadata tables. When supplying a root manifest for a checkpoint action, include every
  file change through the transaction's read snapshot, including intervening log commits ([#3673]),
  ([#3783]).
- For `fileType-preview` reads, each non-NULL `file` value must supply `uri` or `inline`. Set `size`
  and `offset` only with `uri`, supply `size` whenever `offset` is set, and use nonnegative values
  for both ([#3722]).
- With `check-constraints-in-dev`, inspect `check_constraints()` on the transaction. Reject rows for
  which a CHECK expression evaluates to false or NULL, including partition values, before calling
  `ack_check_constraints()` and obtaining write state or committing ([#3425]).

### 🚀 Features / new APIs

1. Write  lastManifestCommit to CommitInfo and CRC ([#3551])
2. Align manifest_info field ids with updated v4 spec ([#3423])
3. Expose snapshot log segment statistics ([#3624])
4. Add leaf reader conversion code ([#3355])
5. Expose serde on deletion-vector metadata ([#3597])
6. Declarative commit API on Committer ([#3676])
7. Add AMT LeafRef and TrackingInfo getter parsing ([#3565])
8. Add AMT manifest read schemas ([#3590])
9. Read AMT root manifest into Add actions ([#3567])
10. Read AMT leaf manifests ([#3568])
11. Honor timezone in partition values ([#3670])
12. Add declarative transaction staging APIs ([#3690])
13. Add timezone support to incremental scans ([#3671])
14. Add Mumbling bitmap decoder ([#3381])
15. Add LogPath::from_commit_filename for published catalog commits ([#3681])
16. Expose commit range commit files over ffi ([#3680])
17. Add ActionProjector for aligning action batches to a read schema ([#3656])
18. Preserve versioned collation stats through checkpoints ([#3523])
19. Generate selected delta error conditions with xtask ([#3605])
20. Write per-file tags and clusteringProvider on Add actions ([#3709])
21. Implement Manifest Deletion Vectors  ([#3718])
22. Expose scan snapshot through ffi ([#3754])
23. Add delta error infrastructure ([#3630])
24. Read AMT checkpoint sidecar files ([#3658])
25. Expose retained snapshot log segments over ffi ([#3760])
26. Support checkpointProtection with feature flag ([#3763])
27. Passthrough the DV on Add ([#3716])
28. Expose Metadata and StructType mutators under internal-api ([#3786])
29. Write `file` columns with the Parquet FILE annotation and sub-field ids ([#3717])
30. Support reading Add actions from AMT checkpoint ([#3639])
31. Scan AMT tables from their latest checkpoint action ([#3640])
32. Read protocol and metadata from AMT checkpoint actions ([#3641])
33. Read set transactions from AMT checkpoint actions ([#3642])
34. Expose kernel deletion vector serialization through ffi ([#3531])
35. Read domain metadata from AMT checkpoint actions ([#3643])
36. Support struct construction in expr! ([#3799])
37. Collect statistics for `file` sub-fields and make them addressable ([#3820])
38. Add columnar AMT content_stats to Delta stats pivot ([#3527])
39. Plan selected action reads and metadata representations ([#3848])
40. Add shared action replay and migrate metadata scans ([#3813])
41. URL-encode AMT tree paths into add.path ([#3644])
42. Cache and expose snapshot checkpoint metadata ([#3831])
43. Build AMT content_stats read schemas narrowed to requested stats ([#3804])
44. Resolve file uris against the table root ([#3880])
45. Expose correlation IDs in C builders ([#3973])
46. Allow adding/overwriting table properties ([#3832])
47. Report checkpoint processing and output metrics ([#3952])
48. Support checkpoint protection without a feature flag ([#3980])
49. Add debug logging for snapshot construction ([#3919])
50. Add declarative pre-commit validation ([#3870])
51. Write minor log compactions with action replay ([#3814])
52. Support live updates to the FFI logging level ([#4047])
53. Set missing lastManifestCommit during P&M replay ([#3563])
54. Allow removing table properties ([#3861])
55. *(ffi)* Add shared unwind containment helper ([#4059])
56. Decode typed plan outputs through struct conversion ([#3957])
57. Skip AMT leaf manifests via Delta stats from root content_stats ([#3950])
58. Collect checkpoint discovery metrics ([#4072])
59. Collect metadata planner input metrics ([#4073])
60. Allow geospatial types in the IcebergCompatV3 type check ([#4128])
61. Separate out-of-scope review findings ([#3942])
62. Extract owned kernel errors from delta errors ([#4126])
63. Review small PR updates incrementally ([#3941])
64. Derive enum rows and named result collections ([#3967])
65. Support scans from compaction-only snapshot hints ([#4013])
66. Implement declarative transaction action preparation ([#4165])
67. Expose transaction log integrity Delta error ([#4274])
68. Expose nullable json parser through internal-api ([#4277])
69. Plan single-part V1 checkpoints using shared action replay ([#3816])
70. Self-standing transaction iterators ([#4303])

### 🐛 Bug Fixes

1. Restore transaction id ffi setters ([#3668])
2. Align AMT manifest schema with the Iceberg v4 spec ([#3618])
3. Handle ListView/LargeListView in reorder_struct_array ([#3340])
4. Respect parquet timestamp units when skipping row groups ([#3700])
5. Treat invariants as enabled only when the schema uses it ([#3727])
6. String stats corner case that truncated to 31 chars instead of 32 ([#3736])
7. Preserve crc file stats across metadata-only commits ([#3713])
8. Align AMT content_stats layout with the Iceberg v4 spec ([#3787])
9. Allow parquet compression codec during table creation ([#3629])
10. Read deletion vectors from Puffin-framed files ([#3836])
11. Resolve NeedsCast at apply_schema leaves so timestamp stats survive ([#3215])
12. Support using `lastManifestCommit` in plan based P&M replay ([#3534])
13. Clear inherited latest claims for newer catalog bounds ([#3779])
14. Accept second-precision fixed offsets in reader timezones ([#3873])
15. Listing percent encoding ([#3520])
16. Accept compacted paths alongside snapshot hint commits ([#3909])
17. Raise the schema recursion limit to 1000 ([#3868])
18. Keep LargeList and ListView arrays when applying a schema ([#3826])
19. Restore CI compatibility with Rust 1.100 ([#3932])
20. User guide build no longer nukes existing build files ([#3945])
21. Preserve empty struct length when propagating null masks ([#3958])
22. Decode parquet decimal statistics with the column's scale ([#3874])
23. Report call frames for history lookups ([#3971])
24. Re-enable log compaction reads ([#3869])
25. Reject empty and leading-'/' relative AMT manifest locations ([#3850])
26. Drop log compactions that start at or before the checkpoint ([#3981])
27. Fall back from incremental scan when an AMT manifest commit is in range ([#3576])
28. Handle omitted schema field metadata and nullability ([#3978])
29. Preserve unpublished commit limit errors in uc rest client ([#3987])
30. Use fixed offsets for short reader timezone ids ([#4014])
31. Scope automated reviews to individual stacked PRs ([#3689])
32. Carry AMT entry tags into tree-sourced add actions ([#4011])
33. Report AMT snapshots without a CRC as checksum-write unsupported ([#3595])
34. *(ffi)* Catch unwinds in snapshots and scans ([#4058])
35. Rank log compaction P&M at its end version during replay ([#3651])
36. Align relaxed CommitRange commit-file iteration with DeltaLog ([#4078])
37. Write a null AMT specId for unpartitioned files ([#4105])
38. Correct kernel reviewer protocol and evidence rules ([#3939])
39. Ignore legacy byte-array footer bounds in row group skipping ([#3979])
40. Parse delta.isolationLevel in any letter case ([#4053])
41. Validate declarative transaction staging schemas ([#4280])
42. Preserve numbered review rule citations ([#4300])

### 📚 Documentation

1. Remove `errors` from documentation requirements ([#3704])
2. Guide agents toward concise doc comments ([#3616])
3. Clarify documentation ownership ([#3777])
4. Define documentation ownership ([#3416])
5. Point agents at iceberg v4 specs for content_tree changes ([#3986])
6. Fix stale statements in agent docs ([#3999])
7. Remove duplicated content from agent docs ([#4000])
8. Split root AGENTS.md into rules and on-demand references ([#4001])
9. Move FFI flows and design notes out of ffi/AGENTS.md ([#4002])
10. Explain AI review roles, messages and input limits ([#4129])
11. Clarify plan executor nullability responsibilities ([#4155])
12. Point architecture and test reviewers to project guides ([#4150])
13. Allow AI-drafted PR descriptions and improve review context ([#4133])
14. Require given/when/then comments in nontrivial tests ([#4149])
15. Document pre-merge omnigent testing ([#4136])

### ⚡ Performance

1. Use CRC allFiles in metadata scan plans ([#3488])
2. Avoid temporary deep copies when building physical schemas ([#3569])
3. Aggregate file statistics incrementally ([#3767])
4. Share schema JSON between metadata clones ([#3794])
5. Reuse cached physical schemas for full-table scans ([#3719])
6. Skip filtering when the selection vector selects all rows ([#3790])
7. Defer derived schemas and reuse scan allocations ([#3795])
8. Share fields in partition-filtered schemas ([#3579])
9. Read lastManifestCommit during imperative P&M replay ([#3599])

### 🚜 Refactor

1. Bind snapshot cancellation with a private kernel engine ([#3596])
2. Rename the write validation structs for clarify ([#3701])
3. Move read table root into ReadContext ([#3706])
4. Move imperative transaction logic into its own module ([#3720])
5. Factor log-segment commit-cover and checkpoint-schema helpers ([#3655])
6. Factor out parsing txn and domain-metadata extraction  ([#3657])
7. Unify metadata planning and disable pruning for JSON stats ([#3503])
8. Mirror kernel snapshot module layout in ffi ([#3768])
9. LastManifestCommit inconsistency helpers ([#3747])
10. P&M replay result helpers ([#3748])
11. Make StatsLeafWalker drive a visitor with struct boundary hooks ([#3562])
12. Clean up TLS-related cfg gating in rest client builder ([#3806])
13. Commit cover over a version range ([#3749])
14. Use infix expression macros across kernel ([#3800])
15. Move metadata planning into modules ([#3810])
16. Batch transaction action encoding ([#3867])
17. Drop a number of log lines to trace ([#3866])
18. Extract scan metadata planning without changing behavior ([#3815])
19. Drive content_stats sub-field selection from a STATS table ([#3864])
20. Read root-manifest commit state through snapshot getters ([#3821])
21. Fold P&M replay batches with PmCandidate::merge ([#3607])
22. Read P&M replay batches through a PmReader strategy ([#3949])
23. Rename `CheckpointShape` to `CheckpointInfo` ([#4054])
24. Cast AMT deletion vector offset and size strictly ([#3906])
25. Extract single-file storage read ([#4056])

### 🧪 Testing

1. Cover udt column mapping reads ([#3632])
2. Add AMT manifest test writer ([#3564])
3. Restore orphaned stats verifier and v1 checkpoint tests ([#3696])
4. Cover kernel engine cancellation contracts ([#3653])
5. Verify schema generated by derive macro ([#3510])
6. Share AMT protocol/metadata and commitInfo  helpers ([#3688])
7. Share AMT manifest-commit test fixtures ([#3745])
8. AMT P&M replay test fixtures ([#3746])
9. Cover more `file` validation paths and predicates on `file` sub-fields ([#3788])
10. Cover nested nullability in parquet reads ([#3844])
11. Cover presigned Parquet reads ([#3840])
12. Validate numeric expression operand types ([#3841])
13. Share custom test engines ([#3847])
14. Remove legacy DAT reader ([#3455])
15. Speed up bottleneck Miri tests 17x by mocking table setup ([#3877])
16. Run the AMT P&M replay tests through shared engine-generic helpers ([#3922])
17. Extract RelaxedCounter into the kernel crate ([#4004])
18. Simplify empty log file fixtures ([#3992])
19. Make SyncEngine the ordinary in-memory test engine ([#4005])
20. Simplify checkpoint metrics fixtures ([#3993])
21. Simplify log segment test inputs ([#3994])
22. Share exact action commit helpers ([#3995])
23. Load an icebergCompatV3 table configuration with geospatial columns ([#4131])

### ⚙️ Chores/CI

1. Prepare delta-kernel-unity-catalog 0.2.0 release ([#3652])
2. Track `CheckpointAction` through `lastManifestCommit` ([#3661])
3. Prepare kernel 0.30.1 release ([#3712])
4. Allow trusted users to run AI reviews ([#3515])
5. Apply unsafe_op_in_unsafe_fn lint ([#3732])
6. Apply unsafe_attr_outside_unsafe lint ([#3733])
7. Format with style edition 2024 ahead of edition 2024 upgrade ([#3734])
8. Add precise RPIT capture bounds ahead of edition 2024 ([#3781])
9. Update rust tls dependencies for emudhra advisories ([#3792])
10. Add auto-close workflow ([#3798])
11. Reuse compiler queries across miri tests ([#3797])
12. Record per-test times and runner details ([#3875])
13. Strengthen AI review contract checks ([#3933])
14. Repair Miri dependency caching ([#3876])
15. Run Miri on five shards ([#3908])
16. Remove datafusion executor ([#3990])
17. Restore dependency cache reuse for stable-toolchain jobs ([#4012])
18. Upgrade omnigent and set reviewer reasoning effort to medium ([#4018])
19. Run omnigent dispatch guards before the task hook ([#4074])
20. Run all omnigent reviewer tests and fix file reads ([#4075])
21. Store shared omnigent reviewer instructions once ([#4076])
22. Fix omnigent instructions and supply project guidance ([#4077])
23. Publish every final AI review finding as a PR comment ([#4113])
24. Cache DAT workloads and harden download retries ([#4173])
25. Report AI review input truncation and failures ([#4114])
26. Fix cancellation check in AI review workflow ([#4237])
27. Make inline the only ai review output ([#4176])
28. Migrate protocol review criteria to numbered rules ([#4232])
29. Load complete ai review tasks from files ([#4239])
30. Package ai reviewer prompts as a reusable skill ([#4248])
31. Observe merge queue reuse of verified PR results by default ([#4247])
32. Use the native OpenAI Responses URL for AI Gateway reviews ([#4301])


[#3652]: https://github.com/delta-io/delta-kernel-rs/pull/3652
[#3649]: https://github.com/delta-io/delta-kernel-rs/pull/3649
[#3551]: https://github.com/delta-io/delta-kernel-rs/pull/3551
[#3423]: https://github.com/delta-io/delta-kernel-rs/pull/3423
[#3624]: https://github.com/delta-io/delta-kernel-rs/pull/3624
[#3668]: https://github.com/delta-io/delta-kernel-rs/pull/3668
[#3355]: https://github.com/delta-io/delta-kernel-rs/pull/3355
[#3632]: https://github.com/delta-io/delta-kernel-rs/pull/3632
[#3597]: https://github.com/delta-io/delta-kernel-rs/pull/3597
[#3522]: https://github.com/delta-io/delta-kernel-rs/pull/3522
[#3564]: https://github.com/delta-io/delta-kernel-rs/pull/3564
[#3618]: https://github.com/delta-io/delta-kernel-rs/pull/3618
[#3673]: https://github.com/delta-io/delta-kernel-rs/pull/3673
[#3661]: https://github.com/delta-io/delta-kernel-rs/pull/3661
[#3596]: https://github.com/delta-io/delta-kernel-rs/pull/3596
[#3676]: https://github.com/delta-io/delta-kernel-rs/pull/3676
[#3565]: https://github.com/delta-io/delta-kernel-rs/pull/3565
[#3590]: https://github.com/delta-io/delta-kernel-rs/pull/3590
[#3567]: https://github.com/delta-io/delta-kernel-rs/pull/3567
[#3568]: https://github.com/delta-io/delta-kernel-rs/pull/3568
[#3670]: https://github.com/delta-io/delta-kernel-rs/pull/3670
[#3696]: https://github.com/delta-io/delta-kernel-rs/pull/3696
[#3662]: https://github.com/delta-io/delta-kernel-rs/pull/3662
[#3653]: https://github.com/delta-io/delta-kernel-rs/pull/3653
[#3425]: https://github.com/delta-io/delta-kernel-rs/pull/3425
[#3486]: https://github.com/delta-io/delta-kernel-rs/pull/3486
[#3669]: https://github.com/delta-io/delta-kernel-rs/pull/3669
[#3690]: https://github.com/delta-io/delta-kernel-rs/pull/3690
[#3712]: https://github.com/delta-io/delta-kernel-rs/pull/3712
[#3671]: https://github.com/delta-io/delta-kernel-rs/pull/3671
[#3701]: https://github.com/delta-io/delta-kernel-rs/pull/3701
[#3515]: https://github.com/delta-io/delta-kernel-rs/pull/3515
[#3381]: https://github.com/delta-io/delta-kernel-rs/pull/3381
[#3706]: https://github.com/delta-io/delta-kernel-rs/pull/3706
[#3681]: https://github.com/delta-io/delta-kernel-rs/pull/3681
[#3340]: https://github.com/delta-io/delta-kernel-rs/pull/3340
[#3680]: https://github.com/delta-io/delta-kernel-rs/pull/3680
[#3659]: https://github.com/delta-io/delta-kernel-rs/pull/3659
[#3700]: https://github.com/delta-io/delta-kernel-rs/pull/3700
[#3720]: https://github.com/delta-io/delta-kernel-rs/pull/3720
[#3664]: https://github.com/delta-io/delta-kernel-rs/pull/3664
[#3727]: https://github.com/delta-io/delta-kernel-rs/pull/3727
[#3723]: https://github.com/delta-io/delta-kernel-rs/pull/3723
[#3704]: https://github.com/delta-io/delta-kernel-rs/pull/3704
[#3655]: https://github.com/delta-io/delta-kernel-rs/pull/3655
[#3510]: https://github.com/delta-io/delta-kernel-rs/pull/3510
[#3730]: https://github.com/delta-io/delta-kernel-rs/pull/3730
[#3656]: https://github.com/delta-io/delta-kernel-rs/pull/3656
[#3105]: https://github.com/delta-io/delta-kernel-rs/pull/3105
[#3657]: https://github.com/delta-io/delta-kernel-rs/pull/3657
[#3523]: https://github.com/delta-io/delta-kernel-rs/pull/3523
[#3605]: https://github.com/delta-io/delta-kernel-rs/pull/3605
[#3736]: https://github.com/delta-io/delta-kernel-rs/pull/3736
[#3709]: https://github.com/delta-io/delta-kernel-rs/pull/3709
[#3503]: https://github.com/delta-io/delta-kernel-rs/pull/3503
[#3718]: https://github.com/delta-io/delta-kernel-rs/pull/3718
[#3754]: https://github.com/delta-io/delta-kernel-rs/pull/3754
[#3150]: https://github.com/delta-io/delta-kernel-rs/pull/3150
[#3488]: https://github.com/delta-io/delta-kernel-rs/pull/3488
[#3630]: https://github.com/delta-io/delta-kernel-rs/pull/3630
[#3732]: https://github.com/delta-io/delta-kernel-rs/pull/3732
[#3733]: https://github.com/delta-io/delta-kernel-rs/pull/3733
[#3658]: https://github.com/delta-io/delta-kernel-rs/pull/3658
[#3654]: https://github.com/delta-io/delta-kernel-rs/pull/3654
[#3760]: https://github.com/delta-io/delta-kernel-rs/pull/3760
[#3688]: https://github.com/delta-io/delta-kernel-rs/pull/3688
[#3713]: https://github.com/delta-io/delta-kernel-rs/pull/3713
[#3722]: https://github.com/delta-io/delta-kernel-rs/pull/3722
[#3768]: https://github.com/delta-io/delta-kernel-rs/pull/3768
[#3684]: https://github.com/delta-io/delta-kernel-rs/pull/3684
[#3616]: https://github.com/delta-io/delta-kernel-rs/pull/3616
[#3734]: https://github.com/delta-io/delta-kernel-rs/pull/3734
[#3763]: https://github.com/delta-io/delta-kernel-rs/pull/3763
[#3778]: https://github.com/delta-io/delta-kernel-rs/pull/3778
[#3418]: https://github.com/delta-io/delta-kernel-rs/pull/3418
[#3745]: https://github.com/delta-io/delta-kernel-rs/pull/3745
[#3716]: https://github.com/delta-io/delta-kernel-rs/pull/3716
[#3746]: https://github.com/delta-io/delta-kernel-rs/pull/3746
[#3786]: https://github.com/delta-io/delta-kernel-rs/pull/3786
[#3717]: https://github.com/delta-io/delta-kernel-rs/pull/3717
[#3781]: https://github.com/delta-io/delta-kernel-rs/pull/3781
[#3529]: https://github.com/delta-io/delta-kernel-rs/pull/3529
[#3747]: https://github.com/delta-io/delta-kernel-rs/pull/3747
[#3748]: https://github.com/delta-io/delta-kernel-rs/pull/3748
[#3569]: https://github.com/delta-io/delta-kernel-rs/pull/3569
[#3788]: https://github.com/delta-io/delta-kernel-rs/pull/3788
[#3792]: https://github.com/delta-io/delta-kernel-rs/pull/3792
[#3793]: https://github.com/delta-io/delta-kernel-rs/pull/3793
[#3787]: https://github.com/delta-io/delta-kernel-rs/pull/3787
[#3424]: https://github.com/delta-io/delta-kernel-rs/pull/3424
[#3581]: https://github.com/delta-io/delta-kernel-rs/pull/3581
[#3777]: https://github.com/delta-io/delta-kernel-rs/pull/3777
[#3758]: https://github.com/delta-io/delta-kernel-rs/pull/3758
[#3639]: https://github.com/delta-io/delta-kernel-rs/pull/3639
[#3685]: https://github.com/delta-io/delta-kernel-rs/pull/3685
[#2611]: https://github.com/delta-io/delta-kernel-rs/pull/2611
[#3798]: https://github.com/delta-io/delta-kernel-rs/pull/3798
[#3767]: https://github.com/delta-io/delta-kernel-rs/pull/3767
[#3640]: https://github.com/delta-io/delta-kernel-rs/pull/3640
[#3794]: https://github.com/delta-io/delta-kernel-rs/pull/3794
[#3641]: https://github.com/delta-io/delta-kernel-rs/pull/3641
[#3642]: https://github.com/delta-io/delta-kernel-rs/pull/3642
[#3629]: https://github.com/delta-io/delta-kernel-rs/pull/3629
[#3531]: https://github.com/delta-io/delta-kernel-rs/pull/3531
[#3562]: https://github.com/delta-io/delta-kernel-rs/pull/3562
[#3593]: https://github.com/delta-io/delta-kernel-rs/pull/3593
[#3806]: https://github.com/delta-io/delta-kernel-rs/pull/3806
[#3643]: https://github.com/delta-io/delta-kernel-rs/pull/3643
[#3749]: https://github.com/delta-io/delta-kernel-rs/pull/3749
[#3800]: https://github.com/delta-io/delta-kernel-rs/pull/3800
[#3799]: https://github.com/delta-io/delta-kernel-rs/pull/3799
[#3810]: https://github.com/delta-io/delta-kernel-rs/pull/3810
[#3844]: https://github.com/delta-io/delta-kernel-rs/pull/3844
[#3840]: https://github.com/delta-io/delta-kernel-rs/pull/3840
[#3839]: https://github.com/delta-io/delta-kernel-rs/pull/3839
[#3836]: https://github.com/delta-io/delta-kernel-rs/pull/3836
[#3215]: https://github.com/delta-io/delta-kernel-rs/pull/3215
[#3591]: https://github.com/delta-io/delta-kernel-rs/pull/3591
[#3827]: https://github.com/delta-io/delta-kernel-rs/pull/3827
[#3534]: https://github.com/delta-io/delta-kernel-rs/pull/3534
[#3805]: https://github.com/delta-io/delta-kernel-rs/pull/3805
[#3867]: https://github.com/delta-io/delta-kernel-rs/pull/3867
[#3841]: https://github.com/delta-io/delta-kernel-rs/pull/3841
[#3779]: https://github.com/delta-io/delta-kernel-rs/pull/3779
[#3820]: https://github.com/delta-io/delta-kernel-rs/pull/3820
[#3822]: https://github.com/delta-io/delta-kernel-rs/pull/3822
[#3847]: https://github.com/delta-io/delta-kernel-rs/pull/3847
[#3797]: https://github.com/delta-io/delta-kernel-rs/pull/3797
[#3825]: https://github.com/delta-io/delta-kernel-rs/pull/3825
[#3783]: https://github.com/delta-io/delta-kernel-rs/pull/3783
[#3837]: https://github.com/delta-io/delta-kernel-rs/pull/3837
[#3873]: https://github.com/delta-io/delta-kernel-rs/pull/3873
[#3527]: https://github.com/delta-io/delta-kernel-rs/pull/3527
[#3823]: https://github.com/delta-io/delta-kernel-rs/pull/3823
[#3520]: https://github.com/delta-io/delta-kernel-rs/pull/3520
[#3824]: https://github.com/delta-io/delta-kernel-rs/pull/3824
[#3866]: https://github.com/delta-io/delta-kernel-rs/pull/3866
[#3909]: https://github.com/delta-io/delta-kernel-rs/pull/3909
[#3815]: https://github.com/delta-io/delta-kernel-rs/pull/3815
[#3455]: https://github.com/delta-io/delta-kernel-rs/pull/3455
[#3416]: https://github.com/delta-io/delta-kernel-rs/pull/3416
[#3791]: https://github.com/delta-io/delta-kernel-rs/pull/3791
[#3868]: https://github.com/delta-io/delta-kernel-rs/pull/3868
[#3848]: https://github.com/delta-io/delta-kernel-rs/pull/3848
[#3719]: https://github.com/delta-io/delta-kernel-rs/pull/3719
[#3826]: https://github.com/delta-io/delta-kernel-rs/pull/3826
[#3875]: https://github.com/delta-io/delta-kernel-rs/pull/3875
[#3864]: https://github.com/delta-io/delta-kernel-rs/pull/3864
[#3790]: https://github.com/delta-io/delta-kernel-rs/pull/3790
[#3813]: https://github.com/delta-io/delta-kernel-rs/pull/3813
[#3932]: https://github.com/delta-io/delta-kernel-rs/pull/3932
[#3795]: https://github.com/delta-io/delta-kernel-rs/pull/3795
[#3927]: https://github.com/delta-io/delta-kernel-rs/pull/3927
[#3644]: https://github.com/delta-io/delta-kernel-rs/pull/3644
[#3160]: https://github.com/delta-io/delta-kernel-rs/pull/3160
[#3933]: https://github.com/delta-io/delta-kernel-rs/pull/3933
[#3579]: https://github.com/delta-io/delta-kernel-rs/pull/3579
[#3831]: https://github.com/delta-io/delta-kernel-rs/pull/3831
[#3862]: https://github.com/delta-io/delta-kernel-rs/pull/3862
[#3804]: https://github.com/delta-io/delta-kernel-rs/pull/3804
[#3945]: https://github.com/delta-io/delta-kernel-rs/pull/3945
[#3958]: https://github.com/delta-io/delta-kernel-rs/pull/3958
[#3821]: https://github.com/delta-io/delta-kernel-rs/pull/3821
[#3874]: https://github.com/delta-io/delta-kernel-rs/pull/3874
[#3876]: https://github.com/delta-io/delta-kernel-rs/pull/3876
[#3971]: https://github.com/delta-io/delta-kernel-rs/pull/3971
[#3880]: https://github.com/delta-io/delta-kernel-rs/pull/3880
[#3973]: https://github.com/delta-io/delta-kernel-rs/pull/3973
[#3877]: https://github.com/delta-io/delta-kernel-rs/pull/3877
[#3972]: https://github.com/delta-io/delta-kernel-rs/pull/3972
[#3908]: https://github.com/delta-io/delta-kernel-rs/pull/3908
[#3869]: https://github.com/delta-io/delta-kernel-rs/pull/3869
[#3850]: https://github.com/delta-io/delta-kernel-rs/pull/3850
[#3981]: https://github.com/delta-io/delta-kernel-rs/pull/3981
[#3607]: https://github.com/delta-io/delta-kernel-rs/pull/3607
[#3990]: https://github.com/delta-io/delta-kernel-rs/pull/3990
[#3986]: https://github.com/delta-io/delta-kernel-rs/pull/3986
[#3832]: https://github.com/delta-io/delta-kernel-rs/pull/3832
[#3922]: https://github.com/delta-io/delta-kernel-rs/pull/3922
[#4004]: https://github.com/delta-io/delta-kernel-rs/pull/4004
[#3576]: https://github.com/delta-io/delta-kernel-rs/pull/3576
[#3992]: https://github.com/delta-io/delta-kernel-rs/pull/3992
[#3978]: https://github.com/delta-io/delta-kernel-rs/pull/3978
[#3949]: https://github.com/delta-io/delta-kernel-rs/pull/3949
[#4005]: https://github.com/delta-io/delta-kernel-rs/pull/4005
[#4012]: https://github.com/delta-io/delta-kernel-rs/pull/4012
[#3952]: https://github.com/delta-io/delta-kernel-rs/pull/3952
[#3987]: https://github.com/delta-io/delta-kernel-rs/pull/3987
[#3993]: https://github.com/delta-io/delta-kernel-rs/pull/3993
[#3999]: https://github.com/delta-io/delta-kernel-rs/pull/3999
[#3994]: https://github.com/delta-io/delta-kernel-rs/pull/3994
[#3995]: https://github.com/delta-io/delta-kernel-rs/pull/3995
[#4000]: https://github.com/delta-io/delta-kernel-rs/pull/4000
[#3912]: https://github.com/delta-io/delta-kernel-rs/pull/3912
[#4001]: https://github.com/delta-io/delta-kernel-rs/pull/4001
[#4014]: https://github.com/delta-io/delta-kernel-rs/pull/4014
[#4002]: https://github.com/delta-io/delta-kernel-rs/pull/4002
[#3859]: https://github.com/delta-io/delta-kernel-rs/pull/3859
[#3980]: https://github.com/delta-io/delta-kernel-rs/pull/3980
[#3919]: https://github.com/delta-io/delta-kernel-rs/pull/3919
[#3776]: https://github.com/delta-io/delta-kernel-rs/pull/3776
[#3870]: https://github.com/delta-io/delta-kernel-rs/pull/3870
[#4018]: https://github.com/delta-io/delta-kernel-rs/pull/4018
[#4026]: https://github.com/delta-io/delta-kernel-rs/pull/4026
[#3599]: https://github.com/delta-io/delta-kernel-rs/pull/3599
[#3962]: https://github.com/delta-io/delta-kernel-rs/pull/3962
[#3814]: https://github.com/delta-io/delta-kernel-rs/pull/3814
[#4054]: https://github.com/delta-io/delta-kernel-rs/pull/4054
[#3938]: https://github.com/delta-io/delta-kernel-rs/pull/3938
[#4047]: https://github.com/delta-io/delta-kernel-rs/pull/4047
[#4045]: https://github.com/delta-io/delta-kernel-rs/pull/4045
[#3563]: https://github.com/delta-io/delta-kernel-rs/pull/3563
[#3883]: https://github.com/delta-io/delta-kernel-rs/pull/3883
[#3884]: https://github.com/delta-io/delta-kernel-rs/pull/3884
[#3689]: https://github.com/delta-io/delta-kernel-rs/pull/3689
[#3861]: https://github.com/delta-io/delta-kernel-rs/pull/3861
[#4074]: https://github.com/delta-io/delta-kernel-rs/pull/4074
[#4075]: https://github.com/delta-io/delta-kernel-rs/pull/4075
[#4076]: https://github.com/delta-io/delta-kernel-rs/pull/4076
[#4077]: https://github.com/delta-io/delta-kernel-rs/pull/4077
[#4011]: https://github.com/delta-io/delta-kernel-rs/pull/4011
[#3595]: https://github.com/delta-io/delta-kernel-rs/pull/3595
[#4059]: https://github.com/delta-io/delta-kernel-rs/pull/4059
[#4058]: https://github.com/delta-io/delta-kernel-rs/pull/4058
[#3651]: https://github.com/delta-io/delta-kernel-rs/pull/3651
[#3977]: https://github.com/delta-io/delta-kernel-rs/pull/3977
[#4068]: https://github.com/delta-io/delta-kernel-rs/pull/4068
[#3957]: https://github.com/delta-io/delta-kernel-rs/pull/3957
[#3928]: https://github.com/delta-io/delta-kernel-rs/pull/3928
[#4006]: https://github.com/delta-io/delta-kernel-rs/pull/4006
[#3950]: https://github.com/delta-io/delta-kernel-rs/pull/3950
[#4072]: https://github.com/delta-io/delta-kernel-rs/pull/4072
[#4073]: https://github.com/delta-io/delta-kernel-rs/pull/4073
[#4128]: https://github.com/delta-io/delta-kernel-rs/pull/4128
[#4078]: https://github.com/delta-io/delta-kernel-rs/pull/4078
[#4116]: https://github.com/delta-io/delta-kernel-rs/pull/4116
[#4129]: https://github.com/delta-io/delta-kernel-rs/pull/4129
[#3989]: https://github.com/delta-io/delta-kernel-rs/pull/3989
[#4113]: https://github.com/delta-io/delta-kernel-rs/pull/4113
[#3959]: https://github.com/delta-io/delta-kernel-rs/pull/3959
[#4105]: https://github.com/delta-io/delta-kernel-rs/pull/4105
[#4124]: https://github.com/delta-io/delta-kernel-rs/pull/4124
[#3939]: https://github.com/delta-io/delta-kernel-rs/pull/3939
[#4155]: https://github.com/delta-io/delta-kernel-rs/pull/4155
[#4150]: https://github.com/delta-io/delta-kernel-rs/pull/4150
[#3942]: https://github.com/delta-io/delta-kernel-rs/pull/3942
[#4126]: https://github.com/delta-io/delta-kernel-rs/pull/4126
[#3941]: https://github.com/delta-io/delta-kernel-rs/pull/3941
[#4173]: https://github.com/delta-io/delta-kernel-rs/pull/4173
[#4133]: https://github.com/delta-io/delta-kernel-rs/pull/4133
[#4149]: https://github.com/delta-io/delta-kernel-rs/pull/4149
[#3890]: https://github.com/delta-io/delta-kernel-rs/pull/3890
[#3906]: https://github.com/delta-io/delta-kernel-rs/pull/3906
[#4028]: https://github.com/delta-io/delta-kernel-rs/pull/4028
[#3979]: https://github.com/delta-io/delta-kernel-rs/pull/3979
[#4114]: https://github.com/delta-io/delta-kernel-rs/pull/4114
[#4237]: https://github.com/delta-io/delta-kernel-rs/pull/4237
[#4176]: https://github.com/delta-io/delta-kernel-rs/pull/4176
[#3967]: https://github.com/delta-io/delta-kernel-rs/pull/3967
[#4136]: https://github.com/delta-io/delta-kernel-rs/pull/4136
[#4053]: https://github.com/delta-io/delta-kernel-rs/pull/4053
[#3964]: https://github.com/delta-io/delta-kernel-rs/pull/3964
[#4232]: https://github.com/delta-io/delta-kernel-rs/pull/4232
[#4239]: https://github.com/delta-io/delta-kernel-rs/pull/4239
[#4013]: https://github.com/delta-io/delta-kernel-rs/pull/4013
[#4131]: https://github.com/delta-io/delta-kernel-rs/pull/4131
[#4184]: https://github.com/delta-io/delta-kernel-rs/pull/4184
[#4248]: https://github.com/delta-io/delta-kernel-rs/pull/4248
[#4247]: https://github.com/delta-io/delta-kernel-rs/pull/4247
[#4165]: https://github.com/delta-io/delta-kernel-rs/pull/4165
[#3891]: https://github.com/delta-io/delta-kernel-rs/pull/3891
[#4274]: https://github.com/delta-io/delta-kernel-rs/pull/4274
[#4234]: https://github.com/delta-io/delta-kernel-rs/pull/4234
[#4277]: https://github.com/delta-io/delta-kernel-rs/pull/4277
[#3816]: https://github.com/delta-io/delta-kernel-rs/pull/3816
[#4280]: https://github.com/delta-io/delta-kernel-rs/pull/4280
[#4301]: https://github.com/delta-io/delta-kernel-rs/pull/4301
[#4300]: https://github.com/delta-io/delta-kernel-rs/pull/4300
[#4303]: https://github.com/delta-io/delta-kernel-rs/pull/4303
[#4056]: https://github.com/delta-io/delta-kernel-rs/pull/4056
[#3984]: https://github.com/delta-io/delta-kernel-rs/pull/3984
[#3803]: https://github.com/delta-io/delta-kernel-rs/pull/3803


## [v0.30.1](https://github.com/delta-io/delta-kernel-rs/tree/v0.30.1/) (2026-10-23)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.30.0...v0.30.1)


### 🐛 Bug Fixes

1. Restore `update_table_txn_with_transaction_id` and `create_table_txn_with_transaction_id` so
   FFI callers can add transaction IDs after building a transaction ([#3668]).


[#3668]: https://github.com/delta-io/delta-kernel-rs/pull/3668


## [v0.30.0](https://github.com/delta-io/delta-kernel-rs/tree/v0.30.0/) (2026-10-16)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.29.0...v0.30.0)


### 🏗️ Breaking changes

1. Rename the error and result APIs ([#3420]), ([#3477])
    - Replace `DeltaResult`, `DeltaResultIterator`, and `DeltaResultIteratorStatic` with
    `Result`, `ResultIterator`, and `ResultIteratorStatic`.
    - Replace the old `Error` imports and variant matches with `KernelError`.
    - `Result<T>` still defaults to `KernelError`; the new top-level `Error` is a separate wrapper.
2. Construct existing-table transactions through `Snapshot::update_table` ([#3174]), ([#3574]),
   ([#3592]), ([#3627])
    - Replace `snapshot.transaction(committer, engine)?` with
    `snapshot.update_table(UpdateTableOperation::Write, "connector/1.0", true)
    .build(engine, committer)?`.
    - Supply the operation, engine info, and data-change intent at construction. Use `false` for
    metadata-only commits or data-preserving rewrites; Kernel retains explicit intent even when
    no files are staged.
    - Configure schema changes, blind append, and correlation IDs on the builder before `build()`;
    operation and engine info cannot be changed.
    - Replace `snapshot.alter_table()` with
    `snapshot.update_table(UpdateTableOperation::AlterTable, "connector/1.0", false)` and add a schema
    change before building. Empty schema-change requests are rejected ([#3606]).
    - Replace `ExistingTable` and `AlterTable` with `UpdateTable`, and `AlterTableTransaction` with
    `Transaction<UpdateTable>` using the ALTER operation. Remove `SupportsDataFiles` bounds.
    - Transaction/result generics gain an execution-mode parameter defaulting to `Imperative`;
    default type annotations continue to work. ALTER file staging is rejected at commit.
3. Return the written file size from `ParquetHandler::write_parquet_file` ([#3346])
    - Custom handlers must return `Result<FileSize>` with the complete serialized length, including
    footer, instead of `Result<()>`; callers that need no size can discard the result.
4. Update Arrow integration to Arrow 60 ([#3403])
    - Remove `arrow-58` feature selections; `arrow` now selects Arrow 60, and explicit `arrow-59`
    remains supported with Arrow/Parquet 59.3 or newer.
    - Align shared Arrow, Parquet, and object-store types with the selected version. For Arrow 59,
    disable default-engine's default features and explicitly select `arrow-59` and a TLS backend.
5. Add a REST client hostname-verification option ([#3621])
    - Add `allow_invalid_hostnames: false` or `..Default::default()` to complete
    `RestClientOptions` literals.
    - The new option defaults to false; enabling it bypasses hostname matching while retaining
    certificate trust and validity checks.
6. Move `transform_output_type!` into the `transforms` module ([#3402])
    - Import `transform_output_type!` from `delta_kernel::transforms` instead of the crate root.
7. Parse CHECK constraints into `TableProperties` ([#3439])
    - Add `check_constraints` or `..Default::default()` to complete `TableProperties` literals.
    - Lowercase `delta.constraints.` properties move from `unknown_properties` into this collection.
    Parsing does not enable CHECK-constraint writes; unsupported writes remain blocked.
8. Update unavailable-range fallback logic for `KernelError::StartVersionNotFound` ([#3432])
    - A missing requested start with later retained commits returns this error; an empty log returns
    `EmptyLog`. Continue handling `MissingVersion` for gaps or an unavailable end.
9. Exclude predicate-only fields from structured scan statistics ([#3308])
    - Structured scan statistics exclude fields read solely for predicate pruning. Request needed
    output fields explicitly and use `ScanBuilder::stats_output_schemas()` to inspect the logical
    and physical output schemas.
10. Extend experimental schema and deletion-vector enums ([#3372]), ([#3473])
    - With experimental features enabled, update exhaustive enum matches for
    `DataType::UserDefined` (`udt-in-dev`) and
    `DeletionVectorStorageType::PersistedUnencodedRelative` (`adaptive-metadata-in-dev`).
    See “Experimental and internal API migration” below.
11. Make ffi builder configuration consuming ([#3431])
    - Replace engine setters with `builder_with_option`,
    `builder_with_multithreaded_executor`, `builder_with_io_concurrency`, and
    `builder_with_rest_object_store`.
    - Pass builder handles by value and use the returned handle on success. The original handle
    is consumed on every outcome; never reuse or free it, including after an error.
    - Snapshot, snapshot-hint, and commit-range builder configuration follows the same ownership
    contract. Builder handle types change from `MutableFfi*Builder` to `Exclusive*Builder`.
    - Regenerate C headers and rebuild callers against the new ABI.

### Experimental and internal API migration

- Under `internal-api`, `create_table(path, schema, engine_info, data_change)` requires explicit
  data-change intent as its fourth argument ([#3627]). Use `false` for schema-only creation and
  `true` when inserting initial rows. The value remains unchanged even for an empty commit.
- With `udt-in-dev`, handle `DataType::UserDefined` in exhaustive matches ([#3372]). Physical reads
  use its `sqlType`; schema round trips retain annotations. This does not enable general UDT writes.
- With `adaptive-metadata-in-dev`, handle deletion-vector storage type `r` and use
  `DeletionVectorDescriptor::unique_id_for(&snapshot)` for keys compared with Kernel output
  ([#3473]), ([#3474]), ([#3476]). AMT identities normalize equivalent relative and absolute paths.
  These are preview behaviors. The content-tree reader rejects live deletion vectors, non-Parquet
  files, nonzero spec IDs, and live delete entries; this is limited preview support.
- Under `internal-api`, construct snapshot hints with the table root and `PublicationWatermark`;
  every supplied path must validate beneath that table's log root ([#3395]), ([#3514]), ([#3501]).
  Replace `ExpectedStatsSchemas` and `build_expected_stats_schemas` with the scan output-schema API
  ([#3308]). Regenerate distributed scan state when upgrading workers together.
- Under `internal-api`, VARIANT bounds and, with `geo-type-in-dev`, GEOMETRY bounds are opt-in
  structured-statistics requests requiring engine decoding support ([#3367]), ([#3524]).
  Kernel does not prune using these bounds. These options do not establish general default-engine
  encoding support.

### 🚀 Features / new APIs

1. Make `spec-id` optional ([#3422])
2. Add top level error enum ([#3437])
3. Add geo schema visitor FFI ([#3434])
4. Introduce RelationRef to declarative plans ([#3429])
5. Add AMT Field on `_last_checkpoint` hint ([#3393])
6. Expose cardinality from dv descriptor ([#3457])
7. Add transaction operation metadata setters ([#3468])
8. Expose logical and physical scan output statistics schemas ([#3308])
9. Add minimal internal manifest-commit transaction API ([#3414])
10. Add opt-in VARIANT min/max statistics to the stats schema ([#3367])
11. Implement RelationRef functionality for SyncPlanExecutor ([#3430])
12. Extend workload predicate parsing ([#3450])
13. Add user-defined types and schema round-trip support ([#3372])
14. Basic support of icebergNativeV4-preview feature ([#3489])
15. Export snapshot hints with ffi bindings ([#3501])
16. Add translation for minimal root AMT writes ([#3288])
17. Keep track of `CheckpointAction` at PM-replay ([#3426])
18. Content-tree read path (reader.rs + shared struct_expr_from_schema) ([#3292])
19. Add 'r' (unencoded-relative) deletion-vector storage type ([#3473])
20. Support AMT Modified tracking status on read path ([#3470])
21. Replace content_stats avg_value_size_in_bytes with total_bytes ([#3526])
22. Read lastManifestCommit from a commit file ([#3555])
23. Add nested expression construction macro ([#3587])
24. Add normalized adaptiveMetadata deletion-vector identity ([#3474])
25. Read UDT columns as their sqlType ([#3374])
26. Resolve the latest AMT checkpoint action from CRC `lastManifestCommit` ([#3546])
27. Expose incremental crc replay on FFI snapshot builder ([#3620])
28. Introduce write json plan node ([#3511])
29. Enable new log replay normalization for AMT ([#3476])
30. Write dataChange to CommitInfo on adaptiveMetadata tables ([#3556])
31. Add opt-in GEOMETRY min/max statistics to the stats schema ([#3524])

### 🐛 Bug Fixes

1. Validate snapshot hint log path prefixes ([#3395])
2. Keep datafusion lockfile synced on release ([#3435])
3. Preserve parsed checkpoint partition values ([#3411])
4. Validate PR descriptions in AI reviews ([#3466])
5. Return typed max catalog version errors ([#3480])
6. Preserve nullable map values in struct scalars ([#3502])
7. Validate all snapshot hint paths before grouping ([#3514])
8. Restore metrics collection in workload benchmarks ([#3536])
9. Percent-encode relative AMT paths when resolving against the table root ([#3490])
10. Return typed error for existing table path ([#3528])
11. Reject signed log path numeric components ([#3493])
12. Clarify inline review publication boundaries ([#3582])
13. Resolve merge queue PR for title comments ([#3394])
14. Correct listing logic for AMT _last_checkpoint hint ([#3548])

### 📚 Documentation

1. Clarify coalesce semantics and engine type support ([#3498])
2. Add ffi boundary conventions to agent guidance ([#3406])

### ⚡ Performance

1. Filter irrelevant actions from declarative P&M replay ([#3417])
2. Filter null sidecar actions during checkpoint discovery ([#3433])

### 🚜 Refactor

1. Extract a helper finding latest checkpoint action ([#3413])
2. Rename UCClient to UCDeltaTableClient; already shipped in REST 0.1.0 ([#3463])
3. Use kernel results for private operations ([#3478])
4. Relocate iceberg path resolution into top level module ([#3481])
5. Split txn.commit into engine-data vs non-engine-data helpers ([#3440])
6. Extract snapshot hint into its own module ([#3525])
7. Extract struct_expr_from_schema into content_tree mod ([#3516])
8. Remove the unhelpful LogReplayProcessor trait ([#3549])
9. Load DAT specs once ([#3452])
10. Parameterize AMT read path over Add row-tracking field sources ([#3471])
11. Clean up transaction validation and commit path ([#3559])
12. Introduce execution mode typestate for transactions ([#3512])
13. Extract commit-file action reader in ParsedLogPath ([#3550])
14. Resolve domain metadata dependencies after feature selection ([#3521])
15. Centralize cached scan cancellation ([#3585])
16. Plumb optional table_root into file-action deduplicators ([#3475])
17. Bundle commit-path state into CommitBatches and PostCommitInputs ([#3557])

### 🧪 Testing

1. Align DAT workload results ([#3451])
2. Validate DAT workload errors ([#3458])
3. Filter projected DAT reads ([#3459])
4. Adopt DAT v0.0.7 preview corpus ([#3454])

### ⚙️ Chores/CI

1. Release 0.29.0 ([#3427])
2. Update AI reviewer model clients ([#3443])
3. Add tags to checkpoint ([#3291])
4. Fix CI for  1.99 tool chain ([#3484])
5. Remove stray checkpoint mod.rsc ([#3492])
6. Make AI review reruns command-driven ([#3499])
7. Remove all Box::leak calls from FFI code ([#3506])
8. Export complete criterion artifacts ([#3572])
9. Add per-crate release tagging and bump tooling ([#3066])
10. Add TODO for supporting clusteringProvider ([#3584])


[#3417]: https://github.com/delta-io/delta-kernel-rs/pull/3417
[#3420]: https://github.com/delta-io/delta-kernel-rs/pull/3420
[#3395]: https://github.com/delta-io/delta-kernel-rs/pull/3395
[#3413]: https://github.com/delta-io/delta-kernel-rs/pull/3413
[#3427]: https://github.com/delta-io/delta-kernel-rs/pull/3427
[#3435]: https://github.com/delta-io/delta-kernel-rs/pull/3435
[#3431]: https://github.com/delta-io/delta-kernel-rs/pull/3431
[#3411]: https://github.com/delta-io/delta-kernel-rs/pull/3411
[#3422]: https://github.com/delta-io/delta-kernel-rs/pull/3422
[#3346]: https://github.com/delta-io/delta-kernel-rs/pull/3346
[#3437]: https://github.com/delta-io/delta-kernel-rs/pull/3437
[#3432]: https://github.com/delta-io/delta-kernel-rs/pull/3432
[#3443]: https://github.com/delta-io/delta-kernel-rs/pull/3443
[#3434]: https://github.com/delta-io/delta-kernel-rs/pull/3434
[#3429]: https://github.com/delta-io/delta-kernel-rs/pull/3429
[#3393]: https://github.com/delta-io/delta-kernel-rs/pull/3393
[#3457]: https://github.com/delta-io/delta-kernel-rs/pull/3457
[#3291]: https://github.com/delta-io/delta-kernel-rs/pull/3291
[#3463]: https://github.com/delta-io/delta-kernel-rs/pull/3463
[#3466]: https://github.com/delta-io/delta-kernel-rs/pull/3466
[#3403]: https://github.com/delta-io/delta-kernel-rs/pull/3403
[#3484]: https://github.com/delta-io/delta-kernel-rs/pull/3484
[#3402]: https://github.com/delta-io/delta-kernel-rs/pull/3402
[#3468]: https://github.com/delta-io/delta-kernel-rs/pull/3468
[#3480]: https://github.com/delta-io/delta-kernel-rs/pull/3480
[#3433]: https://github.com/delta-io/delta-kernel-rs/pull/3433
[#3308]: https://github.com/delta-io/delta-kernel-rs/pull/3308
[#3414]: https://github.com/delta-io/delta-kernel-rs/pull/3414
[#3367]: https://github.com/delta-io/delta-kernel-rs/pull/3367
[#3477]: https://github.com/delta-io/delta-kernel-rs/pull/3477
[#3430]: https://github.com/delta-io/delta-kernel-rs/pull/3430
[#3450]: https://github.com/delta-io/delta-kernel-rs/pull/3450
[#3492]: https://github.com/delta-io/delta-kernel-rs/pull/3492
[#3451]: https://github.com/delta-io/delta-kernel-rs/pull/3451
[#3458]: https://github.com/delta-io/delta-kernel-rs/pull/3458
[#3478]: https://github.com/delta-io/delta-kernel-rs/pull/3478
[#3481]: https://github.com/delta-io/delta-kernel-rs/pull/3481
[#3440]: https://github.com/delta-io/delta-kernel-rs/pull/3440
[#3499]: https://github.com/delta-io/delta-kernel-rs/pull/3499
[#3498]: https://github.com/delta-io/delta-kernel-rs/pull/3498
[#3372]: https://github.com/delta-io/delta-kernel-rs/pull/3372
[#3502]: https://github.com/delta-io/delta-kernel-rs/pull/3502
[#3514]: https://github.com/delta-io/delta-kernel-rs/pull/3514
[#3406]: https://github.com/delta-io/delta-kernel-rs/pull/3406
[#3489]: https://github.com/delta-io/delta-kernel-rs/pull/3489
[#3501]: https://github.com/delta-io/delta-kernel-rs/pull/3501
[#3525]: https://github.com/delta-io/delta-kernel-rs/pull/3525
[#3288]: https://github.com/delta-io/delta-kernel-rs/pull/3288
[#3426]: https://github.com/delta-io/delta-kernel-rs/pull/3426
[#3536]: https://github.com/delta-io/delta-kernel-rs/pull/3536
[#3506]: https://github.com/delta-io/delta-kernel-rs/pull/3506
[#3439]: https://github.com/delta-io/delta-kernel-rs/pull/3439
[#3459]: https://github.com/delta-io/delta-kernel-rs/pull/3459
[#3174]: https://github.com/delta-io/delta-kernel-rs/pull/3174
[#3516]: https://github.com/delta-io/delta-kernel-rs/pull/3516
[#3490]: https://github.com/delta-io/delta-kernel-rs/pull/3490
[#3292]: https://github.com/delta-io/delta-kernel-rs/pull/3292
[#3549]: https://github.com/delta-io/delta-kernel-rs/pull/3549
[#3473]: https://github.com/delta-io/delta-kernel-rs/pull/3473
[#3452]: https://github.com/delta-io/delta-kernel-rs/pull/3452
[#3454]: https://github.com/delta-io/delta-kernel-rs/pull/3454
[#3470]: https://github.com/delta-io/delta-kernel-rs/pull/3470
[#3528]: https://github.com/delta-io/delta-kernel-rs/pull/3528
[#3471]: https://github.com/delta-io/delta-kernel-rs/pull/3471
[#3493]: https://github.com/delta-io/delta-kernel-rs/pull/3493
[#3572]: https://github.com/delta-io/delta-kernel-rs/pull/3572
[#3066]: https://github.com/delta-io/delta-kernel-rs/pull/3066
[#3526]: https://github.com/delta-io/delta-kernel-rs/pull/3526
[#3574]: https://github.com/delta-io/delta-kernel-rs/pull/3574
[#3582]: https://github.com/delta-io/delta-kernel-rs/pull/3582
[#3559]: https://github.com/delta-io/delta-kernel-rs/pull/3559
[#3512]: https://github.com/delta-io/delta-kernel-rs/pull/3512
[#3550]: https://github.com/delta-io/delta-kernel-rs/pull/3550
[#3521]: https://github.com/delta-io/delta-kernel-rs/pull/3521
[#3555]: https://github.com/delta-io/delta-kernel-rs/pull/3555
[#3585]: https://github.com/delta-io/delta-kernel-rs/pull/3585
[#3587]: https://github.com/delta-io/delta-kernel-rs/pull/3587
[#3474]: https://github.com/delta-io/delta-kernel-rs/pull/3474
[#3475]: https://github.com/delta-io/delta-kernel-rs/pull/3475
[#3374]: https://github.com/delta-io/delta-kernel-rs/pull/3374
[#3546]: https://github.com/delta-io/delta-kernel-rs/pull/3546
[#3592]: https://github.com/delta-io/delta-kernel-rs/pull/3592
[#3584]: https://github.com/delta-io/delta-kernel-rs/pull/3584
[#3606]: https://github.com/delta-io/delta-kernel-rs/pull/3606
[#3621]: https://github.com/delta-io/delta-kernel-rs/pull/3621
[#3620]: https://github.com/delta-io/delta-kernel-rs/pull/3620
[#3511]: https://github.com/delta-io/delta-kernel-rs/pull/3511
[#3476]: https://github.com/delta-io/delta-kernel-rs/pull/3476
[#3394]: https://github.com/delta-io/delta-kernel-rs/pull/3394
[#3556]: https://github.com/delta-io/delta-kernel-rs/pull/3556
[#3557]: https://github.com/delta-io/delta-kernel-rs/pull/3557
[#3548]: https://github.com/delta-io/delta-kernel-rs/pull/3548
[#3627]: https://github.com/delta-io/delta-kernel-rs/pull/3627
[#3524]: https://github.com/delta-io/delta-kernel-rs/pull/3524




## [v0.29.0](https://github.com/delta-io/delta-kernel-rs/tree/v0.29.0/) (2026-09-28)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.28.0...v0.29.0)

### 🏗️ Breaking changes
1. Introduce writectx builder ([#3226])
    - Replace `WriteState::unpartitioned_write_context()` with `write_context_builder().build()`,
    and `partitioned_write_context(values)` with
    `write_context_builder().with_partition_values(values).build()`.
2. Let scans request stats for columns beyond dataSkippingNumIndexedCols ([#3230])
    - This changes `StructStats`:
      - `StructStats::All` becomes `All { extra_indexed: Vec<ColumnName> }`.
      - `StructStats::Columns(Vec<ColumnName>)` becomes `Columns { requested: Vec<ColumnName> }`.
3. Add row tracking metadata cols into writecontext ([#3229])
    - Rename `WriteContextBuilder` to `BoundWriteContextBuilder`, and replace
    `BoundWriteContext::logical_schema()` / `physical_schema()` with `logical_data_schema()` /
    `physical_data_schema()`. To preserve materialized row-tracking columns, configure them through
    `with_row_tracking_columns(RowTrackingMetadataColumns { ... })`.
4. Add row tracking metadata ackowledgement ([#3252])
    - Before committing removals or deletion-vector updates on Row Tracking-enabled tables, call
    `txn.ack_row_tracking_preservation()`, acknowledging preservation of stable row IDs for
    copied/updated rows and stable row commit versions for copied rows. This requirement was
    initially gated by `row-tracking-preservation-in-dev`.
5. Emit row tracking preservation tag in commitInfo ([#3268])
    - Remove `row-tracking-preservation-in-dev` from your Cargo feature list; the acknowledgment
    requirement introduced in #3252 now applies regardless of feature flags. Kernel automatically
    emits the row-tracking preservation tag and merges it with custom commit-info tags, with
    Kernel-owned values taking precedence.
6. Validate default evaluator input schemas at top level ([#3274])
    - `SequentialPhase::try_new` now needs to have the checkpoint read schema passed to it
7. Add reader timezone to map-to-struct ([#3118])
    - `Expression::map_to_struct` now requires `MapToStructOptions`, and `MapToStructExpression`
    stores the options.
8. Support map-to-struct options in engine adapters ([#3296])
    - The existing `MapToStruct` FFI visitor callback and constructor now accept a borrowed
    `FfiMapToStructOptions` pointer.
9. Add schema field metadata visitor for projected scan FFI ([#3332])
    - every visit_field_* function now requires a mutable `EngineMetadata *`, which allows engines
    to pass metadata for schema fields. See the PR for code details.
10. Add validation for snapshot load ([#3336])
    - Handle unsupported reader protocol/features and unmet reader-feature requirements as errors
    during snapshot construction, rather than deferring them to subsequent operations. Unsupported
    writer-only features alone do not prevent snapshot construction.
11. Report cumulative scan action-transform time ([#3396])
    - Rust `ScanMetadataCompleted` adds `action_transform_time: Duration`.
    - FFI `ScanMetadataCompleted` adds `action_transform_time_ns: u64`. This changes its C layout,
    so consumers must recompile against the matching generated header.
12. Migrate engine builder to handle system ([#3369])
    - This is breaking for the FFI ABI:
    - `get_engine_builder` returns `ExternResultHandleMutableFfiEngineBuilder`.
    - Builder setters accept `HandleMutableFfiEngineBuilder *`.
    - `builder_build` and `free_engine_builder` consume `HandleMutableFfiEngineBuilder`.
    - Null engine-builder handles are invalid, consistent with other FFI handles.
13. Reclassify generic log segment errors ([#3195])
    - Adds new error variants: `MissingVersion`, `UnpublishedVersion`, `EmptyLog`, and
      `InvalidLogSegment`
14. Overhaul EvaluationHandler::create_xxx methods ([#3285])
    - `EvaluationHandler::create_many` now requires owned `Vec<Vec<Scalar>>`.
    - Removed `EvaluationHandler::create_null` method. Use `create_many` instead.
    - The `EvaluationHandlerExtension` trait was removed. Use the new `create_row` helper instead.
    - The `IntoEngineData` trait was removed, along with its companion derive macro. Derive
      `IntoStructData` instead.
    - The `Error::LiteralExpressionTransformError` variant was removed and FFI error updated to
      match.
15. Clean up Engine cancellation contract ([#3239])
    - The cancellation-aware handler contract now puts more responsibility on engines. Kernel no
    longer attempts to compensate for engines that fail to honor cancellation when kernel correctly
    invoked cancellation-aware engine handler methods.
16. Generalize borrowed ffi slices ([#3325])
    - Changes borrowed array structs, including `KernelI64Slice`, into descriptive type aliases.
17. Use DeltaResultIterator[Static] type alias ([#3241])
    - `StorageHandler::list_from` and `StorageHandler::read_files` now return Send iterators where
    previously they did not.
18. Demote arrow expression helper visibility ([#3328])
    - Direct callers of `coalesce_arrays` must use expression evaluation or their own implementation
    because the helper is now private. Direct callers of `to_json` must enable the unstable
    `internal-api` feature or use expression evaluation; `evaluate_predicate` remains public.
19. Strip gratuitous Transaction suffix from CommitResult variants ([#3384])
    - `CommitResult` enum variant names are now shorter.

### 🚀 Features / new APIs

1. Optimize checkpoint shape resolution using sidecarSchema tag ([#3209])
2. Support reading stable row commit version ([#3224])
3. *(ffi)* Add create-table domain metadata setter ([#3267])
4. Schema evolution API and nested add-column paths ([#3103])
5. Add void schema field visitor ([#3275])
6. Add option to skip checkpoints during incremental snapshot updates ([#3249])
7. Add frame reporting support to metrics layers ([#3306])
8. Annotate call sites with frame graph tracing events ([#3327])
9. Support for committing externally produced root manifests ([#3216])
10. Allow null variant scalar ([#3287])
11. Support metadata.format.options in FFI visitor ([#3323])
12. Add `BackReference` and add it to `Add` and `Remove` ([#3302])
13. Correctly set fields on Remove action when AMT is enabled ([#3318])
14. Reject tables with row tracking enabled + suspended ([#3348])
15. Ensure `v2Checkpoint` and `adaptiveMetadata` are exclusive ([#3356])
16. Expose CRC allFiles via a public accessor ([#3353])
17. Support iceberg_compat_v2 feature ([#3225])
18. Support catalog-managed commit ranges ([#3326])
19. Expose distributed write state through ffi ([#3387])
20. Reject cdf reserved cols on create and alter ([#3347])
21. Accept physical column names for partition values ([#3408])
22. Add ability to project AMT schema ([#3171])
23. Add SnapshotHint builder support ([#3222])
24. Expose SnapshotHint through FFI ([#3284])
25. Add `LastManifestCommit` to `Crc` and `CommitInfo` ([#3390])
26. Expose snapshot row tracking high-water mark ([#3330])

### 🐛 Bug Fixes

1. Validate deletion vector visitor inputs ([#3205])
2. Preserve scan file modification time ([#3206])
3. Omit the dv column when scanning v2 checkpoint sidecars ([#3217])
4. Decode storage read paths once ([#3204])
5. Fix dv descriptor map insert potential FFI pointer leak ([#3265])
6. Use platform c_char in FFI test ([#3277])
7. Tolerate negative file sizes in CRC replay ([#3259])
8. Harden multipart checkpoint validation ([#3298])
9. Cast widened array elements during parquet reads ([#3261])
10. Harden the release workflow ([#3283])
11. #[internal_api] rejects pub items instead of panicking ([#3337])
12. Reduce snapshot builder stack size ([#3342])
13. Proper isolation for ffi tracing tests ([#3343])
14. Sign-extend negative decimal statistics in row-group skipping ([#3250])
15. Validate complete CRC state consistently ([#3333])
16. Stop snapshot-loading spans from capturing full LogSegment ([#2839])
17. Reject truncated inline deletion vectors ([#3366])

### 📚 Documentation

1. Clarify MapToStruct contract ([#3231])
2. Add todo in code for issues ([#3242])
3. Doc the requirement for ParquetHandler to do type widening ([#3313])
4. Update ffi doc comment from engine to allocate error ([#3363])
5. Add column defaults doc ([#2968])

### ⚡ Performance

1. Filter irrelevant actions from declarative P&M replay ([#3417])

### 🚜 Refactor

1. Eliminate the CommitReader class ([#3238])
2. Tighten unity-catalog-delta-rest-client public surface ([#3264])
3. SnapshotBuilder::build should use ? instead of and_then chains ([#3271])
4. Use Markdown reviewer prompts ([#3305])
5. Extract shared StatsLeafWalker for AMT content_stats walk ([#3350])
6. Define and use PhantomType instead of PhantomData ([#3373])
7. Retain checkpoint leaf schema in CheckpointShape ([#3044])

### 🧪 Testing

1. Remove racy allocator assertion ([#3244])
2. Fix free count race in opaque eval tests ([#3335])
3. Cover null values in format.options ([#3401])

### ⚙️ Chores/CI

1. Fix AI review gateway endpoints ([#3220])
2. Support automatic AI review for forks ([#3228])
3. Bind AI reviewer dispatches to PR context ([#3237])
4. Prototype inline AI review comments ([#3245])
5. Fix inline AI review startup ([#3255])
6. Validate AI review source before runtime rewrite ([#3256])
7. Clarify AI review finding IDs ([#3258])
8. Git-ignore editor backup files with names like #foo.rs# ([#3270])
9. Test workspace on ubuntu arm64 ([#3276])
10. Default automatic AI reviews to inline ([#3262])
11. Remove MODIFIED status ([#3303])
12. Make `location` and `file_size_in_bytes` required ([#3304])
13. Ignore issue-tracked review findings ([#3299])
14. Use derive-more From, Deref, Constructor ([#3331])
15. PhantomType cleanup ([#3391])
16. Include license and notice files in default_engine crate ([#3370])
17. Introduce fixture in `remove_dv.rs` ([#3364])
18. Move location helpers out of `actions/mod.rs` ([#3365])
19. Add feedback reactions to ai inline reviews ([#3415])


[#3205]: https://github.com/delta-io/delta-kernel-rs/pull/3205
[#3206]: https://github.com/delta-io/delta-kernel-rs/pull/3206
[#3217]: https://github.com/delta-io/delta-kernel-rs/pull/3217
[#3220]: https://github.com/delta-io/delta-kernel-rs/pull/3220
[#3204]: https://github.com/delta-io/delta-kernel-rs/pull/3204
[#3228]: https://github.com/delta-io/delta-kernel-rs/pull/3228
[#3209]: https://github.com/delta-io/delta-kernel-rs/pull/3209
[#3237]: https://github.com/delta-io/delta-kernel-rs/pull/3237
[#3244]: https://github.com/delta-io/delta-kernel-rs/pull/3244
[#3224]: https://github.com/delta-io/delta-kernel-rs/pull/3224
[#3226]: https://github.com/delta-io/delta-kernel-rs/pull/3226
[#3238]: https://github.com/delta-io/delta-kernel-rs/pull/3238
[#3245]: https://github.com/delta-io/delta-kernel-rs/pull/3245
[#3171]: https://github.com/delta-io/delta-kernel-rs/pull/3171
[#3241]: https://github.com/delta-io/delta-kernel-rs/pull/3241
[#3255]: https://github.com/delta-io/delta-kernel-rs/pull/3255
[#3256]: https://github.com/delta-io/delta-kernel-rs/pull/3256
[#3230]: https://github.com/delta-io/delta-kernel-rs/pull/3230
[#3231]: https://github.com/delta-io/delta-kernel-rs/pull/3231
[#3242]: https://github.com/delta-io/delta-kernel-rs/pull/3242
[#3258]: https://github.com/delta-io/delta-kernel-rs/pull/3258
[#3229]: https://github.com/delta-io/delta-kernel-rs/pull/3229
[#3264]: https://github.com/delta-io/delta-kernel-rs/pull/3264
[#3252]: https://github.com/delta-io/delta-kernel-rs/pull/3252
[#3265]: https://github.com/delta-io/delta-kernel-rs/pull/3265
[#3103]: https://github.com/delta-io/delta-kernel-rs/pull/3103
[#3270]: https://github.com/delta-io/delta-kernel-rs/pull/3270
[#3271]: https://github.com/delta-io/delta-kernel-rs/pull/3271
[#3277]: https://github.com/delta-io/delta-kernel-rs/pull/3277
[#3276]: https://github.com/delta-io/delta-kernel-rs/pull/3276
[#3267]: https://github.com/delta-io/delta-kernel-rs/pull/3267
[#3259]: https://github.com/delta-io/delta-kernel-rs/pull/3259
[#3275]: https://github.com/delta-io/delta-kernel-rs/pull/3275
[#3195]: https://github.com/delta-io/delta-kernel-rs/pull/3195
[#3249]: https://github.com/delta-io/delta-kernel-rs/pull/3249
[#3268]: https://github.com/delta-io/delta-kernel-rs/pull/3268
[#3262]: https://github.com/delta-io/delta-kernel-rs/pull/3262
[#3222]: https://github.com/delta-io/delta-kernel-rs/pull/3222
[#3285]: https://github.com/delta-io/delta-kernel-rs/pull/3285
[#3298]: https://github.com/delta-io/delta-kernel-rs/pull/3298
[#3303]: https://github.com/delta-io/delta-kernel-rs/pull/3303
[#3304]: https://github.com/delta-io/delta-kernel-rs/pull/3304
[#3299]: https://github.com/delta-io/delta-kernel-rs/pull/3299
[#3261]: https://github.com/delta-io/delta-kernel-rs/pull/3261
[#3305]: https://github.com/delta-io/delta-kernel-rs/pull/3305
[#3284]: https://github.com/delta-io/delta-kernel-rs/pull/3284
[#3313]: https://github.com/delta-io/delta-kernel-rs/pull/3313
[#3306]: https://github.com/delta-io/delta-kernel-rs/pull/3306
[#3283]: https://github.com/delta-io/delta-kernel-rs/pull/3283
[#3274]: https://github.com/delta-io/delta-kernel-rs/pull/3274
[#3327]: https://github.com/delta-io/delta-kernel-rs/pull/3327
[#3216]: https://github.com/delta-io/delta-kernel-rs/pull/3216
[#3335]: https://github.com/delta-io/delta-kernel-rs/pull/3335
[#3337]: https://github.com/delta-io/delta-kernel-rs/pull/3337
[#3328]: https://github.com/delta-io/delta-kernel-rs/pull/3328
[#3118]: https://github.com/delta-io/delta-kernel-rs/pull/3118
[#3287]: https://github.com/delta-io/delta-kernel-rs/pull/3287
[#3342]: https://github.com/delta-io/delta-kernel-rs/pull/3342
[#3323]: https://github.com/delta-io/delta-kernel-rs/pull/3323
[#3343]: https://github.com/delta-io/delta-kernel-rs/pull/3343
[#3330]: https://github.com/delta-io/delta-kernel-rs/pull/3330
[#3250]: https://github.com/delta-io/delta-kernel-rs/pull/3250
[#3302]: https://github.com/delta-io/delta-kernel-rs/pull/3302
[#3318]: https://github.com/delta-io/delta-kernel-rs/pull/3318
[#3296]: https://github.com/delta-io/delta-kernel-rs/pull/3296
[#3348]: https://github.com/delta-io/delta-kernel-rs/pull/3348
[#3332]: https://github.com/delta-io/delta-kernel-rs/pull/3332
[#3336]: https://github.com/delta-io/delta-kernel-rs/pull/3336
[#3333]: https://github.com/delta-io/delta-kernel-rs/pull/3333
[#3350]: https://github.com/delta-io/delta-kernel-rs/pull/3350
[#3363]: https://github.com/delta-io/delta-kernel-rs/pull/3363
[#3356]: https://github.com/delta-io/delta-kernel-rs/pull/3356
[#3353]: https://github.com/delta-io/delta-kernel-rs/pull/3353
[#3365]: https://github.com/delta-io/delta-kernel-rs/pull/3365
[#3239]: https://github.com/delta-io/delta-kernel-rs/pull/3239
[#3331]: https://github.com/delta-io/delta-kernel-rs/pull/3331
[#2839]: https://github.com/delta-io/delta-kernel-rs/pull/2839
[#3225]: https://github.com/delta-io/delta-kernel-rs/pull/3225
[#3384]: https://github.com/delta-io/delta-kernel-rs/pull/3384
[#3373]: https://github.com/delta-io/delta-kernel-rs/pull/3373
[#3369]: https://github.com/delta-io/delta-kernel-rs/pull/3369
[#3366]: https://github.com/delta-io/delta-kernel-rs/pull/3366
[#3326]: https://github.com/delta-io/delta-kernel-rs/pull/3326
[#3325]: https://github.com/delta-io/delta-kernel-rs/pull/3325
[#3391]: https://github.com/delta-io/delta-kernel-rs/pull/3391
[#3387]: https://github.com/delta-io/delta-kernel-rs/pull/3387
[#3370]: https://github.com/delta-io/delta-kernel-rs/pull/3370
[#3396]: https://github.com/delta-io/delta-kernel-rs/pull/3396
[#3347]: https://github.com/delta-io/delta-kernel-rs/pull/3347
[#3364]: https://github.com/delta-io/delta-kernel-rs/pull/3364
[#3044]: https://github.com/delta-io/delta-kernel-rs/pull/3044
[#2968]: https://github.com/delta-io/delta-kernel-rs/pull/2968
[#3401]: https://github.com/delta-io/delta-kernel-rs/pull/3401
[#3408]: https://github.com/delta-io/delta-kernel-rs/pull/3408
[#3390]: https://github.com/delta-io/delta-kernel-rs/pull/3390
[#3415]: https://github.com/delta-io/delta-kernel-rs/pull/3415
[#3417]: https://github.com/delta-io/delta-kernel-rs/pull/3417


## [v0.28.0](https://github.com/delta-io/delta-kernel-rs/tree/v0.28.0/) (2026-08-28)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.27.1...v0.28.0)


### 🏗️ Breaking changes

1. Replace NULL-literal helper methods ([#3135])
   - `Expression::null_literal(data_type)` and `Predicate::null_literal()` are removed. Use
     `null_lit(data_type)` and `Predicate::NULL`, respectively.
2. Add geospatial callbacks to the FFI schema visitor ([#3113])
   - `EngineSchemaVisitor` gains required `visit_geometry` and `visit_geography` callbacks,
     changing its C struct layout. Rebuild bindings and initialize both callbacks; geography also
     receives the edge-interpolation algorithm.
3. Pass structured column paths across the FFI ([#3111])
   - `visit_expression_column` and `EngineExpressionVisitor::visit_column` now take
     `(parts, parts_len)` instead of one dot-joined string. Regenerate bindings and pass one
     non-empty `KernelStringSlice` per path component.
4. Reshape write-context APIs ([#3089], [#3151])
   - `WriteContext` is renamed to `BoundWriteContext`, and context creation moves from
     `Transaction` to `WriteState`. Call `transaction.write_state()?` once, then create
     partitioned or unpartitioned contexts from that state.
5. Make cancellation tokens downcastable ([#3155])
   - `CancellationToken` now extends `AsAny`, requiring implementations to be `'static`.
     Existing owned tokens need no changes; implementations borrowing non-static data must own
     that state instead.
6. Rename and redefine scan metadata metrics ([#3169])
   - `num_remove_files_seen`, `num_active_add_files`, and `active_add_files_bytes` become
     `num_remove_files_seen_from_delta_files`, `num_selected_add_files`, and
     `selected_add_files_bytes`. `num_add_files_seen` now counts replay-input Adds before
     filtering and deduplication. The FFI struct layout also changes.
7. Return serialized sizes from JSON writes ([#3063])
   - `JsonHandler::write_json_file` now returns `DeltaResult<FileSize>` instead of
     `DeltaResult<()>`. Custom engines must return the exact number of serialized bytes written.
8. Change projected commit-info maps ([#3168], [#3190])
   - `CommitRange` projections add `operationMetrics`, and values in both operation maps are now
     nullable. `Transaction::with_commit_info` also overrides `operationMetrics`, so an
     engine-supplied value with that name is no longer persisted.
9. Simplify Parquet masking APIs ([#2879])
   - `get_requested_indices` and `generate_mask` are no longer exposed under `internal-api`. Call
     `parquet_read_plan(requested_schema, file_metadata)` instead; it returns the reorder indices
     and optional projection mask in one step.

### 🚀 Features / new APIs

1. Add ability to visit lists of structs ([#3072])
2. Validate required fields for `removeFile` ([#2974])
3. Expose FileStats histogram over FFI ([#3115])
4. Allow delta.checkpointPolicy in CREATE TABLE ([#3145])
5. Re-export UC wire models from unity-catalog-delta-rest-client ([#3143])
6. Allow round tripping checkpoint actions  ([#3093])
7. Generate AMT statistics schemas ([#3091])
8. Allow create table with variant/variantShredding feature ([#3177])
9. Add cancellation-aware StorageHandler list and read ([#3156])
10. Introduce plan and scalar + filter operator conversion ([#3079])
11. Lower project operator ([#3094])
12. Implement aggregator operator ([#3102])
13. Support type-widening writes ([#3183])

### 🐛 Bug Fixes

1. Allow incremental CRC replay for streaming updates ([#3132])
2. Silence no-default internal dead-code warnings ([#3140])
3. Block dv + addFile + dataChange txn when cdf enabled ([#3068])
4. Check read/write support before writing checkpoint/checksum ([#3138])
5. Omit recursive for REST offset listings ([#3161])
6. Preserve outer-list nullability on column reorder ([#3170])

### 📚 Documentation

1. Correct stale CLAUDE.md and related docs ([#3126])
2. Update alter table column mapping docs ([#3148])
3. Share agent instructions across tools ([#3137])
4. Cross-cloud testing for engine changes ([#3172])
5. Document connector-native plan results ([#3182])

### ⚡ Performance

1. Reduce write-path allocation churn ([#3166])

### 🚜 Refactor

1. Use schema macros for declarative schemas ([#3127])
2. Use explicit StructField nullability constructors ([#3139])
3. *(test)* Add TableConfigBuilder to simplify unit test boilerplate ([#3134])
4. Remove cm witness in create table ([#3180])

### ⚙️ Chores/CI

1. Isolate kernel no-default-features check ([#3124])
2. Clean up no-default check aliases ([#3141])
3. Fix new warnings from clippy upgrade ([#3164])
4. Prototype an opt-in AI pull-request review workflow ([#3096])
5. Prevent semver tool failures from adding breaking-change labels ([#3186])
6. Install AI reviewer CLIs ([#3187])


[#3124]: https://github.com/delta-io/delta-kernel-rs/pull/3124
[#3072]: https://github.com/delta-io/delta-kernel-rs/pull/3072
[#3126]: https://github.com/delta-io/delta-kernel-rs/pull/3126
[#2879]: https://github.com/delta-io/delta-kernel-rs/pull/2879
[#3132]: https://github.com/delta-io/delta-kernel-rs/pull/3132
[#3063]: https://github.com/delta-io/delta-kernel-rs/pull/3063
[#3135]: https://github.com/delta-io/delta-kernel-rs/pull/3135
[#2974]: https://github.com/delta-io/delta-kernel-rs/pull/2974
[#3127]: https://github.com/delta-io/delta-kernel-rs/pull/3127
[#3140]: https://github.com/delta-io/delta-kernel-rs/pull/3140
[#3113]: https://github.com/delta-io/delta-kernel-rs/pull/3113
[#3111]: https://github.com/delta-io/delta-kernel-rs/pull/3111
[#3068]: https://github.com/delta-io/delta-kernel-rs/pull/3068
[#3139]: https://github.com/delta-io/delta-kernel-rs/pull/3139
[#3115]: https://github.com/delta-io/delta-kernel-rs/pull/3115
[#3141]: https://github.com/delta-io/delta-kernel-rs/pull/3141
[#3134]: https://github.com/delta-io/delta-kernel-rs/pull/3134
[#3145]: https://github.com/delta-io/delta-kernel-rs/pull/3145
[#3148]: https://github.com/delta-io/delta-kernel-rs/pull/3148
[#3089]: https://github.com/delta-io/delta-kernel-rs/pull/3089
[#3138]: https://github.com/delta-io/delta-kernel-rs/pull/3138
[#3143]: https://github.com/delta-io/delta-kernel-rs/pull/3143
[#3137]: https://github.com/delta-io/delta-kernel-rs/pull/3137
[#3155]: https://github.com/delta-io/delta-kernel-rs/pull/3155
[#3093]: https://github.com/delta-io/delta-kernel-rs/pull/3093
[#3164]: https://github.com/delta-io/delta-kernel-rs/pull/3164
[#3161]: https://github.com/delta-io/delta-kernel-rs/pull/3161
[#3091]: https://github.com/delta-io/delta-kernel-rs/pull/3091
[#3166]: https://github.com/delta-io/delta-kernel-rs/pull/3166
[#3168]: https://github.com/delta-io/delta-kernel-rs/pull/3168
[#3172]: https://github.com/delta-io/delta-kernel-rs/pull/3172
[#3169]: https://github.com/delta-io/delta-kernel-rs/pull/3169
[#3177]: https://github.com/delta-io/delta-kernel-rs/pull/3177
[#3151]: https://github.com/delta-io/delta-kernel-rs/pull/3151
[#3182]: https://github.com/delta-io/delta-kernel-rs/pull/3182
[#3170]: https://github.com/delta-io/delta-kernel-rs/pull/3170
[#3096]: https://github.com/delta-io/delta-kernel-rs/pull/3096
[#3156]: https://github.com/delta-io/delta-kernel-rs/pull/3156
[#3186]: https://github.com/delta-io/delta-kernel-rs/pull/3186
[#3180]: https://github.com/delta-io/delta-kernel-rs/pull/3180
[#3079]: https://github.com/delta-io/delta-kernel-rs/pull/3079
[#3187]: https://github.com/delta-io/delta-kernel-rs/pull/3187
[#3190]: https://github.com/delta-io/delta-kernel-rs/pull/3190
[#3094]: https://github.com/delta-io/delta-kernel-rs/pull/3094
[#3102]: https://github.com/delta-io/delta-kernel-rs/pull/3102
[#3183]: https://github.com/delta-io/delta-kernel-rs/pull/3183



## [v0.27.1](https://github.com/delta-io/delta-kernel-rs/tree/v0.27.1/) (2026-08-14)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.26.0...v0.27.1)


### 🏗️ Breaking changes

1. Preserve typed schema-field metadata across FFI ([#3086])
   - `EngineSchemaVisitor`'s `visit_*` callbacks now take `&CMetadataMap` instead of `&CStringMap`, so
     metadata values keep their kernel type; read it from the `CMetadataValueKind` tag instead of a key
     allow-list. Adds `visit_metadata_map` and `get_from_metadata_map`, removes
     `StructField::metadata_with_string_values()`. Partition values still use `CStringMap`.
2. Expose clustering column infos read path via FFI ([#2573])
   - New FFI symbol `visit_clustering_columns` (with a `ClusteringColumnVisitor` callback) reports one
     descriptor per clustering column: logical and physical path, plus a type tag. The Rust API only
     gains a symbol, but the FFI ABI changes, so implement the visitor if you read clustering metadata.
3. Make the `col!` macro a preferred alias of `column_expr!` ([#3071])
   - `col!` is now an alias of `column_expr!`: string literals always split on `.`, constants are allowed
     only without dots or special chars, and runtime values no longer compile. Use `Expression::column`
     for runtime column names. `column_expr!` still works but is now `doc(hidden)`.
4. Require acknowledging column defaults before writing ([#3036])
   - On tables with column defaults, `partitioned_write_context` and `unpartitioned_write_context` now
     fail unless `Transaction::ack_column_defaults()` was called first (the connector takes responsibility
     for applying the defaults).
5. Validate add file partition columns at commit time ([#2939])
   - Add-file partition values are now checked against the table's partition columns at commit; missing,
     extra, or mismatched keys that used to slip through now fail the commit.
6. Deterministically select among complete checkpoints at one version ([#3046])
   - Read path only. When a version has more than one complete checkpoint, kernel picks one
     deterministically (by naming scheme, then part count, then file name) instead of whichever it
     happened to hit, and tables that used to fail loading on a `_last_checkpoint` part-count mismatch now
     load. Nothing to change on your end.
7. Add Cast expression node ([#2962])
   - The public `Expression` enum isn't `#[non_exhaustive]`, and it gains a `Cast(CastExpression)`
     variant. Add an arm to any exhaustive match on `Expression`. Compile break only.
8. Add interval `Scalar` variants ([#2854])
   - `Scalar` (also not `#[non_exhaustive]`) gains `IntervalYearMonth(i32)` and `IntervalDayTime(i64)`,
     the value-side companions to the interval `PrimitiveType`s from v0.26.0. Add arms to any exhaustive
     match on `Scalar`. Interval support is still limited, so this is mostly a compile break.
9. Add interval support to FFI visitors ([#2903])
   - Another FFI ABI break: this adds callback fields to the `#[repr(C)]` `EngineSchemaVisitor` and
     `EngineExpressionVisitor` structs. Rebuild against the regenerated header and handle the new interval
     callbacks.
10. Label snapshot-load metric events with source and load type ([#2915], [#2916])
   - The public metric structs `LogSegmentLoadSuccess`, `ProtocolMetadataLoadSuccess`, and
     `SnapshotBuildSuccess` gain fields (a fresh-vs-incremental load type, and a `source` on
     protocol/metadata loads), and `crc_versions_behind` goes from a bool to a count. None are
     `#[non_exhaustive]`, so code that constructs or exhaustively matches them needs updating.
     `LogSegmentLoad` and `ProtocolMetadataLoad` now fire on incremental loads too, not just fresh.
11. Derive `Scalar` from POD structs; infallible `Vec`/`HashMap` conversions ([#3095])
   - Converting a `Vec` or `HashMap` into `Scalar::Array` / `Scalar::Map` is now infallible (it used to
     return a `Result`), so drop the `?`/`unwrap` at those call sites. Also adds a proc macro that
     derives `From<MyStruct> for Scalar`.
12. Derive macro for populating a struct from a `Scalar` ([#3101])
   - `StructData::into_values` is replaced by `StructData::into_parts`, which also returns field info, so
     update callers to `into_parts`. Adds a derive macro for `TryFrom<Scalar>`, round-tripping a struct
     through `Scalar`.

### 🚀 Features / new APIs

1. Add predicate pushdown to incremental scan ([#2860])
2. Add method to calculate base stats field IDs ([#2923])
3. Strip newly-introduced column mapping metadata on none-mode writes ([#2897])
4. Support a fallback on PlanBasedEngine ([#2924])
5. Add UC Delta-Tables API wire models and UpdateTableClient trait ([#2906])
6. Send User-Agent header on UC Delta-Tables API requests ([#2909])
7. Add UC OSS-server live integration test CI for get_config and load_table ([#2925])
8. Read interval types in default engine ([#2769])
9. Register intervalType reader-writer table feature ([#2880])
10. Expose several internal apis for connectors to do log cleanup ([#2926])
11. Add UC Delta-Tables credential-vending wire types and client method ([#2934])
12. Add single-comparison parser for CHECK constraint predicates ([#2883])
13. Expose incremental scan via FFI ([#2864])
14. Column defaults flag removal ([#2922])
15. Re-introduce CRC caching ([#2908])
16. Added write support with nullCount stats ([#2845])
17. Add benchmark registry ([#2918])
18. Add UC Delta-Tables create-table wire types and staging E2E test ([#2941])
19. Declarative P&M query ([#2874])
20. Add geometry and geography schema types ([#2930])
21. Add CDF file listing implementation for read time CDF ([#2803])
22. Enhance ToSchema macro with additional field tags ([#2932])
23. *(ffi)* Expose with_stats with_partition_values scan builder APIs ([#2988])
24. Enable checkpoint row group skipping for partition columns ([#2978])
25. Add base Structs for modelling AMT ([#2933])
26. *(ffi)* Expose snapshot file stats from CRC ([#2977])
27. Add cooperative cancellation to scan_metadata ([#2937])
28. Use stale CRC in DomainMetadata queries ([#2961])
29. Add checkpoint structure/schema for adaptive metadata tree. ([#2851])
30. Validation for required addFile fields at commit time ([#2856])
31. Add retry when data skipping before dedup fails ([#2944])
32. *(ffi)* Expose snapshot_publish_with_committer for catalog-managed tables ([#2899])
33. Enable reading tables with geospatial columns ([#2931])
34. Push checkpoint partition casts to parquet handlers ([#2983])
35. Add declarative metadata scan plan ([#2887])
36. Expose parquet stats collection ([#3022])
37. Migrate UC integration to Delta Tables LoadTable and UpdateTable APIs ([#2855])
38. *(ffi)* Expose declarative metadata scan plan ([#3023])
39. Create Unity Catalog managed tables via the Delta Tables API ([#2826])
40. SetTxn queries: fix retention bug, root in CRC ([#3001])
41. *(ffi)* Track peak native memory via optional tracking allocator ([#2973])
42. Add DataFusionExecutor struct ([#2929])
43. Kernel to datafusion scalar conversion ([#2957])
44. Add UC Delta-Tables reportMetrics wire types and client method ([#2956])
45. Add FileStatsAccumulator to merge per-row-group stats ([#3010])
46. Respect scan metadata output options in declarative plans ([#3015])
47. Expression conversion ([#2958])
48. Tag UC client User Agent and rename unity-catalog-delta-rest-client ([#3033])
49. Add create_staging_table and create_table to UCClient ([#3034])
50. Utilities for converting between AMT and Delta DV structs ([#3021])
51. Define and use Predicate TRUE/FALSE/NULL constants ([#3065])
52. Make the PlanBasedEngine fallback optional ([#3069])
53. Gate vendored protoc behind its own feature ([#3054])
54. Rename Load to DynamicScan and require file metadata ([#3024])
55. Refine agg definitions and sync engine impl ([#3081])
56. 3-arg Min/MaxNotNullBy ([#3082])
57. Define and implement SUM/COUNT aggregates ([#3083])
58. Initial predicate conversion ([#2971])
59. Typed Struct and StructPatch expression conversion ([#2972])
60. Convert MapToStruct expressions to DataFusion ([#2996])
61. Lower ParseJson to a kernel-delegating scalar UDF ([#3056])
62. Validate required fields for dv update ([#3026])

### 🐛 Bug Fixes

1. Change PlanBasedEngine FFI to not free fallback engine ([#2943])
2. Clarify schema JSON recursion limit errors ([#2940])
3. Bump parquet to 58.1 and preserve exact zero null counts ([#2952])
4. Stop tracing events from warning on metrics ([#2799])
5. Source checkpoint partition columns from physical schema ([#2976])
6. Interval table feature cleanup ([#2959])
7. Make generic errors more specific in snapshot creation ([#2987])
8. Reclassify MalformedJson error during schema parsing to Schema error ([#2999])
9. Normalize decimal scalar parsing failures to ParseError ([#2954])
10. Accept `timestampWithoutTimezone` feature alias for legacy tables ([#2842])
11. Include offending feature in InvalidProtocol feature-validation errors ([#3008])
12. Three plan/executor improvements ([#3029])
13. Correctly generate `extendedFileMetadata` for removeFile ([#3006])
14. Dv update respect shorten selection vector ([#3051])
15. Remove `interval-type-in-dev` feature flag ([#3041])
16. Truncate timestamp stats to milliseconds in JSON encoding ([#3073])
17. Dv resolution when multiple batches are produced ([#3077])
18. Block dataChange removeFile for appendOnly tables ([#3042])
19. Remove version from kernel in datafusion executor ([#3108])
20. Logical comparison for NULL instead of physical comparison ([#3085])
21. Read tables with orphaned columnMapping reader feature ([#3097])
22. Spurious delta acceptance failure due to network connection issues ([#3109])
23. Fix default-feature build (import CollectInto from crate::utils) ([#3123])

### 📚 Documentation

1. Document plan expression semantics for executor authors ([#3017])
2. Add crate metadata and READMEs for the UC crates ([#3061])
3. Explain why timestamp stats are floored, not rounded or ceiled ([#3090])
4. Explain why kernel fails on a dangling _last_checkpoint hint ([#3084])

### ⚡ Performance

1. Skip non-add checkpoint row groups during scans ([#2991])
2. Omit raw checkpoint stats when structured stats are compatible ([#2998])
3. Speed up the Miri CI job and widen its coverage ([#3035])

### 🚜 Refactor

1. Extract log_tail_from_commits helper in UC kernel client ([#2927])
2. Rename NullGuarded to Checkpoint data skipping creator ([#2960])
3. Extract StatColumns and emit prefixes from the checkpoint creator ([#2963])
4. Expose treemap to bool functions from internal api ([#2986])
5. Consolidate test engine wrappers behind DelegatingEngine ([#3031])
6. Extract unit test utils from `kernel/src/utils.rs` ([#3018])
7. Move plan construction to `Scan` ([#3039])

### 🧪 Testing

1. Strengthen scan metadata struct columns coverage ([#3053])

### ⚙️ Chores/CI

1. Split no-declarative-plans tests into a parallel job ([#3038])
2. Scaffold datafusion-executor crate ([#2928])
3. Version the UC crates independently at 0.1.0 ([#3062])
4. Use col! instead of column_expr! ([#3074])
5. Use col and col_name macros everywhere they make sense ([#3121])


[#2860]: https://github.com/delta-io/delta-kernel-rs/pull/2860
[#2923]: https://github.com/delta-io/delta-kernel-rs/pull/2923
[#2897]: https://github.com/delta-io/delta-kernel-rs/pull/2897
[#2924]: https://github.com/delta-io/delta-kernel-rs/pull/2924
[#2906]: https://github.com/delta-io/delta-kernel-rs/pull/2906
[#2909]: https://github.com/delta-io/delta-kernel-rs/pull/2909
[#2925]: https://github.com/delta-io/delta-kernel-rs/pull/2925
[#2769]: https://github.com/delta-io/delta-kernel-rs/pull/2769
[#2880]: https://github.com/delta-io/delta-kernel-rs/pull/2880
[#2926]: https://github.com/delta-io/delta-kernel-rs/pull/2926
[#2927]: https://github.com/delta-io/delta-kernel-rs/pull/2927
[#2934]: https://github.com/delta-io/delta-kernel-rs/pull/2934
[#2943]: https://github.com/delta-io/delta-kernel-rs/pull/2943
[#2883]: https://github.com/delta-io/delta-kernel-rs/pull/2883
[#2864]: https://github.com/delta-io/delta-kernel-rs/pull/2864
[#2922]: https://github.com/delta-io/delta-kernel-rs/pull/2922
[#2908]: https://github.com/delta-io/delta-kernel-rs/pull/2908
[#2915]: https://github.com/delta-io/delta-kernel-rs/pull/2915
[#2845]: https://github.com/delta-io/delta-kernel-rs/pull/2845
[#2940]: https://github.com/delta-io/delta-kernel-rs/pull/2940
[#2918]: https://github.com/delta-io/delta-kernel-rs/pull/2918
[#2952]: https://github.com/delta-io/delta-kernel-rs/pull/2952
[#2941]: https://github.com/delta-io/delta-kernel-rs/pull/2941
[#2874]: https://github.com/delta-io/delta-kernel-rs/pull/2874
[#2960]: https://github.com/delta-io/delta-kernel-rs/pull/2960
[#2963]: https://github.com/delta-io/delta-kernel-rs/pull/2963
[#2799]: https://github.com/delta-io/delta-kernel-rs/pull/2799
[#2962]: https://github.com/delta-io/delta-kernel-rs/pull/2962
[#2930]: https://github.com/delta-io/delta-kernel-rs/pull/2930
[#2803]: https://github.com/delta-io/delta-kernel-rs/pull/2803
[#2976]: https://github.com/delta-io/delta-kernel-rs/pull/2976
[#2959]: https://github.com/delta-io/delta-kernel-rs/pull/2959
[#2986]: https://github.com/delta-io/delta-kernel-rs/pull/2986
[#2932]: https://github.com/delta-io/delta-kernel-rs/pull/2932
[#2991]: https://github.com/delta-io/delta-kernel-rs/pull/2991
[#2988]: https://github.com/delta-io/delta-kernel-rs/pull/2988
[#2978]: https://github.com/delta-io/delta-kernel-rs/pull/2978
[#2933]: https://github.com/delta-io/delta-kernel-rs/pull/2933
[#2977]: https://github.com/delta-io/delta-kernel-rs/pull/2977
[#2937]: https://github.com/delta-io/delta-kernel-rs/pull/2937
[#2961]: https://github.com/delta-io/delta-kernel-rs/pull/2961
[#2987]: https://github.com/delta-io/delta-kernel-rs/pull/2987
[#2851]: https://github.com/delta-io/delta-kernel-rs/pull/2851
[#2856]: https://github.com/delta-io/delta-kernel-rs/pull/2856
[#2944]: https://github.com/delta-io/delta-kernel-rs/pull/2944
[#2999]: https://github.com/delta-io/delta-kernel-rs/pull/2999
[#2899]: https://github.com/delta-io/delta-kernel-rs/pull/2899
[#2931]: https://github.com/delta-io/delta-kernel-rs/pull/2931
[#2916]: https://github.com/delta-io/delta-kernel-rs/pull/2916
[#2954]: https://github.com/delta-io/delta-kernel-rs/pull/2954
[#2998]: https://github.com/delta-io/delta-kernel-rs/pull/2998
[#2842]: https://github.com/delta-io/delta-kernel-rs/pull/2842
[#2854]: https://github.com/delta-io/delta-kernel-rs/pull/2854
[#2903]: https://github.com/delta-io/delta-kernel-rs/pull/2903
[#2983]: https://github.com/delta-io/delta-kernel-rs/pull/2983
[#3008]: https://github.com/delta-io/delta-kernel-rs/pull/3008
[#2887]: https://github.com/delta-io/delta-kernel-rs/pull/2887
[#3022]: https://github.com/delta-io/delta-kernel-rs/pull/3022
[#3017]: https://github.com/delta-io/delta-kernel-rs/pull/3017
[#3029]: https://github.com/delta-io/delta-kernel-rs/pull/3029
[#2855]: https://github.com/delta-io/delta-kernel-rs/pull/2855
[#3023]: https://github.com/delta-io/delta-kernel-rs/pull/3023
[#2826]: https://github.com/delta-io/delta-kernel-rs/pull/2826
[#3006]: https://github.com/delta-io/delta-kernel-rs/pull/3006
[#3031]: https://github.com/delta-io/delta-kernel-rs/pull/3031
[#3038]: https://github.com/delta-io/delta-kernel-rs/pull/3038
[#3001]: https://github.com/delta-io/delta-kernel-rs/pull/3001
[#2928]: https://github.com/delta-io/delta-kernel-rs/pull/2928
[#2973]: https://github.com/delta-io/delta-kernel-rs/pull/2973
[#2929]: https://github.com/delta-io/delta-kernel-rs/pull/2929
[#2957]: https://github.com/delta-io/delta-kernel-rs/pull/2957
[#2939]: https://github.com/delta-io/delta-kernel-rs/pull/2939
[#2956]: https://github.com/delta-io/delta-kernel-rs/pull/2956
[#3010]: https://github.com/delta-io/delta-kernel-rs/pull/3010
[#3015]: https://github.com/delta-io/delta-kernel-rs/pull/3015
[#3018]: https://github.com/delta-io/delta-kernel-rs/pull/3018
[#3036]: https://github.com/delta-io/delta-kernel-rs/pull/3036
[#2958]: https://github.com/delta-io/delta-kernel-rs/pull/2958
[#3051]: https://github.com/delta-io/delta-kernel-rs/pull/3051
[#3033]: https://github.com/delta-io/delta-kernel-rs/pull/3033
[#3034]: https://github.com/delta-io/delta-kernel-rs/pull/3034
[#2573]: https://github.com/delta-io/delta-kernel-rs/pull/2573
[#3046]: https://github.com/delta-io/delta-kernel-rs/pull/3046
[#3041]: https://github.com/delta-io/delta-kernel-rs/pull/3041
[#3073]: https://github.com/delta-io/delta-kernel-rs/pull/3073
[#3061]: https://github.com/delta-io/delta-kernel-rs/pull/3061
[#3062]: https://github.com/delta-io/delta-kernel-rs/pull/3062
[#3021]: https://github.com/delta-io/delta-kernel-rs/pull/3021
[#3065]: https://github.com/delta-io/delta-kernel-rs/pull/3065
[#3069]: https://github.com/delta-io/delta-kernel-rs/pull/3069
[#3077]: https://github.com/delta-io/delta-kernel-rs/pull/3077
[#3054]: https://github.com/delta-io/delta-kernel-rs/pull/3054
[#3090]: https://github.com/delta-io/delta-kernel-rs/pull/3090
[#3024]: https://github.com/delta-io/delta-kernel-rs/pull/3024
[#3035]: https://github.com/delta-io/delta-kernel-rs/pull/3035
[#3039]: https://github.com/delta-io/delta-kernel-rs/pull/3039
[#3042]: https://github.com/delta-io/delta-kernel-rs/pull/3042
[#3086]: https://github.com/delta-io/delta-kernel-rs/pull/3086
[#3081]: https://github.com/delta-io/delta-kernel-rs/pull/3081
[#3084]: https://github.com/delta-io/delta-kernel-rs/pull/3084
[#3071]: https://github.com/delta-io/delta-kernel-rs/pull/3071
[#3082]: https://github.com/delta-io/delta-kernel-rs/pull/3082
[#3074]: https://github.com/delta-io/delta-kernel-rs/pull/3074
[#3083]: https://github.com/delta-io/delta-kernel-rs/pull/3083
[#2971]: https://github.com/delta-io/delta-kernel-rs/pull/2971
[#3108]: https://github.com/delta-io/delta-kernel-rs/pull/3108
[#3085]: https://github.com/delta-io/delta-kernel-rs/pull/3085
[#3097]: https://github.com/delta-io/delta-kernel-rs/pull/3097
[#3095]: https://github.com/delta-io/delta-kernel-rs/pull/3095
[#3101]: https://github.com/delta-io/delta-kernel-rs/pull/3101
[#2972]: https://github.com/delta-io/delta-kernel-rs/pull/2972
[#2996]: https://github.com/delta-io/delta-kernel-rs/pull/2996
[#3056]: https://github.com/delta-io/delta-kernel-rs/pull/3056
[#3026]: https://github.com/delta-io/delta-kernel-rs/pull/3026
[#3109]: https://github.com/delta-io/delta-kernel-rs/pull/3109
[#3053]: https://github.com/delta-io/delta-kernel-rs/pull/3053
[#3121]: https://github.com/delta-io/delta-kernel-rs/pull/3121
[#3123]: https://github.com/delta-io/delta-kernel-rs/pull/3123


## [v0.26.0](https://github.com/delta-io/delta-kernel-rs/tree/v0.26.0/) (2026-07-13)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.25.0...v0.26.0)


### 🏗️ Breaking changes

1. Read interval types in core kernel ([#2768])
   - `PrimitiveType` gains `IntervalYearMonth` / `IntervalDayTime` variants (with
     `DataType::INTERVAL_YEAR_MONTH` / `INTERVAL_DAY_TIME` constants). Add arms to any exhaustive
     match on `PrimitiveType` or `DataType`. Interval reads are not yet functional, so this is
     only a compile break.
2. Expose checkpoint writes via checkpoint_snapshot + FfiCheckpointSpec ([#2722])
   - FFI only. `checkpoint_snapshot` gains a `spec: Option<&FfiCheckpointSpec>` argument and
     returns `FfiCheckpointWriteResult` instead of `bool`. Pass `NULL` for the old auto-V1/V2
     behavior, switch on the result tag, and `free_snapshot` the handle it carries.
3. Carry scan sub-step latencies as nanoseconds ([#2850])
   - `ScanMetadataCompleted`'s `dedup_visitor_time_ms` / `predicate_eval_time_ms` become
     `Duration` fields `dedup_visitor_time` / `predicate_eval_time`; call `.as_millis()` for the
     old value. The FFI struct instead renames them to `*_time_ns` (nanoseconds).
4. Add arrow-59, drop arrow-57 ([#2847])
   - The `arrow-57` cargo feature is removed and `arrow-59` added; the default `arrow` feature now
     resolves to `arrow-59` (was `arrow-58`). Move any explicit `arrow-57` pin to `arrow-58` or
     `arrow-59`; transitive Arrow 59 changes may surface.
5. Added delete functionality to StorageHandler ([#2823])
   - The `StorageHandler` trait gains a required `fn delete(&self, path: &Url) -> DeltaResult<()>`
     (no default impl). Implement it on your storage handler.
6. Make default engine read I/O concurrency configurable ([#2813])
   - `DefaultParquetHandler::with_readahead` is removed; `with_buffer_size` / `with_batch_size`
     (both handlers) now take `NonZero<usize>`. Wrap existing size args in json handler with `NonZero::new`.
7. Improve the column_name! macro and friends ([#2891])
   - The internal re-exported proc macro `delta_kernel_derive::parse_column_name` is renamed to
     `column_name_segments`. Additionally, `column_name!` now requires at least one argument 
     and rejects empty path segments. Previously accepted empty/zero-segment invocations now 
     fail to compile. `column_name!` also gains multi-argument / string-constant support.

### 🚀 Features / new APIs

1. Accept millisecond-precision timestamps in arrow-to-kernel conversion ([#2805])
2. Expose the FFI function for CommitRange builder ([#2775])
3. Add java_package option to declarative-plan protos ([#2817])
4. Add column defaults struct ([#2797])
5. Allow maintenance properties during CREATE TABLE ([#2816])
6. Add without_row_transforms scan opt-out ([#2756])
7. Emit partitionValues_parsed via PartitionValuesOptions in scan output ([#2755])
8. Schema! macro for easier schema creation ([#2795])
9. Add with_correlation_id to create-table and alter-table builders ([#2834])
10. Add schema and transaction methods for column defaults ([#2808])
11. Add commit range iterator FFI bindings ([#2776])
12. Expose create-table data layout/partitioned write context via FFI ([#2774])
13. Parse the full v2Checkpoint object from _last_checkpoint ([#2777])
14. Support more cases for `snap.write_checksum` ([#2853])
15. Add checkpoint-shape resolution via PlanExecutor ([#2779])
16. Add generic REST/HTTP ObjectStore for the default engine ([#2661])
17. Add SQL predicate tokenizer for CHECK constraints ([#2882])
18. Expose if a snapshot is built as latest from intent level ([#2905])
19. Add proper declarative plan agg node ([#2790])
20. Conversion utilities for plan IR to proto bytes ([#2802])
21. Introduce fluent PlanBuilder to easily construct Plans ([#2772])
22. Simplify agg alias handling ([#2868])
23. Embed proto serialized schema inside of CParquetFooter ([#2865])
24. Add reader/writer features for AMT ([#2871])

### 🐛 Bug Fixes

1. Update use statements in default engine doc strings ([#2801])
2. Update snapshot builder info to not include fields ([#2807])
3. Accept LargeBinary and BinaryView for variant fields ([#2737])
4. Pair struct fields by name instead of by position ([#2822])
5. Parse empty-string partition values with spark cast semantics ([#2859])
6. Tolerate stale column mapping annotations when disabled ([#2886])
7. Rename IntoArray::into_array to avoid std name collision on Rust 1.97 ([#2901])

### 📚 Documentation

1. Minor test comment update ([#2838])
2. Add incremental scan user-guide page ([#2863])
3. Recommend TestTableBuilder for integration test setup ([#2873])

### 🚜 Refactor

1. Extract shared table-feature promotion helpers ([#2844])
2. Define and use FoldWithOption extension trait ([#2878])
3. Identify plan nodes by index, drop RefId and output ([#2829])

### 🧪 Testing

1. Add VersionTarget::AtTimestamp and IncrementalFrom to TestTableBuilder ([#2652])
2. Assert row_id is unique for row tracking enabled feature sets ([#2794])
3. Extend TableConfig with numIndexedCols and dataSkippingStatsColumns ([#2653])
4. Cover all-null file pruning across operators and log-replay sources ([#2830])
5. Verify all primitive values in parsed_stats test ([#2835])
6. Ensuring dv works with row tracking feature ([#2806])

### ⚙️ Chores/CI

1. Upgrade to strum-28 ([#2849])
2. Define XXX_FIELD to go with XXX_NAME ([#2870])


[#2790]: https://github.com/delta-io/delta-kernel-rs/pull/2790
[#2801]: https://github.com/delta-io/delta-kernel-rs/pull/2801
[#2807]: https://github.com/delta-io/delta-kernel-rs/pull/2807
[#2652]: https://github.com/delta-io/delta-kernel-rs/pull/2652
[#2794]: https://github.com/delta-io/delta-kernel-rs/pull/2794
[#2805]: https://github.com/delta-io/delta-kernel-rs/pull/2805
[#2802]: https://github.com/delta-io/delta-kernel-rs/pull/2802
[#2775]: https://github.com/delta-io/delta-kernel-rs/pull/2775
[#2768]: https://github.com/delta-io/delta-kernel-rs/pull/2768
[#2817]: https://github.com/delta-io/delta-kernel-rs/pull/2817
[#2797]: https://github.com/delta-io/delta-kernel-rs/pull/2797
[#2653]: https://github.com/delta-io/delta-kernel-rs/pull/2653
[#2816]: https://github.com/delta-io/delta-kernel-rs/pull/2816
[#2829]: https://github.com/delta-io/delta-kernel-rs/pull/2829
[#2830]: https://github.com/delta-io/delta-kernel-rs/pull/2830
[#2756]: https://github.com/delta-io/delta-kernel-rs/pull/2756
[#2755]: https://github.com/delta-io/delta-kernel-rs/pull/2755
[#2838]: https://github.com/delta-io/delta-kernel-rs/pull/2838
[#2795]: https://github.com/delta-io/delta-kernel-rs/pull/2795
[#2834]: https://github.com/delta-io/delta-kernel-rs/pull/2834
[#2808]: https://github.com/delta-io/delta-kernel-rs/pull/2808
[#2722]: https://github.com/delta-io/delta-kernel-rs/pull/2722
[#2849]: https://github.com/delta-io/delta-kernel-rs/pull/2849
[#2844]: https://github.com/delta-io/delta-kernel-rs/pull/2844
[#2835]: https://github.com/delta-io/delta-kernel-rs/pull/2835
[#2737]: https://github.com/delta-io/delta-kernel-rs/pull/2737
[#2850]: https://github.com/delta-io/delta-kernel-rs/pull/2850
[#2806]: https://github.com/delta-io/delta-kernel-rs/pull/2806
[#2847]: https://github.com/delta-io/delta-kernel-rs/pull/2847
[#2772]: https://github.com/delta-io/delta-kernel-rs/pull/2772
[#2776]: https://github.com/delta-io/delta-kernel-rs/pull/2776
[#2822]: https://github.com/delta-io/delta-kernel-rs/pull/2822
[#2813]: https://github.com/delta-io/delta-kernel-rs/pull/2813
[#2859]: https://github.com/delta-io/delta-kernel-rs/pull/2859
[#2823]: https://github.com/delta-io/delta-kernel-rs/pull/2823
[#2868]: https://github.com/delta-io/delta-kernel-rs/pull/2868
[#2870]: https://github.com/delta-io/delta-kernel-rs/pull/2870
[#2774]: https://github.com/delta-io/delta-kernel-rs/pull/2774
[#2865]: https://github.com/delta-io/delta-kernel-rs/pull/2865
[#2878]: https://github.com/delta-io/delta-kernel-rs/pull/2878
[#2777]: https://github.com/delta-io/delta-kernel-rs/pull/2777
[#2853]: https://github.com/delta-io/delta-kernel-rs/pull/2853
[#2863]: https://github.com/delta-io/delta-kernel-rs/pull/2863
[#2886]: https://github.com/delta-io/delta-kernel-rs/pull/2886
[#2901]: https://github.com/delta-io/delta-kernel-rs/pull/2901
[#2871]: https://github.com/delta-io/delta-kernel-rs/pull/2871
[#2779]: https://github.com/delta-io/delta-kernel-rs/pull/2779
[#2891]: https://github.com/delta-io/delta-kernel-rs/pull/2891
[#2661]: https://github.com/delta-io/delta-kernel-rs/pull/2661
[#2882]: https://github.com/delta-io/delta-kernel-rs/pull/2882
[#2873]: https://github.com/delta-io/delta-kernel-rs/pull/2873
[#2905]: https://github.com/delta-io/delta-kernel-rs/pull/2905


## [v0.25.0](https://github.com/delta-io/delta-kernel-rs/tree/v0.25.0/) (2026-06-17)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.24.0...v0.25.0)

> [!IMPORTANT]
> **The default engine now lives in its own `delta_kernel_default_engine` crate ([#2397]).**
> Update your `Cargo.toml`:
>
> ```toml
> # before (v0.24.0)
> delta_kernel = { version = "0.24.0", features = [/* any features you choose */] }
>
> # after (v0.25.0)
> delta_kernel = "0.25.0"
> delta_kernel_default_engine = { version = "0.25.0", features = [/* any features you choose */] }
> ```
>
> Update your `use` statements:
>
> ```rust
> // before (v0.24.0)
> use delta_kernel::engine::default::DefaultEngine;
> use delta_kernel::engine::default::executor::tokio::TokioBackgroundExecutor;
> use delta_kernel::engine::default::storage::store_from_url;
>
> // after (v0.25.0)
> use delta_kernel_default_engine::DefaultEngine;
> use delta_kernel_default_engine::executor::tokio::TokioBackgroundExecutor;
> use delta_kernel_default_engine::storage::store_from_url;
> ```


### 🏗️ Breaking changes
1. Support void primitive type in schema ([#1858])
   - Adds a `Void` variant to the `PrimitiveType` enum (and a `DataType::VOID` constant).
     Exhaustive matches on `PrimitiveType` must handle the new variant.
2. Add commit timestamp to the history_manager search result ([#2663])
   - `latest_version_as_of` and `first_version_after` now return a `CommitAt` instead of a
     bare `Version`.
3. Define and use CollectInto trait ([#2699])
   - `ColumnName::new`/`new_nested`, `Expression::column`, and `Predicate::column` now take
     `impl CollectInto<..>` instead of `impl IntoIterator<Item = A>`. Existing iterator
     arguments still work; turbofish-annotated calls must drop the explicit type parameter.
4. Use type constructors to avoid Box::new and DataType::from boilerplate ([#2700])
   - `ArrayType::new` now takes `element_type: impl Into<DataType>` instead of `DataType`.
     A bare `DataType` still works; callers relying on type inference may need an annotation.
5. Replace ScanBuilder stats setters with StatsOptions struct ([#2666])
   - `ScanBuilder::with_stats_columns` is removed; pass a `StatsOptions` value to
     `ScanBuilder::with_stats` instead.
6. Extract default engine into separate crate ([#2397])
   - The default engine moved to a new `delta_kernel_default_engine` crate. Replace
     `delta_kernel::engine::default::{DefaultEngine, executor::*}` imports with
     `delta_kernel_default_engine::*`.
7. Add failure metric events ([#2702])
   - `MetricEvent` variants were renamed and split into success/failure pairs:
     `LogSegmentLoaded` -> `LogSegmentLoad{Success,Failure}`,
     `ProtocolMetadataLoaded` -> `ProtocolMetadataLoad{Success,Failure}`,
     `SnapshotCompleted` -> `SnapshotBuild{Success,Failure}`, `CrcReadCompleted` ->
     `CrcRead{Success,Failure}`. Success variants' duration field is now `duration` (was
     `total_duration`).
8. History_manager: add get_earliest_recreatable version method ([#2675])
   - `LogHistoryError` gains a `NoRecreatableCommit { log_root: Url }` variant. Callers
     exhaustively matching `LogHistoryError` must add an arm for it (or `..`).
9. Add `Transaction::commit` metric events ([#2719])
   - `MetricEvent` gains `TransactionCommitSuccess` and `TransactionCommitFailure` variants.
     Exhaustive matches on `MetricEvent` must handle the new variants.
10. Introduce struct patch builder ([#2665])
    - The FFI `EngineExpressionVisitor` struct-patch callbacks changed: `visit_struct_patch_expr`
      now takes `prepended_field_list_id`, `field_patch_list_id`, and `appended_field_list_id`,
      and `visit_field_patch` takes `field_name` by value plus `insertion_expr_list_id`,
      `keep_input: bool`, and `optional: bool` (replacing `is_replace`). Engines implementing
      these callbacks must update their signatures.
11. Introduce schema struct patching ([#2672])
    - `StructType::with_field_{inserted_after,inserted_before,removed,replaced}` are removed;
      use `SchemaStructPatchBuilder` instead. `ExpressionStructPatchBuilder` methods are renamed
      (`with_dropped_field` -> `drop`, `with_replaced_field` -> `replace`,
      `with_inserted_field_after` -> `insert_after`, `with_prepended_field` -> `prepend`,
      `with_appended_field` -> `append`), and `Expression::struct_patch` is now fallible.
12. Checkpoint writer eagerly creates output schema ([#2726])
    - `Snapshot::create_checkpoint_writer` now takes an `engine: &dyn Engine` argument. Pass
      the engine you already used for checkpointing.
13. Improve plan execution FFI and error handling ([#2729])
    - Under the `declarative-plans` feature, the `CExecuteOpFn` FFI callback (and the plan-result
      iterator `next` callbacks) no longer return a `CPlanResultWrapper`; they take an `out`
      pointer to write the result into and return `()`. `CPlanResultWrapper`, `PlanResultCleanup`,
      and `engine_error_to_kernel` are removed.
14. Add recreatable-commit resolution to history manager ([#2714])
    - `latest_version_as_of` and `first_version_after` gain a fourth
      `resolved_commit_type: HistoryCommitType` argument. Pass `HistoryCommitType::Recreatable`
      to restrict results to loadable versions, or `HistoryCommitType::Published` to allow any
      version present in the log.
15. Add `table_type` to snapshot-load and scan metric events ([#2721])
    - The metric-event structs (`LogSegmentLoad*`, `ProtocolMetadataLoad*`, `SnapshotBuild*`,
      `TransactionCommit*`, `ScanMetadataCompleted`) gain a `table_type: TableType` field.
      Callers constructing or exhaustively matching these must account for the new field.
16. Add caller-supplied correlation id to operation metric events ([#2734])
    - Those same metric-event structs additionally gain a `correlation_id: Option<Arc<str>>`
      field, and `SnapshotLoadMetricContext` is no longer `Copy`. Callers constructing or
      exhaustively matching these events must account for the new field.
17. Strum-ify metric label enums (and fix missing dv metric) ([#2732])
    - `TransactionCommitSuccess` gains a `num_dv_updates: u64` field; callers constructing or
      exhaustively matching it must account for the new field. `ScanType` gains
      `EnumString`/`IntoStaticStr` (plus `Display`/`AsRefStr`, replacing its manual `Display`
      impl) and `CommitFailureReason` gains `IntoStaticStr`.

### 🚀 Features / new APIs

1. Add MeteredDeltaEngine wrapping engines for storage metrics ([#2623])
2. Support void primitive type in schema ([#1858])
3. Add col and lit expression builders ([#2684])
4. Added get_earliest_delta_file function ([#2582])
5. Add commit timestamp to the history_manager search result ([#2663])
6. Define and use CollectInto trait ([#2699])
7. Add basic plan IR behind declarative-plans feature ([#2613])
8. Replace ScanBuilder stats setters with StatsOptions struct ([#2666])
9. Introduce FFI types for plan execution ([#2680])
10. Add MeteredJsonHandler and MeteredParquetHandler ([#2694])
11. Use incremental CRC replay in Snapshot construction ([#2678])
12. Add FFI-backed PlanExecutor impl ([#2685])
13. Add failure metric events ([#2702])
14. Support incremental CRC reconstruction on snapshot `builder_from` API ([#2712])
15. Support local DAT corpus override for acceptance workloads ([#2705])
16. Add proto wire format for declarative-plans IR ([#2629])
17. History_manager: add get_earliest_recreatable version method ([#2675])
18. Add a public history_manager::get_earliest_commit ([#2713])
19. Add `Transaction::commit` metric events ([#2719])
20. Introduce struct patch builder ([#2665])
21. Introduce schema struct patching ([#2672])
22. Add recreatable-commit resolution to history manager ([#2714])
23. Add `table_type` to snapshot-load and scan metric events ([#2721])
24. Define and use a new projection struct patch ([#2730])
25. Add caller-supplied correlation id to operation metric events ([#2734])
26. Automatically insert partition columns when needed ([#2715])
27. Add internal kernel sql parser for literals ([#2670])
28. Add CommitRange for iterating Delta log actions across a commit range ([#2514])

### 🐛 Bug Fixes

1. Set stats.tightBound to false for DV updates ([#2681])
2. Specify selection-vector contracts at the engine boundary ([#2728])
3. Restore CRC-rooted P&M replay removed by #2678 ([#2741])
4. Strum-ify metric label enums (and fix missing dv metric) ([#2732])
5. Update benchmark ci to checkout merge head ([#2771])

### 📚 Documentation

1. Add issue for heap size estimation optimize ([#2758])

### ⚡ Performance

1. Incremental CRC speedup (1.4x speed, 2.15x memory) ([#2693])
2. Terminate log listing before paging through staged commits ([#2738])

### 🚜 Refactor

1. Recompute WriteState on demand instead of trying to memoize it ([#2682])
2. Update benchmarking ci to run on every push and update output format ([#2691])
3. Bridge Operation::QueryPlan onto the new IR ([#2637])
4. Extract default engine into separate crate ([#2397])
5. Update benchmark output format, update tables ([#2703])
6. Unify column mapping validations to `MakePhysical` ([#2599])
7. Project node takes a single expression instead of a list ([#2727])
8. Checkpoint writer eagerly creates output schema ([#2726])
9. Eagerly materialize the physical no-partition-schema ([#2743])
10. Add and use Schema::field_at and friends ([#2744])
11. Improve plan execution FFI and error handling ([#2729])
12. Extract workloads crate ([#2761])

### 🧪 Testing

1. Checkpoint should not contain tombstoned domain metadata ([#2365])
2. Add CRC support to TestTableBuilder via Snapshot::write_checksum ([#2522])
3. Parsed-stats integration test covering nested structs via table-builder ([#2649])
4. Addressed failing invalid-handle-code ([#2706])
5. Non-blocking invalid-handle-code in CI ([#2745])
6. Inject sparse nulls into table-builder data generation ([#2657])

### ⚙️ Chores/CI

1. Make title validator it run in merge queue ([#2688])
2. Expose column mapping metadata generators via internal_api ([#2671])
3. Use type constructors to avoid Box::new and DataType::from boilerplate ([#2700])
4. Fixup title and body validator actions for merge/workflow ([#2697])
5. Fix dupliate CI runs ([#2704])
6. Various improvements ([#2708])
7. Bump codecov-action to v7.0.0 to fix coverage uploads ([#2711])
8. Fix flaky metrics deadlock test ([#2716])
9. Make delta_kernel_default_engine publishable ([#2561])
10. *(deps)* Bump rustls-webpki from 0.103.10 to 0.103.13 ([#2735])
11. Run body validator on synchronize and reopened ([#2748])
12. Fail bench job on 15% regressions and tighten the bench comment ([#2742])


[#2688]: https://github.com/delta-io/delta-kernel-rs/pull/2688
[#2682]: https://github.com/delta-io/delta-kernel-rs/pull/2682
[#2693]: https://github.com/delta-io/delta-kernel-rs/pull/2693
[#2623]: https://github.com/delta-io/delta-kernel-rs/pull/2623
[#1858]: https://github.com/delta-io/delta-kernel-rs/pull/1858
[#2691]: https://github.com/delta-io/delta-kernel-rs/pull/2691
[#2365]: https://github.com/delta-io/delta-kernel-rs/pull/2365
[#2671]: https://github.com/delta-io/delta-kernel-rs/pull/2671
[#2684]: https://github.com/delta-io/delta-kernel-rs/pull/2684
[#2582]: https://github.com/delta-io/delta-kernel-rs/pull/2582
[#2663]: https://github.com/delta-io/delta-kernel-rs/pull/2663
[#2522]: https://github.com/delta-io/delta-kernel-rs/pull/2522
[#2699]: https://github.com/delta-io/delta-kernel-rs/pull/2699
[#2700]: https://github.com/delta-io/delta-kernel-rs/pull/2700
[#2697]: https://github.com/delta-io/delta-kernel-rs/pull/2697
[#2613]: https://github.com/delta-io/delta-kernel-rs/pull/2613
[#2666]: https://github.com/delta-io/delta-kernel-rs/pull/2666
[#2680]: https://github.com/delta-io/delta-kernel-rs/pull/2680
[#2694]: https://github.com/delta-io/delta-kernel-rs/pull/2694
[#2637]: https://github.com/delta-io/delta-kernel-rs/pull/2637
[#2704]: https://github.com/delta-io/delta-kernel-rs/pull/2704
[#2397]: https://github.com/delta-io/delta-kernel-rs/pull/2397
[#2681]: https://github.com/delta-io/delta-kernel-rs/pull/2681
[#2708]: https://github.com/delta-io/delta-kernel-rs/pull/2708
[#2711]: https://github.com/delta-io/delta-kernel-rs/pull/2711
[#2678]: https://github.com/delta-io/delta-kernel-rs/pull/2678
[#2649]: https://github.com/delta-io/delta-kernel-rs/pull/2649
[#2685]: https://github.com/delta-io/delta-kernel-rs/pull/2685
[#2702]: https://github.com/delta-io/delta-kernel-rs/pull/2702
[#2712]: https://github.com/delta-io/delta-kernel-rs/pull/2712
[#2716]: https://github.com/delta-io/delta-kernel-rs/pull/2716
[#2705]: https://github.com/delta-io/delta-kernel-rs/pull/2705
[#2629]: https://github.com/delta-io/delta-kernel-rs/pull/2629
[#2703]: https://github.com/delta-io/delta-kernel-rs/pull/2703
[#2675]: https://github.com/delta-io/delta-kernel-rs/pull/2675
[#2713]: https://github.com/delta-io/delta-kernel-rs/pull/2713
[#2719]: https://github.com/delta-io/delta-kernel-rs/pull/2719
[#2599]: https://github.com/delta-io/delta-kernel-rs/pull/2599
[#2665]: https://github.com/delta-io/delta-kernel-rs/pull/2665
[#2727]: https://github.com/delta-io/delta-kernel-rs/pull/2727
[#2728]: https://github.com/delta-io/delta-kernel-rs/pull/2728
[#2672]: https://github.com/delta-io/delta-kernel-rs/pull/2672
[#2726]: https://github.com/delta-io/delta-kernel-rs/pull/2726
[#2706]: https://github.com/delta-io/delta-kernel-rs/pull/2706
[#2741]: https://github.com/delta-io/delta-kernel-rs/pull/2741
[#2561]: https://github.com/delta-io/delta-kernel-rs/pull/2561
[#2735]: https://github.com/delta-io/delta-kernel-rs/pull/2735
[#2743]: https://github.com/delta-io/delta-kernel-rs/pull/2743
[#2744]: https://github.com/delta-io/delta-kernel-rs/pull/2744
[#2729]: https://github.com/delta-io/delta-kernel-rs/pull/2729
[#2714]: https://github.com/delta-io/delta-kernel-rs/pull/2714
[#2721]: https://github.com/delta-io/delta-kernel-rs/pull/2721
[#2730]: https://github.com/delta-io/delta-kernel-rs/pull/2730
[#2748]: https://github.com/delta-io/delta-kernel-rs/pull/2748
[#2738]: https://github.com/delta-io/delta-kernel-rs/pull/2738
[#2734]: https://github.com/delta-io/delta-kernel-rs/pull/2734
[#2742]: https://github.com/delta-io/delta-kernel-rs/pull/2742
[#2715]: https://github.com/delta-io/delta-kernel-rs/pull/2715
[#2761]: https://github.com/delta-io/delta-kernel-rs/pull/2761
[#2745]: https://github.com/delta-io/delta-kernel-rs/pull/2745
[#2670]: https://github.com/delta-io/delta-kernel-rs/pull/2670
[#2732]: https://github.com/delta-io/delta-kernel-rs/pull/2732
[#2657]: https://github.com/delta-io/delta-kernel-rs/pull/2657
[#2758]: https://github.com/delta-io/delta-kernel-rs/pull/2758
[#2514]: https://github.com/delta-io/delta-kernel-rs/pull/2514
[#2771]: https://github.com/delta-io/delta-kernel-rs/pull/2771


## [v0.24.0](https://github.com/delta-io/delta-kernel-rs/tree/v0.24.0/) (2026-05-29)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.23.0...v0.24.0)


### 🏗️ Breaking changes

1. Reorganize `metrics` module for better cohesion ([#2604])
   - `MetricEvent` variants are tuple variants wrapping a per-event struct (e.g.
     `MetricEvent::ScanMetadataCompleted(ScanMetadataCompleted { .. })`). Callers matching on
     `MetricEvent` must match the wrapped struct instead of inline named fields.
2. Add CRC read metrics via tracing instrumentation ([#2540])
   - Adds the `MetricEvent::CrcReadCompleted` event and a `has_latest_crc_file` field on
     `LogSegmentLoaded`. Exhaustive matches on `MetricEvent` must handle the new variant.
3. Add file size metrics for scans ([#2585])
   - `ScanMetadataCompleted` gains an `active_add_files_bytes: u64` field (total size of add
     files surviving log replay). Callers constructing or exhaustively matching it must account
     for the new field.
4. Re-add `nearest_timestamp` to `LogHistoryError` ([#2600])
   - The `LogHistoryError::TimestampOutOfRange` variant gains a `nearest_timestamp` field.
     Callers matching this variant with named fields must add `nearest_timestamp` (or `..`).
5. Rename `Plan` enum to `Operation` ([#2635])
   - Rename `Plan` to `Operation` at all call sites (exported from `delta_kernel::plans` under
     the `declarative-plans` feature). Variant names are unchanged.
6. Introduce `DomainMetadataState` typed enum ([#2567])
   - The `Crc` field `domain_metadata: Option<HashMap<..>>` becomes
     `domain_metadata_state: DomainMetadataState` (`Complete` / `Partial`). Affects consumers of
     the `crc` module, which is public only under the `test-utils` feature.
7. Introduce `SetTransactionState` typed enum ([#2570])
   - The `Crc` field `set_transactions: Option<HashMap<..>>` becomes
     `set_transaction_state: SetTransactionState` (`Complete` / `Partial`). Affects consumers of
     the `crc` module, which is public only under the `test-utils` feature.
8. Support `variantShredding` as a feature ([#2594])
   - Kernel now supports the `variantShredding` table feature (previously only
     `variantShredding-preview`). Tables enabling it are read and written instead of rejected as
     an unsupported feature.

### 🚀 Features / new APIs

1. *(ffi)* Expose transaction deletion vector updates ([#2495])
2. Allow fields with same physical name and different physical path ([#2576])
3. Enforce CRC ICT consistency on write ([#2584])
4. Support creating Delta tables with empty schema ([#2545])
5. Two tiny CRC refactors ([#2597])
6. Block read and blind-append on empty-schema Delta tables ([#2546])
7. Introduce PlanExecutor trait + basic plan IR ([#2590])
8. Reverse incremental CRC replay accumulator + visitor ([#2602])
9. Introduce PlanBasedEngine and a SyncPlanExecutor ([#2621])

### 🐛 Bug Fixes

1. Block removeFile for some row tracking table ([#2539])
2. Coerce field names during parquet field-id matching ([#2558])
3. Surface numRecords from struct-stats-only checkpoints via ScanFile.stats ([#2542])
4. Drop predicate refs to non-stats columns during rewrite ([#2575])

### 📚 Documentation

1. Update list_from doc ([#2581])
2. Minor user guide README update ([#2601])

### 🚜 Refactor

1. Move apply_schema out of arrow_expression ([#2580])
2. Create stat field name constants ([#2586])
3. Reshape CrcDelta, get it ready for incremental visitor and accumulator ([#2583])
4. CRC test infra / setup ([#2616])
5. Use DeltaResultIterator where possible ([#2622])
6. Rename ScopedDeltaResultIterator ([#2632])
7. Add snapshot/incremental.rs; snapshot section headers ([#2647])

### 🧪 Testing

1. Support nested structs in table-builder data generation ([#2648])


[#2567]: https://github.com/delta-io/delta-kernel-rs/pull/2567
[#2495]: https://github.com/delta-io/delta-kernel-rs/pull/2495
[#2539]: https://github.com/delta-io/delta-kernel-rs/pull/2539
[#2570]: https://github.com/delta-io/delta-kernel-rs/pull/2570
[#2558]: https://github.com/delta-io/delta-kernel-rs/pull/2558
[#2580]: https://github.com/delta-io/delta-kernel-rs/pull/2580
[#2581]: https://github.com/delta-io/delta-kernel-rs/pull/2581
[#2540]: https://github.com/delta-io/delta-kernel-rs/pull/2540
[#2542]: https://github.com/delta-io/delta-kernel-rs/pull/2542
[#2576]: https://github.com/delta-io/delta-kernel-rs/pull/2576
[#2584]: https://github.com/delta-io/delta-kernel-rs/pull/2584
[#2586]: https://github.com/delta-io/delta-kernel-rs/pull/2586
[#2583]: https://github.com/delta-io/delta-kernel-rs/pull/2583
[#2575]: https://github.com/delta-io/delta-kernel-rs/pull/2575
[#2545]: https://github.com/delta-io/delta-kernel-rs/pull/2545
[#2597]: https://github.com/delta-io/delta-kernel-rs/pull/2597
[#2546]: https://github.com/delta-io/delta-kernel-rs/pull/2546
[#2594]: https://github.com/delta-io/delta-kernel-rs/pull/2594
[#2601]: https://github.com/delta-io/delta-kernel-rs/pull/2601
[#2590]: https://github.com/delta-io/delta-kernel-rs/pull/2590
[#2585]: https://github.com/delta-io/delta-kernel-rs/pull/2585
[#2616]: https://github.com/delta-io/delta-kernel-rs/pull/2616
[#2622]: https://github.com/delta-io/delta-kernel-rs/pull/2622
[#2602]: https://github.com/delta-io/delta-kernel-rs/pull/2602
[#2621]: https://github.com/delta-io/delta-kernel-rs/pull/2621
[#2632]: https://github.com/delta-io/delta-kernel-rs/pull/2632
[#2635]: https://github.com/delta-io/delta-kernel-rs/pull/2635
[#2604]: https://github.com/delta-io/delta-kernel-rs/pull/2604
[#2600]: https://github.com/delta-io/delta-kernel-rs/pull/2600
[#2647]: https://github.com/delta-io/delta-kernel-rs/pull/2647
[#2648]: https://github.com/delta-io/delta-kernel-rs/pull/2648


## [v0.23.0](https://github.com/delta-io/delta-kernel-rs/tree/v0.23.0/) (2026-05-15)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.22.1...v0.23.0)


### 🏗️ Breaking changes

1. Add `delta.parquet.compression.codec` table property ([#2523])
   - Adds `parquet_compression_codec: Option<ParquetCompressionCodec>` field to
     `TableProperties`. Callers using exhaustive struct construction must add
     `parquet_compression_codec: None`. Parsing is case-insensitive and accepts `none` as an
     alias for `uncompressed`, matching the protocol.
2. Schema and expression transforms use generic carriers ([#2151])
   - `ExpressionTransform` and `SchemaTransform` traits now use a generic `Carrier<T>` type
     instead of being hard-wired to `Option<Cow<...>>`. Implementations must declare the new
     associated types -- use the `transform_output_type!` macro and pick a carrier that
     matches the transform's behavior (`Option<Cow>` for filtering, `Cow` for non-filtering,
     `()` for infallible visitors, `Result<(), ()>` for short-circuiting visitors,
     `DeltaResult<()>` for fallible validators, etc.). Existing transforms can usually be
     simplified once ported to the appropriate carrier.
### 🚀 Features / new APIs

1. Materialize partition values when `icebergCompatV3` enabled ([#2504])
2. Enforce and test non-null column invariant on writes ([#2483])
3. Block alter table when `icebergCompatV3` enabled ([#2505])
4. Write parquet id for nested items in map/array according to metadata ([#2508])
5. Validate `stats.numRecords` on writes for icebergCompatV3 tables ([#2512])
6. Expose LastCheckpointHint's path() under internal-api ([#2487])
7. Add with_operation in ffi ([#2532])
8. Support `icebergCompatV3` for create table ([#2517])
9. Support `icebergCompatV3`  ([#2518])
10. Respect randomizeFilePrefixes and randomPrefixLength in write_dir ([#2513])
11. Lazily create default executor in DefaultEngineBuilder ([#2536])
12. Expose CommittedTransaction with post-commit snapshot ([#2488])
13. Expose ffi accessors for column mapping write path ([#2509])
14. Preserve pre-existing column mapping metadata on writes ([#2500])
15. Add IncrementalScanBuilder (raw streaming) ([#2519])
16. Classify metadata-only re-adds on incremental scan ([#2520])

### 🐛 Bug Fixes

1. Optimize incremental snapshot updates on new checkpoint discovery ([#2351])
2. Handle `LargeStringArray` in `parse_json` ([#1938])
3. Accumulate warnings so reporter no longer has deadlock risk ([#2550])
4. Put correct msrv badge in readme ([#2556])
5. Share without_partition physical schema across TableConfiguration clones ([#2560])

### 📚 Documentation

1. Add kernel rust user guide ([#2479])

### 🚜 Refactor

1. Enhance SyncEngine with ObjectStore support ([#2396])
2. Cleanup `crc/mod.rs` ([#2559])
3. Introduce `FileStatsState` typed enum ([#2562])

### 🧪 Testing

1. Cover non-catalog-managed UC tables in read/write examples ([#2463])
2. Cover partitionValues_parsed in partitioned write tests ([#2467])
3. Fix flaky metrics tests caused by tracing callsite cache poisoning ([#2484])
4. Add multi-checkpoint support to TestTableBuilder ([#2284])
5. Consolidate some test lines + script to check ([#2348])
6. Add post-cleanup for TestTableBuilder ([#2543])
7. Add LastCheckpointHintState (Present/Missing/Stale) for TestTableBuilder ([#2521])

### ⚙️ Chores/CI

1. Clean full target before user-guide doc tests ([#2548])
2. Bump object_store 0.13.1 -> 0.13.2 ([#2366])
3. Bring changelog up to date for 0.22.1 ([#2554])
4. Disable rust-cache cache-bin to fix macOS runner ([#2566])
5. *(deps)* Bump openssl from 0.10.76 to 0.10.79 ([#2563])


[#2479]: https://github.com/delta-io/delta-kernel-rs/pull/2479
[#2151]: https://github.com/delta-io/delta-kernel-rs/pull/2151
[#2504]: https://github.com/delta-io/delta-kernel-rs/pull/2504
[#2483]: https://github.com/delta-io/delta-kernel-rs/pull/2483
[#2505]: https://github.com/delta-io/delta-kernel-rs/pull/2505
[#2508]: https://github.com/delta-io/delta-kernel-rs/pull/2508
[#2512]: https://github.com/delta-io/delta-kernel-rs/pull/2512
[#2463]: https://github.com/delta-io/delta-kernel-rs/pull/2463
[#2467]: https://github.com/delta-io/delta-kernel-rs/pull/2467
[#2484]: https://github.com/delta-io/delta-kernel-rs/pull/2484
[#2487]: https://github.com/delta-io/delta-kernel-rs/pull/2487
[#2351]: https://github.com/delta-io/delta-kernel-rs/pull/2351
[#2532]: https://github.com/delta-io/delta-kernel-rs/pull/2532
[#2517]: https://github.com/delta-io/delta-kernel-rs/pull/2517
[#2523]: https://github.com/delta-io/delta-kernel-rs/pull/2523
[#2518]: https://github.com/delta-io/delta-kernel-rs/pull/2518
[#2513]: https://github.com/delta-io/delta-kernel-rs/pull/2513
[#1938]: https://github.com/delta-io/delta-kernel-rs/pull/1938
[#2536]: https://github.com/delta-io/delta-kernel-rs/pull/2536
[#2284]: https://github.com/delta-io/delta-kernel-rs/pull/2284
[#2348]: https://github.com/delta-io/delta-kernel-rs/pull/2348
[#2488]: https://github.com/delta-io/delta-kernel-rs/pull/2488
[#2548]: https://github.com/delta-io/delta-kernel-rs/pull/2548
[#2509]: https://github.com/delta-io/delta-kernel-rs/pull/2509
[#2366]: https://github.com/delta-io/delta-kernel-rs/pull/2366
[#2550]: https://github.com/delta-io/delta-kernel-rs/pull/2550
[#2396]: https://github.com/delta-io/delta-kernel-rs/pull/2396
[#2554]: https://github.com/delta-io/delta-kernel-rs/pull/2554
[#2500]: https://github.com/delta-io/delta-kernel-rs/pull/2500
[#2556]: https://github.com/delta-io/delta-kernel-rs/pull/2556
[#2543]: https://github.com/delta-io/delta-kernel-rs/pull/2543
[#2566]: https://github.com/delta-io/delta-kernel-rs/pull/2566
[#2562]: https://github.com/delta-io/delta-kernel-rs/pull/2562
[#2519]: https://github.com/delta-io/delta-kernel-rs/pull/2519
[#2560]: https://github.com/delta-io/delta-kernel-rs/pull/2560
[#2520]: https://github.com/delta-io/delta-kernel-rs/pull/2520
[#2563]: https://github.com/delta-io/delta-kernel-rs/pull/2563
[#2559]: https://github.com/delta-io/delta-kernel-rs/pull/2559
[#2521]: https://github.com/delta-io/delta-kernel-rs/pull/2521


## [v0.22.1](https://github.com/delta-io/delta-kernel-rs/tree/v0.22.1/) (2026-01-20)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.22.0...v0.22.1)

### 🐛 Bug Fixes

1. fix: accumulate warnings so reporter no longer has deadlock risk. Previous the `warn!` in some
   reporter code could cause deadlocks. (#2550)

[#2550]: https://github.com/delta-io/delta-kernel-rs/pull/2550

## [v0.22.0](https://github.com/delta-io/delta-kernel-rs/tree/v0.22.0/) (2026-04-29)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.21.0...v0.22.0)


### 🏗️ Breaking changes

1. Add delta.parquet.format.version table property ([#2369])
   - Adds `parquet_format_version: Option<String>` field to `TableProperties`. Callers using
     exhaustive struct construction must add `parquet_format_version: None`.
2. Robust partitioned-write APIs ([#2356])
   - Replaces the old `WriteContext` API with partition-aware variants: use
     `txn.partitioned_write_context(partition_values)` or `txn.unpartitioned_write_context()`.
     Partition values are now passed as `Map<String, Scalar>` (kernel handles serialization per
     the Delta spec) instead of `Map<String, String>`.
     `DefaultParquetHandler::write_parquet_file` signature changed from
     `(path, data, partition_values, stats_columns)` to `(data, &WriteContext)`. See
     `kernel/tests/integration/write/partitioned.rs` and the updated
     `kernel/examples/write-table` for migration examples.
3. Add typed null literal support to FFI expression visitors ([#2375])
   - FFI `visit_expression_literal_null` and `visit_literal_null` now accept `type_tag` (plus
     `precision`/`scale` for decimal). FFI engines must provide type information when emitting
     null literals; see the new `NullTypeTag` enum for the contract.
4. Change get_create_table_builder to accept EngineSchema visitor ([#2378])
   - FFI `get_create_table_builder` now takes `&EngineSchema` instead of `Handle<SharedSchema>`.
     Engines must implement the visitor pattern (`visit_field_*` callbacks) to populate the
     schema, matching the existing `scan_builder_with_schema` pattern. See the
     `ffi/examples/create-table` example for a reference implementation.
5. Transform stats parsed for remove actions ([#2061])
   - Adds `fn has_field(&self, name: &ColumnName) -> bool` to the `EngineData` trait. Custom
     `EngineData` implementors must add this method.
6. Default to writing relative paths in `add.path` ([#2410])
   - Kernel now writes **relative** paths in `add.path` (e.g. `abc.parquet`) instead of absolute
     URLs (e.g. `s3://bucket/table/abc.parquet`), matching Delta Spark.
7. Add tests for histograms and expose stats and histogram ([#2373])
   - New public types `FileStats` and `FileSizeHistogram`, plus `Snapshot::get_or_load_file_stats`
     and `Snapshot::get_file_stats_if_loaded` accessors. Connectors can read CRC file-stats
     histogram data through these public APIs.
8. Separate read state from effective state in Transaction ([#2385])
   - Internal `Transaction` refactor: splits the held snapshot into
     `read_snapshot_opt: Option<SnapshotRef>` (pre-commit state) and
     `effective_table_config: TableConfiguration` (state this commit will produce).
9. Make scan_table_changes_next return *mut ArrowFFIData ([#2430])
   - The Ok variant of FFI `scan_table_changes_next`'s `ExternResult` is now a heap-allocated
     `*mut ArrowFFIData` instead of an inline `ArrowFFIData` value. FFI consumers must switch
     from value-style access (`res.ok`) to pointer-style and call the new `free_arrow_ffi_data`
     on non-null results.
10. Update `CheckpointWriter::finalize` to accept `LastCheckpointHintStats` ([#2400])
    - `CheckpointWriter::finalize` now takes a `LastCheckpointHintStats` struct instead of
      `(FileMeta, ActionReconciliationIteratorState)`. Construct the new struct to correctly
      populate `_last_checkpoint` (including `sizeInBytes` and `size`) for V2 checkpoints with
      sidecars.
11. Replace existing metrics reporting with tracing ([#1822])
    - `MetricsReporter` is no longer part of the `Engine` APIs. Instead you can register a
      reporter as a tracing layer. See `kernel/examples/inspect-table` for an example of how
      to migrate.
12. Add CheckpointRowGroupFilter for checkpoint data skipping ([#1893])
    - `ParquetStatsProvider::get_parquet_rowcount_stat` return type changed from `i64` to
      `Option<i64>`. Engines implementing `ParquetStatsProvider` must wrap their existing return
      in `Some(num_rows)`.

### 🚀 Features / new APIs

1. Add infrastructures for sidecar splitting support ([#2271])
2. Add `extract_primitive_scalar` utility for Arrow-to-Scalar conversion ([#2368])
3. `ParquetHandler` auto-creates the target directory if it does not exist ([#2287])
4. Add schema validation for CREATE TABLE ([#2309])
5. Add row tracking support for create table ([#2317])
6. *(tests)* Add read-path integration tests for row tracking ([#2316])
7. Add Arrow batch-mode scan metadata FFI ([#2395])
8. Reject non-null columns in CREATE TABLE unconditionally ([#2404])
9. Auto-enable invariants writer feature for non-null columns in CREATE TABLE ([#2418])
10. Add ffi examples for cdf, create-table, write-table ([#2431])
11. Add high level api for timestamp conversion ([#900])
12. Collect nullCount statistics for array, map, and variant columns ([#2442])
13. Add AlterTable framework with add_column support ([#2387])
14. Add set_nullable support for ALTER TABLE ([#2388])
15. Allow materializePartitionColumns feature signal in CREATE TABLE ([#2481])

### 🐛 Bug Fixes

1. Acceptance test framework should reject negative snapshot version ([#2364])
2. Exclude partition columns from write-path stats collection ([#2362])
3. Add BYTE/SHORT support to stats verifier and GetData trait ([#2382])
4. Support presigned DB URLs ([#2398])
5. Ensure doctests are run in GitHub Actions ([#2412])
6. Missing PR link in the v0.21.0 CHANGELOG ([#2428])
7. Drop partitionValues_parsed in build_remove_transform ([#2429])
8. URI-encode Hive partition path for partitioned writes ([#2424])
9. Propagate null bitmap in evaluate_map_to_struct ([#2419])
10. Correct inaccuracies in ffi examples ([#2432])
11. Restore the Snapshot::new internal API ([#2425])
12. Clear stale CRC file in LogSegment::try_new_with_checkpoint ([#2457])
13. Keep name-based validation for column expressions with struct ([#2440])
14. Reuse LazyCrc in checkpoint early-return during incremental update ([#2329])
15. Add deserialization alias for file histogram ([#2489])

### 📚 Documentation

1. Remove references to default-engine feature ([#2417])

### 🚜 Refactor

1. Extract prerequisite schema constructions for `CheckpointWriter` ([#2313])
2. Change inconsistent kernel modules to use mod convention ([#2408])
3. Enforce line width and import ordering with nightly rustfmt ([#2383])
4. Add more test setup utils for partitioned write tests ([#2422])
5. Move data file methods behind SupportsDataFiles trait ([#2386])

### 🧪 Testing

1. Add CountingReporter integration tests across different scenarios ([#2194])
2. Predicate parser on acceptance workload harness ([#2215])
3. Add partition support for TestTableBuilder ([#2321])
4. Add FeatureSet methods for table builder ([#2283])
5. Split write.rs into topic-focused files ([#2460])
6. Consolidate write tests into single [[test]] binary ([#2472])
7. Collapse integration tests into a single binary ([#2477])
8. Migrate a test to use the create table builder ([#2482])

### ⚙️ Chores/CI

1. Don't generate unused Arrow schema. ([#2107])
2. Validate ascii only in PR body via CI job ([#2405])
3. Skip invalid handle code tests for coverage ([#2414])
4. PathMode ([#2360], [#2410]) and `WriteContext::partition_group_key` ([#2392], [#2403]) were
   added and reverted within this release. No net user-visible change.


[#2369]: https://github.com/delta-io/delta-kernel-rs/pull/2369
[#2364]: https://github.com/delta-io/delta-kernel-rs/pull/2364
[#2271]: https://github.com/delta-io/delta-kernel-rs/pull/2271
[#2194]: https://github.com/delta-io/delta-kernel-rs/pull/2194
[#2368]: https://github.com/delta-io/delta-kernel-rs/pull/2368
[#2362]: https://github.com/delta-io/delta-kernel-rs/pull/2362
[#2356]: https://github.com/delta-io/delta-kernel-rs/pull/2356
[#2287]: https://github.com/delta-io/delta-kernel-rs/pull/2287
[#2215]: https://github.com/delta-io/delta-kernel-rs/pull/2215
[#2382]: https://github.com/delta-io/delta-kernel-rs/pull/2382
[#2375]: https://github.com/delta-io/delta-kernel-rs/pull/2375
[#2309]: https://github.com/delta-io/delta-kernel-rs/pull/2309
[#2392]: https://github.com/delta-io/delta-kernel-rs/pull/2392
[#2317]: https://github.com/delta-io/delta-kernel-rs/pull/2317
[#2378]: https://github.com/delta-io/delta-kernel-rs/pull/2378
[#2398]: https://github.com/delta-io/delta-kernel-rs/pull/2398
[#2316]: https://github.com/delta-io/delta-kernel-rs/pull/2316
[#2403]: https://github.com/delta-io/delta-kernel-rs/pull/2403
[#2107]: https://github.com/delta-io/delta-kernel-rs/pull/2107
[#2061]: https://github.com/delta-io/delta-kernel-rs/pull/2061
[#2395]: https://github.com/delta-io/delta-kernel-rs/pull/2395
[#2360]: https://github.com/delta-io/delta-kernel-rs/pull/2360
[#2373]: https://github.com/delta-io/delta-kernel-rs/pull/2373
[#2313]: https://github.com/delta-io/delta-kernel-rs/pull/2313
[#2408]: https://github.com/delta-io/delta-kernel-rs/pull/2408
[#2410]: https://github.com/delta-io/delta-kernel-rs/pull/2410
[#2383]: https://github.com/delta-io/delta-kernel-rs/pull/2383
[#2412]: https://github.com/delta-io/delta-kernel-rs/pull/2412
[#2405]: https://github.com/delta-io/delta-kernel-rs/pull/2405
[#2404]: https://github.com/delta-io/delta-kernel-rs/pull/2404
[#2414]: https://github.com/delta-io/delta-kernel-rs/pull/2414
[#2385]: https://github.com/delta-io/delta-kernel-rs/pull/2385
[#2422]: https://github.com/delta-io/delta-kernel-rs/pull/2422
[#2417]: https://github.com/delta-io/delta-kernel-rs/pull/2417
[#2428]: https://github.com/delta-io/delta-kernel-rs/pull/2428
[#2429]: https://github.com/delta-io/delta-kernel-rs/pull/2429
[#2321]: https://github.com/delta-io/delta-kernel-rs/pull/2321
[#2424]: https://github.com/delta-io/delta-kernel-rs/pull/2424
[#2418]: https://github.com/delta-io/delta-kernel-rs/pull/2418
[#2419]: https://github.com/delta-io/delta-kernel-rs/pull/2419
[#2432]: https://github.com/delta-io/delta-kernel-rs/pull/2432
[#2430]: https://github.com/delta-io/delta-kernel-rs/pull/2430
[#2400]: https://github.com/delta-io/delta-kernel-rs/pull/2400
[#2425]: https://github.com/delta-io/delta-kernel-rs/pull/2425
[#2431]: https://github.com/delta-io/delta-kernel-rs/pull/2431
[#1822]: https://github.com/delta-io/delta-kernel-rs/pull/1822
[#900]: https://github.com/delta-io/delta-kernel-rs/pull/900
[#2442]: https://github.com/delta-io/delta-kernel-rs/pull/2442
[#2386]: https://github.com/delta-io/delta-kernel-rs/pull/2386
[#2283]: https://github.com/delta-io/delta-kernel-rs/pull/2283
[#2457]: https://github.com/delta-io/delta-kernel-rs/pull/2457
[#1893]: https://github.com/delta-io/delta-kernel-rs/pull/1893
[#2440]: https://github.com/delta-io/delta-kernel-rs/pull/2440
[#2460]: https://github.com/delta-io/delta-kernel-rs/pull/2460
[#2387]: https://github.com/delta-io/delta-kernel-rs/pull/2387
[#2472]: https://github.com/delta-io/delta-kernel-rs/pull/2472
[#2388]: https://github.com/delta-io/delta-kernel-rs/pull/2388
[#2481]: https://github.com/delta-io/delta-kernel-rs/pull/2481
[#2477]: https://github.com/delta-io/delta-kernel-rs/pull/2477
[#2329]: https://github.com/delta-io/delta-kernel-rs/pull/2329
[#2482]: https://github.com/delta-io/delta-kernel-rs/pull/2482
[#2489]: https://github.com/delta-io/delta-kernel-rs/pull/2489


## [v0.21.0](https://github.com/delta-io/delta-kernel-rs/tree/v0.21.0/) (2026-04-10)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.20.0...v0.21.0)


### 🏗️ Breaking changes

1. Add partitioned variant to DataLayout enum ([#2145])
   - Adds `Partitioned` variant to `DataLayout` enum. Update match statements to handle the new variant.
2. Add create many API to engine ([#2070])
   - Adds `create_many` method to `ParquetHandler` trait. Implementors must add this method. See the trait rustdocs for details.
3. Rename uc-catalog and uc-client crates ([#2136])
   - `delta-kernel-uc-catalog` renamed to `delta-kernel-unity-catalog`. `delta-kernel-uc-client` renamed to `unity-catalog-delta-rest-client`. Update `Cargo.toml` dependencies accordingly.
4. Checksum and checkpoint APIs return updated Snapshot ([#2182])
   - `Snapshot::checkpoint()` and checksum APIs now return the updated `Snapshot`. Callers must handle the returned value.
5. Add P&M to CommitMetadata and enforce committer/table type matching ([#2250])
   - Enforces that committer type matches table type (catalog-managed vs path-based). Use appropriate committer for your table type.
6. Add UCCommitter validation for catalog-managed tables ([#2254])
   - `UCCommitter` now rejects commits to non-catalog-managed tables. Use `FileSystemCommitter` for path-based tables.
7. Refactor snapshot FFI to use builder pattern and enable snapshot reuse ([#2255])
   - FFI snapshot creation now uses builder pattern. Update FFI callers to use the new builder APIs.
8. Make tags and remove partition values allow null values in map ([#2281])
   - `tags` and `partitionValues` map values are now nullable. Update code that assumes non-null values.
9. Better naming style for column mapping related functions/variables ([#2290])
   - Renamed: `make_physical` to `to_physical_name`, `make_physical_struct` to `to_physical_schema`, `transform_struct_for_projection` to `projection_transform`. Update call sites.
10. Remove the catalog-managed feature flag ([#2310])
    - The `catalog-managed` feature flag is removed. Catalog-managed table support is now always available.
11. Update snapshot.checkpoint API to return a CheckpointResult ([#2314])
    - `Snapshot::checkpoint()` now returns `CheckpointResult` instead of `Snapshot`. Access the snapshot via `CheckpointResult::snapshot`.
12. Remove old non-builder snapshot FFI functions ([#2318])
    - Removed legacy FFI snapshot functions. Use the new builder-pattern FFI functions instead.
13. Support version 0 (table creation) commits in UCCommitter ([#2247])
    - Connectors using `UCCommitter` for table creation must now handle post-commit finalization via the UC create table API.
14. Pass computed ICT to CommitMetadata instead of wall-clock time ([#2319])
    - `CommitMetadata` now uses computed in-commit timestamp instead of wall-clock time. Callers relying on wall-clock timing should update accordingly.
15. Upgrade to arrow-58 and object_store-13, drop arrow-56 support ([#2116])
    - Minimum supported Arrow version is now arrow-57. Update your `Cargo.toml` if using `arrow-56` feature.
16. Crc File Histogram Read and Write Support ([#2235])
    - Adds `AddedHistogram` and `RemovedHistogram` fields to `FileStatsDelta` struct.
17. Add ScanMetadataCompleted metric event ([#2236])
    - Adds `ScanMetadataCompleted` variant to `MetricEvent` enum. Update metric reporters to handle the new variant.
18. Instrument JSON and Parquet handler reads with MetricsReporter ([#2169])
    - Adds `JsonReadCompleted` and `ParquetReadCompleted` variants to `MetricEvent` enum. Update metric reporters to handle new variants.
19. New transform helpers for unary and binary children ([#2150])
    - Removes public `CowExt` trait. Remove any usages of this trait.
20. New mod transforms for expression and schema transforms ([#2077])
    - Moves `SchemaTransform` and `ExpressionTransform` to new `transforms` module. Update import paths.
21. Introduce object_store compat shim ([#2111])
    - Renames `object_store` dependency to `object_store_12`. Update any direct references.
22. Consolidate domain metadata reads through Snapshot ([#2065])
    - Domain metadata reads now go through `Snapshot` methods. Update callers using old free functions.
23. Don't read or write arrow schema in parquet files ([#2025])
    - Parquet files no longer include arrow schema metadata. Code relying on this metadata must be updated.
24. Rename include_stats_columns to include_all_stats_columns ([#1996])
    - Renames `ScanBuilder::include_stats_columns()` to `ScanBuilder::include_all_stats_columns()`. Update call sites.

### 🚀 Features / new APIs

1. Add SQL -> Kernel predicate parser to benchmark framework ([#2099])
2. Add observability metrics for scan log replay ([#1866])
3. Filtered engine data visitor ([#1942])
4. Trigger benchmarking with comments ([#2089])
5. Unify data stats and partition values in DataSkippingFilter ([#1948])
6. Download benchmark workloads from DAT release ([#2163])
7. Add partitioned variant to DataLayout enum ([#2145])
8. Expose table_properties in FFI via visit_table_properties ([#2196])
9. Allow checkpoint stats properties in CREATE TABLE ([#2210])
10. Add crc file histogram initial struct and methods ([#2212])
11. BinaryPredicate evaluate expression with ArrowViewType. ([#2052])
12. Add acceptance workloads testing harness ([#2092])
13. Enable DeletionVectors table feature in CREATE TABLE ([#2245])
14. Checksum and checkpoint APIs return updated Snapshot ([#2182])
15. Adding ScanBuilder FFI functions for Scans ([#2237])
16. Add CountingReporter and fix metrics forwarding ([#2166])
17. Instrument JSON and Parquet handler reads with MetricsReporter ([#2169])
18. Wire CountingReporter into workload benchmarks ([#2171])
19. Add create many API to engine ([#2070])
20. Add ScanMetadataCompleted metric event ([#2236])
21. Allow AppendOnly, ChangeDataFeed, and TypeWidening in CREATE TABLE ([#2279])
22. Support max timestamp stats for data skipping ([#2249])
23. Add list with backward checkpoint scan ([#2174])
24. Add Snapshot::get_timestamp ([#2266])
25. Make tags  and remove partition values allow null values in map ([#2281])
26. Support UC credential vending and S3 benchmarks ([#2109])
27. Add catalogManaged to allowed features in CREATE TABLE ([#2293])
28. Add catalog-managed table creation utilities ([#2203])
29. Support version 0 (table creation) commits in UCCommitter ([#2247])
30. Update snapshot.checkpoint API to return a CheckpointResult ([#2314])
31. Cached checkpoint output schema ([#2270])
32. Refactor snapshot FFI to use builder pattern and enable snapshot reuse ([#2255])
33. Add P&M to CommitMetadata and enforce committer/table type matching ([#2250])
34. Add UCCommitter validation for catalog-managed tables ([#2254])
35. Crc File Histogram Read and Write Support ([#2235])
36. Add FFI function to expose snapshot's timestamp ([#2274])
37. Add FFI create table DDL functions ([#2296])
38. Add FFI remove files DML functions ([#2297])
39. Expose Protocol and Metadata as opaque FFI handle types ([#2260])
40. Add FFI bindings for domain metadata write operations ([#2327])

### 🐛 Bug Fixes

1. Treat null literal as unknown in meta-predicate evaluation ([#2097])
2. Update TokioBackgroundExecutor to join thread instead of detaching ([#2126])
3. Use thread pools and multi-thread tokio executor in read metadata benchmark runner ([#2044])
4. Emit null stats for all-null columns instead of omitting them ([#2187])
5. Allow Date/Timestamp casting for stats_parsed compatibility ([#2074])
6. Filter evaluator input schema ([#2195])
7. SnapshotCompleted.total_duration now includes log segment loading ([#2183])
8. Avoid creating empty stats schemas ([#2199])
9. Prevent dual TLS crypto backends from reqwest default features ([#2178])
10. Vendor and pin homebrew actions ([#2243])
11. Validate min_reader/writer_version are at least 1 ([#2202])
12. Preserve loaded LazyCrc during incremental snapshot updates ([#2211])
13. Detect stats_parsed in multi-part V1 checkpoints ([#2214])
14. Downgrade per-batch data skipping log from info to debug ([#2219])
15. Unknown table features in feature list are "supported" ([#2159])
16. Remove debug_assert_eq before require in scan evaluator row count checks ([#2262])
17. Adopt checkpoint written later for same-version snapshot refresh ([#2143])
18. Return error when parquet handler returns empty data for scan files ([#2261])
19. Refactor benchmarking workflow to not require criterion compare action ([#2264])
20. Skip name-based validation for struct columns in expression evaluator ([#2160])
21. Handle missing leaf columns in nested struct during parquet projection ([#2170])
22. Pass computed ICT to CommitMetadata instead of wall-clock time ([#2319])
23. Detect and handle empty (0-byte) log files during listing ([#2336])

### 📚 Documentation

1. Update claude readme to include github actions safety note ([#2190])
2. Add line width and comment divider style rules to CLAUDE.md ([#2277])
3. Add documentation for current tags ([#2234])
4. Document benchmarking in CI accuracy ([#2302])

### ⚡ Performance

1. Pre-size dedup HashSet in ScanLogReplayProcessor ([#2186])
2. Pre-size HashMap in ArrowEngineData::visit_rows ([#2185])
3. Remove dead schema conversions in expression evaluators ([#2184])

### 🚜 Refactor

1. Finalized benchmark table names and added new tables ([#2072])
2. New transform helpers for unary and binary children ([#2150])
3. Remove legacy row-level partition filter path ([#2158])
4. Restructured list log files function ([#2173])
5. Consolidate and add testing for set transaction expiration ([#2176])
6. Rename uc-catalog and uc-client crates ([#2136])
7. Better naming style for column mapping related functions/variables ([#2290])
8. Centralize computation for physical schema without partition columns ([#2142])
9. Consolidate FFI test setup helpers into ffi_test_utils ([#2307])
10. *(action_reconciliation)* Combine getter index and field name constants ([#1717]) ([#1774])
11. Extract shared stat helpers from RowGroupFilter ([#2324])
12. Extract WriteContext to its own file ([#2349])

### ⚙️ Chores/CI

1. Clean up arrow deps in cargo files ([#2115])
2. Commit Cargo.lock and enforce --locked in all CI workflows ([#2240])
3. Harden pr-title-validator a bit ([#2246])
4. Renable semver ([#2248])
5. Attempt fixup of semver-label job ([#2253])
6. Use artifacts for semver label ([#2258])
7. Remove old non-builder snapshot FFI functions ([#2318])
8. Remove the catalog-managed feature flag ([#2310])
9. Upgrade to arrow-58 and object_store-13, drop arrow-56 support ([#2116])

### Other

[#2097]: https://github.com/delta-io/delta-kernel-rs/pull/2097
[#2099]: https://github.com/delta-io/delta-kernel-rs/pull/2099
[#2126]: https://github.com/delta-io/delta-kernel-rs/pull/2126
[#2115]: https://github.com/delta-io/delta-kernel-rs/pull/2115
[#1866]: https://github.com/delta-io/delta-kernel-rs/pull/1866
[#2044]: https://github.com/delta-io/delta-kernel-rs/pull/2044
[#1942]: https://github.com/delta-io/delta-kernel-rs/pull/1942
[#2072]: https://github.com/delta-io/delta-kernel-rs/pull/2072
[#2089]: https://github.com/delta-io/delta-kernel-rs/pull/2089
[#2187]: https://github.com/delta-io/delta-kernel-rs/pull/2187
[#2190]: https://github.com/delta-io/delta-kernel-rs/pull/2190
[#1948]: https://github.com/delta-io/delta-kernel-rs/pull/1948
[#2150]: https://github.com/delta-io/delta-kernel-rs/pull/2150
[#2074]: https://github.com/delta-io/delta-kernel-rs/pull/2074
[#2195]: https://github.com/delta-io/delta-kernel-rs/pull/2195
[#2158]: https://github.com/delta-io/delta-kernel-rs/pull/2158
[#2186]: https://github.com/delta-io/delta-kernel-rs/pull/2186
[#2185]: https://github.com/delta-io/delta-kernel-rs/pull/2185
[#2173]: https://github.com/delta-io/delta-kernel-rs/pull/2173
[#2163]: https://github.com/delta-io/delta-kernel-rs/pull/2163
[#2145]: https://github.com/delta-io/delta-kernel-rs/pull/2145
[#2184]: https://github.com/delta-io/delta-kernel-rs/pull/2184
[#2183]: https://github.com/delta-io/delta-kernel-rs/pull/2183
[#2199]: https://github.com/delta-io/delta-kernel-rs/pull/2199
[#2196]: https://github.com/delta-io/delta-kernel-rs/pull/2196
[#2210]: https://github.com/delta-io/delta-kernel-rs/pull/2210
[#2178]: https://github.com/delta-io/delta-kernel-rs/pull/2178
[#2240]: https://github.com/delta-io/delta-kernel-rs/pull/2240
[#2243]: https://github.com/delta-io/delta-kernel-rs/pull/2243
[#2202]: https://github.com/delta-io/delta-kernel-rs/pull/2202
[#2211]: https://github.com/delta-io/delta-kernel-rs/pull/2211
[#2214]: https://github.com/delta-io/delta-kernel-rs/pull/2214
[#2246]: https://github.com/delta-io/delta-kernel-rs/pull/2246
[#2219]: https://github.com/delta-io/delta-kernel-rs/pull/2219
[#2212]: https://github.com/delta-io/delta-kernel-rs/pull/2212
[#2176]: https://github.com/delta-io/delta-kernel-rs/pull/2176
[#2159]: https://github.com/delta-io/delta-kernel-rs/pull/2159
[#2248]: https://github.com/delta-io/delta-kernel-rs/pull/2248
[#2253]: https://github.com/delta-io/delta-kernel-rs/pull/2253
[#2052]: https://github.com/delta-io/delta-kernel-rs/pull/2052
[#2092]: https://github.com/delta-io/delta-kernel-rs/pull/2092
[#2258]: https://github.com/delta-io/delta-kernel-rs/pull/2258
[#2136]: https://github.com/delta-io/delta-kernel-rs/pull/2136
[#2245]: https://github.com/delta-io/delta-kernel-rs/pull/2245
[#2182]: https://github.com/delta-io/delta-kernel-rs/pull/2182
[#2262]: https://github.com/delta-io/delta-kernel-rs/pull/2262
[#2237]: https://github.com/delta-io/delta-kernel-rs/pull/2237
[#2166]: https://github.com/delta-io/delta-kernel-rs/pull/2166
[#2169]: https://github.com/delta-io/delta-kernel-rs/pull/2169
[#2171]: https://github.com/delta-io/delta-kernel-rs/pull/2171
[#2143]: https://github.com/delta-io/delta-kernel-rs/pull/2143
[#2070]: https://github.com/delta-io/delta-kernel-rs/pull/2070
[#2261]: https://github.com/delta-io/delta-kernel-rs/pull/2261
[#2277]: https://github.com/delta-io/delta-kernel-rs/pull/2277
[#2236]: https://github.com/delta-io/delta-kernel-rs/pull/2236
[#2279]: https://github.com/delta-io/delta-kernel-rs/pull/2279
[#2249]: https://github.com/delta-io/delta-kernel-rs/pull/2249
[#2290]: https://github.com/delta-io/delta-kernel-rs/pull/2290
[#2174]: https://github.com/delta-io/delta-kernel-rs/pull/2174
[#2264]: https://github.com/delta-io/delta-kernel-rs/pull/2264
[#2234]: https://github.com/delta-io/delta-kernel-rs/pull/2234
[#2302]: https://github.com/delta-io/delta-kernel-rs/pull/2302
[#2142]: https://github.com/delta-io/delta-kernel-rs/pull/2142
[#2266]: https://github.com/delta-io/delta-kernel-rs/pull/2266
[#2281]: https://github.com/delta-io/delta-kernel-rs/pull/2281
[#2109]: https://github.com/delta-io/delta-kernel-rs/pull/2109
[#2293]: https://github.com/delta-io/delta-kernel-rs/pull/2293
[#2203]: https://github.com/delta-io/delta-kernel-rs/pull/2203
[#2247]: https://github.com/delta-io/delta-kernel-rs/pull/2247
[#2160]: https://github.com/delta-io/delta-kernel-rs/pull/2160
[#2314]: https://github.com/delta-io/delta-kernel-rs/pull/2314
[#2270]: https://github.com/delta-io/delta-kernel-rs/pull/2270
[#2255]: https://github.com/delta-io/delta-kernel-rs/pull/2255
[#2250]: https://github.com/delta-io/delta-kernel-rs/pull/2250
[#2254]: https://github.com/delta-io/delta-kernel-rs/pull/2254
[#2307]: https://github.com/delta-io/delta-kernel-rs/pull/2307
[#2170]: https://github.com/delta-io/delta-kernel-rs/pull/2170
[#2235]: https://github.com/delta-io/delta-kernel-rs/pull/2235
[#2274]: https://github.com/delta-io/delta-kernel-rs/pull/2274
[#1774]: https://github.com/delta-io/delta-kernel-rs/pull/1774
[#2296]: https://github.com/delta-io/delta-kernel-rs/pull/2296
[#2318]: https://github.com/delta-io/delta-kernel-rs/pull/2318
[#2310]: https://github.com/delta-io/delta-kernel-rs/pull/2310
[#2297]: https://github.com/delta-io/delta-kernel-rs/pull/2297
[#2324]: https://github.com/delta-io/delta-kernel-rs/pull/2324
[#2260]: https://github.com/delta-io/delta-kernel-rs/pull/2260
[#2327]: https://github.com/delta-io/delta-kernel-rs/pull/2327
[#2319]: https://github.com/delta-io/delta-kernel-rs/pull/2319
[#2116]: https://github.com/delta-io/delta-kernel-rs/pull/2116
[#2349]: https://github.com/delta-io/delta-kernel-rs/pull/2349
[#2336]: https://github.com/delta-io/delta-kernel-rs/pull/2336
[#2077]: https://github.com/delta-io/delta-kernel-rs/pull/2077                                                                                               
[#2111]: https://github.com/delta-io/delta-kernel-rs/pull/2111                                                                                                 
[#2065]: https://github.com/delta-io/delta-kernel-rs/pull/2065                                                                                               
[#2025]: https://github.com/delta-io/delta-kernel-rs/pull/2025                                                                                               
[#1996]: https://github.com/delta-io/delta-kernel-rs/pull/1996
[#1717]: https://github.com/delta-io/delta-kernel-rs/pull/1717
[#1922]: https://github.com/delta-io/delta-kernel-rs/pull/1922

## [v0.20.0](https://github.com/delta-io/delta-kernel-rs/tree/v0.20.0/) (2026-02-26)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.19.2...v0.20.0)

### 🏗️ Breaking changes
1. Remove `DefaultEngine::new` ([#1583])
   - Use `DefaultEngineBuilder` instead like: `DefaultEngineBuilder::new(store).build()`
2. Add ParseJson expression  ([#1586])
   - Implementors of the ExpressionHandler trait now need to handle this expression
3. Change CommitResponse::Committed to return a FileMeta ([#1599])
   - Committer implementations must now return a FileMeta of the written file after each commit, instead of only returning the committed version
4. Add stats_columns to ParquetHandler ([#1668])
    - Add stat_columns to `write_parquet_file` engine implementation, which specifies the columns to collect Delta stats on
5. Add StatisticsCollector core with numRecords ([#1662])
    - Renames `_stat_columns` above to `stat_columns`
6. Return updated Snapshot from `Snapshot::publish` ([#1694])
    - Snapshot::publish now takes self: Arc<Self> and returns DeltaResult<SnapshotRef> instead of ()
7. Pass engine to Snapshot::transaction() for domain metadata access ([#1707])
    - Snapshot::transaction() now requires an engine: &dyn Engine parameter to read domain metadata
8. Add tracing instrumentation to transaction and snapshot operations ([#1772])
    - snapshot and transaction have both stopped implementing auto traits UnwindSafe and RefUnwindSafe due to storing new instrumentation span fields
9. Use physical stats column names in `WriteContext` ([#1836])
    - `WriteContext.stats_columns` now uses _physical_ column names per column mapping. Ref: https://github.com/delta-io/delta/blob/master/PROTOCOL.md#column-mapping
10. Generate `physical_schema` in `WriteContext` w.r.t column mapping and `materializePartitionColumns` ([#1837])
    - `WriteContext.physical_schema` now respects column mapping, and retains partition columns when `materializePartitionColumns` is enabled. Ref: https://github.com/delta-io/delta/blob/master/PROTOCOL.md#column-mapping
11. Fix get_app_id_version to take &self ([#1770])
    - If you are calling `get_app_id` pass a reference to the `Snapshot` not `Arc<Snapshot>`
12. Add ability to  'enter' the runtime to the default engine ([#1847])
    - Implementors of the `TaskExecutor` trait now need to support this

### 🚀 Features / new APIs
1. Add doctests for `IntoEngineData` derive macro ([#1580])
2. Create `DefaultEngineBuilder` to build `DefaultEngine` ([#1582])
3. Implement `Scalar::From<HashMap<K, V>>` ([#1541])
4. Add `logSegment.new_with_commit_appended` API ([#1602])
5. `snapshot.new_post_commit` ([#1604])
   - Creates a new Snapshot reflecting a just-committed transaction without re-reading the log
6. Enable Arrow to convert nullable StructArray to RecordBatch ([#1635])
7. Add `snapshot.checkpoint()` for all-in-one checkpointing ([#1600])
8. Add a tracing statement to print table configuration for each version ([#1634])
9. Add CheckpointDeduplicator for checkpoint phase of distributed log replay ([#1538])
10. Add CreateTable API with simplified single-stage flow ([#1629])
11. Add with_table_properties method to CreateTableTransactionBuilder ([#1649])
12. Add post-commit Snapshot to txn ([#1633])
13. Add CDF tracing for Phase 1 of Change Data feed ([#1654])
14. Make Sequential phase schema only contain add and remove actions ([#1679])
15. Add executor for distributed log replay  ([#1539])
16. Transaction stats API ([#1658])
17. `Snapshot::publish` API with e2e in-memory UC test ([#1628])
18. Expose a `Snapshot::get_domain_metadata_internal` API, guarded by `internal-api` feature flag ([#1692])
19. Add nullCount support to StatisticsCollector ([#1663])
20. Add minValues and maxValues support to StatisticsCollector ([#1664])
21. Enable NullCount collection for complex data types ([#1706])
22. Implement schema diffing for flat schemas (2/5]) ([#1478])
23. Add API on Scan to perform 2-phase log replay  ([#1547])
24. Enable distributed log replay serde serialization for serializable scan state ([#1549])
25. Add InCommitTimestamp support to ChangeDataFeed ([#1670])
26. Add include_stats_columns API and output_stats_schema field ([#1728])
27. Add write support for clustered tables behind feature flag ([#1704])
28. Add snapshot load instrumentation ([#1750])
29. Create table builder and domain metadata handling ([#1762])
30. Add crc module with schema, visitor, reader, and lazy loader ([#1780])
31. Add clustering support for CREATE TABLE ([#1763])
32. Support owned runtime in `TokioMultiThreadExecutor` ([#1719])
33. *(transaction)* Support blind append commit metadata ([#1783])
    - Adds `set_is_blind_append()` API to `Transaction`, includes `isBlindAppend` in generated `CommitInfo`, and validates blind-append semantics (add-only, no removals/DV updates, `dataChange` must be true) before commit.
34. Add stats transform module for checkpoint stats population ([#1646])
35. Refactor data skipping to use stats_parsed directly ([#1715])
36. Support using stats_columns and predicate together in scans ([#1691])
38. Support creation of `DefaultEngine` with `TokioMultiThreadExecutor` in FFI ([#1755])
39. Add column mapping support for CREATE TABLE ([#1764])
40. Write parsed stats in checkpoints ([#1643])
41. Implement ReadConfig for Benchmark Framework ([#1758])
42. Implement TableInfo Deserialization for Benchmark Framework ([#1759])
43. Implement Read Spec Deserialization for Benchmark Framework ([#1760])
44. Allow visitors to visit REE Arrow columns. ([#1829])
45. *(committer)* Add tracing instrumentation to FileSystemCommitter::commit ([#1811])
46. Try and cache brew packages to speed up CI ([#1909])
47. Extend GetData with float, double, date, timestamp, decimal types ([#1901])
48. Define and use constants for protocol (3,7]) ([#1917])
49. Generate transform in `WriteContext` w.r.t column mapping ([#1862])
50. Support v2 checkpoints in create_table API ([#1864])
51. Expand add files schema to include all stats fields ([#1748])
52. Support write with both partition columns and column mapping in `DefaultEngine` ([#1870])
53. Feat: support scanning for multiple specific domains in domain metadata replay ([#1881])
    - Allows callers to request multiple domain names in a single metadata replay pass, with early termination once all requested domains are found. Includes optimized skip of domain metadata fields when a domain has already been seen in a newer commit.
54. Allow ffi for uc_catalog stuff ([#1711])
55. Support column mapping on writes ([#1863])
56. Coerce parquet read nullability to match table schema ([#1903])
57. Relax clustering column constraints to align with Delta protocol ([#1913])
58. Auto-enable variantType feature during CREATE TABLE ([#1922]) ([#1949])
59. Add type validation for `evaluate_expression` ([#1575])
60. Use ReaderBuilder::with_coerce_primitive when parsing JSON ([#1651])
61. Allow to change tracing level and callback more than once ([#1111])
62. Simplify checkpoint-table with Snapshot::checkpoint ([#1813])
63. Add size metadata to the CdfScanFile ([#1935])
64. Add deletion vector APIs to transaction ([#1430])
65. Include max known published commit version inside of `LogSegment` ([#1587])
66. Use CRC for In-Commit-Timestamp reading ([#1806])
67. Refactor `ListedLogFiles::try_new` to be more extensible and with default values by using builder pattern ([#1585])
68. Implement the read metadata workload runner ([#1919])
69. Provide expected stats schema ([#1592])
70. Add checkpoint schema discovery for stats_parsed detection ([#1550])
71. Add function to check if schema supports parsed stats ([#1573])
72. Read parsed-stats from checkpoint ([#1638])
73. feat: add get clustering columns in transactions ([#1693])
74. Change expected_stats_schema to return logical schema + physical schema ([#1749])
75. Add support for outputting parsed file statistics to scan batches ([#1720])
76. Checkpoint and sidecar row group skipping via stats_parsed ([#1853])
77. Add serialization/deserialization support for Predicates and Expressions ([#1543])
78. Distributed Log Replay serialization/deserialization ([#1503])
79. Introduce Deduplicator trait to unify mutable and immutable deduplication ([#1537])
80. Add ffi api to perform a checkpoint ([#1619])

### 🐛 Bug Fixes

1. Make parquet read actually use the executor ([#1596])
2. Deadlock for `TokioMultiThreadExecutor` ([#1606])
3. Remove `breaking-change` tag after semver passes ([#1621])
4. Enable arrow conversion from Int96 ([#1653])
5. Preserve null bitmap in nested transform expressions ([#1645])
6. Include domain metadata in checkpoints ([#1718])
- Domain metadata was not being written to checkpoint files, causing it to be lost after checkpoints
7. Propagate struct-level nulls when computing nested column stats ([#1745])
8. Express One Zone URLs do not support lexicographical ordering ([#1753])
9. Preserve non-commit files (CRC, checkpoints, compactions) at log tail versions ([#1817])
    - Fixes `list_log_files` to no longer discard CRC, checkpoint, and compaction files at the log tail boundary, ensuring these auxiliary files are preserved alongside their commit files.
10. Fix Miri CI failure by cleaning stale Miri artifacts before test run ([#1845])
11. Strip parquet field IDs from physical stats schema for checkpoint reading ([#1839])
12. Unify v2 checkpoint batch schemas ([#1833])
13. Improve performance and correctness of EngineMap implementation in default engine ([#1785])
14. Parquet footer skipping cannot trust nullcount=0 stat ([#1914])
15. Column extraction for visitors should not rely on schema order ([#1818])
16. Ensure consistent usage of parquet.field.id and conversion to PARQUET:field_id in kernel/default engine ([#1850])
17. Make log segment merging in `Snapshot::try_new_from` deduplicate compaction files ([#1954])

### ⚡ Performance

1. Pre-allocate Vecs and HashSets when size is known ([#1676])
2. Add skip_stats option to skip reading file statistics ([#1738])
3. Use CRC in Protocol + Metadata log replay ([#1790])

### 🚜 Refactor

1. Move doctest into mods ([#1574])
2. Deny panics in ffi crate ([#1576])
3. Extract shared HTTP utilities to http.rs ([#1590])
4. Rename `Snapshot.checkpoint` ([#1608])
5. Extract stats from `ActionReconciliationIterator` ([#1618])
6. Cleanup repeated schema definitions in `kernel/tests/write.rs` ([#1637])
7. Split `committer.rs` into multiple files ([#1622])
8. Consolidate nullable stat transforms ([#1636])
9. Add Expression::coalesce helper method ([#1648])
10. Add checkpoint info to ScanLogReplayProcessor ([#1752])
11. Extract protocol & metadata replay into log_segment submodule ([#1782])
12. Define constants for table property keys ([#1797])
    - Replaces scattered string literals for Delta table property keys (e.g. `delta.appendOnly`, `delta.enableChangeDataFeed`) with named constants, improving maintainability and preventing typos.
13. Update metadata schema to be a SchemaRef and add appropriate Arcs ([#1802])
14. Rename `set_is_blind_append` to `with_blind_append`, returning `Self` ([#1838])
    - Adopts builder-style API for the blind append flag, allowing method chaining (e.g. `txn.with_blind_append(true).commit(...)`).
15. Extract clustering tests into sub-module ([#1828])
16. Split `UCCommitsClient` into `UCCommitClient` and `UCGetCommitsClient` ([#1854])
    - Separates the Unity Catalog commits client into two focused traits — one for committing and one for reading commits — enabling cleaner dependency boundaries and testability.
17. Use type-state pattern for `CreateTableTransaction` compile-time API safety ([#1842])
    - Encodes the create-table workflow states (building → ready → committed) in the type system, so invalid transitions (e.g. committing before setting schema) are caught at compile time. Reorganizes create-table code and moves tests to integration tests.
18. Simplify table feature parsing ([#1878])
19. Define and use new TableConfiguration methods ([#1905])
20. Improve Protocol::try_new and make tests call it reliably ([#1907])
21. Simplify GetData impls with bool::then() ([#1918])
22. Split transaction module into `mod.rs` and `update.rs` ([#1877])
    - Breaks the growing transaction module into separate files: core transaction logic in `mod.rs` and update/DV-related logic in `update.rs`, improving navigability.
23. Rename FeatureType::Writer as WriterOnly ([#1934])
24. Clean up TableConfiguration validation and unit tests ([#1947])
26. StructType modification method and stat_transform schema boilerplate code refactor. ([#1872])

### 🧪 Testing

1. In-Memory UC-Commits-Client ([#1644])
2. Add test for post_commit_snapshot with create table API ([#1680])
3. Add rs-test support ([#1708])
4. Add test validating collect_stats() output against Spark ([#1778])
5. Add test for parquet id when CM enabled ([#1946])
6. [Test Only] Minor refactor to log_segment tests ([#1581]
7. Add file size to the unit test of Engine's ParquetReader ([#1921])

### ⚙️ Chores/CI
1. Remove unnecessary spaces in PR description ([#1598])
2. Upgrade to reqwest 0.13 and rustls as default ([#1588])
3. Stats-schema improvements ([#1642])
4. Add Rust caching to build and test jobs ([#1672])
5. Use cargo-nextest for parallel test execution ([#1673])
- ~19x faster locally via per-test process isolation
6. Fix ffi_test cache miss by using consistent toolchain action ([#1702])
7. Add caching and optimize tool installation across all jobs ([#1674])
8. Remove unused remove metadata ([#1732])
9. Prefer `append_value_n` over `append_value` ([#1868])
10. Pin native-tls to 0.2.16 due to upstream breakage ([#1880])
11. Fix unit tests with bad protocol versions ([#1879])
12. Add nextest support for miri tests ([#1685])
13. Unpin Miri nightly toolchain ([#1900])
14. Bring 0.19.1 changes into main ([#1632])
15. Remove comfy-table dependency declaration ([#1860])
16. Update review policy in CONTRIBUTING.md ([#1945])
17. Revert "chore: pin native-tls to 0.2.16 due to upstream breakage" ([#1915])

### Other
4. Remove comments and text from `pull_request_template.md` ([#1589])

[#1581]: https://github.com/delta-io/delta-kernel-rs/pull/1581
[#1585]: https://github.com/delta-io/delta-kernel-rs/pull/1585
[#1575]: https://github.com/delta-io/delta-kernel-rs/pull/1575
[#1574]: https://github.com/delta-io/delta-kernel-rs/pull/1574
[#1550]: https://github.com/delta-io/delta-kernel-rs/pull/1550
[#1576]: https://github.com/delta-io/delta-kernel-rs/pull/1576
[#1589]: https://github.com/delta-io/delta-kernel-rs/pull/1589
[#1430]: https://github.com/delta-io/delta-kernel-rs/pull/1430
[#1580]: https://github.com/delta-io/delta-kernel-rs/pull/1580
[#1582]: https://github.com/delta-io/delta-kernel-rs/pull/1582
[#1590]: https://github.com/delta-io/delta-kernel-rs/pull/1590
[#1598]: https://github.com/delta-io/delta-kernel-rs/pull/1598
[#1583]: https://github.com/delta-io/delta-kernel-rs/pull/1583
[#1591]: https://github.com/delta-io/delta-kernel-rs/pull/1591
[#1587]: https://github.com/delta-io/delta-kernel-rs/pull/1587
[#1586]: https://github.com/delta-io/delta-kernel-rs/pull/1586
[#1596]: https://github.com/delta-io/delta-kernel-rs/pull/1596
[#1541]: https://github.com/delta-io/delta-kernel-rs/pull/1541
[#1588]: https://github.com/delta-io/delta-kernel-rs/pull/1588
[#1599]: https://github.com/delta-io/delta-kernel-rs/pull/1599
[#1573]: https://github.com/delta-io/delta-kernel-rs/pull/1573
[#1609]: https://github.com/delta-io/delta-kernel-rs/pull/1609
[#1606]: https://github.com/delta-io/delta-kernel-rs/pull/1606
[#1608]: https://github.com/delta-io/delta-kernel-rs/pull/1608
[#1543]: https://github.com/delta-io/delta-kernel-rs/pull/1543
[#1592]: https://github.com/delta-io/delta-kernel-rs/pull/1592
[#1503]: https://github.com/delta-io/delta-kernel-rs/pull/1503
[#1602]: https://github.com/delta-io/delta-kernel-rs/pull/1602
[#1537]: https://github.com/delta-io/delta-kernel-rs/pull/1537
[#1621]: https://github.com/delta-io/delta-kernel-rs/pull/1621
[#1618]: https://github.com/delta-io/delta-kernel-rs/pull/1618
[#1604]: https://github.com/delta-io/delta-kernel-rs/pull/1604
[#1637]: https://github.com/delta-io/delta-kernel-rs/pull/1637
[#1622]: https://github.com/delta-io/delta-kernel-rs/pull/1622
[#1651]: https://github.com/delta-io/delta-kernel-rs/pull/1651
[#1635]: https://github.com/delta-io/delta-kernel-rs/pull/1635
[#1636]: https://github.com/delta-io/delta-kernel-rs/pull/1636
[#1600]: https://github.com/delta-io/delta-kernel-rs/pull/1600
[#1619]: https://github.com/delta-io/delta-kernel-rs/pull/1619
[#1653]: https://github.com/delta-io/delta-kernel-rs/pull/1653
[#1642]: https://github.com/delta-io/delta-kernel-rs/pull/1642
[#1645]: https://github.com/delta-io/delta-kernel-rs/pull/1645
[#1648]: https://github.com/delta-io/delta-kernel-rs/pull/1648
[#1634]: https://github.com/delta-io/delta-kernel-rs/pull/1634
[#1625]: https://github.com/delta-io/delta-kernel-rs/pull/1625
[#1538]: https://github.com/delta-io/delta-kernel-rs/pull/1538
[#1626]: https://github.com/delta-io/delta-kernel-rs/pull/1626
[#1672]: https://github.com/delta-io/delta-kernel-rs/pull/1672
[#1673]: https://github.com/delta-io/delta-kernel-rs/pull/1673
[#1629]: https://github.com/delta-io/delta-kernel-rs/pull/1629
[#1649]: https://github.com/delta-io/delta-kernel-rs/pull/1649
[#1633]: https://github.com/delta-io/delta-kernel-rs/pull/1633
[#1654]: https://github.com/delta-io/delta-kernel-rs/pull/1654
[#1679]: https://github.com/delta-io/delta-kernel-rs/pull/1679
[#1644]: https://github.com/delta-io/delta-kernel-rs/pull/1644
[#1680]: https://github.com/delta-io/delta-kernel-rs/pull/1680
[#1539]: https://github.com/delta-io/delta-kernel-rs/pull/1539
[#1658]: https://github.com/delta-io/delta-kernel-rs/pull/1658
[#1668]: https://github.com/delta-io/delta-kernel-rs/pull/1668
[#1662]: https://github.com/delta-io/delta-kernel-rs/pull/1662
[#1628]: https://github.com/delta-io/delta-kernel-rs/pull/1628
[#1692]: https://github.com/delta-io/delta-kernel-rs/pull/1692
[#1111]: https://github.com/delta-io/delta-kernel-rs/pull/1111
[#1702]: https://github.com/delta-io/delta-kernel-rs/pull/1702
[#1674]: https://github.com/delta-io/delta-kernel-rs/pull/1674
[#1663]: https://github.com/delta-io/delta-kernel-rs/pull/1663
[#1694]: https://github.com/delta-io/delta-kernel-rs/pull/1694
[#1707]: https://github.com/delta-io/delta-kernel-rs/pull/1707
[#1664]: https://github.com/delta-io/delta-kernel-rs/pull/1664
[#1706]: https://github.com/delta-io/delta-kernel-rs/pull/1706
[#1478]: https://github.com/delta-io/delta-kernel-rs/pull/1478
[#1547]: https://github.com/delta-io/delta-kernel-rs/pull/1547
[#1718]: https://github.com/delta-io/delta-kernel-rs/pull/1718
[#1549]: https://github.com/delta-io/delta-kernel-rs/pull/1549
[#1638]: https://github.com/delta-io/delta-kernel-rs/pull/1638
[#1693]: https://github.com/delta-io/delta-kernel-rs/pull/1693
[#1732]: https://github.com/delta-io/delta-kernel-rs/pull/1732
[#1745]: https://github.com/delta-io/delta-kernel-rs/pull/1745
[#1670]: https://github.com/delta-io/delta-kernel-rs/pull/1670
[#1749]: https://github.com/delta-io/delta-kernel-rs/pull/1749
[#1728]: https://github.com/delta-io/delta-kernel-rs/pull/1728
[#1752]: https://github.com/delta-io/delta-kernel-rs/pull/1752
[#1753]: https://github.com/delta-io/delta-kernel-rs/pull/1753
[#1704]: https://github.com/delta-io/delta-kernel-rs/pull/1704
[#1720]: https://github.com/delta-io/delta-kernel-rs/pull/1720
[#1750]: https://github.com/delta-io/delta-kernel-rs/pull/1750
[#1772]: https://github.com/delta-io/delta-kernel-rs/pull/1772
[#1708]: https://github.com/delta-io/delta-kernel-rs/pull/1708
[#1762]: https://github.com/delta-io/delta-kernel-rs/pull/1762
[#1782]: https://github.com/delta-io/delta-kernel-rs/pull/1782
[#1780]: https://github.com/delta-io/delta-kernel-rs/pull/1780
[#1770]: https://github.com/delta-io/delta-kernel-rs/pull/1770
[#1797]: https://github.com/delta-io/delta-kernel-rs/pull/1797
[#1763]: https://github.com/delta-io/delta-kernel-rs/pull/1763
[#1719]: https://github.com/delta-io/delta-kernel-rs/pull/1719
[#1783]: https://github.com/delta-io/delta-kernel-rs/pull/1783
[#1802]: https://github.com/delta-io/delta-kernel-rs/pull/1802
[#1778]: https://github.com/delta-io/delta-kernel-rs/pull/1778
[#1646]: https://github.com/delta-io/delta-kernel-rs/pull/1646
[#1817]: https://github.com/delta-io/delta-kernel-rs/pull/1817
[#1715]: https://github.com/delta-io/delta-kernel-rs/pull/1715
[#1691]: https://github.com/delta-io/delta-kernel-rs/pull/1691
[#1838]: https://github.com/delta-io/delta-kernel-rs/pull/1838
[#1790]: https://github.com/delta-io/delta-kernel-rs/pull/1790
[#1845]: https://github.com/delta-io/delta-kernel-rs/pull/1845
[#1839]: https://github.com/delta-io/delta-kernel-rs/pull/1839
[#1833]: https://github.com/delta-io/delta-kernel-rs/pull/1833
[#1785]: https://github.com/delta-io/delta-kernel-rs/pull/1785
[#1755]: https://github.com/delta-io/delta-kernel-rs/pull/1755
[#1764]: https://github.com/delta-io/delta-kernel-rs/pull/1764
[#1828]: https://github.com/delta-io/delta-kernel-rs/pull/1828
[#1643]: https://github.com/delta-io/delta-kernel-rs/pull/1643
[#1758]: https://github.com/delta-io/delta-kernel-rs/pull/1758
[#1854]: https://github.com/delta-io/delta-kernel-rs/pull/1854
[#1853]: https://github.com/delta-io/delta-kernel-rs/pull/1853
[#1868]: https://github.com/delta-io/delta-kernel-rs/pull/1868
[#1880]: https://github.com/delta-io/delta-kernel-rs/pull/1880
[#1759]: https://github.com/delta-io/delta-kernel-rs/pull/1759
[#1760]: https://github.com/delta-io/delta-kernel-rs/pull/1760
[#1842]: https://github.com/delta-io/delta-kernel-rs/pull/1842
[#1878]: https://github.com/delta-io/delta-kernel-rs/pull/1878
[#1879]: https://github.com/delta-io/delta-kernel-rs/pull/1879
[#1685]: https://github.com/delta-io/delta-kernel-rs/pull/1685
[#1847]: https://github.com/delta-io/delta-kernel-rs/pull/1847
[#1900]: https://github.com/delta-io/delta-kernel-rs/pull/1900
[#1829]: https://github.com/delta-io/delta-kernel-rs/pull/1829
[#1811]: https://github.com/delta-io/delta-kernel-rs/pull/1811
[#1632]: https://github.com/delta-io/delta-kernel-rs/pull/1632
[#1813]: https://github.com/delta-io/delta-kernel-rs/pull/1813
[#1836]: https://github.com/delta-io/delta-kernel-rs/pull/1836
[#1837]: https://github.com/delta-io/delta-kernel-rs/pull/1837
[#1905]: https://github.com/delta-io/delta-kernel-rs/pull/1905
[#1909]: https://github.com/delta-io/delta-kernel-rs/pull/1909
[#1914]: https://github.com/delta-io/delta-kernel-rs/pull/1914
[#1676]: https://github.com/delta-io/delta-kernel-rs/pull/1676
[#1915]: https://github.com/delta-io/delta-kernel-rs/pull/1915
[#1907]: https://github.com/delta-io/delta-kernel-rs/pull/1907
[#1901]: https://github.com/delta-io/delta-kernel-rs/pull/1901
[#1918]: https://github.com/delta-io/delta-kernel-rs/pull/1918
[#1917]: https://github.com/delta-io/delta-kernel-rs/pull/1917
[#1818]: https://github.com/delta-io/delta-kernel-rs/pull/1818
[#1862]: https://github.com/delta-io/delta-kernel-rs/pull/1862
[#1872]: https://github.com/delta-io/delta-kernel-rs/pull/1872
[#1738]: https://github.com/delta-io/delta-kernel-rs/pull/1738
[#1860]: https://github.com/delta-io/delta-kernel-rs/pull/1860
[#1864]: https://github.com/delta-io/delta-kernel-rs/pull/1864
[#1877]: https://github.com/delta-io/delta-kernel-rs/pull/1877
[#1748]: https://github.com/delta-io/delta-kernel-rs/pull/1748
[#1870]: https://github.com/delta-io/delta-kernel-rs/pull/1870
[#1881]: https://github.com/delta-io/delta-kernel-rs/pull/1881
[#1806]: https://github.com/delta-io/delta-kernel-rs/pull/1806
[#1711]: https://github.com/delta-io/delta-kernel-rs/pull/1711
[#1850]: https://github.com/delta-io/delta-kernel-rs/pull/1850
[#1934]: https://github.com/delta-io/delta-kernel-rs/pull/1934
[#1863]: https://github.com/delta-io/delta-kernel-rs/pull/1863
[#1919]: https://github.com/delta-io/delta-kernel-rs/pull/1919
[#1903]: https://github.com/delta-io/delta-kernel-rs/pull/1903
[#1921]: https://github.com/delta-io/delta-kernel-rs/pull/1921
[#1935]: https://github.com/delta-io/delta-kernel-rs/pull/1935
[#1913]: https://github.com/delta-io/delta-kernel-rs/pull/1913
[#1946]: https://github.com/delta-io/delta-kernel-rs/pull/1946
[#1945]: https://github.com/delta-io/delta-kernel-rs/pull/1945
[#1954]: https://github.com/delta-io/delta-kernel-rs/pull/1954
[#1947]: https://github.com/delta-io/delta-kernel-rs/pull/1947
[#1949]: https://github.com/delta-io/delta-kernel-rs/pull/1949


## [v0.19.1](https://github.com/delta-io/delta-kernel-rs/tree/v0.19.0/) (2026-01-20)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.19.0...v0.19.1)

### 🐛 Bug Fixes

1. fix: deadlock for `TokioMultiThreadExecutor` ([#1606]) (see [#1605] for a description of the issue)

[#1606]: https://github.com/delta-io/delta-kernel-rs/pull/1606
[#1605]: https://github.com/delta-io/delta-kernel-rs/issues/1605

## [v0.19.0](https://github.com/delta-io/delta-kernel-rs/tree/v0.19.0/) (2025-12-19)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.18.2...v0.19.0)

### 🏗️ Breaking changes
1. Error on surplus columns in output schema ([#1528])
2. Remove `arrow-55` support (upgrate to arrow 56 or 57 required) ([#1507])
3. Add a new `read_parquet_schema` function to the `ParquetHandler` trait ([#1498])
4. Add a new `write_parquet_file` function to the `ParquetHandler` trait ([#1392])
5. Make PartialEq for Scalar a physical comparison ([#1554])
> [!CAUTION]
> Note this is a **breaking** behavior change. Code that previously relied on `PartialEq` as a
> logical comparison will still compile, but its runtime behavior will silently change to perform
> structural comparisons.
>
> This change moves the current definition of `PartialEq` for `Scalar` to a new `Scalar::logical_eq`
> method, and derives `PartialEq` (= physical comparison).
>
> We also remove PartialOrd for Scalar because it, too, would become physical (required to match
> PartialEq), and the result would be largely nonsensical. The logical comparison moves to
> Scalar::logical_partial_cmp instead.
>
> These changes are needed because today there's no reliable way to physically compare two scalars,
> and most comparisons are physical in practice. Only predicate evaluation needs logical
> comparisons, and that code already has a narrow waist.
6. Expose mod time in scan metadata callbacks: users must change the scan callback function to take
a struct which has all the previous arguments as members (and the mod time). See an example of the
needed change [here][change1]. For FFI code, your callback function needs an extra argument. See an
example of the change needed [here][change2]. ([#1565])

[change1]: https://github.com/delta-io/delta-kernel-rs/pull/1565/files#diff-3f44d0b7f8cfbe763cbe0cdbb2e2450a84833065de32fc102aef9d38b21b3daaR62
[change2]: https://github.com/delta-io/delta-kernel-rs/pull/1565/files#diff-60493959e34a593831a075fbf2cc7a03a45d8f423f98e2d6b6a4a6ce479dd25bR54

### 🚀 Features / new APIs

1. Initial Metrics implementation ([#1448])
2. Build TableConfiguration for each version of change data feed ([#1531])
3. Add ability for engines to specify a scan schema ([#1463])
4. Add bidirectional expression round-trip test with visitor functions ([#1467])
5. Add support for the materializePartitionColumns writer feature ([#1476])
6. Allow comfy-table 7.2.x ([#1545])
7. Rustls for uc-client ([#1533])
8. Add file name metadata column to parquet reading. ([#1512])
9. Add checkpoint example ([#1544])
10. Commit Reader for processing commit actions ([#1499])
11. Add CheckpointManifestReader to process sidecar files ([#1500])
12. Distributed Log Replay Sequential Phase ([#1502])
13. Passing schema from C, plus example/tests in C ([#1535])
14. Support sidecar in inspect-table ([#1566])
15. short-circuit coalesce evaluation when array has no nulls ([#1568])

### 🐛 Bug Fixes

1. Force usage of ListedLogFiles::try_new() ([#1562])
2. Improve parse_json performance by removing line-by-line parsing ([#1561])

### 🚜 Refactor

1. Move ensure_read_support/ensure_write_support to operation entry points ([#1518])
2. Migrate custom feature functions to generic is_feature_enabled/is_feature_supported ([#1519])
3. Separate async handler logic from sync bridge logic ([#1435])

### 🧪 Testing

1. Migrated protocol validation tests to table_configuration ([#1517])
2. Move scan/mod.rs to scan/tests.rs and scan/test_utils.rs ([#1485])

### ⚙️ Chores/CI

1. Remove macOS metadata from test data tarballs ([#1534])
2. Make tests async if they rely on async ([#1438])
3. Cleanup scalar eq workaround ([#1560])

### Other
1. Remove architecture.md from readme ([#1551])


[#1517]: https://github.com/delta-io/delta-kernel-rs/pull/1517
[#1448]: https://github.com/delta-io/delta-kernel-rs/pull/1448
[#1518]: https://github.com/delta-io/delta-kernel-rs/pull/1518
[#1528]: https://github.com/delta-io/delta-kernel-rs/pull/1528
[#1507]: https://github.com/delta-io/delta-kernel-rs/pull/1507
[#1531]: https://github.com/delta-io/delta-kernel-rs/pull/1531
[#1463]: https://github.com/delta-io/delta-kernel-rs/pull/1463
[#1485]: https://github.com/delta-io/delta-kernel-rs/pull/1485
[#1534]: https://github.com/delta-io/delta-kernel-rs/pull/1534
[#1438]: https://github.com/delta-io/delta-kernel-rs/pull/1438
[#1467]: https://github.com/delta-io/delta-kernel-rs/pull/1467
[#1519]: https://github.com/delta-io/delta-kernel-rs/pull/1519
[#1435]: https://github.com/delta-io/delta-kernel-rs/pull/1435
[#1476]: https://github.com/delta-io/delta-kernel-rs/pull/1476
[#1498]: https://github.com/delta-io/delta-kernel-rs/pull/1498
[#1545]: https://github.com/delta-io/delta-kernel-rs/pull/1545
[#1392]: https://github.com/delta-io/delta-kernel-rs/pull/1392
[#1551]: https://github.com/delta-io/delta-kernel-rs/pull/1551
[#1533]: https://github.com/delta-io/delta-kernel-rs/pull/1533
[#1512]: https://github.com/delta-io/delta-kernel-rs/pull/1512
[#1544]: https://github.com/delta-io/delta-kernel-rs/pull/1544
[#1554]: https://github.com/delta-io/delta-kernel-rs/pull/1554
[#1499]: https://github.com/delta-io/delta-kernel-rs/pull/1499
[#1560]: https://github.com/delta-io/delta-kernel-rs/pull/1560
[#1500]: https://github.com/delta-io/delta-kernel-rs/pull/1500
[#1502]: https://github.com/delta-io/delta-kernel-rs/pull/1502
[#1535]: https://github.com/delta-io/delta-kernel-rs/pull/1535
[#1565]: https://github.com/delta-io/delta-kernel-rs/pull/1565
[#1566]: https://github.com/delta-io/delta-kernel-rs/pull/1566
[#1562]: https://github.com/delta-io/delta-kernel-rs/pull/1562
[#1561]: https://github.com/delta-io/delta-kernel-rs/pull/1561
[#1568]: https://github.com/delta-io/delta-kernel-rs/pull/1568


## [v0.18.2](https://github.com/delta-io/delta-kernel-rs/tree/v0.18.2/) (2025-12-03)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.18.1...v0.18.2)


### 🐛 Bug Fixes

1. Address column mapping edge case in protocol validation ([#1513])

### 🧪 Testing
1. Remove arrow error message dependency from test ([#1529])


[#1513]: https://github.com/delta-io/delta-kernel-rs/pull/1513
[#1529]: https://github.com/delta-io/delta-kernel-rs/pull/1529


## [v0.18.1](https://github.com/delta-io/delta-kernel-rs/tree/v0.18.1/) (2025-11-24)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.18.0...v0.18.1)


### 🚀 Features / new APIs

1. Scan::execute no longer requires lifetime bound  ([#1515])
2. Migrate protocol validation to table_configuration ([#1411])
3. Add Display for StructType, StructField, and MetadataColumnSpec ([#1494])
5. Add EngineDataArrowExt and use it everywhere ([#1516])
6. Implement builder for StructType ([#1492])
7. Enable CDF for column-mapped tables ([#1510])

### 🧪 Testing

1. Extract File Action tests ([#1365])


[#1515]: https://github.com/delta-io/delta-kernel-rs/pull/1515
[#1365]: https://github.com/delta-io/delta-kernel-rs/pull/1365
[#1411]: https://github.com/delta-io/delta-kernel-rs/pull/1411
[#1494]: https://github.com/delta-io/delta-kernel-rs/pull/1494
[#1516]: https://github.com/delta-io/delta-kernel-rs/pull/1516
[#1492]: https://github.com/delta-io/delta-kernel-rs/pull/1492
[#1510]: https://github.com/delta-io/delta-kernel-rs/pull/1510


## [v0.18.0](https://github.com/delta-io/delta-kernel-rs/tree/v0.18.0/) (2025-11-19)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.17.1...v0.18.0)

### 🏗️ Breaking changes
1. New Engine StorageHandler head API ([#1465])
   - Engine API implementers must add the `head` API to StorageHandler which fetches metadata about a file in storage
2. Add remove_files API ([#1353])
   - The schema for scan rows (from `Scan::scan_metadata`) has been updated to include two
     new fields: `fileConstantValues.tags` and `fileConstantValues.defaultRowCommitVersion`.

### 🚀 Features / new APIs

1. Add parser for iceberg compat properties ([#1466])
2. Pass ColumnMappingMode to physical_name ([#1403])
3. Allow visiting entire domain metadata ([#1384])
4. Add Table Feature Info ([#1462])
5. *(FFI)* Snapshot log tail FFI ([#1379])
6. Add generic is_feature_supported and is_feature_enabled methods to TableConfiguration ([#1405])
7. Un-deprecate ArrayData.array_elements() ([#1493])
8. Allow writes to CDF tables for add-only, remove-only, and non-data-change transactions ([#1490])
9. *(catalog-managed)* UCCommitter ([#1418])

### 🐛 Bug Fixes

1. Eliminate endless busy looping in read_json_files on failed read ([#1489])
2. Handle array/map types in ffi schema example and test ([#1497])

### 📚 Documentation

1. Fix docs for rustc 1.92+ ([#1470])

### 🚜 Refactor

1. Harmonize checkpoint and log compaction iterators ([#1436])
2. Avoid overly complex itertools methods in log listing code ([#1434])
3. Simplify creation of default engine in tests ([#1437])

### 🧪 Testing

1. Add tests for StructField.physical_name ([#1469])

[#1466]: https://github.com/delta-io/delta-kernel-rs/pull/1466
[#1403]: https://github.com/delta-io/delta-kernel-rs/pull/1403
[#1465]: https://github.com/delta-io/delta-kernel-rs/pull/1465
[#1436]: https://github.com/delta-io/delta-kernel-rs/pull/1436
[#1470]: https://github.com/delta-io/delta-kernel-rs/pull/1470
[#1384]: https://github.com/delta-io/delta-kernel-rs/pull/1384
[#1462]: https://github.com/delta-io/delta-kernel-rs/pull/1462
[#1474]: https://github.com/delta-io/delta-kernel-rs/pull/1474
[#1379]: https://github.com/delta-io/delta-kernel-rs/pull/1379
[#1434]: https://github.com/delta-io/delta-kernel-rs/pull/1434
[#1437]: https://github.com/delta-io/delta-kernel-rs/pull/1437
[#1353]: https://github.com/delta-io/delta-kernel-rs/pull/1353
[#1489]: https://github.com/delta-io/delta-kernel-rs/pull/1489
[#1405]: https://github.com/delta-io/delta-kernel-rs/pull/1405
[#1469]: https://github.com/delta-io/delta-kernel-rs/pull/1469
[#1493]: https://github.com/delta-io/delta-kernel-rs/pull/1493
[#1497]: https://github.com/delta-io/delta-kernel-rs/pull/1497
[#1490]: https://github.com/delta-io/delta-kernel-rs/pull/1490
[#1418]: https://github.com/delta-io/delta-kernel-rs/pull/1418


## [v0.17.1](https://github.com/delta-io/delta-kernel-rs/tree/v0.17.1/) (2025-11-13)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.17.0...v0.17.1)


### 📚 Documentation

1. Fix docs for rustc 1.92+ ([#1470])


[#1470]: https://github.com/delta-io/delta-kernel-rs/pull/1470


## [v0.17.0](https://github.com/delta-io/delta-kernel-rs/tree/v0.17.0/) (2025-11-10)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.16.0...v0.17.0)

### 🏗️ Breaking changes
1. (catalog-managed): New copy_atomic StorageHandler method ([#1400])
   - StorageHandler implementers must implement the copy_atomic method.
2. Make expression and predicate evaluator constructors fallible ([#1452])
   - Predicate and expression evaluator constructors return DeltaResult.
3. (catalog-managed): add `log_tail` to `SnapshotBuilder` ([#1290])
   - `into_scan_builder()` no longer exists on `Snapshot`. Must create an `Arc<Snapshot>`
4. Arrow 57, MSRV 1.85+ ([#1424])
   - The Minimum Required Rust Version to use kernel-rs is now 1.85.
5. Add ffi for idempotent write primitives ([#1191])
   - get_transform_for_row now returns new FFI-safe OptionalValue instead of Option
6. Rearchitect `CommitResult` ([#1343])
   - CommitResult is now an enum containing CommittedTransaction, ConflictedTransaction,
   and RetryableTransaction
7. Add with_data_change to transaction ([#1281])
   - Engines must use with_data_change on the transaction level instead of
   passing it to the method. add_files_schema is moved to be scoped on a the
   transaction.
8. *(catalog-managed)* Introduce Committer (with FileSystemCommitter) ([#1349])
   - Constructing a transaction now requires a committer. Ex: FileSystemCommitter
9. Switch scan.execute to return pre-filtered data ([#1429])
   - Connectors no longer need to filter data that is returned from `scan.execute()`


### 🚀 Features / new APIs

1. Add visit_string_map to the ffi ([#1342])
2. Add tags field to LastCheckpointHint ([#1455])
3. Support writing domain metadata (1/2]) ([#1274])
4. Change input to write_json_file to be FilteredEngineData ([#1312])
5. Convert DV `storage_type` to enum ([#1366])
6. Add latest_commit_file field to LogSegment ([#1364])
7. No staged commits in checkpoint/compaction ([#1374])
8. Generate In Commit Timestamp on write ([#1314])
9. *(catalog-managed)* Add `uc-catalog` crate with load_table ([#1324])
10. Snapshot should not expose delta implementation details ([#1339])
11. *(catalog-managed)* Uc-client commit API ([#1399])
12. Add row tracking support ([#1375])
13. Support writing domain metadata (2/2]) ([#1275])
14. Add parser for enableTypeWidening table property ([#1456])
15. Implement `From` trait `EngineData` into `FilteredEngineData` ([#1397])
16. Unify TableFeatures followups ([#1404])
18. Accept nullable values in "tags" HashMap in `Add` action ([#1395])
19. Enable writes to CDF enabled tables only if append only is supported ([#1449])
20. Add deletion vector file writer ([#1425])
21. Allow converting `bytes::Bytes` into a Binary Scalar ([#1373])
22. CDF API for FFI ([#1335])
23. Add optional stats field to remove action ([#1390])
24. Modify read_actions to not require callers to know details about checkpoints. ([#1407])
25. Add Accessor for `Binary` data ([#1383])

### 🐛 Bug Fixes

1. Change InCommitTimestamp enablement getter function  ([#1357])
2. Be adaptive to the log schema changing in inspect-table ([#1368])
3. Typo on variable name for ScanTransformFieldClassifierieldClassifier ([#1394])
4. Pin cbindgen to 0.29.0 ([#1412])
5. Unpin cbindgen ([#1414])
6. Don't return errors from ParsedLogPath::try_from ([#1433])
7. Doc issue, stray ' ([#1445])
8. Replace todo!() with proper error handling in deletion vector ([#1447])

### 📚 Documentation

1. Fix scan_metadata docs ([#1450])

### 🚜 Refactor

1. Pull out transform spec utils and definitions ([#1326])
2. Use expression transforms in change data feed  ([#1330])
3. Remove raw pointer indexing and add unit tests for RowIndexBuilder ([#1334])
4. Make `Metadata` fields private ([#1347])
5. Remove storing UUID in LogPathFileType::UuidCheckpoint ([#1317])
6. Consolidate physical/logical info into StateInfo ([#1350])
7. Consolidate regular scan and CDF scan field handling  ([#1359])
8. Make get_cdf_transform_expr return Option<ExpressionRef> ([#1401])
9. Separate domain metadata additions and removals ([#1421])
10. Unify Reader/WriterFeature into a single TableFeature ([#1345])
11. Put `DataFileMetadata::as_record_batch` under `#[internal_api]` ([#1409])
12. Create static variables for magic values in deletion vector ([#1446])

### 🧪 Testing

1. E2e test for log compaction ([#1308])
2. Tombstone expiration e2e test for log compaction ([#1341])
3. Add memory tests (via DHAT) ([#1009])
4. One liner to skip read_table_version_hdfs ([#1428])

### ⚙️ Chores/CI

1. Add CI for examples ([#1393])
2. Small typo's in `log_segment.rs` ([#1396])
3. Reduce log verbosity when encountering non-standard files in _delta_log ([#1416])
4. Follow up on TODO in `log_replay.rs` ([#1408])
5. Remove a stray comment in the kernel visitor ([#1457])
6. Allow passing more on the command line for all the cli examples ([#1352])
7. add back arrow-55 support ([#1458])
8. Rename log_schema to commit_schema ([#1419])

[#1326]: https://github.com/delta-io/delta-kernel-rs/pull/1326
[#1308]: https://github.com/delta-io/delta-kernel-rs/pull/1308
[#1342]: https://github.com/delta-io/delta-kernel-rs/pull/1342
[#1290]: https://github.com/delta-io/delta-kernel-rs/pull/1290
[#1274]: https://github.com/delta-io/delta-kernel-rs/pull/1274
[#1330]: https://github.com/delta-io/delta-kernel-rs/pull/1330
[#1334]: https://github.com/delta-io/delta-kernel-rs/pull/1334
[#1347]: https://github.com/delta-io/delta-kernel-rs/pull/1347
[#1312]: https://github.com/delta-io/delta-kernel-rs/pull/1312
[#1352]: https://github.com/delta-io/delta-kernel-rs/pull/1352
[#1357]: https://github.com/delta-io/delta-kernel-rs/pull/1357
[#1317]: https://github.com/delta-io/delta-kernel-rs/pull/1317
[#1341]: https://github.com/delta-io/delta-kernel-rs/pull/1341
[#1350]: https://github.com/delta-io/delta-kernel-rs/pull/1350
[#1009]: https://github.com/delta-io/delta-kernel-rs/pull/1009
[#1366]: https://github.com/delta-io/delta-kernel-rs/pull/1366
[#1364]: https://github.com/delta-io/delta-kernel-rs/pull/1364
[#1368]: https://github.com/delta-io/delta-kernel-rs/pull/1368
[#1339]: https://github.com/delta-io/delta-kernel-rs/pull/1339
[#1373]: https://github.com/delta-io/delta-kernel-rs/pull/1373
[#1359]: https://github.com/delta-io/delta-kernel-rs/pull/1359
[#1343]: https://github.com/delta-io/delta-kernel-rs/pull/1343
[#1374]: https://github.com/delta-io/delta-kernel-rs/pull/1374
[#1314]: https://github.com/delta-io/delta-kernel-rs/pull/1314
[#1394]: https://github.com/delta-io/delta-kernel-rs/pull/1394
[#1393]: https://github.com/delta-io/delta-kernel-rs/pull/1393
[#1396]: https://github.com/delta-io/delta-kernel-rs/pull/1396
[#1281]: https://github.com/delta-io/delta-kernel-rs/pull/1281
[#1324]: https://github.com/delta-io/delta-kernel-rs/pull/1324
[#1401]: https://github.com/delta-io/delta-kernel-rs/pull/1401
[#1412]: https://github.com/delta-io/delta-kernel-rs/pull/1412
[#1349]: https://github.com/delta-io/delta-kernel-rs/pull/1349
[#1407]: https://github.com/delta-io/delta-kernel-rs/pull/1407
[#1414]: https://github.com/delta-io/delta-kernel-rs/pull/1414
[#1416]: https://github.com/delta-io/delta-kernel-rs/pull/1416
[#1191]: https://github.com/delta-io/delta-kernel-rs/pull/1191
[#1399]: https://github.com/delta-io/delta-kernel-rs/pull/1399
[#1375]: https://github.com/delta-io/delta-kernel-rs/pull/1375
[#1419]: https://github.com/delta-io/delta-kernel-rs/pull/1419
[#1275]: https://github.com/delta-io/delta-kernel-rs/pull/1275
[#1400]: https://github.com/delta-io/delta-kernel-rs/pull/1400
[#1335]: https://github.com/delta-io/delta-kernel-rs/pull/1335
[#1397]: https://github.com/delta-io/delta-kernel-rs/pull/1397
[#1421]: https://github.com/delta-io/delta-kernel-rs/pull/1421
[#1345]: https://github.com/delta-io/delta-kernel-rs/pull/1345
[#1428]: https://github.com/delta-io/delta-kernel-rs/pull/1428
[#1404]: https://github.com/delta-io/delta-kernel-rs/pull/1404
[#1433]: https://github.com/delta-io/delta-kernel-rs/pull/1433
[#1445]: https://github.com/delta-io/delta-kernel-rs/pull/1445
[#1408]: https://github.com/delta-io/delta-kernel-rs/pull/1408
[#1429]: https://github.com/delta-io/delta-kernel-rs/pull/1429
[#1450]: https://github.com/delta-io/delta-kernel-rs/pull/1450
[#1395]: https://github.com/delta-io/delta-kernel-rs/pull/1395
[#1390]: https://github.com/delta-io/delta-kernel-rs/pull/1390
[#1449]: https://github.com/delta-io/delta-kernel-rs/pull/1449
[#1425]: https://github.com/delta-io/delta-kernel-rs/pull/1425
[#1409]: https://github.com/delta-io/delta-kernel-rs/pull/1409
[#1452]: https://github.com/delta-io/delta-kernel-rs/pull/1452
[#1424]: https://github.com/delta-io/delta-kernel-rs/pull/1424
[#1447]: https://github.com/delta-io/delta-kernel-rs/pull/1447
[#1456]: https://github.com/delta-io/delta-kernel-rs/pull/1456
[#1455]: https://github.com/delta-io/delta-kernel-rs/pull/1455
[#1457]: https://github.com/delta-io/delta-kernel-rs/pull/1457
[#1458]: https://github.com/delta-io/delta-kernel-rs/pull/1458
[#1383]: https://github.com/delta-io/delta-kernel-rs/pull/1383
[#1446]: https://github.com/delta-io/delta-kernel-rs/pull/1446


## [v0.16.0](https://github.com/delta-io/delta-kernel-rs/tree/v0.16.0/) (2025-09-19)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.15.2...v0.16.0)

### 🏗️ Breaking changes
1. New expression variants: `UnaryExpression` and `ToJson` expression ([#1192])
2. New SnapshotBuilder API: `Snapshot::try_new(...)` replaced with `Snapshot::builder(...)` and its
   associated methods. TLDR, you make a builder and call `build` to construct a `Snapshot`.  ([#1189])
3. Simplify the `Expr::Transform` API, add FFI support:
   - Reworks the pub members of Transform used by Expr::Transform and introduce a new FieldTransform struct.
   Also, rework Transform::new (constructor) and Transform::with_input_path (method) into a pair of
   constructors, new_top_level and new_nested.
   - Adds two new members to the FFI EngineExpressionVisitor struct -- visit_transform_expression and
   visit_field_transform, which also changes the ordering of existing fields. ([#1243])
4. Add `numRecords` to `ADD_FILES_SCHEMA` ([#1235])
5. New `EngineData` trait required method: `try_append_columns` ([#1190])
6. Make ColumnType private ([#1258])
7. Add row tracking writer feature: updates `ADD_FILES_SCHEMA` (see PR for details) ([#1239])
8. Migrate `Snapshot::try_new_from` into `SnapshotBuilder::new_from` ([#1289])
9. (FFI) Add CDvInfo struct: The `CScanCallback` now takes a `&CDvInfo` and not a `&DvInfo`. ([#1286])
10. (FFI) Add explicit numbers for each `KernelError` enum variants. (see PR for details) ([#1313])
11. (more) new expression variants: `Expression::Variadic` and `Coalesce` expressions ([#1198])
12. All new/modified `StructType` constructors, see PR for details ([#1278])
13. Introduce metadata column API: `StructType` has new private field ([#1266])
14. (FFI) `engine_data::get_engine_data` now takes an `AllocateErrorFn` instead of an engine. ([#1325])
15. `StructType::into_fields` returns `DoubleEndedIterator + FusedIterator` ([#1327])

### 🚀 Features / new APIs

1. *(catalog-managed)* Add log_tail to list_log_files ([#1194])
2. CommitInfo sets a txnId ([#1262])
3. Allow LargeUTF8 -> String and LargeBinary -> Binary in arrow conversion ([#1294])
4. Implement log compaction ([#1234])
5. Disallow equal version in log compaction ([#1309])
6. Add `Iterable` to `StructType` ([#1287])
7. ParsedLogPath for staged commits ([#1305])
8. Default expression eval supports nested transforms ([#1247])
9. Introduce row index metadata column ([#1272])

### 📚 Documentation

1. Update README.md to enhance FFI documentation ([#1237])

### ⚡ Performance

1. Make checkpoint visitor more efficient using short circuiting ([#1203])

### 🚜 Refactor

1. Factor out a method for LastCheckpointHint path generation ([#1228])
2. Do not guess Vec size for checkpoints ([#1263])
3. Introduce current_time_ms() helper ([#1256])
4. Retention calculation into a new trait ([#1264])
5. Minor Refactoring in Log Compaction ([#1301])
6. Rename SnapshotBuilder::new to new_for ([#1306])
7. Move log replay into the action reconciliation module ([#1295])
8. Introduce SnapshotRef type alias ([#1299])
9. Row tracking write cleanup ([#1291])

### 🧪 Testing

1. Update invalid-handle tests for rustc 1.90 ([#1321])
2. Create expression benchmark for default engine ([#1220])

### ⚙️ Chores/CI

1. Update changelog for 0.15.1 release ([#1227])
2. Sync changelog for 0.15.2 ([#1251])
3. Update data types test to validate full Arrow error message ([#1259])
4. Add better panic message when not OK ([#1293])
5. Add test for empty commits and clean up test error types ([#1252])
6. Update contributing.md ([#1206])


[#1192]: https://github.com/delta-io/delta-kernel-rs/pull/1192
[#1189]: https://github.com/delta-io/delta-kernel-rs/pull/1189
[#1227]: https://github.com/delta-io/delta-kernel-rs/pull/1227
[#1228]: https://github.com/delta-io/delta-kernel-rs/pull/1228
[#1203]: https://github.com/delta-io/delta-kernel-rs/pull/1203
[#1243]: https://github.com/delta-io/delta-kernel-rs/pull/1243
[#1251]: https://github.com/delta-io/delta-kernel-rs/pull/1251
[#1235]: https://github.com/delta-io/delta-kernel-rs/pull/1235
[#1190]: https://github.com/delta-io/delta-kernel-rs/pull/1190
[#1194]: https://github.com/delta-io/delta-kernel-rs/pull/1194
[#1258]: https://github.com/delta-io/delta-kernel-rs/pull/1258
[#1259]: https://github.com/delta-io/delta-kernel-rs/pull/1259
[#1263]: https://github.com/delta-io/delta-kernel-rs/pull/1263
[#1256]: https://github.com/delta-io/delta-kernel-rs/pull/1256
[#1262]: https://github.com/delta-io/delta-kernel-rs/pull/1262
[#1264]: https://github.com/delta-io/delta-kernel-rs/pull/1264
[#1239]: https://github.com/delta-io/delta-kernel-rs/pull/1239
[#1237]: https://github.com/delta-io/delta-kernel-rs/pull/1237
[#1294]: https://github.com/delta-io/delta-kernel-rs/pull/1294
[#1234]: https://github.com/delta-io/delta-kernel-rs/pull/1234
[#1220]: https://github.com/delta-io/delta-kernel-rs/pull/1220
[#1289]: https://github.com/delta-io/delta-kernel-rs/pull/1289
[#1301]: https://github.com/delta-io/delta-kernel-rs/pull/1301
[#1293]: https://github.com/delta-io/delta-kernel-rs/pull/1293
[#1306]: https://github.com/delta-io/delta-kernel-rs/pull/1306
[#1295]: https://github.com/delta-io/delta-kernel-rs/pull/1295
[#1286]: https://github.com/delta-io/delta-kernel-rs/pull/1286
[#1313]: https://github.com/delta-io/delta-kernel-rs/pull/1313
[#1299]: https://github.com/delta-io/delta-kernel-rs/pull/1299
[#1309]: https://github.com/delta-io/delta-kernel-rs/pull/1309
[#1198]: https://github.com/delta-io/delta-kernel-rs/pull/1198
[#1287]: https://github.com/delta-io/delta-kernel-rs/pull/1287
[#1321]: https://github.com/delta-io/delta-kernel-rs/pull/1321
[#1278]: https://github.com/delta-io/delta-kernel-rs/pull/1278
[#1252]: https://github.com/delta-io/delta-kernel-rs/pull/1252
[#1291]: https://github.com/delta-io/delta-kernel-rs/pull/1291
[#1266]: https://github.com/delta-io/delta-kernel-rs/pull/1266
[#1305]: https://github.com/delta-io/delta-kernel-rs/pull/1305
[#1325]: https://github.com/delta-io/delta-kernel-rs/pull/1325
[#1247]: https://github.com/delta-io/delta-kernel-rs/pull/1247
[#1327]: https://github.com/delta-io/delta-kernel-rs/pull/1327
[#1206]: https://github.com/delta-io/delta-kernel-rs/pull/1206
[#1272]: https://github.com/delta-io/delta-kernel-rs/pull/1272


## [v0.15.2](https://github.com/delta-io/delta-kernel-rs/tree/v0.15.2/) (2025-09-03)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.15.1...v0.15.2)


### 🐛 Bug Fixes

1. pin `comfy-table` at `7.1.4` to restore kernel MSRV ([#1231])
2. Arrow json decoder fix for breakage on long json string ([#1244])


[#1231]: https://github.com/delta-io/delta-kernel-rs/pull/1231
[#1244]: https://github.com/delta-io/delta-kernel-rs/pull/1244


## [v0.15.1](https://github.com/delta-io/delta-kernel-rs/tree/v0.15.1/) (2025-08-28)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.15.0...v0.15.1)


### 🐛 Bug Fixes

1. Make ListedLogFiles::try_new internal-api (again) ([#1226])


[#1226]: https://github.com/delta-io/delta-kernel-rs/pull/1226


## [v0.15.0](https://github.com/delta-io/delta-kernel-rs/tree/v0.15.0/) (2025-08-28)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.14.0...v0.15.0)

### 🏗️ Breaking changes
1. Rename `default-engine` feature to `default-engine-native-tls` ([#1100])
2. Add arrow 56 support, drop arrow 54 ([#1141])
3. Add `catalogManaged` (and `catalogOwned-preview`) table features + `catalog-managed`
   _experimental_ feature flag ([#1165])
4. `ExpressionRef` instead of owned `Expression` for transforms ([#1171]): `Expression::Struct` now
   takes a `Vec<ExpressionRef>` instead of `Vec<Expression>`
5. Add support for Column Mapping Id Mode ([#1056]): significantly changes the semantics (`Engine`
   trait requirements) of the parquet handler in column mapping id mode. See
   `ParquetHandler::read_parquet_files` docs for details.
6. `StructField.physical_name` is no longer public (internal-api) ([#1186])
7. Add support for sparse transform expressions ([#1199]): adds a new `Expression::Transform`
   variant.
8. Expression evaluators take `ExpressionRef` as input ([#1221]):
   - `EvaluationHandler::new_expression_evaluator` and `EvaluationHandler::new_predicate_evaluator`
   take Arc instead of owned expression/predicate.
   - `scan::state::transform_to_logical` takes owned `Option<ExpressionRef>` instead of a borrowed
   reference.
   - `transaction::WriteContext::logical_to_physical` returns an Arc instead of a borrowed reference

### 🚀 Features / new APIs

1. Impl IntoEngineData for Protocol action ([#1136])
2. Add txnId to commit info ([#1148])
3. *(catalog-managed)* Experimental uc client ([#1164])
4. Implement `IntoEngineData` for `DomainMetadata` ([#1169])
5. Add example for table writes ([#1119])
6. *(ffi)* Add `visit_expression_literal_date` ([#1096])

### 🐛 Bug Fixes

1. Match arrow versions in examples ([#1166])
2. Support arrow views in ensure_data_types ([#1028])
3. Make `ListedLogFiles` internal-api again ([#1209])
4. Provide accurate error when evaluating a different type in LiteralExpressionTransform ([#1207])
5. Fix failing test and improve indentation test error message ([#1135])

### 🚜 Refactor

1. Contiguous commit file checking inside `ListedLogFiles::try_new()` ([#1107])
2. New listed_log_files module ([#1150])
3. Move LastCheckpointHint to separate module ([#1154])
4. *(catalog-managed)* Push down _last_checkpoint read into LogSegment ([#1204])

### 🧪 Testing

1. Add metadata-only regression test ([#1183])
2. Parameterize column mapping tests to check different modes ([#1176])
3. Add apply_schema mismatch test ([#1210])

### ⚙️ Chores/CI

1. Appease clippy in rustc 1.89 ([#1151])
2. Bump MSRV to 1.84 ([#1142])
3. Remove object store versioning ([#1161])
4. Remove unused deps from examples ([#1175])
5. Update deps ([#1181])


[#1135]: https://github.com/delta-io/delta-kernel-rs/pull/1135
[#1136]: https://github.com/delta-io/delta-kernel-rs/pull/1136
[#1107]: https://github.com/delta-io/delta-kernel-rs/pull/1107
[#1148]: https://github.com/delta-io/delta-kernel-rs/pull/1148
[#1151]: https://github.com/delta-io/delta-kernel-rs/pull/1151
[#1142]: https://github.com/delta-io/delta-kernel-rs/pull/1142
[#1100]: https://github.com/delta-io/delta-kernel-rs/pull/1100
[#1150]: https://github.com/delta-io/delta-kernel-rs/pull/1150
[#1154]: https://github.com/delta-io/delta-kernel-rs/pull/1154
[#1141]: https://github.com/delta-io/delta-kernel-rs/pull/1141
[#1161]: https://github.com/delta-io/delta-kernel-rs/pull/1161
[#1166]: https://github.com/delta-io/delta-kernel-rs/pull/1166
[#1164]: https://github.com/delta-io/delta-kernel-rs/pull/1164
[#1165]: https://github.com/delta-io/delta-kernel-rs/pull/1165
[#1171]: https://github.com/delta-io/delta-kernel-rs/pull/1171
[#1175]: https://github.com/delta-io/delta-kernel-rs/pull/1175
[#1028]: https://github.com/delta-io/delta-kernel-rs/pull/1028
[#1183]: https://github.com/delta-io/delta-kernel-rs/pull/1183
[#1181]: https://github.com/delta-io/delta-kernel-rs/pull/1181
[#1176]: https://github.com/delta-io/delta-kernel-rs/pull/1176
[#1169]: https://github.com/delta-io/delta-kernel-rs/pull/1169
[#1056]: https://github.com/delta-io/delta-kernel-rs/pull/1056
[#1186]: https://github.com/delta-io/delta-kernel-rs/pull/1186
[#1209]: https://github.com/delta-io/delta-kernel-rs/pull/1209
[#1119]: https://github.com/delta-io/delta-kernel-rs/pull/1119
[#1096]: https://github.com/delta-io/delta-kernel-rs/pull/1096
[#1204]: https://github.com/delta-io/delta-kernel-rs/pull/1204
[#1199]: https://github.com/delta-io/delta-kernel-rs/pull/1199
[#1210]: https://github.com/delta-io/delta-kernel-rs/pull/1210
[#1207]: https://github.com/delta-io/delta-kernel-rs/pull/1207
[#1221]: https://github.com/delta-io/delta-kernel-rs/pull/1221


## [v0.14.0](https://github.com/delta-io/delta-kernel-rs/tree/v0.14.0/) (2025-08-01)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.13.0...v0.14.0)

### 🏗️ Breaking changes
1. Removed Table APIs: instead use `Snapshot` and `Transaction` directly. ([#976])
2. Add support for Variant type and the variantType table feature (new `DataType::Variant` enum
   variant and new `variantType-preview` and `variantShredding` Reader/Writer features) ([#1015])
3. Expose post commit stats. Now, in `Transaction::commit` the `Committed` variant of the enum
   includes a `post_commit_stats` field with info about the commits since checkpoint and log
   compaction. ([#1079])
4. Replace `Transaction::with_commit_info()` API with `with_engine_info()` API ([#997])
5. Removed `DataType::decimal_unchecked` API ([#1087])
6. `make_physical` takes column mapping and sets parquet field ids. breaking: (1)
    `StructField::make_physical` is now an internal_api instead of a public function. Its signature
    has also changed. And (2) If `ColumnMappingMode` is `None`, then the physical schema's name is
    the logical name. Previously, kernel would unconditionally use the column mapping physical name,
    even if column mapping mode is none. ([#1082])

### 🚀 Features / new APIs

1. *(ffi)* Added default-engine-rustls feature and extern "C" for .h file ([#1023])
2. Add log segment constructor for timestamp to version conversion ([#895])
3. Expose unshredded variant type as `DataType::unshredded_variant()` ([#1086])
4. New ffi API for `get_domain_metadata()` ([#1041])
5. Add append functions to ffi ([#962])
6. Add try_new and `IntoEngineData` for Metadata action ([#1122])

### 🐛 Bug Fixes

1. Rename object_store PutMultipartOpts ([#1071], [#1090])
2. Use object_store >= 0.12.3 for arrow 55 feature ([#1117])
3. VARIANT follow-ups for SchemaTransform etc ([#1106])

### 🚜 Refactor

1. Downgrade stale `_last_checkpoint` log from `warn!` to `info!` ([#777])
2. Exclude `tests/data` from release ([#1092])
3. Deny panics in prod code ([#1113])

### 🧪 Testing

1. Add derive macro tests ([#514])
2. Add unshredded variant read test ([#1088])
3. *(ffi)* `AllocateErrorFn` should be able to allocate a nullptr ([#1105])
4. Assert tests on error message instead of `is_err()` ([#1110])

### ⚙️ Chores/CI

1. Expose Snapshot and ListedLogFiles constructors behind internal api flag ([#1076])
2. Only semver check released crates ([#1101])

### Other

1. Fix typos in README ([#1093])
2. Fix typos in docstrings ([#1118])


[#1023]: https://github.com/delta-io/delta-kernel-rs/pull/1023
[#976]: https://github.com/delta-io/delta-kernel-rs/pull/976
[#1071]: https://github.com/delta-io/delta-kernel-rs/pull/1071
[#1076]: https://github.com/delta-io/delta-kernel-rs/pull/1076
[#1015]: https://github.com/delta-io/delta-kernel-rs/pull/1015
[#1079]: https://github.com/delta-io/delta-kernel-rs/pull/1079
[#514]: https://github.com/delta-io/delta-kernel-rs/pull/514
[#777]: https://github.com/delta-io/delta-kernel-rs/pull/777
[#895]: https://github.com/delta-io/delta-kernel-rs/pull/895
[#997]: https://github.com/delta-io/delta-kernel-rs/pull/997
[#1086]: https://github.com/delta-io/delta-kernel-rs/pull/1086
[#1090]: https://github.com/delta-io/delta-kernel-rs/pull/1090
[#1088]: https://github.com/delta-io/delta-kernel-rs/pull/1088
[#1093]: https://github.com/delta-io/delta-kernel-rs/pull/1093
[#1092]: https://github.com/delta-io/delta-kernel-rs/pull/1092
[#1087]: https://github.com/delta-io/delta-kernel-rs/pull/1087
[#1041]: https://github.com/delta-io/delta-kernel-rs/pull/1041
[#1101]: https://github.com/delta-io/delta-kernel-rs/pull/1101
[#1113]: https://github.com/delta-io/delta-kernel-rs/pull/1113
[#1105]: https://github.com/delta-io/delta-kernel-rs/pull/1105
[#1117]: https://github.com/delta-io/delta-kernel-rs/pull/1117
[#1118]: https://github.com/delta-io/delta-kernel-rs/pull/1118
[#1106]: https://github.com/delta-io/delta-kernel-rs/pull/1106
[#962]: https://github.com/delta-io/delta-kernel-rs/pull/962
[#1122]: https://github.com/delta-io/delta-kernel-rs/pull/1122
[#1110]: https://github.com/delta-io/delta-kernel-rs/pull/1110
[#1082]: https://github.com/delta-io/delta-kernel-rs/pull/1082


## [v0.13.0](https://github.com/delta-io/delta-kernel-rs/tree/v0.13.0/) (2025-07-11)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.12.1...v0.13.0)

### 🏗️ Breaking changes
1. Add support for opaque engine expressions. Includes a number of changes: new `ExpressionType`s
   (`OpaqueExpression`, `OpaquePredicate`, `Unknown`) and `Expression`/`Predicate` variants
   (`Opaque`, `Unknown`), and visitors, transforms, and evaluators changed to support
   opaque/unknown expressions/predicate. ([#686])
2. Rename `Transaction::add_write_metadata` to `Transaction::add_files` ([#1019])

### 🚀 Features / new APIs

1. add ability to only retain SetTransaction actions <= SetTransactionRetentionDuration ([#1013])
2. *(ffi)* Add timetravel by version number ([#1044])
3. Introduce a crate for args that are common between examples ([#1046])
4. Support reordering structs that are inside maps in default parquet reader ([#1060])
5. Add default engine support for arrow eval of opaque expressions ([#980])
5. Expose descriptive fields on Metadata action ([#1051])

### 🐛 Bug Fixes

1. Clippy fmt cleanup ([#1042])
2. Examples: move logic into the thread::scope call so examples don't hang ([#1040])
3. Remove panic from read_last_checkpoint ([#1022])
4. Always write `_last_checkpoint` with parts = None ([#1053])
5. Don't release `common` crate (used only by example programs)  ([#1065])

### 🚜 Refactor

1. Move various test util functions to test-utils crate ([#985])
2. Define and use a cow helper for transforms ([#1057])
3. Expand capability and usage of `Cow` helper for transforms ([#1061])


[#985]: https://github.com/delta-io/delta-kernel-rs/pull/985
[#1013]: https://github.com/delta-io/delta-kernel-rs/pull/1013
[#1042]: https://github.com/delta-io/delta-kernel-rs/pull/1042
[#1040]: https://github.com/delta-io/delta-kernel-rs/pull/1040
[#1022]: https://github.com/delta-io/delta-kernel-rs/pull/1022
[#1044]: https://github.com/delta-io/delta-kernel-rs/pull/1044
[#1019]: https://github.com/delta-io/delta-kernel-rs/pull/1019
[#1053]: https://github.com/delta-io/delta-kernel-rs/pull/1053
[#1046]: https://github.com/delta-io/delta-kernel-rs/pull/1046
[#1057]: https://github.com/delta-io/delta-kernel-rs/pull/1057
[#1061]: https://github.com/delta-io/delta-kernel-rs/pull/1061
[#1065]: https://github.com/delta-io/delta-kernel-rs/pull/1065
[#686]: https://github.com/delta-io/delta-kernel-rs/pull/686
[#1060]: https://github.com/delta-io/delta-kernel-rs/pull/1060
[#980]: https://github.com/delta-io/delta-kernel-rs/pull/980
[#1051]: https://github.com/delta-io/delta-kernel-rs/pull/1051


## [v0.12.1](https://github.com/delta-io/delta-kernel-rs/tree/v0.12.1/) (2025-06-05)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.12.0...v0.12.1)


### 🐛 Bug Fixes

1. Remove azure suffix range request ([#1006])


[#1006]: https://github.com/delta-io/delta-kernel-rs/pull/1006


## [v0.12.0](https://github.com/delta-io/delta-kernel-rs/tree/v0.12.0/) (2025-06-04)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.11.0...v0.12.0)

### 🏗️ Breaking changes
1. Remove `GlobalScanState`: instead use new `Scan` APIs directly (`logical_schema`, `physical_schema`, etc.) ([#947])
2. table feature enums are now `internal_api` (not public, unless `internal-api` flag is set) ([#998])

### 🚀 Features / new APIs

1. Use compacted log files in log-replay ([#950])
2. New `#[derive(IntoEngineData)]` proc macro ([#830])
3. Add support for kernel default expression evaluation ([#979])
4. **New: panic in debug builds if ListedLogFiles breaks invariants** ([#986])
5. Create visitor for getting In-commit Timestamp ([#897])
6. Binary searching utility function for timestamp to version conversion ([#896])
7. Enable "TimestampWithoutTimezone" table feature and add protocol validation for it ([#988])
8. add missing reader/writer features (variantType/clustered) ([#998])

### 🐛 Bug Fixes

1. Disable timestamp column's `maxValues` for data skipping ([#1003])

### 🚜 Refactor

1. Make KernelPredicateEvaluator trait dyn-compatible ([#994])


[#950]: https://github.com/delta-io/delta-kernel-rs/pull/950
[#830]: https://github.com/delta-io/delta-kernel-rs/pull/830
[#979]: https://github.com/delta-io/delta-kernel-rs/pull/979
[#994]: https://github.com/delta-io/delta-kernel-rs/pull/994
[#986]: https://github.com/delta-io/delta-kernel-rs/pull/986
[#897]: https://github.com/delta-io/delta-kernel-rs/pull/897
[#896]: https://github.com/delta-io/delta-kernel-rs/pull/896
[#988]: https://github.com/delta-io/delta-kernel-rs/pull/988
[#947]: https://github.com/delta-io/delta-kernel-rs/pull/947
[#1003]: https://github.com/delta-io/delta-kernel-rs/pull/1003
[#998]: https://github.com/delta-io/delta-kernel-rs/pull/998


## [v0.11.0](https://github.com/delta-io/delta-kernel-rs/tree/v0.11.0/) (2025-05-27)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.10.0...v0.11.0)

### 🏗️ Breaking changes
1. Add in-commit timestamp table feature ([#894])
2. Make `Error` non_exhaustive (will reduce future breaking changes!) ([#913])
3. `Scalar::Map` support ([#881])
   - New `Scalar::Map(MapData)` variant and `MapData` struct to describe `Scalar` maps.
   - New `visit_literal_map` FFI
4. Split out predicates as different from expressions ([#775]): pervasive change which moves some
   expressions to new predicate type.
5. Bump MSRV from 1.81 to 1.82 ([#942])
6. `DataSkippingPredicateEvaluator`'s associated types `TypedStat` and `IntStat` combined into one
   `ColumnStat` type ([#939])
7. Code movement in FFI crate ([#940]):
   - Rename `ffi::expressions::engine` mod as `kernel_visitor`
   - Rename `ffi::expressions::kernel` mod as `engine_visitor`
   - Move the `free_kernel_[expression|predicate]` functions to the `expressions` mod
   - Move the `EnginePredicate` struct to the `ffi::scan` module
8. Fix timestamp ntz in physical to logical cdf ([#948]): now `TableChangesScan::execute` returns
   a schema with `_commit_timestamp` of type `Timestamp` (UTC) instead of `TimestampNtz`.
9. Add TryIntoKernel/Arrow traits ([#946]): Removes old `From`/`Into` implementations for kernel
   schema types, replaces with `TryFromKernel`/`TryIntoKernel`/`TryFromArrow`/`TryIntoArrow`.
   Migration should be as simple as changing a `.try_into()` to a `.try_into_kernel()` or
   `.try_into_arrow()`.
10. Remove `SyncEngine` (now test-only), use `DefaultEngine` everywhere else ([#957])

### 🚀 Features / new APIs

1. Add `Snapshot::checkpoint()` & `Table::checkpoint()` API ([#797])
2. Add CRC ParsedLogPath ([#889])
3. Use arrow array builders in Scalar::to_array ([#905])
4. Add `domainMetadata` read support ([#875])
5. Support maps and arrays in literal_expression_transform ([#882])
6. Add `CheckpointWriter::finalize()` API ([#851])
7. `DataSkippingPredicate` dyn compatible ([#939]): `finish_eval_pred_junction` now takes `&dyn Iterator`
8. Store compacted log files in LogSegment ([#936])
9. Add CRC, FileSizeHistogram, and DeletedRecordCountsHistogram schemas ([#917])
10. Scan from previous result ([#829])
11. Include latest CRC in LogSegment ([#964])
12. CRC protocol+metadata visitor ([#972])
13. Make several types/function pub and fix their doc comments ([#977])
    - `KernelPredicateEvaluator` and `KernelPredicateEvaluatorDefaults` are now pub.
    - `DataSkippingPredicateEvaluator` is now pub.
    - add new type aliases `DirectDataSkippingPredicateEvaluator` and `IndirectDataSkippingPredicateEvaluator`
    - Arrow engine `evaluate_expression` and `evaluate_predicate` are now pub.
    - `Expression::predicate` renamed to `Expression::from_pred`

### 🐛 Bug Fixes

1. Fix incorrect results for `Scalar::Array::to_array` ([#905])
2. Use object_store::Path::from_url_path when appropriate ([#924])
3. Don't include modules via a macro ([#935])
4. Rustc 1.87 clippy fixes ([#955])
5. Allow CheckpointDataIterator to be used across await ([#961])
6. Remove `target-cpu=native` rustflags ([#960])
7. Rename `drop_null_container_values` to `allow_null_container_values` ([#965])
8. Make `ActionsBatch` fields pub for `internal-api` ([#983])

### 📚 Documentation

1. Add readme badges ([#904])

### 🚜 Refactor

1. Combine actions counts in `CheckpointVisitor` ([#883])
2. Simplify Display for Expression and Predicate ([#938])
3. Macro traits cleanup ([#967])
4. Remove redundant binary predicate operations ([#949])
5. Make arrow predicate eval directly invertible ([#956])
6. Add `ActionsBatch` ([#974])

### ⚙️ Chores/CI

1. Remove abs_diff since we have rust 1.81 ([#909])
2. Conditional compilation instead of suppressing clippy warnings ([#945])
3. Expose some more arrow utils via `internal-api` ([#971])
4. Use consistent naming of kernel data type in arrow eval tests ([#978])
5. Cargo doc workspace + all-features ([#981])


[#797]: https://github.com/delta-io/delta-kernel-rs/pull/797
[#909]: https://github.com/delta-io/delta-kernel-rs/pull/909
[#889]: https://github.com/delta-io/delta-kernel-rs/pull/889
[#904]: https://github.com/delta-io/delta-kernel-rs/pull/904
[#894]: https://github.com/delta-io/delta-kernel-rs/pull/894
[#905]: https://github.com/delta-io/delta-kernel-rs/pull/905
[#913]: https://github.com/delta-io/delta-kernel-rs/pull/913
[#881]: https://github.com/delta-io/delta-kernel-rs/pull/881
[#883]: https://github.com/delta-io/delta-kernel-rs/pull/883
[#875]: https://github.com/delta-io/delta-kernel-rs/pull/875
[#775]: https://github.com/delta-io/delta-kernel-rs/pull/775
[#924]: https://github.com/delta-io/delta-kernel-rs/pull/924
[#882]: https://github.com/delta-io/delta-kernel-rs/pull/882
[#851]: https://github.com/delta-io/delta-kernel-rs/pull/851
[#935]: https://github.com/delta-io/delta-kernel-rs/pull/935
[#942]: https://github.com/delta-io/delta-kernel-rs/pull/942
[#938]: https://github.com/delta-io/delta-kernel-rs/pull/938
[#939]: https://github.com/delta-io/delta-kernel-rs/pull/939
[#940]: https://github.com/delta-io/delta-kernel-rs/pull/940
[#945]: https://github.com/delta-io/delta-kernel-rs/pull/945
[#936]: https://github.com/delta-io/delta-kernel-rs/pull/936
[#955]: https://github.com/delta-io/delta-kernel-rs/pull/955
[#917]: https://github.com/delta-io/delta-kernel-rs/pull/917
[#961]: https://github.com/delta-io/delta-kernel-rs/pull/961
[#948]: https://github.com/delta-io/delta-kernel-rs/pull/948
[#960]: https://github.com/delta-io/delta-kernel-rs/pull/960
[#965]: https://github.com/delta-io/delta-kernel-rs/pull/965
[#967]: https://github.com/delta-io/delta-kernel-rs/pull/967
[#829]: https://github.com/delta-io/delta-kernel-rs/pull/829
[#949]: https://github.com/delta-io/delta-kernel-rs/pull/949
[#956]: https://github.com/delta-io/delta-kernel-rs/pull/956
[#946]: https://github.com/delta-io/delta-kernel-rs/pull/946
[#957]: https://github.com/delta-io/delta-kernel-rs/pull/957
[#964]: https://github.com/delta-io/delta-kernel-rs/pull/964
[#972]: https://github.com/delta-io/delta-kernel-rs/pull/972
[#974]: https://github.com/delta-io/delta-kernel-rs/pull/974
[#971]: https://github.com/delta-io/delta-kernel-rs/pull/971
[#978]: https://github.com/delta-io/delta-kernel-rs/pull/978
[#977]: https://github.com/delta-io/delta-kernel-rs/pull/977
[#981]: https://github.com/delta-io/delta-kernel-rs/pull/981
[#983]: https://github.com/delta-io/delta-kernel-rs/pull/983


## [v0.10.0](https://github.com/delta-io/delta-kernel-rs/tree/v0.10.0/) (2025-04-28)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.9.0...v0.10.0)


### 🏗️ Breaking changes
1. Updated dependencies, breaking updates: `itertools 0.14`, `thiserror 2`, and `strum 0.27` ([#814])
2. Rename `developer-visibility` feature flag to `internal-api` ([#834])
3. Tidy up AND/OR/NOT API and usage ([#842])
4. Rename VariadicExpression to JunctionExpression ([#841])
5. Enforce precision/scale correctness of Decimal types and values ([#857])
6. Expression system refactors
   - Make literal expressions more strict (removed `Into` trait impl) ([#867])
   - Remove nearly-unused expression `lt_eq`/`gt_eq` overloads ([#871])
   - Move expression transforms (`ExpressionTransform` and `ExpressionDepthChecker`) to own module ([#878])
   - Code movement in expression-related code (Reordered variants of the `BinaryExpressionOp` enum) ([#879])
7. Introduce the ability for consumers to add ObjectStore url handlers ([#873])
8. Update to arrow 55, drop arrow 53 support ([#885], [#903])

### 🚀 Features / new APIs

1. Add `CheckpointVisitor` in new `checkpoint` mod ([#738])
2. Add `CheckpointLogReplayProcessor` in new `checkpoints` mod ([#744])
3. Add `transaction.with_transaction_id()` API ([#824])
4. Add `snapshot.get_app_id_version(app_id, engine)` ([#862])
5. Overwrite logic in `write_json_file` for default & sync engine  ([#849])

### 🐛 Bug Fixes

1. default engine: Sort list results based on URL scheme ([#820])
2. `impl AllocateError for T: ExternEngine` ([#856])
3. Disable predicate pushdown in `Scan::execute` ([#861])

### 📚 Documentation

1. Correct docstring for `DefaultEngine::new` ([#821])
2. Remove `acceptance` from `rust-analyzer.cargo.features` in README ([#858])

### 🚜 Refactor

1. Rename `predicates` mod to `kernel_predicates` ([#822])
2. Code movement to tidy up ffi ([#840])
3. Grab bag of cosmetic tweaks and comment updates ([#848])
4. New `#[internal_api]` macro instead of `visibility` crate ([#835])
5. Expression transforms use new recurse_into_children helper ([#869])
6. Minor test improvements ([#872])

### ⚙️ Chores/CI

1. Remove unused dependencies ([#863])
2. Test code uses Expr shorthand for Expression ([#866])
3. Arrow DefaultExpressionEvaluator need not box its inner expression ([#868])


[#738]: https://github.com/delta-io/delta-kernel-rs/pull/738
[#821]: https://github.com/delta-io/delta-kernel-rs/pull/821
[#822]: https://github.com/delta-io/delta-kernel-rs/pull/822
[#820]: https://github.com/delta-io/delta-kernel-rs/pull/820
[#814]: https://github.com/delta-io/delta-kernel-rs/pull/814
[#744]: https://github.com/delta-io/delta-kernel-rs/pull/744
[#840]: https://github.com/delta-io/delta-kernel-rs/pull/840
[#834]: https://github.com/delta-io/delta-kernel-rs/pull/834
[#842]: https://github.com/delta-io/delta-kernel-rs/pull/842
[#841]: https://github.com/delta-io/delta-kernel-rs/pull/841
[#848]: https://github.com/delta-io/delta-kernel-rs/pull/848
[#835]: https://github.com/delta-io/delta-kernel-rs/pull/835
[#856]: https://github.com/delta-io/delta-kernel-rs/pull/856
[#824]: https://github.com/delta-io/delta-kernel-rs/pull/824
[#849]: https://github.com/delta-io/delta-kernel-rs/pull/849
[#863]: https://github.com/delta-io/delta-kernel-rs/pull/863
[#858]: https://github.com/delta-io/delta-kernel-rs/pull/858
[#862]: https://github.com/delta-io/delta-kernel-rs/pull/862
[#866]: https://github.com/delta-io/delta-kernel-rs/pull/866
[#857]: https://github.com/delta-io/delta-kernel-rs/pull/857
[#861]: https://github.com/delta-io/delta-kernel-rs/pull/861
[#867]: https://github.com/delta-io/delta-kernel-rs/pull/867
[#868]: https://github.com/delta-io/delta-kernel-rs/pull/868
[#869]: https://github.com/delta-io/delta-kernel-rs/pull/869
[#871]: https://github.com/delta-io/delta-kernel-rs/pull/871
[#872]: https://github.com/delta-io/delta-kernel-rs/pull/872
[#878]: https://github.com/delta-io/delta-kernel-rs/pull/878
[#873]: https://github.com/delta-io/delta-kernel-rs/pull/873
[#879]: https://github.com/delta-io/delta-kernel-rs/pull/879
[#885]: https://github.com/delta-io/delta-kernel-rs/pull/885
[#903]: https://github.com/delta-io/delta-kernel-rs/pull/903


## [v0.9.0](https://github.com/delta-io/delta-kernel-rs/tree/v0.9.0/) (2025-04-08)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.8.0...v0.9.0)

### 🏗️ Breaking changes
1. Change `MetadataValue::Number(i32)` to `MetadataValue::Number(i64)` ([#733])
2. Get prefix from offset path: `DefaultEngine::new` no longer requires a `table_root` parameter
   and `list_from` consistently returns keys greater than the offset ([#699])
3. Make `snapshot.schema()` return a `SchemaRef` ([#751])
4. Make `visit_expression_internal` private, and `unwrap_kernel_expression` pub(crate) ([#767])
5. Make actions types `pub(crate)` instead of `pub` ([#405])
6. New `null_row` ExpressionHandler API ([#662])
7. Rename enums `ReaderFeatures` -> `ReaderFeature` and `WriterFeatures` -> `WriterFeature` ([#802])
8. Remove `get_` prefix from engine getters ([#804])
9. Rename `FileSystemClient` to `StorageHandler` ([#805])
10. Adopt types for table features (New `ReadFeature::Unknown(String)` and
    (`WriterFeature::Unknown(String)`) ([#684])
11. Renamed `ScanData` to `ScanMetadata` ([#817])
    - rename `ScanData` to `ScanMetadata`
    - rename `Scan::scan_data()` to `Scan::scan_metadata()`
    - (ffi) rename `free_kernel_scan_data()` to `free_scan_metadata_iter()`
    - (ffi) rename `kernel_scan_data_next()` to `scan_metadata_next()`
    - (ffi) rename `visit_scan_data()` to `visit_scan_metadata()`
    - (ffi) rename `kernel_scan_data_init()` to `scan_metadata_iter_init()`
    - (ffi) rename `KernelScanDataIterator` to `ScanMetadataIterator`
    - (ffi) rename `SharedScanDataIterator` to `SharedScanMetadataIterator`
12. `ScanMetadata` is now a struct (instead of tuple) with new `FiltereEngineData` type  ([#768])

### 🚀 Features / new APIs

1. (`v2Checkpoint`) Extract & insert sidecar batches in `replay`'s action iterator ([#679])
2. Support the `v2Checkpoint` reader/writer feature ([#685])
3. Add check for whether `appendOnly` table feature is supported or enabled  ([#664])
4. Add basic partition pruning support ([#713])
5. Add `DeletionVectors` to supported writer features ([#735])
6. Add writer version 2/invariant table feature support ([#734])
7. Improved pre-signed URL checks ([#760])
8. Add `CheckpointMetadata` action ([#781])
9. Add classic and uuid parquet checkpoint path generation ([#782])
10. New `Snapshot::try_new_from()` API ([#549])

### 🐛 Bug Fixes

1. Return `Error::unsupported` instead of panic in `Scalar::to_array(MapType)` ([#757])
2. Remove 'default-members' in workspace, default to all crates ([#752])
3. Update compilation error and clippy lints for rustc 1.86 ([#800])

### 🚜 Refactor

1. Split up `arrow_expression` module ([#750])
2. Flatten deeply nested match statement ([#756])
3. Simplify predicate evaluation by supporting inversion ([#761])
4. Rename `LogSegment::replay` to `LogSegment::read_actions` ([#766])
5. Extract deduplication logic from `AddRemoveDedupVisitor` into embeddable `FileActionsDeduplicator` ([#769])
6. Move testing helper function to `test_utils` mod ([#794])
7. Rename `_last_checkpoint` from `CheckpointMetadata` to `LastCheckpointHint` ([#789])
8. Use ExpressionTransform instead of adhoc expression traversals ([#803])
9. Extract log replay processing structure into `LogReplayProcessor` trait ([#774])

### 🧪 Testing

1. Add V2 checkpoint read support integration tests ([#690])

### ⚙️ Chores/CI

1. Use maintained action to setup rust toolchain ([#585])

### Other

1. Update HDFS dependencies ([#689])
2. Add .cargo/config.toml with native instruction codegen ([#772])


[#679]: https://github.com/delta-io/delta-kernel-rs/pull/679
[#685]: https://github.com/delta-io/delta-kernel-rs/pull/685
[#689]: https://github.com/delta-io/delta-kernel-rs/pull/689
[#664]: https://github.com/delta-io/delta-kernel-rs/pull/664
[#690]: https://github.com/delta-io/delta-kernel-rs/pull/690
[#713]: https://github.com/delta-io/delta-kernel-rs/pull/713
[#735]: https://github.com/delta-io/delta-kernel-rs/pull/735
[#734]: https://github.com/delta-io/delta-kernel-rs/pull/734
[#733]: https://github.com/delta-io/delta-kernel-rs/pull/733
[#585]: https://github.com/delta-io/delta-kernel-rs/pull/585
[#750]: https://github.com/delta-io/delta-kernel-rs/pull/750
[#756]: https://github.com/delta-io/delta-kernel-rs/pull/756
[#757]: https://github.com/delta-io/delta-kernel-rs/pull/757
[#699]: https://github.com/delta-io/delta-kernel-rs/pull/699
[#752]: https://github.com/delta-io/delta-kernel-rs/pull/752
[#751]: https://github.com/delta-io/delta-kernel-rs/pull/751
[#761]: https://github.com/delta-io/delta-kernel-rs/pull/761
[#760]: https://github.com/delta-io/delta-kernel-rs/pull/760
[#766]: https://github.com/delta-io/delta-kernel-rs/pull/766
[#767]: https://github.com/delta-io/delta-kernel-rs/pull/767
[#405]: https://github.com/delta-io/delta-kernel-rs/pull/405
[#772]: https://github.com/delta-io/delta-kernel-rs/pull/772
[#662]: https://github.com/delta-io/delta-kernel-rs/pull/662
[#769]: https://github.com/delta-io/delta-kernel-rs/pull/769
[#794]: https://github.com/delta-io/delta-kernel-rs/pull/794
[#781]: https://github.com/delta-io/delta-kernel-rs/pull/781
[#789]: https://github.com/delta-io/delta-kernel-rs/pull/789
[#800]: https://github.com/delta-io/delta-kernel-rs/pull/800
[#802]: https://github.com/delta-io/delta-kernel-rs/pull/802
[#803]: https://github.com/delta-io/delta-kernel-rs/pull/803
[#774]: https://github.com/delta-io/delta-kernel-rs/pull/774
[#804]: https://github.com/delta-io/delta-kernel-rs/pull/804
[#782]: https://github.com/delta-io/delta-kernel-rs/pull/782
[#805]: https://github.com/delta-io/delta-kernel-rs/pull/805
[#549]: https://github.com/delta-io/delta-kernel-rs/pull/549
[#684]: https://github.com/delta-io/delta-kernel-rs/pull/684
[#817]: https://github.com/delta-io/delta-kernel-rs/pull/817
[#768]: https://github.com/delta-io/delta-kernel-rs/pull/768


## [v0.8.0](https://github.com/delta-io/delta-kernel-rs/tree/v0.8.0/) (2025-03-04)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.7.0...v0.8.0)

### 🏗️ Breaking changes

1. ffi: `get_partition_column_count` and `get_partition_columns` now take a `Snapshot` instead of a
   `Scan` ([#697])
2. ffi: expression visitor callback `visit_literal_decimal` now takes `i64` for the upper half of a 128-bit int value  ([#724])
3. - `DefaultJsonHandler::with_readahead()` renamed to `DefaultJsonHandler::with_buffer_size()` ([#711])
4. DefaultJsonHandler's defaults changed:
  - default buffer size: 10 => 1000 requests/files
  - default batch size: 1024 => 1000 rows
5. Bump MSRV to rustc 1.81 ([#725])

### 🐛 Bug Fixes

1. Pin `chrono` version to fix arrow compilation failure ([#719])

### ⚡ Performance

1. Replace default engine JSON reader's `FileStream` with concurrent futures ([#711])


[#719]: https://github.com/delta-io/delta-kernel-rs/pull/719
[#724]: https://github.com/delta-io/delta-kernel-rs/pull/724
[#697]: https://github.com/delta-io/delta-kernel-rs/pull/697
[#725]: https://github.com/delta-io/delta-kernel-rs/pull/725
[#711]: https://github.com/delta-io/delta-kernel-rs/pull/711


## [v0.7.0](https://github.com/delta-io/delta-kernel-rs/tree/v0.7.0/) (2025-02-24)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.6.1...v0.7.0)

### 🏗️ Breaking changes
1. Read transforms are now communicated via expressions ([#607], [#612], [#613], [#614]) This includes:
    - `ScanData` now includes a third tuple field: a row-indexed vector of transforms to apply to the `EngineData`.
    - Adds a new `scan::state::transform_to_logical` function that encapsulates the boilerplate of applying the transform expression
    - Removes `scan_action_iter` API and `logical_to_physical` API
    - Removes `column_mapping_mode` from `GlobalScanState`
    - ffi: exposes methods to get an expression evaluator and evaluate an expression from c
    - read-table example: Removes `add_partition_columns` in arrow.c
    - read-table example: adds an `apply_transform` function in arrow.c
2. ffi: support field nullability in schema visitor ([#656])
3. ffi: expose metadata in SchemaEngineVisitor ffi api ([#659])
4. ffi: new `visit_schema` FFI now operates on a `Schema` instead of a `Snapshot` ([#683], [#709])
5. Introduced feature flags (`arrow_54` and `arrow_53`) to select major arrow versions ([#654], [#708], [#717])

### 🚀 Features / new APIs

1. Read `partition_values` in `RemoveVisitor` and remove `break` in `RowVisitor` for `RemoveVisitor` ([#633])
2. Add the in-commit timestamp field to CommitInfo ([#581])
3. Support NOT and column expressions in eval_sql_where ([#653])
4. Add check for schema read compatibility ([#554])
5. Introduce `TableConfiguration` to jointly manage metadata, protocol, and table properties ([#644])
6. Add visitor `SidecarVisitor` and `Sidecar` action struct  ([#673])
7. Add in-commit timestamps table properties ([#558])
8. Support writing to writer version 1 ([#693])
9. ffi: new `logical_schema` FFI to get the logical schema of a snapshot ([#709])

### 🐛 Bug Fixes

1. Incomplete multi-part checkpoint handling when no hint is provided ([#641])
2. Consistent PartialEq for Scalar ([#677])
3. Cargo fmt does not handle mods defined in macros ([#676])
4. Ensure properly nested null masks for parquet reads ([#692])
5. Handle predicates on non-nullable columns without stats ([#700])

### 📚 Documentation

1. Update readme to reflect tracing feature is needed for read-table ([#619])
2. Clarify `JsonHandler` semantics on EngineData ordering ([#635])

### 🚜 Refactor

1. Make [non] nullable struct fields easier to create ([#646])
2. Make eval_sql_where available to DefaultPredicateEvaluator ([#627])

### 🧪 Testing

1. Port cdf tests from delta-spark to kernel ([#611])

### ⚙️ Chores/CI

1. Fix some typos ([#643])
2. Release script publishing fixes ([#638])

[#638]: https://github.com/delta-io/delta-kernel-rs/pull/638
[#643]: https://github.com/delta-io/delta-kernel-rs/pull/643
[#619]: https://github.com/delta-io/delta-kernel-rs/pull/619
[#635]: https://github.com/delta-io/delta-kernel-rs/pull/635
[#633]: https://github.com/delta-io/delta-kernel-rs/pull/633
[#611]: https://github.com/delta-io/delta-kernel-rs/pull/611
[#581]: https://github.com/delta-io/delta-kernel-rs/pull/581
[#646]: https://github.com/delta-io/delta-kernel-rs/pull/646
[#627]: https://github.com/delta-io/delta-kernel-rs/pull/627
[#641]: https://github.com/delta-io/delta-kernel-rs/pull/641
[#653]: https://github.com/delta-io/delta-kernel-rs/pull/653
[#607]: https://github.com/delta-io/delta-kernel-rs/pull/607
[#656]: https://github.com/delta-io/delta-kernel-rs/pull/656
[#554]: https://github.com/delta-io/delta-kernel-rs/pull/554
[#644]: https://github.com/delta-io/delta-kernel-rs/pull/644
[#659]: https://github.com/delta-io/delta-kernel-rs/pull/659
[#612]: https://github.com/delta-io/delta-kernel-rs/pull/612
[#677]: https://github.com/delta-io/delta-kernel-rs/pull/677
[#676]: https://github.com/delta-io/delta-kernel-rs/pull/676
[#673]: https://github.com/delta-io/delta-kernel-rs/pull/673
[#613]: https://github.com/delta-io/delta-kernel-rs/pull/613
[#558]: https://github.com/delta-io/delta-kernel-rs/pull/558
[#692]: https://github.com/delta-io/delta-kernel-rs/pull/692
[#700]: https://github.com/delta-io/delta-kernel-rs/pull/700
[#683]: https://github.com/delta-io/delta-kernel-rs/pull/683
[#654]: https://github.com/delta-io/delta-kernel-rs/pull/654
[#693]: https://github.com/delta-io/delta-kernel-rs/pull/693
[#614]: https://github.com/delta-io/delta-kernel-rs/pull/614
[#709]: https://github.com/delta-io/delta-kernel-rs/pull/709
[#708]: https://github.com/delta-io/delta-kernel-rs/pull/708
[#717]: https://github.com/delta-io/delta-kernel-rs/pull/717


## [v0.6.1](https://github.com/delta-io/delta-kernel-rs/tree/v0.6.1/) (2025-01-10)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.6.0...v0.6.1)


### 🚀 Features / new APIs

1. New feature flag `default-engine-rustls` ([#572])

### 🐛 Bug Fixes

1. Allow partition value timestamp to be ISO8601 formatted string ([#622])
2. Fix stderr output for handle tests ([#630])

### ⚙️ Chores/CI

1. Expand the arrow version range to allow arrow v54 ([#616])
2. Update to CodeCov @v5 ([#608])

### Other

1. Fix msrv check by pinning `home` dependency ([#605])
2. Add release script ([#636])


[#605]: https://github.com/delta-io/delta-kernel-rs/pull/605
[#608]: https://github.com/delta-io/delta-kernel-rs/pull/608
[#622]: https://github.com/delta-io/delta-kernel-rs/pull/622
[#630]: https://github.com/delta-io/delta-kernel-rs/pull/630
[#572]: https://github.com/delta-io/delta-kernel-rs/pull/572
[#616]: https://github.com/delta-io/delta-kernel-rs/pull/616
[#636]: https://github.com/delta-io/delta-kernel-rs/pull/636


## [v0.6.0](https://github.com/delta-io/delta-kernel-rs/tree/v0.6.0/) (2024-12-17)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.5.0...v0.6.0)

**API Changes**

*Breaking*
1. `Scan::execute` takes an `Arc<dyn EngineData>` now ([#553])
2. `StructField::physical_name` no longer takes a `ColumnMapping` argument ([#543])
3. removed `ColumnMappingMode` `Default` implementation ([#562])
4. Remove lifetime requirement on `Scan::execute` ([#588])
5. `scan::Scan::predicate` renamed as `physical_predicate` to eliminate ambiguity ([#512])
6. `scan::log_replay::scan_action_iter` now takes fewer (and different) params. ([#512])
7. `Expression::Unary`, `Expression::Binary`, and `Expression::Variadic` now wrap a struct of the
   same name containing their fields ([#530])
8. Moved `delta_kernel::engine::parquet_stats_skipping` module to
   `delta_kernel::predicate::parquet_stats_skipping` ([#602])
9. New `Error` variants `Error::ChangeDataFeedIncompatibleSchema` and `Error::InvalidCheckpoint`
   ([#593])

*Additions*
1. Ability to read a table's change data feed with new TableChanges API! See new `table_changes`
   module as well as the 'read-table-changes' example ([#597]). Changes include:
  - Implement Log Replay for Change Data Feed ([#540])
  - `ScanFile` expression and visitor for CDF ([#546])
  - Resolve deletion vectors to find inserted and removed rows for CDF ([#568])
  - Helper methods for CDF Physical to Logical Transformation ([#579])
  - `TableChangesScan::execute` and end to end testing for CDF ([#580])
  - `TableChangesScan::schema` method to get logical schema ([#589])
2. Enable relaying log events via FFI ([#542])

**Implemented enhancements:**
- Define an ExpressionTransform trait ([#530])
- [chore] appease clippy in rustc 1.83 ([#557])
- Simplify column mapping mode handling ([#543])
- Adding some more miri tests ([#503])
- Data skipping correctly handles nested columns and column mapping ([#512])
- Engines now return FileMeta with correct millisecond timestamps ([#565])

**Fixed bugs:**
- don't use std abs_diff, put it in test_utils instead, run tests with msrv in action ([#596])
- (CDF) Add fix for sv extension ([#591])
- minimal CI fixes in arrow integration test and semver check ([#548])

[#503]: https://github.com/delta-io/delta-kernel-rs/pull/503
[#512]: https://github.com/delta-io/delta-kernel-rs/pull/512
[#530]: https://github.com/delta-io/delta-kernel-rs/pull/530
[#540]: https://github.com/delta-io/delta-kernel-rs/pull/540
[#542]: https://github.com/delta-io/delta-kernel-rs/pull/542
[#543]: https://github.com/delta-io/delta-kernel-rs/pull/543
[#546]: https://github.com/delta-io/delta-kernel-rs/pull/546
[#548]: https://github.com/delta-io/delta-kernel-rs/pull/548
[#553]: https://github.com/delta-io/delta-kernel-rs/pull/553
[#557]: https://github.com/delta-io/delta-kernel-rs/pull/557
[#562]: https://github.com/delta-io/delta-kernel-rs/pull/562
[#565]: https://github.com/delta-io/delta-kernel-rs/pull/565
[#568]: https://github.com/delta-io/delta-kernel-rs/pull/568
[#579]: https://github.com/delta-io/delta-kernel-rs/pull/579
[#580]: https://github.com/delta-io/delta-kernel-rs/pull/580
[#588]: https://github.com/delta-io/delta-kernel-rs/pull/588
[#589]: https://github.com/delta-io/delta-kernel-rs/pull/589
[#591]: https://github.com/delta-io/delta-kernel-rs/pull/591
[#593]: https://github.com/delta-io/delta-kernel-rs/pull/593
[#596]: https://github.com/delta-io/delta-kernel-rs/pull/596
[#597]: https://github.com/delta-io/delta-kernel-rs/pull/597
[#602]: https://github.com/delta-io/delta-kernel-rs/pull/602


## [v0.5.0](https://github.com/delta-io/delta-kernel-rs/tree/v0.5.0/) (2024-11-26)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.4.0...0.5.0)

**API Changes**

*Breaking*

1. `Expression::Column(String)` is now `Expression::Column(ColumnName)` [\#400]
2. delta_kernel_ffi::expressions moved into two modules:
   `delta_kernel_ffi::expressions::engine` and `delta_kernel_ffi::expressions::kernel` [\#363]
3. FFI: removed (hazardous) `impl From` for `KernelStringSlize` and added `unsafe` constructor
   instead [\#441]
4. Moved `LogSegment` into its own module (`log_segment::LogSegment`) [\#438]
5. Renamed `EngineData::length` as `EngineData::len` [\#471]
6. New `AsAny` trait: `AsAny: Any + Send + Sync` required bound on all engine traits [\#450]
7. Rename `mod features` to `mod table_features` [\#454]
8. LogSegment fields renamed: `commit_files` -> `ascending_commit_files` and `checkpoint_files` ->
    `checkpoint_parts` [\#495]
9. Added minimum-supported rust version: currenly rust 1.80 [\#504]
10. Improved row visitor API: renamed `EngineData::extract` as `EngineData::visit_rows`, and
    `DataVisitor` trait renamed as `RowVisitor` [\#481]
11. FFI: New `mod engine_data` and `mod error` (moved `Error` to `error::Error`) [\#537]
12. new error types: `InvalidProtocol`, `InvalidCommitInfo`, `MissingCommitInfo`,
    `FileAlreadyExists`, `Unsupported`, `ParseIntervalError`, `ChangeDataFeedUnsupported`

*Additions*

1. New `ColumnName`, `column_name!`, `column_expr!` for structured column name parsing. [\#400]
   [\#467]
2. New `Engine` API `write_json_file()` for atomically writing JSON [\#370]
3. New `Transaction` API for creating transactions, adding commit info and write metadata, and
   commiting the transaction to the table. Includes `Table.new_transaction()`,
   `Transaction.write_context()`, `Transaction.with_commit_info`, `Transaction.with_operation()`,
   `Transaction.with_write_metadata()`, and `Transaction.commit()` [\#370] [\#393]
4. FFI: Visitor for converting kernel expressions to engine expressions. See the new example at
   `ffi/examples/visit-expression/` [\#363]
5. FFI: New `TryFromStringSlice` trait and `kernel_string_slice` macro [\#441]
6. New `DefaultEngine` engine implementation for writing parquet: `write_parquet_file()` [\#393]
7. Added support for parsing comma-separated column name lists:
   `ColumnName::parse_column_name_list()` [\#458]
9. New `VacuumProtocolCheck` table feature [\#454]
10. `DvInfo` now implements `Clone`, `PartialEq`, and `Eq` [\#468]
11. `Stats` now implements `Debug`, `Clone`, `PartialEq`, and `Eq` [\#468]
12. Added `Cdc` action support [\#506]
13. (early CDF read support) New `TableChanges` type to read CDF from a table between versions
    [\#505]
14. (early CDF read support) Builder for scans on `TableChanges` [\#521]
15. New `TableProperties` struct which can parse tables' `metadata.configuration` [\#453] [\#536]

**Implemented enhancements:**
- FFI examples now use AddressSanitizer [\#447]
- `ColumnName` now tracks a path of field names instead of a simple string [\#445]
- use `ParsedLogPaths` for files in `LogSegment` [\#472]
- FFI: added Miri support for tests [\#470]
- check table URI has trailing slash [\#432]
- build `cargo docs` in CI [\#479]
- new `test-utils` crate [\#477]
- added proper protocol validation (both parsing correctness and semantic correctness) [\#454]
  [\#493]
- harmonize predicate evaluation between delta stats and parquet footer stats [\#420]
- more log path tests [\#485]
- `ensure_read_supported` and `ensure_write_supported` APIs [\#518]
- include NOTICE and LICENSE in published crates [\#520]
- FFI: factored out read_table kernel utils into `kernel_utils.h/c` [\#539]
- simplified log replay visitor and avoid materializing Add/Remove actions [\#494]
- simplified schema transform API [\#531]
- support arrow view types in conversion from `ArrowDataType` to kernel's `DataType` [\#533]

**Fixed bugs:**

- **Disabled missing-column row group skipping**: The optimization to treat a physically missing
  column as all-null is unsound, if the schema was not already verified to prove that the table's
  logical schema actually includes the missing column. We disable it until we can add the necessary
  validation. [\#435]
- fixed leaks in read_table FFI example [\#449]
- fixed read_table compilation on windows [\#455]
- fixed various predicate eval bugs [\#420]

[\#400]: https://github.com/delta-io/delta-kernel-rs/pull/400
[\#370]: https://github.com/delta-io/delta-kernel-rs/pull/370
[\#363]: https://github.com/delta-io/delta-kernel-rs/pull/363
[\#435]: https://github.com/delta-io/delta-kernel-rs/pull/435
[\#447]: https://github.com/delta-io/delta-kernel-rs/pull/447
[\#449]: https://github.com/delta-io/delta-kernel-rs/pull/449
[\#441]: https://github.com/delta-io/delta-kernel-rs/pull/441
[\#455]: https://github.com/delta-io/delta-kernel-rs/pull/455
[\#445]: https://github.com/delta-io/delta-kernel-rs/pull/445
[\#393]: https://github.com/delta-io/delta-kernel-rs/pull/393
[\#458]: https://github.com/delta-io/delta-kernel-rs/pull/458
[\#438]: https://github.com/delta-io/delta-kernel-rs/pull/438
[\#468]: https://github.com/delta-io/delta-kernel-rs/pull/468
[\#472]: https://github.com/delta-io/delta-kernel-rs/pull/472
[\#470]: https://github.com/delta-io/delta-kernel-rs/pull/470
[\#471]: https://github.com/delta-io/delta-kernel-rs/pull/471
[\#432]: https://github.com/delta-io/delta-kernel-rs/pull/432
[\#479]: https://github.com/delta-io/delta-kernel-rs/pull/479
[\#477]: https://github.com/delta-io/delta-kernel-rs/pull/477
[\#450]: https://github.com/delta-io/delta-kernel-rs/pull/450
[\#454]: https://github.com/delta-io/delta-kernel-rs/pull/454
[\#467]: https://github.com/delta-io/delta-kernel-rs/pull/467
[\#493]: https://github.com/delta-io/delta-kernel-rs/pull/493
[\#495]: https://github.com/delta-io/delta-kernel-rs/pull/495
[\#420]: https://github.com/delta-io/delta-kernel-rs/pull/420
[\#485]: https://github.com/delta-io/delta-kernel-rs/pull/485
[\#504]: https://github.com/delta-io/delta-kernel-rs/pull/504
[\#506]: https://github.com/delta-io/delta-kernel-rs/pull/506
[\#518]: https://github.com/delta-io/delta-kernel-rs/pull/518
[\#520]: https://github.com/delta-io/delta-kernel-rs/pull/520
[\#505]: https://github.com/delta-io/delta-kernel-rs/pull/505
[\#481]: https://github.com/delta-io/delta-kernel-rs/pull/481
[\#521]: https://github.com/delta-io/delta-kernel-rs/pull/521
[\#453]: https://github.com/delta-io/delta-kernel-rs/pull/453
[\#536]: https://github.com/delta-io/delta-kernel-rs/pull/536
[\#539]: https://github.com/delta-io/delta-kernel-rs/pull/539
[\#537]: https://github.com/delta-io/delta-kernel-rs/pull/537
[\#494]: https://github.com/delta-io/delta-kernel-rs/pull/494
[\#533]: https://github.com/delta-io/delta-kernel-rs/pull/533
[\#531]: https://github.com/delta-io/delta-kernel-rs/pull/531


## [v0.4.1](https://github.com/delta-io/delta-kernel-rs/tree/v0.4.1/) (2024-10-28)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.4.0...v0.4.1)

**API Changes**

None.

**Fixed bugs:**

- **Disabled missing-column row group skipping**: The optimization to treat a physically missing
column as all-null is unsound, if the schema was not already verified to prove that the table's
logical schema actually includes the missing column. We disable it until we can add the necessary
validation. [\#435]

[\#435]: https://github.com/delta-io/delta-kernel-rs/pull/435

## [v0.4.0](https://github.com/delta-io/delta-kernel-rs/tree/v0.4.0/) (2024-10-23)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.3.1...v0.4.0)

**API Changes**

*Breaking*

1. `pub ScanResult.mask` field made private and only accessible as `ScanResult.raw_mask()` method [\#374]
2. new `ReaderFeatures` enum variant: `TypeWidening` and `TypeWideningPreview` [\#335]
3. new `WriterFeatures` enum variant: `TypeWidening` and `TypeWideningPreview` [\#335]
4. new `Error` enum variant: `InvalidLogPath` when kernel is unable to parse the name of a log path [\#347]
5. Module moved: `mod delta_kernel::transaction` -> `mod delta_kernel::actions::set_transaction` [\#386]
6. change `default-feature` to be none (removed `sync-engine` by default. If downstream users relied on this, turn on `sync-engine` feature or specific arrow-related feature flags to pull in the pieces needed) [\#339]
7. `Scan`'s `execute(..)` method now returns a lazy iterator instead of materializing a `Vec<ScanResult>`. You can trivially migrate to the new API (and force eager materialization by using `.collect()` or the like on the returned iterator) [\#340]
8. schema and expression FFI moved to their own `mod delta_kernel_ffi::schema` and `mod delta_kernel_ffi::expressions` [\#360]
9. Parquet and JSON readers in `Engine` trait now take `Arc<Expression>` (aliased to `ExpressionRef`) instead of `Expression` [\#364]
10. `StructType::new(..)` now takes an `impl IntoIterator<Item = StructField>` instead of `Vec<StructField>` [\#385]
11. `DataType::struct_type(..)` now takes an `impl IntoIterator<Item = StructField>` instead of `Vec<StructField>` [\#385]
12. removed `DataType::array_type(..)` API: there is already an `impl From<ArrayType> for DataType` [\#385]
13. `Expression::struct_expr(..)` renamed to `Expression::struct_from(..)` [\#399]
14. lots of expressions take `impl Into<Self>` or `impl Into<Expression>` instead of just `Self`/`Expression` now [\#399]
15. remove `log_replay_iter` and `process_batch` APIs in `scan::log_replay` [\#402]

*Additions*

1. remove feature flag requirement for `impl GetData` on `()` [\#334]
2. new `full_mask()` method on `ScanResult` [\#374]
3. `StructType::try_new(fields: impl IntoIterator<Item = StructField>)` [\#385]
4. `DataType::try_struct_type(fields: impl IntoIterator<Item = StructField>)` [\#385]
5. `StructField.metadata_with_string_values(&self) -> HashMap<String, String>` to materialize and return our metadata into a hashmap [\#331]

**Implemented enhancements:**

- support reading tables with type widening in default engine [\#335]
- add predicate to protocol and metadata log replay for pushdown [\#336] and [\#343]
- support annotation (macro) for nullable values in a container (for `#[derive(Schema)]`) [\#342]
- new `ParsedLogPath` type for better log path parsing [\#347]
- implemented row group skipping for default engine parquet readers and new utility trait for stats-based skipping logic [\#357], [\#362], [\#381]
- depend on wider arrow versions and add arrow integration testing [\#366] and [\#413]
- added semver testing to CI [\#369], [\#383], [\#384]
- new `SchemaTransform` trait and usage in column mapping and data skipping [\#395] and [\#398]
- arrow expression evaluation improvements [\#401]
- replace panics with `to_compiler_error` in macros [\#409]

**Fixed bugs:**

- output of arrow expression evaluation now applies/validates output schema in default arrow expression handler [\#331]
- add `arrow-buffer` to `arrow-expression` feature [\#332]
- fix bug with out-of-date last checkpoint [\#354]
- fixed broken sync engine json parsing and harmonized sync/async json parsing [\#373]
- filesystem client now always returns a sorted list [\#344]

[\#331]: https://github.com/delta-io/delta-kernel-rs/pull/331
[\#332]: https://github.com/delta-io/delta-kernel-rs/pull/332
[\#334]: https://github.com/delta-io/delta-kernel-rs/pull/334
[\#335]: https://github.com/delta-io/delta-kernel-rs/pull/335
[\#336]: https://github.com/delta-io/delta-kernel-rs/pull/336
[\#337]: https://github.com/delta-io/delta-kernel-rs/pull/337
[\#339]: https://github.com/delta-io/delta-kernel-rs/pull/339
[\#340]: https://github.com/delta-io/delta-kernel-rs/pull/340
[\#342]: https://github.com/delta-io/delta-kernel-rs/pull/342
[\#343]: https://github.com/delta-io/delta-kernel-rs/pull/343
[\#344]: https://github.com/delta-io/delta-kernel-rs/pull/344
[\#347]: https://github.com/delta-io/delta-kernel-rs/pull/347
[\#354]: https://github.com/delta-io/delta-kernel-rs/pull/354
[\#357]: https://github.com/delta-io/delta-kernel-rs/pull/357
[\#360]: https://github.com/delta-io/delta-kernel-rs/pull/360
[\#362]: https://github.com/delta-io/delta-kernel-rs/pull/362
[\#364]: https://github.com/delta-io/delta-kernel-rs/pull/364
[\#366]: https://github.com/delta-io/delta-kernel-rs/pull/366
[\#369]: https://github.com/delta-io/delta-kernel-rs/pull/369
[\#373]: https://github.com/delta-io/delta-kernel-rs/pull/373
[\#374]: https://github.com/delta-io/delta-kernel-rs/pull/374
[\#381]: https://github.com/delta-io/delta-kernel-rs/pull/381
[\#383]: https://github.com/delta-io/delta-kernel-rs/pull/383
[\#384]: https://github.com/delta-io/delta-kernel-rs/pull/384
[\#385]: https://github.com/delta-io/delta-kernel-rs/pull/385
[\#386]: https://github.com/delta-io/delta-kernel-rs/pull/386
[\#395]: https://github.com/delta-io/delta-kernel-rs/pull/395
[\#398]: https://github.com/delta-io/delta-kernel-rs/pull/398
[\#399]: https://github.com/delta-io/delta-kernel-rs/pull/399
[\#401]: https://github.com/delta-io/delta-kernel-rs/pull/401
[\#402]: https://github.com/delta-io/delta-kernel-rs/pull/402
[\#409]: https://github.com/delta-io/delta-kernel-rs/pull/409
[\#413]: https://github.com/delta-io/delta-kernel-rs/pull/413


## [v0.3.1](https://github.com/delta-io/delta-kernel-rs/tree/v0.3.1/) (2024-09-10)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.3.0...v0.3.1)

**API Changes**

*Additions*

1. Two new binary expressions: `In` and `NotIn`, as well as a new `Scalar::Array` variant to represent arrays in the expression framework [\#270](https://github.com/delta-io/delta-kernel-rs/pull/270) NOTE: exact API for these expressions is still evolving.

**Implemented enhancements:**

- Enabled more golden table tests [\#301](https://github.com/delta-io/delta-kernel-rs/pull/301)

**Fixed bugs:**

- Allow kernel to read tables with invalid `_last_checkpoint` [\#311](https://github.com/delta-io/delta-kernel-rs/pull/311)
- List log files with checkpoint hint when constructing latest snapshot (when version requested is `None`) [\#312](https://github.com/delta-io/delta-kernel-rs/pull/312)
- Fix incorrect offset value when computing list offsets [\#327](https://github.com/delta-io/delta-kernel-rs/pull/327)
- Fix metadata string conversion in default engine arrow conversion [\#328](https://github.com/delta-io/delta-kernel-rs/pull/328)

## [v0.3.0](https://github.com/delta-io/delta-kernel-rs/tree/v0.3.0/) (2024-08-07)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.2.0...v0.3.0)

**API Changes**

*Breaking*

1. `delta_kernel::column_mapping` module moved to `delta_kernel::features::column_mapping` [\#222](https://github.com/delta-io/delta-kernel-rs/pull/297)


*Additions*

1. New deletion vector API `row_indexes` (and accompanying FFI) to get row indexes instead of seletion vector of deleted rows. This can be more efficient for sparse DVs. [\#215](https://github.com/delta-io/delta-kernel-rs/pull/215)
2. Typed table features: `ReaderFeatures`, `WriterFeatures` enums and `has_reader_feature`/`has_writer_feature` API [\#222](https://github.com/delta-io/delta-kernel-rs/pull/297)

**Implemented enhancements:**

- Add `--limit` option to example `read-table-multi-threaded` [\#297](https://github.com/delta-io/delta-kernel-rs/pull/297)
- FFI now built with cmake. Move to using the read-test example as an ffi-test. And building on macos. [\#288](https://github.com/delta-io/delta-kernel-rs/pull/288)
- Golden table tests migrated from delta-spark/delta-kernel java [\#295](https://github.com/delta-io/delta-kernel-rs/pull/295)
- Code coverage implemented via [cargo-llvm-cov](https://github.com/taiki-e/cargo-llvm-cov) and reported with [codecov](https://app.codecov.io/github/delta-io/delta-kernel-rs) [\#287](https://github.com/delta-io/delta-kernel-rs/pull/287)
- All tests enabled to run in CI [\#284](https://github.com/delta-io/delta-kernel-rs/pull/284)
- Updated DAT to 0.3 [\#290](https://github.com/delta-io/delta-kernel-rs/pull/290)

**Fixed bugs:**

- Evaluate timestamps as "UTC" instead of "+00:00" for timezone [\#295](https://github.com/delta-io/delta-kernel-rs/pull/295)
- Make Map arrow type field naming consistent with parquet field naming [\#299](https://github.com/delta-io/delta-kernel-rs/pull/299)


## [v0.2.0](https://github.com/delta-io/delta-kernel-rs/tree/v0.2.0/) (2024-07-17)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.1.1...v0.2.0)

**API Changes**

*Breaking*

1. The scan callback if using `visit_scan_files` now takes an extra `Option<Stats>` argument, holding top level
   stats for associated scan file. You will need to add this argument to your callback.

    Likewise, the callback in the ffi code also needs to take a new argument which is a pointer to a
   `Stats` struct, and which can be null if no stats are present.

*Additions*

1. You can call `scan_builder()` directly on a snapshot, for more convenience.
2. You can pass a `URL` starting with `"hdfs"` or `"viewfs"` to the default client to read using `hdfs_native_store`

**Implemented enhancements:**

- Handle nested structs in `schemaString` (allows reading iceberg compat tables) [\#257](https://github.com/delta-io/delta-kernel-rs/pull/257)
- Expose top level stats in scans [\#227](https://github.com/delta-io/delta-kernel-rs/pull/227)
- Hugely expanded C-FFI example [\#203](https://github.com/delta-io/delta-kernel-rs/pull/203)
- Add `scan_builder` function to `Snapshot` [\#273](https://github.com/delta-io/delta-kernel-rs/pull/273)
- Add `hdfs_native_store` support [\#273](https://github.com/delta-io/delta-kernel-rs/pull/274)
- Proper reading of Parquet files, including only reading requested leaves, type casting, and reordering [\#271](https://github.com/delta-io/delta-kernel-rs/pull/271)
- Allow building the package if you are behind an https proxy [\#282](https://github.com/delta-io/delta-kernel-rs/pull/282)

**Fixed bugs:**

- Don't error if more fields exist than expected in a struct expression [\#267](https://github.com/delta-io/delta-kernel-rs/pull/267)
- Handle cases where the deletion vector length is less than the total number of rows in the chunk [\#276](https://github.com/delta-io/delta-kernel-rs/pull/276)
- Fix partition map indexing if column mapping is in effect [\#278](https://github.com/delta-io/delta-kernel-rs/pull/278)


## [v0.1.1](https://github.com/delta-io/delta-kernel-rs/tree/v0.1.0/) (2024-06-03)

[Full Changelog](https://github.com/delta-io/delta-kernel-rs/compare/v0.1.0...v0.1.1)

**Implemented enhancements:**

- Support unary `NOT` and `IsNull` for data skipping [\#231](https://github.com/delta-io/delta-kernel-rs/pull/231)
- Add unary visitors to c ffi [\#247](https://github.com/delta-io/delta-kernel-rs/pull/247)
- Minor other QOL improvements


## [v0.1.0](https://github.com/delta-io/delta-kernel-rs/tree/v0.1.0/) (2024-06-12)

Initial public release
