//! A number of utilities useful for testing that we want to use in multiple crates

pub mod column_mapping_fixtures;
pub mod counting_reporter;
pub mod engine_contract;
pub mod json_read_capture;
pub mod log_compaction;
pub mod table_builder;

pub use delta_kernel::transaction::test_utils::TransactionTestHelper;

/// Helper macro to extract a typed column from a RecordBatch or StructArray.
#[macro_export]
macro_rules! get_column {
    ($source:expr, $name:expr, $ty:ty) => {
        $source
            .column_by_name($name)
            .unwrap_or_else(|| panic!("should have column '{}'", $name))
            .as_any()
            .downcast_ref::<$ty>()
            .unwrap_or_else(|| panic!("column '{}' should be {}", $name, stringify!($ty)))
    };
}

/// Sorts formatted table rows in place, preserving the header and footer.
#[macro_export]
macro_rules! sort_lines {
    ($lines: expr) => {{
        // sort except for header + footer
        let num_lines = $lines.len();
        if num_lines > 3 {
            $lines.as_mut_slice()[2..num_lines - 1].sort_unstable()
        }
    }};
}

/// Asserts that `batches` match pre-sorted formatted lines, ignoring row and batch order.
/// Panics on a mismatch or a formatting error. Use [`sort_lines!`] to sort expected lines.
#[macro_export]
macro_rules! assert_batches_sorted_eq {
    ($expected_lines_sorted: expr, $batches: expr) => {
        let formatted = delta_kernel::arrow::util::pretty::pretty_format_batches($batches)
            .unwrap()
            .to_string();
        // fix for windows: \r\n -->
        let mut actual_lines: Vec<&str> = formatted.trim().lines().collect();
        $crate::sort_lines!(actual_lines);
        assert_eq!(
            $expected_lines_sorted, actual_lines,
            "\n\nexpected:\n\n{:#?}\nactual:\n\n{:#?}\n\n",
            $expected_lines_sorted, actual_lines
        );
    };
}

// `rstest` and the `table_builder` factories appear inside the `define_sweeps!`
// invocation below. Macro bodies are token streams that are only resolved when
// consumer crates apply the emitted templates, so rustc doesn't see these uses.
#[allow(unused_imports)]
use rstest::rstest;
pub use rstest_reuse;
use rstest_reuse::template;
#[allow(unused_imports)]
use table_builder::*;

// Use this crate's feature because another dependency can enable declarative plans in Kernel
// while TestCatalogCommitter still supports only imperative commits.
/// Runs the same test with each enabled transaction mode.
/// Use a `helper: impl TransactionTestHelper` parameter and reuse the state returned by
/// `helper.new_state(...)` for staging, commit and retry.
#[cfg(feature = "declarative-plans")]
#[template]
#[export]
#[rstest]
pub fn test_all_txn_modes(
    #[values(
        delta_kernel::transaction::Imperative::default(),
        delta_kernel::transaction::Declarative::default()
    )]
    helper: impl TransactionTestHelper,
) {
}

/// Runs only the imperative case. Document the reason above each use of this attribute.
#[template]
#[export]
#[rstest]
pub fn skip_declarative(
    #[values(delta_kernel::transaction::Imperative::default())] helper: impl TransactionTestHelper,
) {
}

#[cfg(not(feature = "declarative-plans"))]
pub use skip_declarative as test_all_txn_modes;

/// Emits canonical sweep templates from a single source of truth.
///
/// Generates one `default_sweep` template (full Cartesian product of all five axes)
/// plus one per-axis template (`log_state_sweep`, `feature_set_sweep`,
/// `data_layout_sweep`, `table_config_sweep`, `version_target_sweep`). Each per-axis
/// template only supplies its own axis; the consumer test fills in the others with
/// inline `#[values(...)]` to control combination count.
///
/// Templates are emitted at crate root so the generated `#[macro_export]` macros
/// are reachable cross-crate as `test_utils::<name>` via `#[rstest_reuse::apply]`.
///
/// ```ignore
/// // Iterate only the LogState axis; fix everything else.
/// #[apply(log_state_sweep)]
/// fn my_test(
///     log_state: LogState,
///     #[values(no_features())] feature_set: FeatureSet,
///     #[values(unpartitioned())] data_layout: DataLayoutConfig,
///     #[values(checkpoint_json_stats())] table_config: TableConfig,
///     #[values(version_latest())] version_target: VersionTarget,
/// ) { /* ... */ }
/// ```
macro_rules! define_sweeps {
    (
        log_state_values = $ls:tt,
        feature_set_values = $fs:tt,
        data_layout_values = $dl:tt,
        table_config_values = $tc:tt,
        layout_config_values = $lc:tt,
        version_target_values = $vt:tt $(,)?
    ) => {
        #[template]
        #[export]
        #[rstest]
        pub fn default_sweep(
            #[values $ls] log_state: LogState,
            #[values $fs] feature_set: FeatureSet,
            #[values $lc] layout_config: (DataLayoutConfig, TableConfig),
            #[values $vt] version_target: VersionTarget,
        ) {
        }

        #[template]
        #[export]
        #[rstest]
        pub fn log_state_sweep(#[values $ls] log_state: LogState) {}

        #[template]
        #[export]
        #[rstest]
        pub fn feature_set_sweep(#[values $fs] feature_set: FeatureSet) {}

        #[template]
        #[export]
        #[rstest]
        pub fn data_layout_sweep(#[values $dl] data_layout: DataLayoutConfig) {}

        #[template]
        #[export]
        #[rstest]
        pub fn table_config_sweep(#[values $tc] table_config: TableConfig) {}

        #[template]
        #[export]
        #[rstest]
        pub fn version_target_sweep(#[values $vt] version_target: VersionTarget) {}
    };
}

define_sweeps! {
    // TODO: Schema history (add/drop/rename) (needs schema-evolution support).
    log_state_values = (
        commits_only(),
        compaction_at_end(),
        interior_compactions(),
        compaction_after_checkpoint(),
        checkpoint_at_end(),
        checkpoint_at_end_no_hint(),
        checkpoint_mid(),
        checkpoint_mid_no_hint(),
        two_checkpoints_stale_hint(),
        crc_at_end(),
        crc_at_mid(),
        checkpoint_at_end_crc_at_end(),
        checkpoint_at_end_post_cleanup(),
        checkpoint_at_end_no_hint_post_cleanup(),
        checkpoint_mid_post_cleanup(),
        checkpoint_mid_no_hint_post_cleanup(),
        two_checkpoints_stale_hint_post_cleanup(),
        checkpoint_mid_crc_at_mid_post_cleanup(),
        checkpoint_mid_crc_above_mid_post_cleanup(),
        checkpoint_mid_crc_at_end_post_cleanup()
    ),
    // TODO: max-CM=id / max-CM=name full set (needs checkpointProtection, clustering,
    //       materializePartitionColumns, invariants, checkConstraints, generatedColumns,
    //       allowColumnDefaults, identityColumns, NTZ/variant (schema-driven),
    //       catalogManaged, collations for CM=name).
    // TODO: iceV2+writer (needs icebergCompatV2 + icebergWriterCompatV1).
    // TODO: iceV3 (needs icebergCompatV3).
    feature_set_values = (no_features(), all_features_cm_id(), all_features_cm_name()),
    // TODO: null-distribution and partition-by-timestamp-with-CM rows.
    data_layout_values = (unpartitioned(), partitioned(), clustered()),
    table_config_values = (
        checkpoint_json_stats(),
        checkpoint_struct_stats(),
        no_checkpoint_stats()
    ),
    // Data layout and stats config are bundled into one axis rather than crossed: this
    // sweep round-trips each pairing with no predicate, so the stats config can't affect
    // the version or row-count assertions, and crossing the two would add cases without
    // adding coverage. Skipping behavior is asserted in predicate-bearing unit tests.
    layout_config_values = (
        (unpartitioned(), no_checkpoint_stats()),
        (partitioned(), with_json_stats(num_indexed_cols_zero())),
        (clustered(), with_struct_stats(num_indexed_cols_zero())),
        (unpartitioned(), with_json_stats(num_indexed_cols_narrow())),
        (partitioned(), with_struct_stats(num_indexed_cols_narrow())),
        (clustered(), with_json_stats(num_indexed_cols_all())),
        (unpartitioned(), with_struct_stats(num_indexed_cols_all())),
        (partitioned(), with_json_stats(stats_columns_empty())),
        (clustered(), with_struct_stats(stats_columns_empty())),
        (unpartitioned(), with_json_stats(stats_columns_reordered())),
        (partitioned(), with_struct_stats(stats_columns_reordered()))
    ),
    // `version_at_timestamp_max()` is the only timestamp row; see its docs for why
    // intermediate-version resolution lives in a dedicated test instead.
    version_target_values = (
        version_latest(),
        version_at_mid(),
        version_incremental_from_mid_to_latest(),
        version_incremental_from_mid_to_pre_latest(),
        version_at_timestamp_max()
    ),
}
use std::collections::{HashMap, HashSet};
use std::num::NonZero;
use std::sync::{Arc, Mutex};

pub use counting_reporter::{
    CapturingReporter, CountingReporter, RelaxedCounter, SnapshotCompletionStatus,
    ensure_metrics_compatible_global_subscriber, install_thread_local_metrics_reporter,
};
use delta_kernel::actions::deletion_vector::DeletionVectorDescriptor;
use delta_kernel::actions::{LOG_ADD_SCHEMA, NUM_RECORDS, TIGHT_BOUNDS};
use delta_kernel::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Float64Array, Int32Array, Int64Array, MapArray,
    MapBuilder, RecordBatch, StringArray, StringBuilder, StructArray,
};
use delta_kernel::arrow::buffer::{NullBuffer, OffsetBuffer};
use delta_kernel::arrow::compute::concat;
use delta_kernel::arrow::datatypes::{
    DataType as ArrowDataType, Field, Int64Type, Schema as ArrowSchema,
};
use delta_kernel::arrow::error::ArrowError;
use delta_kernel::arrow::util::pretty::pretty_format_batches;
use delta_kernel::committer::{
    CommitMetadata, CommitResponse, Committer, FileSystemCommitter, PublishMetadata,
};
use delta_kernel::engine::DelegatingEngine;
use delta_kernel::engine::arrow_conversion::{TryFromKernel, TryIntoArrow};
use delta_kernel::engine::arrow_data::{ArrowEngineData, EngineDataArrowExt};
pub use delta_kernel::engine::{CountingEngine, CountingHandler};
use delta_kernel::expressions::Scalar;
use delta_kernel::object_store::local::LocalFileSystem;
use delta_kernel::object_store::memory::InMemory;
use delta_kernel::object_store::path::Path;
use delta_kernel::object_store::{DynObjectStore, ObjectStoreExt as _};
use delta_kernel::parquet::arrow::arrow_writer::ArrowWriter;
use delta_kernel::parquet::file::properties::WriterProperties;
use delta_kernel::scan::Scan;
use delta_kernel::schema::{
    ColumnMetadataKey, DataType, MetadataValue, SchemaRef, StructType, ToSchema, schema_ref,
};
use delta_kernel::table_features::{assign_column_mapping_metadata, find_max_column_id_in_schema};
use delta_kernel::transaction::{
    CommitResult, Transaction, UpdateTable, UpdateTableOperation, UpdateTableTransactionBuilder,
};
use delta_kernel::{
    CancellationToken, CancellationTokenRef, CancelledFuture, Engine, EngineData,
    FileDataReadResultIterator, FileMeta, FileSize, FilteredEngineData, JsonHandler, KernelError,
    KernelResult, KernelResultIterator, LogPath, ParquetFooter, ParquetHandler, ParquetReadOptions,
    PredicateRef, Result, Snapshot, SnapshotRef, try_parse_uri,
};
// Re-export `delta_kernel_default_engine` so kernel's integration tests can access it without
// taking a direct dev-dep on the new crate (which would create a cycle via this crate).
pub use delta_kernel_default_engine;
use delta_kernel_default_engine::executor::TaskExecutor;
use delta_kernel_default_engine::executor::tokio::{
    TokioBackgroundExecutor, TokioMultiThreadExecutor,
};
use delta_kernel_default_engine::storage::store_from_url;
use delta_kernel_default_engine::{DefaultEngine, DefaultEngineBuilder};
use itertools::Itertools;
pub use json_read_capture::JsonReadCapture;
use serde_json::{Deserializer, json, to_vec};
use tracing::subscriber::DefaultGuard;
use tracing_subscriber::layer::SubscriberExt;
use url::Url;

/// unpack the test data from {test_parent_dir}/{test_name}.tar.zst into a temp dir, and return the
/// dir it was unpacked into
pub fn load_test_data(test_parent_dir: &str, test_name: &str) -> KernelResult<tempfile::TempDir> {
    let path = format!("{test_parent_dir}/{test_name}.tar.zst");
    let tar = zstd::Decoder::new(std::fs::File::open(path)?)?;
    let mut archive = tar::Archive::new(tar);
    let temp_dir = tempfile::tempdir()?;
    archive.unpack(temp_dir.path())?;
    Ok(temp_dir)
}

/// Recursively copies a directory and all its contents from source to destination.
///
/// This function is used to create isolated copies of test tables, enabling parallel
/// test execution without interference. Each test gets its own copy of the table data,
/// preventing race conditions and cross-test pollution.
///
/// # Arguments
///
/// * `source` - Path to the source directory to copy from
/// * `dest` - Path to the destination directory (will be created if it doesn't exist)
///
/// # Note
///
/// This function copies ALL files and subdirectories, including any test artifacts
/// that may have been created in the source directory. Ensure the source directory
/// contains only the intended baseline data.
pub fn copy_directory(source: &std::path::Path, dest: &std::path::Path) -> KernelResult<()> {
    std::fs::create_dir_all(dest)?;

    for entry in std::fs::read_dir(source)? {
        let entry = entry?;
        let path = entry.path();
        let file_name = entry.file_name();
        let dest_path = dest.join(&file_name);

        if path.is_dir() {
            copy_directory(&path, &dest_path)?;
        } else {
            std::fs::copy(&path, &dest_path)?;
        }
    }

    Ok(())
}

/// A common useful initial metadata and protocol. Also includes a single commitInfo
pub const METADATA: &str = r#"{"commitInfo":{"timestamp":1587968586154,"operation":"WRITE","operationParameters":{"mode":"ErrorIfExists","partitionBy":"[]"},"isBlindAppend":true}}
{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}
{"metaData":{"id":"5fba94ed-9794-4965-ba6e-6ee3c0d22af9","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}},{\"name\":\"val\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}","partitionColumns":[],"configuration":{},"createdTime":1587968585495}}"#;

/// A common useful initial metadata and protocol. Also includes a single commitInfo
pub const METADATA_WITH_PARTITION_COLS: &str = r#"{"commitInfo":{"timestamp":1587968586154,"operation":"WRITE","operationParameters":{"mode":"ErrorIfExists","partitionBy":"[]"},"isBlindAppend":true}}
{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}
{"metaData":{"id":"5fba94ed-9794-4965-ba6e-6ee3c0d22af9","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}},{\"name\":\"val\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}","partitionColumns":["val"],"configuration":{},"createdTime":1587968585495}}"#;

/// Like [`METADATA`] but with non-empty table properties including `delta.appendOnly` and
/// `custom.key`.
pub const METADATA_WITH_TABLE_PROPERTIES: &str = r#"{"commitInfo":{"timestamp":1587968586154,"operation":"WRITE","operationParameters":{"mode":"ErrorIfExists","partitionBy":"[]"},"isBlindAppend":true}}
{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}
{"metaData":{"id":"5fba94ed-9794-4965-ba6e-6ee3c0d22af9","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}},{\"name\":\"val\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}","partitionColumns":[],"configuration":{"delta.appendOnly":"true","custom.key":"custom_value"},"createdTime":1587968585495}}"#;

/// Like [`METADATA`] but with table-features protocol (v3/v7) including columnMapping (reader)
/// and columnMapping + rowTracking (writer). Metadata includes a table name and column mapping
/// configuration.
pub const METADATA_WITH_FEATURES: &str = concat!(
    r#"{"commitInfo":{"timestamp":1587968586154,"operation":"WRITE","operationParameters":{},"isBlindAppend":true}}"#,
    "\n",
    r#"{"protocol":{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":["columnMapping"],"writerFeatures":["columnMapping","domainMetadata","rowTracking"]}}"#,
    "\n",
    r#"{"metaData":{"id":"deadbeef-1234-5678-abcd-000000000000","name":"test_table","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[]}","partitionColumns":[],"configuration":{"delta.columnMapping.mode":"name","delta.rowTracking.enabled":"true","delta.rowTracking.materializedRowIdColumnName":"_row_id","delta.rowTracking.materializedRowCommitVersionColumnName":"_row_commit_version"},"createdTime":1234567890000}}"#,
);

/// Like [`METADATA`] but with protocol v3/7 and the `catalogManaged` table feature enabled.
/// Per the Delta protocol, `catalogManaged` depends on `inCommitTimestamp`, and commitInfo must
/// include a `txnId`.
pub const CATALOG_MANAGED_METADATA: &str = r#"{"commitInfo":{"timestamp":1587968586154,"operation":"WRITE","operationParameters":{"mode":"ErrorIfExists","partitionBy":"[]"},"isBlindAppend":true,"txnId":"test-txn-0","inCommitTimestamp":1587968586154}}
{"protocol":{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":["catalogManaged"],"writerFeatures":["catalogManaged","inCommitTimestamp"]}}
{"metaData":{"id":"5fba94ed-9794-4965-ba6e-6ee3c0d22af9","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}},{\"name\":\"val\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}","partitionColumns":[],"configuration":{"delta.enableInCommitTimestamps":"true"},"createdTime":1587968585495}}"#;

pub enum TestAction {
    Add(String),
    Remove(String),
    Metadata,
    // TODO: This is a temporary fix to make the test compatible with the file size requirement.
    // In the future, we can create an AddCommit/RemoveCommit struct type with
    // DefaultAddCommit/DefaultRemoveCommit value to store the commit info in the enum for
    // Add/Remove.
    AddWithSize(String, u64),
    RemoveWithSize(String, u64),
}

// TODO: We need a better way to mock tables :)

/// Convert a vector of actions into a newline delimited json string, with standard metadata
pub fn actions_to_string(actions: Vec<TestAction>) -> String {
    actions_to_string_with_metadata(actions, METADATA)
}

/// Convert a vector of actions into a newline delimited json string, with catalog-managed metadata
pub fn actions_to_string_catalog_managed(actions: Vec<TestAction>) -> String {
    actions_to_string_with_metadata(actions, CATALOG_MANAGED_METADATA)
}

/// Convert a vector of actions into a newline delimited json string, with metadata including a
/// partition column
pub fn actions_to_string_partitioned(actions: Vec<TestAction>) -> String {
    actions_to_string_with_metadata(actions, METADATA_WITH_PARTITION_COLS)
}

pub fn actions_to_string_with_metadata(actions: Vec<TestAction>, metadata: &str) -> String {
    actions
        .into_iter()
        .map(|test_action| match test_action {
            TestAction::Add(path) => format!(r#"{{"add":{{"path":"{path}","partitionValues":{{}},"size":262,"modificationTime":1587968586000,"dataChange":true, "stats":"{{\"numRecords\":2,\"nullCount\":{{\"id\":0}},\"minValues\":{{\"id\": 1}},\"maxValues\":{{\"id\":3}}}}"}}}}"#),
            TestAction::Remove(path) => format!(r#"{{"remove":{{"path":"{path}","partitionValues":{{}},"size":262,"modificationTime":1587968586000,"dataChange":true}}}}"#),
            TestAction::Metadata => metadata.into(),
            TestAction::AddWithSize(path, file_size) => format!(r#"{{"add":{{"path":"{path}","partitionValues":{{}},"size":{file_size},"modificationTime":1587968586000,"dataChange":true, "stats":"{{\"numRecords\":2,\"nullCount\":{{\"id\":0}},\"minValues\":{{\"id\": 1}},\"maxValues\":{{\"id\":3}}}}"}}}}"#),
            TestAction::RemoveWithSize(path, file_size) => format!(r#"{{"remove":{{"path":"{path}","partitionValues":{{}},"size":{file_size},"modificationTime":1587968586000,"dataChange":true}}}}"#),
        })
        .join("\n")
}

/// convert a RecordBatch into a vector of bytes. We can't use `From` since these are both foreign
/// types
pub fn record_batch_to_bytes(batch: &RecordBatch) -> Vec<u8> {
    let props = WriterProperties::builder().build();
    record_batch_to_bytes_with_props(batch, props)
}

pub fn record_batch_to_bytes_with_props(
    batch: &RecordBatch,
    writer_properties: WriterProperties,
) -> Vec<u8> {
    let mut data: Vec<u8> = Vec::new();
    let mut writer =
        ArrowWriter::try_new(&mut data, batch.schema(), Some(writer_properties)).unwrap();
    writer.write(batch).expect("Writing batch");
    // writer must be closed to write footer
    writer.close().unwrap();
    data
}

/// Anything that implements `IntoArray` can turn itself into a reference to an arrow array
pub trait IntoArray {
    fn into_arrow_array(self) -> ArrayRef;
}

impl IntoArray for Vec<i32> {
    fn into_arrow_array(self) -> ArrayRef {
        Arc::new(Int32Array::from(self))
    }
}

impl IntoArray for Vec<i64> {
    fn into_arrow_array(self) -> ArrayRef {
        Arc::new(Int64Array::from(self))
    }
}

impl IntoArray for Vec<bool> {
    fn into_arrow_array(self) -> ArrayRef {
        Arc::new(BooleanArray::from(self))
    }
}

impl IntoArray for Vec<&'static str> {
    fn into_arrow_array(self) -> ArrayRef {
        Arc::new(StringArray::from(self))
    }
}

/// Generate a record batch from an iterator over (name, array) pairs. Each pair specifies a column
/// name and the array to associate with it
pub fn generate_batch<I, F>(items: I) -> KernelResult<RecordBatch, ArrowError>
where
    I: IntoIterator<Item = (F, ArrayRef)>,
    F: AsRef<str>,
{
    RecordBatch::try_from_iter(items)
}

/// Generate a RecordBatch with two columns (id: int, val: str), with values "1,2,3" and "a,b,c"
/// respectively
pub fn generate_simple_batch() -> KernelResult<RecordBatch, ArrowError> {
    generate_batch(vec![
        ("id", vec![1, 2, 3].into_arrow_array()),
        ("val", vec!["a", "b", "c"].into_arrow_array()),
    ])
}

/// get an ObjectStore path for a delta file, based on the version
pub fn delta_path_for_version(version: u64, suffix: &str) -> Path {
    let path = format!("_delta_log/{version:020}.{suffix}");
    Path::from(path.as_str())
}

/// Create a [`LogPath`] from a table root URL string and an object-store commit path. Useful for
/// building log tails in tests.
pub fn create_log_path(table_root: impl AsRef<str>, commit_path: Path) -> LogPath {
    let table_url = try_parse_uri(table_root.as_ref()).expect("Failed to parse table root as URL");
    let commit_url = table_url.join(commit_path.as_ref()).unwrap();
    let file_meta = FileMeta {
        location: commit_url,
        last_modified: 123,
        size: 100,
    };
    LogPath::try_new(file_meta).expect("Failed to create LogPath")
}

pub fn staged_commit_path_for_version(version: u64) -> Path {
    let uuid = uuid::Uuid::new_v4();
    let path = format!("_delta_log/_staged_commits/{version:020}.{uuid}.json");
    Path::from(path.as_str())
}

/// get an ObjectStore path for a compressed log file, based on the start/end versions
pub fn compacted_log_path_for_versions(start_version: u64, end_version: u64, suffix: &str) -> Path {
    let path = format!("_delta_log/{start_version:020}.{end_version:020}.compacted.{suffix}");
    Path::from(path.as_str())
}

// Resolve a table from a root and relative path
pub(crate) fn resolve_table_path(
    table_root: impl AsRef<str>,
    relative: &Path,
) -> KernelResult<Path> {
    let url = try_parse_uri(table_root)?;
    Ok(Path::from_url_path(url.join(relative.as_ref())?.path())?)
}

/// Write a Delta commit JSON file at the given version into `store`.
///
/// The commit is written to `_delta_log/{version:020}.json` under `table_root`. The caller is
/// responsible for ensuring that `data` contains valid Delta actions (e.g. built via
/// [`actions_to_string`]) and that no commit already exists at `version`.
///
/// # Parameters
/// - `table_root` - Root URL of the Delta table (e.g. `"memory:///"` or `"file:///tmp/table"`).
/// - `store` - Object store that backs the table.
/// - `version` - Commit version number (determines the log file name).
/// - `data` - JSON-serialized Delta actions to write as the commit body.
pub async fn add_commit(
    table_root: impl AsRef<str>,
    store: &DynObjectStore,
    version: u64,
    data: String,
) -> KernelResult<()> {
    let relative_path = delta_path_for_version(version, "json");
    let table_path = resolve_table_path(table_root, &relative_path)?;
    store.put(&table_path, data.into()).await?;
    Ok(())
}

/// Write a staged (uncommitted) Delta commit JSON file at the given version into `store`.
///
/// The file is written to `_delta_log/_staged_commits/{version}.{uuid}.json` under
/// `table_root`. Multiple staged commits may exist for the same version (each gets a unique
/// UUID). The caller is responsible for ensuring that `data` contains valid Delta actions.
///
/// Returns the object-store [`Path`] of the written file so callers can reference it in a
/// log tail or assertions.
///
/// # Parameters
/// - `table_root` - Root URL of the Delta table (e.g. `"memory:///"` or `"file:///tmp/table"`).
/// - `store` - Object store that backs the table.
/// - `version` - Target commit version number (determines the staged file name prefix).
/// - `data` - JSON-serialized Delta actions to write as the staged commit body.
pub async fn add_staged_commit(
    table_root: impl AsRef<str>,
    store: &DynObjectStore,
    version: u64,
    data: String,
) -> KernelResult<Path> {
    let relative_path = staged_commit_path_for_version(version);
    let table_path = resolve_table_path(table_root, &relative_path)?;
    store.put(&table_path, data.into()).await?;
    Ok(table_path)
}

/// Try to convert an `EngineData` into a `RecordBatch`. Panics if not using `ArrowEngineData` from
/// the default module
pub fn into_record_batch(engine_data: Box<dyn EngineData>) -> RecordBatch {
    ArrowEngineData::try_from_engine_data(engine_data)
        .unwrap()
        .into()
}

/// A modification to an add-file batch's `partitionValues` keys.
#[derive(Clone, Copy)]
pub enum AddFilePartitionKeyModify<'a> {
    Drop {
        key: &'a str,
    },
    Insert {
        key: &'a str,
        value: Option<&'a str>,
    },
}

/// Applies `modifications` in order to every `partitionValues` row in an add-file batch.
///
/// `Drop` removes every entry with the given key. `Insert` appends a new entry.
///
/// # Panics
///
/// Panics when `batch` does not contain a string-keyed and string-valued `partitionValues` map, or
/// when the modified batch cannot be constructed.
pub fn modify_add_file_partition_keys(
    batch: RecordBatch,
    modifications: &[AddFilePartitionKeyModify<'_>],
) -> RecordBatch {
    if modifications.is_empty() {
        return batch;
    }

    let index = batch
        .schema()
        .index_of("partitionValues")
        .expect("partitionValues field in add-file batch");
    let map = batch.column(index).as_map();
    let (entry_field, ordered) = match map.data_type() {
        ArrowDataType::Map(entry_field, ordered) => (entry_field.clone(), *ordered),
        _ => unreachable!("partitionValues column must be a map"),
    };
    let (key_field, value_field) = map.entries_fields();
    let mut builder = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new())
        .with_keys_field(key_field.clone())
        .with_values_field(value_field.clone());
    for row in 0..map.len() {
        let entries = map.value(row);
        let keys = entries.column(0).as_string::<i32>();
        let values = entries.column(1).as_string::<i32>();
        let mut partition_values: Vec<(&str, Option<&str>)> = (0..keys.len())
            .map(|i| (keys.value(i), values.is_valid(i).then(|| values.value(i))))
            .collect();
        for modification in modifications {
            match *modification {
                AddFilePartitionKeyModify::Drop { key } => {
                    partition_values.retain(|(existing_key, _)| *existing_key != key);
                }
                AddFilePartitionKeyModify::Insert { key, value } => {
                    partition_values.push((key, value));
                }
            }
        }
        for (key, value) in partition_values {
            builder.keys().append_value(key);
            match value {
                Some(value) => builder.values().append_value(value),
                None => builder.values().append_null(),
            }
        }
        builder
            .append(true)
            .expect("failed to append partition-values map row");
    }
    let (_, offsets, entries, nulls, _) = builder.finish().into_parts();
    let new_map: ArrayRef = Arc::new(
        MapArray::try_new(entry_field, offsets, entries, nulls, ordered)
            .expect("failed to rebuild partition-values map"),
    );

    let mut columns = batch.columns().to_vec();
    columns[index] = new_map;
    RecordBatch::try_new(batch.schema(), columns)
        .expect("failed to rebuild add-file batch after modifying a partition key")
}

/// Replaces one row in an Arrow array with a one-row array of the same type.
///
/// # Panics
///
/// Panics if `replacement` does not contain exactly one row, `row` is out of bounds, or the arrays
/// cannot be concatenated.
pub fn replace_array_row(column: &ArrayRef, replacement: ArrayRef, row: usize) -> ArrayRef {
    assert_eq!(
        replacement.len(),
        1,
        "replacement must contain exactly one row"
    );
    let slices = [
        column.slice(0, row),
        replacement,
        column.slice(row + 1, column.len() - row - 1),
    ];
    let arrays: Vec<&dyn Array> = slices.iter().map(|array| array.as_ref()).collect();
    concat(&arrays).expect("replacement value must match the modified column type")
}

/// Builds nullable deletion-vector values (`addFile.deletionVector` or `removeFile.deletionVector`)
/// for tests.
///
/// Each entry supplies `pathOrInlineDv`; `None` produces a null descriptor. Present descriptors
/// have no offset and use placeholder size and cardinality values.
///
/// # Panics
///
/// Panics if the deletion-vector schema cannot be converted to Arrow.
pub fn deletion_vector_array(
    storage_type: &str,
    paths_or_inline_dvs: &[Option<&str>],
) -> StructArray {
    let schema: ArrowSchema = (&DeletionVectorDescriptor::to_schema())
        .try_into_arrow()
        .expect("deletion-vector schema should convert to Arrow");
    let row_count = paths_or_inline_dvs.len();

    StructArray::new(
        schema.fields().clone(),
        vec![
            Arc::new(StringArray::from(
                paths_or_inline_dvs
                    .iter()
                    .map(|path| path.map(|_| storage_type))
                    .collect::<Vec<_>>(),
            )), // storageType
            Arc::new(StringArray::from(paths_or_inline_dvs.to_vec())), // pathOrInlineDv
            Arc::new(Int32Array::from(vec![None; row_count])),         // offset
            Arc::new(Int32Array::from(
                paths_or_inline_dvs
                    .iter()
                    .map(|path| path.map(|_| 1))
                    .collect::<Vec<_>>(),
            )), // sizeInBytes
            Arc::new(Int64Array::from(
                paths_or_inline_dvs
                    .iter()
                    .map(|path| path.map(|_| 1))
                    .collect::<Vec<_>>(),
            )), // cardinality
        ],
        Some(NullBuffer::from(
            paths_or_inline_dvs
                .iter()
                .map(Option::is_some)
                .collect::<Vec<_>>(),
        )),
    )
}

/// Returns a copy of `batch` with `field` replaced by `column`.
///
/// # Panics
///
/// Panics if `field` does not exist or `column` is incompatible with the batch schema.
pub fn replace_column(batch: &RecordBatch, field: &str, column: ArrayRef) -> RecordBatch {
    let schema = batch.schema();
    let index = schema.index_of(field).expect("field in schema");
    let mut columns = batch.columns().to_vec();
    columns[index] = column;
    RecordBatch::try_new(schema, columns).expect("replacement column must match the batch schema")
}

pub fn create_default_engine(
    table_root: &url::Url,
) -> KernelResult<Arc<DefaultEngine<TokioBackgroundExecutor>>> {
    create_default_engine_with_batch(table_root, None)
}

/// Helper to create a DefaultEngine with the default executor for tests.
///
/// Uses `TokioBackgroundExecutor` as the default executor.
pub fn create_default_engine_with_batch(
    table_root: &url::Url,
    batch_size: Option<usize>,
) -> KernelResult<Arc<DefaultEngine<TokioBackgroundExecutor>>> {
    let store = store_from_url(table_root)?;
    let mut builder = DefaultEngineBuilder::new(store);
    if let Some(batch_size) = batch_size {
        builder = builder.with_batch_size(NonZero::new(batch_size).unwrap());
    }
    Ok(Arc::new(builder.build()))
}

/// Helper to create a DefaultEngine with the default executor for tests.
///
/// Uses `TokioBackgroundExecutor` as the default executor.
pub fn create_default_engine_mt_executor(
    table_root: &url::Url,
) -> KernelResult<Arc<DefaultEngine<TokioMultiThreadExecutor>>> {
    let store = store_from_url(table_root)?;
    let task_executor = Arc::new(TokioMultiThreadExecutor::new(
        tokio::runtime::Handle::current(),
    ));
    Ok(Arc::new(
        DefaultEngineBuilder::new(store)
            .with_task_executor(task_executor)
            .build(),
    ))
}

/// Test setup helper that creates a temporary directory and a `DefaultEngine` backed by
/// [`TokioBackgroundExecutor`].
///
/// Returns `(temp_dir, table_path, engine)` for use in integration tests.
/// The `temp_dir` must be kept alive for the duration of the test to prevent cleanup.
///
/// # Example
///
/// ```ignore
/// let (_temp_dir, table_path, engine) = test_table_setup()?;
/// ```
pub fn test_table_setup() -> KernelResult<(
    tempfile::TempDir,
    String,
    Arc<DefaultEngine<TokioBackgroundExecutor>>,
)> {
    let temp_dir =
        tempfile::tempdir().map_err(|e| delta_kernel::KernelError::generic(e.to_string()))?;
    let table_path = temp_dir
        .path()
        .to_str()
        .ok_or_else(|| delta_kernel::KernelError::generic("Invalid path"))?
        .to_string();
    let table_url = url::Url::from_directory_path(&table_path)
        .map_err(|_| delta_kernel::KernelError::generic("Invalid URL"))?;
    let engine = create_default_engine(&table_url)?;
    Ok((temp_dir, table_path, engine))
}

/// Test setup helper that creates a temporary directory and a `DefaultEngine` backed by
/// [`TokioMultiThreadExecutor`].
///
/// Returns `(temp_dir, table_path, engine)` for use in integration tests.
/// The `temp_dir` must be kept alive for the duration of the test to prevent cleanup.
pub fn test_table_setup_mt() -> KernelResult<(
    tempfile::TempDir,
    String,
    Arc<DefaultEngine<TokioMultiThreadExecutor>>,
)> {
    let temp_dir =
        tempfile::tempdir().map_err(|e| delta_kernel::KernelError::generic(e.to_string()))?;
    let table_path = temp_dir
        .path()
        .to_str()
        .ok_or_else(|| delta_kernel::KernelError::generic("Invalid path"))?
        .to_string();
    let table_url = url::Url::from_directory_path(&table_path)
        .map_err(|_| delta_kernel::KernelError::generic("Invalid URL"))?;
    let engine = create_default_engine_mt_executor(&table_url)?;
    Ok((temp_dir, table_path, engine))
}

// setup default engine with in-memory (local_directory=None) or local fs
// (local_directory=Some(Url))
pub fn engine_store_setup(
    table_name: &str,
    local_directory: Option<&Url>,
) -> (
    Arc<DynObjectStore>,
    DefaultEngine<TokioBackgroundExecutor>,
    Url,
) {
    let (storage, url): (Arc<DynObjectStore>, Url) = match local_directory {
        None => (
            Arc::new(InMemory::new()),
            Url::parse(format!("memory:///{table_name}/").as_str()).expect("valid url"),
        ),
        Some(dir) => (
            Arc::new(LocalFileSystem::new()),
            Url::parse(format!("{dir}{table_name}/").as_str()).expect("valid url"),
        ),
    };
    let engine = DefaultEngineBuilder::new(Arc::clone(&storage)).build();

    (storage, engine, url)
}

/// Fixed in-commit timestamp (milliseconds since the Unix epoch) written by [`create_table`] when
/// the `inCommitTimestamp` writer feature is enabled.
pub const TEST_ICT_ENABLEMENT_TIMESTAMP: i64 = 1612345678;

// we provide this table creation function since we only do appends to existing tables for now.
// this will just create an empty table with the given schema. (just protocol + metadata actions)
// For property-gated writer features, this helper also writes the corresponding enablement
// property when the writer feature is requested.
#[allow(clippy::too_many_arguments)]
pub async fn create_table(
    store: Arc<DynObjectStore>,
    table_path: Url,
    schema: SchemaRef,
    partition_columns: &[&str],
    use_37_protocol: bool,
    reader_features: Vec<&str>,
    writer_features: Vec<&str>,
) -> KernelResult<Url> {
    create_table_impl(
        store,
        table_path,
        schema,
        partition_columns,
        use_37_protocol,
        reader_features,
        writer_features,
        "name",
    )
    .await
}

/// Like [`create_table`], but writes `delta.columnMapping.mode` as `column_mapping_mode` instead
/// of always `"name"`. No-op when `columnMapping` isn't in `reader_features`.
#[allow(clippy::too_many_arguments)]
pub async fn create_table_with_column_mapping_mode(
    store: Arc<DynObjectStore>,
    table_path: Url,
    schema: SchemaRef,
    partition_columns: &[&str],
    use_37_protocol: bool,
    reader_features: Vec<&str>,
    writer_features: Vec<&str>,
    column_mapping_mode: &str,
) -> KernelResult<Url> {
    create_table_impl(
        store,
        table_path,
        schema,
        partition_columns,
        use_37_protocol,
        reader_features,
        writer_features,
        column_mapping_mode,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn create_table_impl(
    store: Arc<DynObjectStore>,
    table_path: Url,
    schema: SchemaRef,
    partition_columns: &[&str],
    use_37_protocol: bool,
    mut reader_features: Vec<&str>,
    mut writer_features: Vec<&str>,
    column_mapping_mode: &str,
) -> KernelResult<Url> {
    let table_id = "test_id";

    // IcebergCompatV3 requires ColumnMapping, RowTracking, and DomainMetadata. Add them so callers
    // can pass just `icebergCompatV3` (plus e.g. `allowColumnDefaults`) and get a loadable table.
    let enable_iceberg_compat_v3 = writer_features.contains(&"icebergCompatV3");
    if enable_iceberg_compat_v3 {
        if !reader_features.contains(&"columnMapping") {
            reader_features.push("columnMapping");
        }
        for f in ["columnMapping", "rowTracking", "domainMetadata"] {
            if !writer_features.contains(&f) {
                writer_features.push(f);
            }
        }
    }

    // adaptiveMetadata auto-enables its dependencies (see `enable_adaptive_metadata_dependencies`)
    // so callers can pass just `adaptiveMetadata-preview` and get a loadable table.
    let enable_adaptive_metadata = reader_features.contains(&"adaptiveMetadata-preview")
        || writer_features.contains(&"adaptiveMetadata-preview");
    if enable_adaptive_metadata {
        enable_adaptive_metadata_dependencies(&mut reader_features, &mut writer_features);
    }

    // Column mapping requires per-field `id`/`physicalName` metadata, without which snapshot load
    // fails. Assign it here (with nested ids for iceberg v3 / adaptiveMetadata); `max_column_id`
    // feeds `delta.columnMapping.maxColumnId` below.
    let (schema, max_column_id) = if reader_features.contains(&"columnMapping") {
        let mut max_id = find_max_column_id_in_schema(&schema).unwrap_or(0);
        let schema = assign_column_mapping_metadata(
            &schema,
            &mut max_id,
            enable_iceberg_compat_v3 || enable_adaptive_metadata,
        )?;
        (Arc::new(schema), max_id)
    } else {
        (schema, 0i64)
    };
    let schema = serde_json::to_string(&schema)?;

    let protocol = if use_37_protocol {
        json!({
            "protocol": {
                "minReaderVersion": 3,
                "minWriterVersion": 7,
                "readerFeatures": reader_features,
                "writerFeatures": writer_features,
            }
        })
    } else {
        json!({
            "protocol": {
                "minReaderVersion": 1,
                "minWriterVersion": 1,
            }
        })
    };

    let configuration = {
        let mut config = serde_json::Map::new();

        if reader_features.contains(&"columnMapping") {
            config.insert(
                "delta.columnMapping.mode".to_string(),
                json!(column_mapping_mode),
            );
            config.insert(
                "delta.columnMapping.maxColumnId".to_string(),
                json!(max_column_id.to_string()),
            );
        }
        if writer_features.contains(&"icebergCompatV3") {
            config.insert("delta.enableIcebergCompatV3".to_string(), json!("true"));
        }
        if writer_features.contains(&"rowTracking") {
            config.insert("delta.enableRowTracking".to_string(), json!("true"));
            config.insert(
                "delta.rowTracking.materializedRowIdColumnName".to_string(),
                json!("some_dummy_column_name"),
            );
            config.insert(
                "delta.rowTracking.materializedRowCommitVersionColumnName".to_string(),
                json!("another_dummy_column_name"),
            );
        }
        if writer_features.contains(&"inCommitTimestamp") {
            config.insert("delta.enableInCommitTimestamps".to_string(), json!("true"));
            config.insert(
                "delta.inCommitTimestampEnablementVersion".to_string(),
                json!("0"),
            );
            config.insert(
                "delta.inCommitTimestampEnablementTimestamp".to_string(),
                json!(TEST_ICT_ENABLEMENT_TIMESTAMP.to_string()),
            );
        }
        if writer_features.contains(&"changeDataFeed") {
            config.insert("delta.enableChangeDataFeed".to_string(), json!("true"));
        }
        if writer_features.contains(&"deletionVectors") {
            config.insert("delta.enableDeletionVectors".to_string(), json!("true"));
        }
        if reader_features.contains(&"catalogManaged") {
            config.insert("io.unitycatalog.tableId".to_string(), json!(table_id));
        }

        config
    };

    let metadata = json!({
        "metaData": {
            "id": table_id,
            "format": {
                "provider": "parquet",
                "options": {}
            },
            "schemaString": schema,
            "partitionColumns": partition_columns,
            "configuration": configuration,
            "createdTime": 1677811175819u64
        }
    });

    // Add commitInfo with ICT if ICT is enabled
    let commit_info = if writer_features.contains(&"inCommitTimestamp") {
        // When ICT is enabled from version 0, we need to include it in the initial commit
        let timestamp = TEST_ICT_ENABLEMENT_TIMESTAMP;
        Some(json!({
            "commitInfo": {
                "timestamp": timestamp,
                "inCommitTimestamp": timestamp,
                "operation": "CREATE TABLE",
                "operationParameters": {},
                "isBlindAppend": true
            }
        }))
    } else {
        None
    };

    let data = if let Some(commit_info) = commit_info {
        [
            to_vec(&commit_info).unwrap(),
            b"\n".to_vec(),
            to_vec(&protocol).unwrap(),
            b"\n".to_vec(),
            to_vec(&metadata).unwrap(),
        ]
        .concat()
    } else {
        [
            to_vec(&protocol).unwrap(),
            b"\n".to_vec(),
            to_vec(&metadata).unwrap(),
        ]
        .concat()
    };

    // put 0.json with protocol + metadata
    let path = table_path.join("_delta_log/00000000000000000000.json")?;

    store
        .put(&Path::from_url_path(path.path())?, data.into())
        .await?;
    Ok(table_path)
}

/// Adds the features `adaptiveMetadata-preview` depends on to `reader_features` and
/// `writer_features` (each only if not already present).
///
/// adaptiveMetadata requires column mapping (in `id` mode, set by the caller) plus RowTracking,
/// DomainMetadata, DeletionVectors, and InCommitTimestamp. The ReaderWriter dependencies are
/// mirrored into both feature lists; the writer-only dependencies are added to `writer_features`.
fn enable_adaptive_metadata_dependencies<'a>(
    reader_features: &mut Vec<&'a str>,
    writer_features: &mut Vec<&'a str>,
) {
    // ReaderWriter features must appear in both reader and writer feature lists.
    for f in [
        "adaptiveMetadata-preview",
        "columnMapping",
        "deletionVectors",
    ] {
        if !reader_features.contains(&f) {
            reader_features.push(f);
        }
        if !writer_features.contains(&f) {
            writer_features.push(f);
        }
    }
    for f in ["rowTracking", "domainMetadata", "inCommitTimestamp"] {
        if !writer_features.contains(&f) {
            writer_features.push(f);
        }
    }
}

/// Returns a copy of `schema` with `CURRENT_DEFAULT` metadata attached to the named top-level
/// fields.
///
/// `column_defaults` maps `column_name -> default_sql`. The raw SQL is stored verbatim; this
/// helper does not parse or validate it.
///
/// # Errors
///
/// Returns an error if `column_defaults` names a column that is not a top-level field of `schema`.
pub fn schema_with_column_defaults(
    schema: &StructType,
    mut column_defaults: HashMap<&str, &str>,
) -> KernelResult<SchemaRef> {
    let augmented_fields: Vec<_> = schema
        .fields()
        .map(|field| match column_defaults.remove(field.name.as_str()) {
            Some(sql) => field.clone().add_metadata([(
                ColumnMetadataKey::CurrentDefault.as_ref().to_string(),
                MetadataValue::String(sql.to_string()),
            )]),
            None => field.clone(),
        })
        .collect();
    if !column_defaults.is_empty() {
        return Err(KernelError::generic(format!(
            "column defaults reference unknown top-level columns: {:?}",
            column_defaults.into_keys().collect::<Vec<_>>()
        )));
    }

    Ok(Arc::new(StructType::try_new(augmented_fields)?))
}

/// Creates an empty test table using protocol version (3, 7).
///
/// # Parameters
///
/// - `schema`: The table schema.
/// - `partition_columns`: The table's partition columns.
/// - `local_directory`: The local table directory, or `None` for an in-memory table.
/// - `table_base_name`: The table name prefix.
///
/// # Returns
///
/// The table URL, engine, object store, and table label.
///
/// # Errors
///
/// Returns an error if the table cannot be created.
pub async fn setup_test_table_p37(
    schema: SchemaRef,
    partition_columns: &[&str],
    local_directory: Option<&Url>,
    table_base_name: &str,
) -> KernelResult<(
    Url,
    DefaultEngine<TokioBackgroundExecutor>,
    Arc<DynObjectStore>,
    &'static str,
)> {
    let table_name = format!("{table_base_name}_37");
    let (store, engine, table_location) = engine_store_setup(table_name.as_str(), local_directory);
    Ok((
        create_table(
            store.clone(),
            table_location,
            schema,
            partition_columns,
            true,
            vec![],
            vec![],
        )
        .await?,
        engine,
        store,
        "test_table_37",
    ))
}

/// Creates two empty test tables, one with 37 protocol and one with 11 protocol.  the tables will
/// be named {table_base_name}_11 and {table_base_name}_37. The local_directory param can be set to
/// write out the tables to the local filesystem, passing in None will create in-memory tables
pub async fn setup_test_tables(
    schema: SchemaRef,
    partition_columns: &[&str],
    local_directory: Option<&Url>,
    table_base_name: &str,
) -> KernelResult<
    Vec<(
        Url,
        DefaultEngine<TokioBackgroundExecutor>,
        Arc<DynObjectStore>,
        &'static str,
    )>,
> {
    let table_name_11 = format!("{table_base_name}_11");
    let (store_11, engine_11, table_location_11) =
        engine_store_setup(table_name_11.as_str(), local_directory);
    let table_37 = setup_test_table_p37(
        schema.clone(),
        partition_columns,
        local_directory,
        table_base_name,
    )
    .await?;
    Ok(vec![
        table_37,
        (
            create_table(
                store_11.clone(),
                table_location_11,
                schema,
                partition_columns,
                false,
                vec![],
                vec![],
            )
            .await?,
            engine_11,
            store_11,
            "test_table_11",
        ),
    ])
}

pub fn read_scan(scan: &Scan, engine: Arc<dyn Engine>) -> Result<Vec<RecordBatch>> {
    let scan_results = scan.execute(engine)?;
    scan_results
        .map(|batch| batch.and_then(|batch| batch.try_into_record_batch().map_err(Into::into)))
        .try_collect()
}

pub fn test_read(
    expected: &ArrowEngineData,
    url: &Url,
    engine: Arc<dyn Engine>,
) -> delta_kernel::Result<()> {
    let snapshot = Snapshot::builder_for(url.clone()).build(engine.as_ref())?;
    let scan = snapshot.scan_builder().build()?;
    let batches = read_scan(&scan, engine)?;
    let formatted = pretty_format_batches(&batches).unwrap().to_string();

    let expected = pretty_format_batches(&[expected.record_batch().clone()])
        .unwrap()
        .to_string();

    println!("actual:\n{formatted}");
    println!("expected:\n{expected}");
    assert_eq!(formatted, expected);

    Ok(())
}

/// Insert column arrays into an existing table in a single commit.
///
/// Takes a snapshot and column arrays, constructs a [`RecordBatch`] from the snapshot schema,
/// opens a transaction, writes the batch as a parquet file, and commits.
/// Keep the returned staging state with the result if the transaction needs to be retried.
///
/// # Example
///
/// ```ignore
/// let snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
/// let ids = Arc::new(Int32Array::from(vec![1]));
/// let (result, _) = insert_data(&helper, snapshot, &engine, vec![ids]).await?;
/// result.unwrap_committed();
/// ```
pub async fn insert_data<M: TransactionTestHelper, E: TaskExecutor>(
    helper: &M,
    snapshot: Arc<Snapshot>,
    engine: &Arc<DefaultEngine<E>>,
    columns: Vec<ArrayRef>,
) -> Result<(CommitResult<UpdateTable, M>, M::State)> {
    insert_data_with_in(
        helper,
        snapshot,
        engine,
        columns,
        Box::new(FileSystemCommitter::new()),
        "WRITE",
        /* data_change */ true,
        /* is_blind_append */ false,
    )
    .await
}

/// Inserts rows and returns the snapshot produced by the commit.
pub async fn insert_data_and_load<M: TransactionTestHelper, E: TaskExecutor>(
    helper: &M,
    snapshot: SnapshotRef,
    engine: &Arc<DefaultEngine<E>>,
    columns: Vec<ArrayRef>,
) -> Result<SnapshotRef> {
    let (result, _) = insert_data(helper, snapshot, engine, columns).await?;
    Ok(result.unwrap_post_commit_snapshot())
}

/// Like [`insert_data`] but with the `committer` and the commit's `operation`, `data_change`, and
/// blind-append flag configurable. Pass [`TestCatalogCommitter`] for catalog-managed tables.
#[allow(clippy::too_many_arguments)]
pub async fn insert_data_with<E: TaskExecutor>(
    snapshot: Arc<Snapshot>,
    engine: &Arc<DefaultEngine<E>>,
    columns: Vec<ArrayRef>,
    committer: Box<dyn Committer>,
    operation: &str,
    data_change: bool,
    is_blind_append: bool,
) -> Result<CommitResult> {
    insert_data_with_in(
        &delta_kernel::transaction::Imperative::default(),
        snapshot,
        engine,
        columns,
        committer,
        operation,
        data_change,
        is_blind_append,
    )
    .await
    .map(|(result, ())| result)
}

/// Runs [`insert_data_with`] in the selected mode.
///
/// Keep the returned state and pass it to [`TransactionTestHelper::commit`] on retry.
/// A declarative transaction references data held by this state.
#[allow(clippy::too_many_arguments)]
pub async fn insert_data_with_in<M: TransactionTestHelper, E: TaskExecutor>(
    helper: &M,
    snapshot: Arc<Snapshot>,
    engine: &Arc<DefaultEngine<E>>,
    columns: Vec<ArrayRef>,
    committer: Box<dyn Committer>,
    operation: &str,
    data_change: bool,
    is_blind_append: bool,
) -> Result<(CommitResult<UpdateTable, M>, M::State)> {
    let state = helper.new_state(engine.get_object_store_for_url(snapshot.table_root()));
    let arrow_schema = TryFromKernel::try_from_kernel(snapshot.schema().as_ref())
        .map_err(delta_kernel::KernelError::from)?;
    let batch = RecordBatch::try_new(Arc::new(arrow_schema), columns)
        .map_err(delta_kernel::KernelError::from)?;
    let operation = match operation {
        "WRITE" => UpdateTableOperation::Write,
        "STREAMING UPDATE" => UpdateTableOperation::StreamingUpdate,
        "ALTER TABLE" => UpdateTableOperation::AlterTable,
        "DELETE" => UpdateTableOperation::Delete,
        "UPDATE" => UpdateTableOperation::Update,
        "MERGE" => UpdateTableOperation::Merge,
        "OPTIMIZE" => UpdateTableOperation::Optimize,
        "REORG" => UpdateTableOperation::Reorg,
        operation => UpdateTableOperation::Custom(operation.to_string()),
    };
    let mut builder = snapshot.update_table(operation, "test-utils", data_change);
    if is_blind_append {
        builder = builder.with_blind_append();
    }
    let mut txn = helper.build_txn(builder, engine.as_ref())?;
    txn.ack_column_defaults();

    let write_state = txn.write_state()?;
    let write_context = write_state.write_context_builder().build()?;
    let add_files_metadata = engine
        .write_parquet(&ArrowEngineData::new(batch), &write_context)
        .await?;
    helper.stage_file_additions(&mut txn, add_files_metadata, &state)?;

    let result = helper.commit(txn, engine.as_ref(), committer.as_ref(), &state)?;
    Ok((result, state))
}

/// Starts a `WRITE` transaction using the passed snapshot.
pub fn begin_transaction<M: TransactionTestHelper>(
    helper: &M,
    snapshot: SnapshotRef,
    engine: &dyn Engine,
) -> Result<Transaction<UpdateTable, M>> {
    begin_transaction_with(
        helper,
        snapshot,
        engine,
        UpdateTableOperation::Write,
        "test-utils",
        true, /* data_change */
        |builder| builder,
    )
}

/// Starts a transaction with `operation`, `engine_info`, and `data_change` after applying
/// `configure`.
///
/// Uses `snapshot` as the read state and `engine` for build validation. Returns the built
/// transaction, or an error if the configured intent is invalid.
pub fn begin_transaction_with<M: TransactionTestHelper>(
    helper: &M,
    snapshot: SnapshotRef,
    engine: &dyn Engine,
    operation: UpdateTableOperation,
    engine_info: impl Into<String>,
    data_change: bool,
    configure: impl FnOnce(UpdateTableTransactionBuilder) -> UpdateTableTransactionBuilder,
) -> Result<Transaction<UpdateTable, M>> {
    helper.build_txn(
        configure(snapshot.update_table(operation, engine_info, data_change)),
        engine,
    )
}

/// A catalog [`Committer`] for tests: writes every commit directly to the published Delta log
/// path, so catalog-managed tables can be created and appended to without a real catalog.
pub struct TestCatalogCommitter;

impl Committer for TestCatalogCommitter {
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        let path = commit_metadata.published_commit_path()?;
        let written_size =
            engine
                .json_handler()
                .write_json_file(&path, Box::new(actions), false)?;
        Ok(CommitResponse::Committed {
            file_meta: FileMeta::new(path, commit_metadata.in_commit_timestamp(), written_size),
        })
    }

    #[cfg(feature = "declarative-plans")]
    fn commit_declarative(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn Iterator<Item = delta_kernel::plans::RelationRef> + '_>,
        metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        let file = delta_kernel::committer::write_commit_json_declarative(
            engine.require_plan_executor()?.as_ref(),
            actions,
            metadata.published_commit_path()?,
        )?;
        Ok(CommitResponse::Committed {
            file_meta: FileMeta::new(file.location, metadata.in_commit_timestamp(), file.size),
        })
    }

    fn is_catalog_committer(&self) -> bool {
        true
    }

    fn publish(&self, _: &dyn Engine, _: PublishMetadata) -> KernelResult<()> {
        Ok(())
    }
}

/// Load latest snapshot from `table_url` and start a transaction.
///
/// Convenience for the common test pattern of building a fresh snapshot just to start a
/// transaction, when the snapshot itself is not needed afterward.
pub fn load_and_begin_transaction<M: TransactionTestHelper>(
    helper: &M,
    root: impl AsRef<str>,
    engine: &dyn Engine,
) -> Result<Transaction<UpdateTable, M>> {
    begin_transaction(helper, Snapshot::builder_for(root).build(engine)?, engine)
}

/// Loads the latest snapshot from `table_url` and starts a transaction with `operation` and
/// `engine_info` and `data_change`.
///
/// Applies `configure` to the builder and uses `engine` for snapshot loading and build validation.
/// Returns the built transaction, or propagates snapshot loading and builder validation errors.
pub fn load_and_begin_transaction_with<M: TransactionTestHelper>(
    helper: &M,
    root: impl AsRef<str>,
    engine: &dyn Engine,
    operation: UpdateTableOperation,
    engine_info: impl Into<String>,
    data_change: bool,
    configure: impl FnOnce(UpdateTableTransactionBuilder) -> UpdateTableTransactionBuilder,
) -> Result<Transaction<UpdateTable, M>> {
    begin_transaction_with(
        helper,
        Snapshot::builder_for(root).build(engine)?,
        engine,
        operation,
        engine_info,
        data_change,
        configure,
    )
}

// Helper function to set json values in a serde_json Values
pub fn set_json_value(
    value: &mut serde_json::Value,
    path: &str,
    new_value: serde_json::Value,
) -> KernelResult<(), Box<dyn std::error::Error>> {
    let mut path_string = path.replace(".", "/");
    path_string.insert(0, '/');
    let v = value
        .pointer_mut(&path_string)
        .ok_or_else(|| format!("key '{path}' not found"))?;
    *v = new_value;
    Ok(())
}

/// Returns a nested schema with 6 top-level fields including a nested struct:
/// `[row_number: long, name: string, score: double, address: {street: string, city: string}, tag:
/// string, value: int]`
pub fn nested_schema() -> KernelResult<SchemaRef> {
    Ok(schema_ref! {
        nullable "row_number": LONG,
        nullable "name": STRING,
        nullable "score": DOUBLE,
        nullable "address": {
            nullable "street": STRING,
            nullable "city": STRING,
        },
        nullable "tag": STRING,
        nullable "value": INTEGER,
    })
}

/// Returns two [`RecordBatch`]es with hardcoded test data matching [`nested_schema`].
///
/// Batch 1: rows 1..3, names alice/bob/charlie, streets st1..st3
/// Batch 2: rows 4..6, names dave/eve/frank, streets st4..st6
pub fn nested_batches() -> KernelResult<Vec<RecordBatch>> {
    let schema = nested_schema()?;
    let arrow_schema: ArrowSchema = TryFromKernel::try_from_kernel(schema.as_ref())?;
    let address_fields = match arrow_schema.field_with_name("address").unwrap().data_type() {
        ArrowDataType::Struct(fields) => fields.clone(),
        _ => panic!("expected struct"),
    };

    let build = |ids: Vec<i64>,
                 names: Vec<&str>,
                 scores: Vec<f64>,
                 streets: Vec<&str>,
                 cities: Vec<Option<&str>>,
                 tags: Vec<Option<&str>>,
                 values: Vec<Option<i32>>|
     -> KernelResult<RecordBatch> {
        let address_array = StructArray::new(
            address_fields.clone(),
            vec![
                Arc::new(StringArray::from(streets)) as ArrayRef,
                Arc::new(StringArray::from(cities)) as ArrayRef,
            ],
            None,
        );
        Ok(RecordBatch::try_new(
            Arc::new(arrow_schema.clone()),
            vec![
                Arc::new(Int64Array::from(ids)) as ArrayRef,
                Arc::new(StringArray::from(names)) as ArrayRef,
                Arc::new(Float64Array::from(scores)) as ArrayRef,
                Arc::new(address_array) as ArrayRef,
                Arc::new(StringArray::from(tags)) as ArrayRef,
                Arc::new(Int32Array::from(values)) as ArrayRef,
            ],
        )?)
    };

    Ok(vec![
        build(
            vec![1, 2, 3],
            vec!["alice", "bob", "charlie"],
            vec![1.0, 2.0, 3.0],
            vec!["st1", "st2", "st3"],
            vec![Some("c1"), None, Some("c3")],
            vec![Some("t1"), Some("t2"), None],
            vec![Some(10), Some(20), None],
        )?,
        build(
            vec![4, 5, 6],
            vec!["dave", "eve", "frank"],
            vec![4.0, 5.0, 6.0],
            vec!["st4", "st5", "st6"],
            vec![Some("c4"), Some("c5"), Some("c6")],
            vec![None, Some("t5"), Some("t6")],
            vec![Some(40), None, Some(60)],
        )?,
    ])
}

// ---------------------------------------------------------------------------
// Schema helpers for feature auto-enablement tests (TimestampNTZ, Variant)
// ---------------------------------------------------------------------------

/// Schema with one column of the given type: `(id INT, col <dtype>)`.
pub fn schema_with_type(dtype: DataType) -> SchemaRef {
    schema_ref! {
        nullable "id": INTEGER,
        nullable "col": (dtype),
    }
}

/// Schema with the given type nested inside a struct:
/// `(id INT, nested STRUCT<inner <dtype>>)`.
pub fn nested_schema_with_type(dtype: DataType) -> SchemaRef {
    schema_ref! {
        nullable "id": INTEGER,
        nullable "nested": {
            nullable "inner": (dtype),
        },
    }
}

/// Schema with two columns of the given type: `(id INT, col1 <dtype>, col2 <dtype>)`.
pub fn multi_schema_with_type(dtype: DataType) -> SchemaRef {
    schema_ref! {
        nullable "id": INTEGER,
        nullable "col1": (dtype.clone()),
        nullable "col2": (dtype),
    }
}

pub fn top_level_ntz_schema() -> SchemaRef {
    schema_with_type(DataType::TIMESTAMP_NTZ)
}

pub fn nested_ntz_schema() -> SchemaRef {
    nested_schema_with_type(DataType::TIMESTAMP_NTZ)
}

pub fn multiple_ntz_schema() -> SchemaRef {
    multi_schema_with_type(DataType::TIMESTAMP_NTZ)
}

pub fn top_level_variant_schema() -> SchemaRef {
    schema_with_type(DataType::unshredded_variant())
}

pub fn nested_variant_schema() -> SchemaRef {
    nested_schema_with_type(DataType::unshredded_variant())
}

pub fn multiple_variant_schema() -> SchemaRef {
    multi_schema_with_type(DataType::unshredded_variant())
}

pub fn top_level_file_schema() -> SchemaRef {
    schema_with_type(DataType::file_type())
}

pub fn nested_file_schema() -> SchemaRef {
    nested_schema_with_type(DataType::file_type())
}

pub fn multiple_file_schema() -> SchemaRef {
    multi_schema_with_type(DataType::file_type())
}

/// Returns column mapping table properties for the given mode, or empty for `"none"`.
pub fn cm_properties(mode: &str) -> Vec<(&str, &str)> {
    if mode == "none" {
        vec![]
    } else {
        vec![("delta.columnMapping.mode", mode)]
    }
}

/// Resolves a nested field in a [`StructType`] schema by path. Returns an error if any
/// segment is missing or a non-terminal segment is not a struct type.
pub fn resolve_field<'a>(
    schema: &'a delta_kernel::schema::StructType,
    path: &[impl AsRef<str>],
) -> KernelResult<&'a delta_kernel::schema::StructField, String> {
    let path_str: Vec<&str> = path.iter().map(|s| s.as_ref()).collect();
    let display = path_str.join(".");
    let (last, rest) = path.split_last().ok_or_else(|| "empty path".to_string())?;
    let mut current = schema;
    for name in rest {
        let field = current
            .field(name.as_ref())
            .ok_or_else(|| format!("schema missing field '{display}'"))?;
        current = match field.data_type() {
            delta_kernel::schema::DataType::Struct(s) => s,
            _ => return Err(format!("expected struct at '{display}'")),
        };
    }
    current
        .field(last.as_ref())
        .ok_or_else(|| format!("schema missing field '{display}'"))
}

/// Asserts that a field exists at the given path in a [`StructType`] schema,
/// traversing into nested structs as needed.
///
/// # Example
///
/// ```ignore
/// // Given schema: { address: { street: string, city: string } }
/// assert_schema_has_field(&schema, &["address".into(), "street".into()]);
/// ```
pub fn assert_schema_has_field(schema: &delta_kernel::schema::StructType, path: &[String]) {
    resolve_field(schema, path).unwrap();
}

/// Asserts that the operation failed with the specified Delta condition.
#[track_caller]
pub fn assert_result_delta_error<T>(
    result: delta_kernel::Result<T>,
    expected: delta_kernel::DeltaErrorCondition,
) {
    match result {
        Err(delta_kernel::Error::Delta(error)) => assert_eq!(error.condition(), expected),
        Err(error) => panic!("Expected {expected:?}, got {error:?}"),
        Ok(_) => panic!("Expected {expected:?}, got Ok"),
    }
}

#[track_caller]
pub fn assert_result_error_with_message<T, E: ToString>(res: KernelResult<T, E>, message: &str) {
    match res {
        Ok(_) => panic!("Expected error, but got Ok result"),
        Err(error) => {
            let error_str = error.to_string();
            assert!(
                error_str.contains(message),
                "Error message does not contain the expected message.\nExpected message:\t{message}\nActual message:\t\t{error_str}"
            );
        }
    }
}

/// Collect `row_id` values from scan batches produced with a `MetadataColumnSpec::RowId` schema.
pub fn collect_row_ids(batches: &[RecordBatch]) -> Vec<i64> {
    batches
        .iter()
        .flat_map(|b| {
            b.column_by_name("row_id")
                .expect("row_id column not found in batch")
                .as_primitive::<Int64Type>()
                .values()
                .to_vec()
        })
        .collect()
}

/// Assert every `row_id` across the batches is unique.
pub fn assert_row_ids_unique(batches: &[RecordBatch]) {
    let row_ids = collect_row_ids(batches);
    let unique: HashSet<i64> = row_ids.iter().copied().collect();
    assert_eq!(
        unique.len(),
        row_ids.len(),
        "row IDs must be globally unique: found {} duplicate(s) among {} row(s)",
        row_ids.len() - unique.len(),
        row_ids.len(),
    );
}

/// Builds synthetic file metadata with the transaction's physical statistics schema.
pub fn add_file_metadata<S, M: delta_kernel::transaction::ExecutionMode>(
    txn: &Transaction<S, M>,
    files: Vec<(&str, i64, i64, Option<i64>)>,
) -> KernelResult<Box<dyn EngineData>> {
    let schema = schema_ref! {
        ..(txn.add_files_schema().fields().filter(|field| field.name() != "stats")),
        nullable "stats": (txn.stats_schema()?),
    };
    create_add_files_metadata(&schema, files)
}

/// Creates add file metadata for one or more files without partition values.
///
/// Each tuple contains `(file_path, file_size, mod_time, num_records)`. The `stats` struct
/// follows `add_files_schema`. When present, `numRecords` comes from the tuple (`None` means
/// NULL), `tightBounds` is true, and the children of each per-column stats struct are NULL.
/// Returns a schema error if `stats` or a per-column stats field is not a struct.
/// Use [`add_file_metadata`] to derive the schema from a transaction.
pub fn create_add_files_metadata(
    add_files_schema: &SchemaRef,
    files: Vec<(&str, i64, i64, Option<i64>)>,
) -> KernelResult<Box<dyn delta_kernel::EngineData>> {
    let num_files = files.len();

    // Build arrays for each file
    let path_array = StringArray::from(files.iter().map(|(p, _, _, _)| *p).collect::<Vec<_>>());
    let size_array = Int64Array::from(files.iter().map(|(_, s, _, _)| *s).collect::<Vec<_>>());
    let mod_time_array = Int64Array::from(files.iter().map(|(_, _, m, _)| *m).collect::<Vec<_>>());
    let num_records_array =
        Int64Array::from(files.iter().map(|(_, _, _, n)| *n).collect::<Vec<_>>());

    // Create empty map for partitionValues (repeated for each file)
    let entries_field = Arc::new(Field::new(
        "key_value",
        ArrowDataType::Struct(
            vec![
                Arc::new(Field::new("key", ArrowDataType::Utf8, false)),
                Arc::new(Field::new("value", ArrowDataType::Utf8, true)),
            ]
            .into(),
        ),
        false,
    ));
    let empty_keys = StringArray::from(Vec::<&str>::new());
    let empty_values = StringArray::from(Vec::<Option<&str>>::new());
    let empty_entries = StructArray::from(vec![
        (
            Arc::new(Field::new("key", ArrowDataType::Utf8, false)),
            Arc::new(empty_keys) as ArrayRef,
        ),
        (
            Arc::new(Field::new("value", ArrowDataType::Utf8, true)),
            Arc::new(empty_values) as ArrayRef,
        ),
    ]);
    let offsets = OffsetBuffer::from_lengths(vec![0; num_files]);
    let partition_values_array = Arc::new(MapArray::new(
        entries_field,
        offsets,
        empty_entries,
        None,
        false,
    ));

    let schema: delta_kernel::arrow::datatypes::Schema =
        add_files_schema.as_ref().try_into_arrow()?;
    let stats_type = schema.field_with_name("stats")?.data_type();
    let ArrowDataType::Struct(stats_fields) = stats_type else {
        return Err(KernelError::schema(format!(
            "Expected 'stats' to be a struct, got {stats_type:?}"
        )));
    };
    let stats_columns = stats_fields
        .iter()
        .map(|field| -> KernelResult<ArrayRef> {
            Ok(match field.name().as_str() {
                NUM_RECORDS => Arc::new(num_records_array.clone()),
                TIGHT_BOUNDS => Arc::new(BooleanArray::from(vec![true; num_files])),
                _ => {
                    let ArrowDataType::Struct(fields) = field.data_type() else {
                        return Err(KernelError::schema(format!(
                            "Expected 'stats.{}' to be a struct, got {:?}",
                            field.name(),
                            field.data_type()
                        )));
                    };
                    let columns = fields
                        .iter()
                        .map(|child| {
                            delta_kernel::arrow::array::new_null_array(child.data_type(), num_files)
                        })
                        .collect();
                    Arc::new(StructArray::try_new_with_length(
                        fields.clone(),
                        columns,
                        None,
                        num_files,
                    )?)
                }
            })
        })
        .collect::<KernelResult<Vec<_>>>()?;
    let stats_struct =
        StructArray::try_new_with_length(stats_fields.clone(), stats_columns, None, num_files)?;

    let batch = RecordBatch::try_new(
        Arc::new(schema),
        vec![
            Arc::new(path_array) as ArrayRef,
            partition_values_array as ArrayRef,
            Arc::new(size_array) as ArrayRef,
            Arc::new(mod_time_array) as ArrayRef,
            Arc::new(stats_struct) as ArrayRef,
        ],
    )?;

    Ok(Box::new(ArrowEngineData::new(batch)))
}

/// Writes a [`RecordBatch`] to a table, commits the transaction, and returns the post-commit
/// snapshot.
pub async fn write_batch_to_table<M: TransactionTestHelper>(
    helper: &M,
    snapshot: &Arc<Snapshot>,
    engine: &DefaultEngine<impl TaskExecutor>,
    data: RecordBatch,
    partition_values: HashMap<String, Scalar>,
) -> Result<Arc<Snapshot>> {
    let state = helper.new_state(engine.get_object_store_for_url(snapshot.table_root()));
    let mut txn = helper.build_txn(
        snapshot.clone().update_table(
            UpdateTableOperation::Write,
            "DefaultEngine",
            true, /* data_change */
        ),
        engine,
    )?;
    txn.ack_column_defaults();
    let write_state = txn.write_state()?;
    let write_context = if txn.logical_partition_columns().is_empty() {
        assert!(
            partition_values.is_empty(),
            "partition_values should be empty for unpartitioned tables"
        );
        write_state.write_context_builder().build()?
    } else {
        write_state
            .write_context_builder()
            .with_partition_values(partition_values)
            .build()?
    };
    let add_meta = engine
        .write_parquet(&ArrowEngineData::new(data), &write_context)
        .await?;
    helper.stage_file_additions(&mut txn, add_meta, &state)?;
    Ok(helper
        .commit(txn, engine, &FileSystemCommitter, &state)?
        .unwrap_post_commit_snapshot())
}

/// An add info extracted from the log segment.
pub struct AddInfo {
    pub path: String,
    pub stats: Option<serde_json::Value>,
}

/// A [`CancellationToken`] for tests. Start uncancelled and flip it with
/// [`cancel`](Self::cancel), or construct one already cancelled with
/// [`cancelled`](Self::cancelled).
///
/// The [`cancelled_future`](CancellationToken::cancelled_future) future is backed by a
/// [`tokio::sync::Notify`] so it resolves when [`cancel`](Self::cancel) fires even from another
/// thread -- this drives the default engine's mid-read cancellation race, not just the synchronous
/// `is_cancelled` poll.
#[derive(Debug, Default)]
pub struct TestCancellationToken {
    cancelled: std::sync::atomic::AtomicBool,
    notify: tokio::sync::Notify,
}

impl TestCancellationToken {
    /// A token that is already cancelled.
    pub fn cancelled() -> Self {
        let token = Self::default();
        token.cancel();
        token
    }

    /// Request cancellation, waking any future returned by
    /// [`cancelled_future`](CancellationToken::cancelled_future).
    pub fn cancel(&self) {
        self.cancelled
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.notify.notify_waiters();
    }
}

impl CancellationToken for TestCancellationToken {
    fn is_cancelled(&self) -> bool {
        self.cancelled.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn cancelled_future(&self) -> CancelledFuture<'_> {
        Box::pin(async move {
            // `notified()` must be registered before the cancellation check to avoid missing a
            // `notify_waiters` that races between the two; an already-cancelled token still
            // returns immediately via the check.
            let notified = self.notify.notified();
            if self.is_cancelled() {
                return;
            }
            notified.await;
        })
    }
}

/// Wraps `inner` to record cancellation tokens passed to JSON and Parquet reads.
///
/// The returned engine delegates other handlers and non-cancellation reads to `inner` and reports
/// no plan executor. The recording fixture shares the installed handlers, so tests can inspect
/// the original token allocations after reading through the engine.
pub fn token_capturing_engine(inner: Arc<dyn Engine>) -> (DelegatingEngine, CapturedReadTokens) {
    let json_handler = Arc::new(CapturingJsonHandler {
        inner: inner.json_handler(),
        seen: Mutex::new(None),
    });
    let parquet_handler = Arc::new(CapturingParquetHandler {
        inner: inner.parquet_handler(),
        seen: Mutex::new(None),
    });
    let engine = DelegatingEngine::new(inner)
        .with_json_handler(json_handler.clone())
        .with_parquet_handler(parquet_handler.clone())
        .without_plan_executor();
    (
        engine,
        CapturedReadTokens {
            json_handler,
            parquet_handler,
        },
    )
}

/// Tokens recorded by the JSON and Parquet handlers installed by [`token_capturing_engine`].
///
/// Each handler retains the first non-`None` token by `Arc` identity. Later reads, including reads
/// without a token, leave it intact.
pub struct CapturedReadTokens {
    json_handler: Arc<CapturingJsonHandler>,
    parquet_handler: Arc<CapturingParquetHandler>,
}

impl CapturedReadTokens {
    /// Returns the first JSON read token, or `None` if no read supplied one.
    pub fn json_token(&self) -> Option<CancellationTokenRef> {
        self.json_handler.seen.lock().unwrap().clone()
    }

    /// Returns the first Parquet read token, or `None` if no read supplied one.
    pub fn parquet_token(&self) -> Option<CancellationTokenRef> {
        self.parquet_handler.seen.lock().unwrap().clone()
    }
}

/// Records the first token handed to a `Mutex`-guarded slot, leaving a token already there intact.
fn capture_first_token(
    seen: &Mutex<Option<CancellationTokenRef>>,
    token: &Option<CancellationTokenRef>,
) {
    let mut seen = seen.lock().unwrap();
    if seen.is_none() {
        seen.clone_from(token);
    }
}

struct CapturingJsonHandler {
    inner: Arc<dyn JsonHandler>,
    seen: Mutex<Option<CancellationTokenRef>>,
}

impl JsonHandler for CapturingJsonHandler {
    fn parse_json(
        &self,
        json_strings: Box<dyn EngineData>,
        output_schema: SchemaRef,
    ) -> KernelResult<Box<dyn EngineData>> {
        self.inner.parse_json(json_strings, output_schema)
    }

    fn read_json_files(
        &self,
        files: &[FileMeta],
        physical_schema: SchemaRef,
        predicate: Option<PredicateRef>,
    ) -> KernelResult<FileDataReadResultIterator> {
        self.inner
            .read_json_files(files, physical_schema, predicate)
    }

    fn read_json_files_with_cancellation(
        &self,
        files: &[FileMeta],
        physical_schema: SchemaRef,
        predicate: Option<PredicateRef>,
        cancellation_token: Option<CancellationTokenRef>,
    ) -> KernelResult<FileDataReadResultIterator> {
        capture_first_token(&self.seen, &cancellation_token);
        self.inner.read_json_files_with_cancellation(
            files,
            physical_schema,
            predicate,
            cancellation_token,
        )
    }

    fn write_json_file(
        &self,
        path: &Url,
        data: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        overwrite: bool,
    ) -> KernelResult<u64> {
        self.inner.write_json_file(path, data, overwrite)
    }
}

struct CapturingParquetHandler {
    inner: Arc<dyn ParquetHandler>,
    seen: Mutex<Option<CancellationTokenRef>>,
}

impl ParquetHandler for CapturingParquetHandler {
    fn read_parquet_files(
        &self,
        files: &[FileMeta],
        physical_schema: SchemaRef,
        predicate: Option<PredicateRef>,
    ) -> KernelResult<FileDataReadResultIterator> {
        self.inner
            .read_parquet_files(files, physical_schema, predicate)
    }

    fn read_parquet_files_with_cancellation(
        &self,
        files: &[FileMeta],
        physical_schema: SchemaRef,
        predicate: Option<PredicateRef>,
        cancellation_token: Option<CancellationTokenRef>,
    ) -> KernelResult<FileDataReadResultIterator> {
        capture_first_token(&self.seen, &cancellation_token);
        self.inner.read_parquet_files_with_cancellation(
            files,
            physical_schema,
            predicate,
            cancellation_token,
        )
    }

    fn read_parquet_file_with_options(
        &self,
        file: &FileMeta,
        read_schema: SchemaRef,
        options: ParquetReadOptions,
    ) -> KernelResult<FileDataReadResultIterator> {
        capture_first_token(&self.seen, &options.cancellation_token().cloned());
        self.inner
            .read_parquet_file_with_options(file, read_schema, options)
    }

    fn write_parquet_file(
        &self,
        location: Url,
        data: FileDataReadResultIterator,
    ) -> KernelResult<FileSize> {
        self.inner.write_parquet_file(location, data)
    }

    fn read_parquet_footer(&self, file: &FileMeta) -> KernelResult<ParquetFooter> {
        self.inner.read_parquet_footer(file)
    }
}

/// Reads all [`AddInfo`]s from a snapshot's log segment.
///
/// # Example (conceptual)
///
/// Given a delta log entry like:
/// ```json
/// {"add": {"path": "part-00000.parquet", "stats": "{\"numRecords\":10}"}}
/// ```
/// This function would return:
/// ```text
/// vec![AddInfo { path: "part-00000.parquet", stats: Some({"numRecords": 10}) }]
/// ```
pub fn read_add_infos(snapshot: &Snapshot, engine: &impl Engine) -> KernelResult<Vec<AddInfo>> {
    let schema = LOG_ADD_SCHEMA.clone();
    let batches = snapshot.log_segment().read_actions(engine, schema)?;
    let mut actions = Vec::new();
    for batch_result in batches {
        let actions_batch = batch_result?;
        let engine_data = ArrowEngineData::try_from_engine_data(actions_batch.actions)?;
        let record_batch = engine_data.record_batch();
        let add_struct = match record_batch.schema().index_of("add").ok().and_then(|idx| {
            record_batch
                .column(idx)
                .as_any()
                .downcast_ref::<StructArray>()
        }) {
            Some(s) => s,
            None => continue,
        };
        let path_arr = add_struct
            .column_by_name("path")
            .and_then(|c| c.as_any().downcast_ref::<StringArray>());
        let stats_arr = add_struct
            .column_by_name("stats")
            .and_then(|c| c.as_any().downcast_ref::<StringArray>());
        let len = add_struct.len();
        for i in 0..len {
            if let Some(path) = path_arr.and_then(|a| (!a.is_null(i)).then(|| a.value(i))) {
                let stats = stats_arr
                    .and_then(|a| (!a.is_null(i)).then(|| a.value(i)))
                    .map(serde_json::from_str)
                    .transpose()?;
                actions.push(AddInfo {
                    path: path.to_string(),
                    stats,
                });
            }
        }
    }
    Ok(actions)
}

/// Helper to create a table with the given properties, then load and return its snapshot.
pub fn create_table_and_load_snapshot<M: TransactionTestHelper>(
    helper: &M,
    table_path: &str,
    schema: SchemaRef,
    engine: &DefaultEngine<impl TaskExecutor>,
    properties: &[(&str, &str)],
) -> Result<SnapshotRef> {
    let state = helper.new_state(engine.get_object_store_for_url(&try_parse_uri(table_path)?));
    let builder = delta_kernel::transaction::create_table::create_table(
        table_path, schema, "Test/1.0", true, /* data_change */
    )
    .with_table_properties(properties.to_vec());
    let txn = helper.build_txn(builder, engine)?;
    let committed = helper
        .commit(txn, engine, &FileSystemCommitter, &state)?
        .unwrap_committed();
    let loaded = Snapshot::builder_for(table_path)
        .at_version(committed.commit_version())
        .build(engine)?;
    if let Some(snapshot) = committed.post_commit_snapshot() {
        assert_eq!(loaded.table_configuration(), snapshot.table_configuration());
    }
    Ok(loaded)
}

// Writer that captures log output into a shared buffer for test assertions
pub struct LogWriter(pub Arc<Mutex<Vec<u8>>>);

impl std::io::Write for LogWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().write(buf)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.0.lock().unwrap().flush()
    }
}

// Test helper that sets up tracing to capture log output
// The guard keeps the tracing subscriber active for the lifetime of the struct
pub struct LoggingTest {
    logs: Arc<Mutex<Vec<u8>>>,
    _guard: DefaultGuard,
}

impl Default for LoggingTest {
    fn default() -> Self {
        Self::new()
    }
}

impl LoggingTest {
    pub fn new() -> Self {
        let logs = Arc::new(Mutex::new(Vec::new()));
        let logs_clone = logs.clone();
        let _guard = tracing::subscriber::set_default(
            tracing_subscriber::registry().with(
                tracing_subscriber::fmt::layer()
                    .with_writer(move || LogWriter(logs_clone.clone()))
                    .with_ansi(false),
            ),
        );
        Self { logs, _guard }
    }

    pub fn logs(&self) -> String {
        String::from_utf8(self.logs.lock().unwrap().clone()).unwrap()
    }
}

/// Reads a commit log file and returns all actions of the given type (e.g. "add" or "remove").
pub fn read_actions_from_commit(
    table_url: &Url,
    version: u64,
    action_type: &str,
) -> KernelResult<Vec<serde_json::Value>> {
    let table_path = table_url.to_file_path().expect("should be a file URL");
    let commit_path = table_path.join(format!("_delta_log/{version:020}.json"));
    let content = std::fs::read_to_string(commit_path)?;
    let parsed: Vec<serde_json::Value> = Deserializer::from_str(&content)
        .into_iter::<serde_json::Value>()
        .try_collect()?;
    Ok(parsed
        .into_iter()
        .filter_map(|v| v.get(action_type).cloned())
        .collect())
}

/// Row tracking fields extracted from a single add action in a commit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AddActionRowTracking {
    /// The base row ID assigned to the first row in the file.
    pub base_row_id: Option<i64>,
    /// The version of the commit in which this file was first written.
    pub default_row_commit_version: Option<i64>,
}

/// Reads all add actions from a commit and returns their row tracking fields, sorted by
/// `baseRowId` for deterministic ordering.
pub fn get_row_tracking_add_actions(
    table_url: &Url,
    version: u64,
) -> KernelResult<Vec<AddActionRowTracking>> {
    let mut actions: Vec<AddActionRowTracking> =
        read_actions_from_commit(table_url, version, "add")?
            .into_iter()
            .map(|a| AddActionRowTracking {
                base_row_id: a["baseRowId"].as_i64(),
                default_row_commit_version: a["defaultRowCommitVersion"].as_i64(),
            })
            .collect();
    actions.sort_by_key(|a| a.base_row_id);
    Ok(actions)
}

/// Materialized row tracking column name properties extracted from a commit's metadata action.
pub struct MaterializedRowTrackingColumnNames {
    /// Value of `delta.rowTracking.materializedRowIdColumnName`, or `None` if not set.
    pub row_id_column_name: Option<String>,
    /// Value of `delta.rowTracking.materializedRowCommitVersionColumnName`, or `None` if not set.
    pub row_commit_version_column_name: Option<String>,
}

/// Reads the materialized row tracking column name properties from a commit's metadata action.
/// These properties are table properties stored in the metadata `configuration` map.
pub fn get_materialized_row_tracking_column_names(
    table_url: &Url,
    version: u64,
) -> KernelResult<MaterializedRowTrackingColumnNames> {
    let metadata_actions = read_actions_from_commit(table_url, version, "metaData")?;
    let config = metadata_actions
        .first()
        .and_then(|m| m.get("configuration"))
        .cloned()
        .unwrap_or(serde_json::Value::Object(Default::default()));
    Ok(MaterializedRowTrackingColumnNames {
        row_id_column_name: config["delta.rowTracking.materializedRowIdColumnName"]
            .as_str()
            .map(str::to_owned),
        row_commit_version_column_name:
            config["delta.rowTracking.materializedRowCommitVersionColumnName"]
                .as_str()
                .map(str::to_owned),
    })
}

/// Reads the `metaData.configuration` map from commit `version` directly through a
/// [`DynObjectStore`]. Works with any backing store (`file://`, `memory://`, etc.) since
/// it bypasses [`read_actions_from_commit`]'s `to_file_path()` requirement.
///
/// Returns an empty map when the commit contains no `metaData` action, or when the
/// action has an empty/absent `configuration` field. Errors if any configuration value is
/// not a string (the spec requires all configuration entries to be strings).
/// Propagates object-store errors when the commit file is missing or unreadable.
pub async fn read_metadata_configuration_from_store(
    store: &DynObjectStore,
    version: u64,
) -> KernelResult<HashMap<String, String>> {
    let path =
        delta_kernel::object_store::path::Path::from(format!("_delta_log/{version:020}.json"));
    let get_result = store.get(&path).await?;
    let bytes = get_result.bytes().await?;
    let mut config = HashMap::new();
    for line in std::str::from_utf8(&bytes)?.lines() {
        let v: serde_json::Value = serde_json::from_str(line)?;
        if let Some(c) = v.get("metaData").and_then(|m| m.get("configuration"))
            && c.is_object()
        {
            let entries: HashMap<String, String> = serde_json::from_value(c.clone())?;
            config.extend(entries);
        }
    }
    Ok(config)
}

/// Removes all scan files from the snapshot, commits the transaction, and returns
/// the parsed remove actions from the resulting commit log.
pub fn remove_all_and_get_remove_actions<M: TransactionTestHelper>(
    helper: &M,
    snapshot: &Arc<Snapshot>,
    table_url: &Url,
    engine: &impl Engine,
) -> Result<Vec<serde_json::Value>> {
    let state = helper.new_state(None);
    let scan = snapshot.clone().scan_builder().build()?;
    let mut txn = helper.build_txn(
        snapshot.clone().update_table(
            UpdateTableOperation::Write,
            "DefaultEngine",
            true, /* data_change */
        ),
        engine,
    )?;
    for metadata in scan.scan_metadata(engine)? {
        helper.stage_file_removals(&mut txn, metadata?.scan_files, &state)?;
    }
    let committed = helper
        .commit(txn, engine, &FileSystemCommitter, &state)?
        .unwrap_committed();
    Ok(read_actions_from_commit(
        table_url,
        committed.commit_version(),
        "remove",
    )?)
}

/// Build a `serde_json::Value` mapping nested dot-paths to ids.
///
/// For example, `nested_ids_json(&[("array_in_map.key", 100)])` builds:
///
/// ```json
/// { "array_in_map.key": 100 }
/// ```
pub fn nested_ids_json(entries: &[(&str, i64)]) -> serde_json::Value {
    let obj: serde_json::Map<String, serde_json::Value> = entries
        .iter()
        .map(|(k, v)| (k.to_string(), serde_json::Value::from(*v)))
        .collect();
    serde_json::Value::Object(obj)
}

/// Asserts that `action["partitionValues"]` contains the given key with the expected value.
pub fn assert_partition_values(action: &serde_json::Value, key: &str, expected_value: &str) {
    let pv = action["partitionValues"]
        .as_object()
        .expect("action should have partitionValues");
    assert!(
        pv.contains_key(key),
        "partitionValues should contain key '{key}', got: {pv:?}"
    );
    assert_eq!(pv[key], expected_value);
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use delta_kernel::committer::FileSystemCommitter;
    use delta_kernel::object_store::memory::InMemory;
    use delta_kernel::schema::schema_ref;
    use delta_kernel::{CancellationTokenRef, Engine, FilteredEngineData, KernelResult, Snapshot};
    use delta_kernel_default_engine::DefaultEngineBuilder;
    use rstest::rstest;

    use super::{
        TestCancellationToken, TransactionTestHelper, add_file_metadata, begin_transaction,
        engine_store_setup, test_all_txn_modes, token_capturing_engine,
    };

    #[rstest]
    #[case::json(false)]
    #[case::parquet(true)]
    fn token_recording_retains_first_supplied_token(#[case] parquet: bool) -> KernelResult<()> {
        let inner = Arc::new(DefaultEngineBuilder::new(Arc::new(InMemory::new())).build());
        let (engine, captured) = token_capturing_engine(inner);
        let first: CancellationTokenRef = Arc::new(TestCancellationToken::default());
        let second: CancellationTokenRef = Arc::new(TestCancellationToken::default());
        let schema = schema_ref! { not_null "id": INTEGER };

        // Empty requests exercise the installed recording handlers without reading storage.
        for token in [None, Some(first.clone()), None, Some(second)] {
            let mut batches = if parquet {
                engine
                    .parquet_handler()
                    .read_parquet_files_with_cancellation(&[], schema.clone(), None, token)?
            } else {
                engine.json_handler().read_json_files_with_cancellation(
                    &[],
                    schema.clone(),
                    None,
                    token,
                )?
            };
            assert!(batches.next().is_none());
        }
        let recorded = if parquet {
            captured.parquet_token()
        } else {
            captured.json_token()
        };
        assert!(Arc::ptr_eq(&recorded.unwrap(), &first));
        Ok(())
    }

    #[rstest_reuse::apply(test_all_txn_modes)]
    fn commit_removes_only_selected_files(
        helper: impl TransactionTestHelper,
    ) -> delta_kernel::Result<()> {
        // GIVEN: Two batches of file metadata are staged separately in one create transaction.
        let (store, engine, root) =
            engine_store_setup("selection", /* local_directory */ None);
        let state = helper.new_state(Some(store));
        let schema = schema_ref! { nullable "id": INTEGER };
        let mut create = helper.build_txn(
            delta_kernel::transaction::create_table::create_table(
                &root, schema, "test", true, /* data_change */
            ),
            &engine,
        )?;
        for path in ["keep.parquet", "remove.parquet"] {
            let metadata = add_file_metadata(
                &create,
                vec![(
                    path,
                    10,      /* size */
                    1,       /* modification_time */
                    Some(3), /* num_records */
                )],
            )?;
            helper.stage_file_additions(&mut create, metadata, &state)?;
        }
        let snapshot = helper
            .commit(create, &engine, &FileSystemCommitter, &state)?
            .unwrap_post_commit_snapshot();

        // WHEN: Select one path for removal regardless of scan batch boundaries or file order.
        let mut txn = begin_transaction(&helper, snapshot.clone(), &engine)?;
        let scan = snapshot.scan_builder().build()?;
        let mut before = Vec::new();
        for metadata in scan.scan_metadata(&engine)? {
            let metadata = metadata?;
            let paths =
                metadata.visit_scan_files(Vec::new(), |paths, file| paths.push(file.path))?;
            let selection = paths.iter().map(|path| path == "remove.parquet").collect();
            let files = metadata.scan_files.apply_selection_vector()?;
            helper.stage_file_removals(
                &mut txn,
                FilteredEngineData::try_new(files, selection)?,
                &state,
            )?;
            before.extend(paths);
        }
        helper
            .commit(txn, &engine, &FileSystemCommitter, &state)?
            .unwrap_committed();

        // THEN: Both adds were visible before removal and a fresh scan sees only the other path.
        before.sort();
        assert_eq!(before, ["keep.parquet", "remove.parquet"]);
        let reloaded = Snapshot::builder_for(root).build(&engine)?;
        assert_eq!(reloaded.version(), 1);
        let mut after = Vec::new();
        for metadata in reloaded.scan_builder().build()?.scan_metadata(&engine)? {
            after = metadata?.visit_scan_files(after, |paths, file| paths.push(file.path))?;
        }
        assert_eq!(after, ["keep.parquet"]);
        Ok(())
    }
}

#[cfg(test)]
mod transaction_tests {
    use rstest::rstest;
    use rstest_reuse::apply;

    use super::*;

    struct IoFailure;

    impl Committer for IoFailure {
        fn commit(
            &self,
            _: &dyn Engine,
            _: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
            _: CommitMetadata,
        ) -> KernelResult<CommitResponse> {
            Err(KernelError::IOError(std::io::Error::other(
                "simulated I/O failure",
            )))
        }

        #[cfg(feature = "declarative-plans")]
        fn commit_declarative(
            &self,
            _: &dyn Engine,
            _: Box<dyn Iterator<Item = delta_kernel::plans::RelationRef> + '_>,
            _: CommitMetadata,
        ) -> KernelResult<CommitResponse> {
            Err(KernelError::IOError(std::io::Error::other(
                "simulated I/O failure",
            )))
        }

        fn is_catalog_committer(&self) -> bool {
            false
        }

        fn publish(&self, _: &dyn Engine, _: PublishMetadata) -> KernelResult<()> {
            unreachable!()
        }
    }

    #[apply(test_all_txn_modes)]
    #[tokio::test]
    async fn retry_insert_on_in_memory_table(helper: impl TransactionTestHelper) -> Result<()> {
        // GIVEN: The table and its data files live in the engine's in-memory store.
        let (_, engine, root) = engine_store_setup("retry", None);
        let engine = Arc::new(engine);
        let snapshot = create_table_and_load_snapshot(
            &helper,
            root.as_str(),
            schema_ref! { nullable "id": INTEGER },
            engine.as_ref(),
            &[],
        )?;
        // WHEN: Submission fails after the insert has staged its file metadata.
        let (result, state) = insert_data_with_in(
            &helper,
            snapshot,
            &engine,
            vec![Arc::new(Int32Array::from(vec![42]))],
            Box::new(IoFailure),
            "WRITE",
            true,  /* data_change */
            false, /* is_blind_append */
        )
        .await?;
        let CommitResult::Retryable(retry) = result else {
            panic!("expected a retryable commit");
        };

        // THEN: Retrying with the original state commits the staged row exactly once.
        let snapshot = helper
            .commit(
                retry.transaction,
                engine.as_ref(),
                &FileSystemCommitter,
                &state,
            )?
            .unwrap_post_commit_snapshot();
        let batches = read_scan(&snapshot.scan_builder().build()?, engine)?;
        assert_eq!(batches.len(), 1);
        assert_eq!(
            get_column!(batches[0], "id", Int32Array),
            &Int32Array::from(vec![42])
        );
        Ok(())
    }
}
