//! Shared helpers for integration tests that exercise Delta write paths.
//!
//! Each integration test file compiles as its own test binary and uses only a subset of these
//! helpers; the blanket `#![allow(dead_code)]` suppresses the per-binary dead-code warnings that
//! the unused subset would otherwise generate.

#![allow(dead_code)]

use std::collections::HashMap;
use std::fs::File;
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use delta_kernel::actions::deletion_vector::{DeletionVectorDescriptor, DeletionVectorStorageType};
use delta_kernel::actions::deletion_vector_writer::{
    KernelDeletionVector, StreamingDeletionVectorWriter,
};
use delta_kernel::actions::{MAX_VALUES, MIN_VALUES};
use delta_kernel::arrow::array::{Int32Array, StructArray};
use delta_kernel::arrow::record_batch::RecordBatch;
use delta_kernel::committer::{
    CommitMetadata, CommitResponse, Committer, FileSystemCommitter, PublishMetadata,
};
use delta_kernel::engine::arrow_conversion::TryIntoArrow as _;
use delta_kernel::engine::arrow_data::ArrowEngineData;
#[cfg(feature = "declarative-plans")]
use delta_kernel::engine::sync::SyncEngine;
#[cfg(feature = "declarative-plans")]
use delta_kernel::engine::sync::plan::SyncPlanExecutor;
#[cfg(feature = "declarative-plans")]
use delta_kernel::engine::{CountingEngine, DelegatingEngine};
use delta_kernel::engine_data::FilteredEngineData;
use delta_kernel::object_store::path::Path;
use delta_kernel::object_store::{DynObjectStore, ObjectStore, ObjectStoreExt};
use delta_kernel::parquet::file::reader::{FileReader, SerializedFileReader};
use delta_kernel::parquet::schema::types::Type as ParquetType;
use delta_kernel::path::ParsedLogPath;
use delta_kernel::schema::{SchemaRef, StructType, schema_ref};
use delta_kernel::table_features::ColumnMappingMode;
use delta_kernel::transaction::{
    BoundWriteContext, CommitResult, Transaction, UpdateTableOperation,
};
use delta_kernel::{
    Engine, KernelError, KernelResult, KernelResultIterator, Snapshot, Version, WinningCommits,
};
use serde_json::json;
use test_utils::delta_kernel_default_engine::DefaultEngine;
use test_utils::delta_kernel_default_engine::executor::tokio::TokioBackgroundExecutor;
use test_utils::{
    AddFilePartitionKeyModify, create_add_files_metadata, create_table, engine_store_setup,
    into_record_batch, modify_add_file_partition_keys,
};
use url::Url;
use uuid::Uuid;

/// Deterministic placeholder for test commit JSON comparisons.
pub const ZERO_UUID: &str = "00000000-0000-0000-0000-000000000000";

/// Simulates an external writer by rewriting a complete local commit with `edit`.
///
/// Keeps action wrappers and unedited actions. Reload the snapshot after calling this helper.
/// Returns I/O or JSON errors, including errors returned by `edit`.
pub fn rewrite_commit(
    table_path: &str,
    version: Version,
    mut edit: impl FnMut(&mut serde_json::Value) -> Result<(), Box<dyn std::error::Error>>,
) -> Result<(), Box<dyn std::error::Error>> {
    let path = std::path::Path::new(table_path).join(format!("_delta_log/{version:020}.json"));
    let mut actions = serde_json::Deserializer::from_reader(File::open(&path)?)
        .into_iter::<serde_json::Value>()
        .collect::<Result<Vec<_>, _>>()?;
    for action in &mut actions {
        edit(action)?;
    }
    let mut file = File::create(path)?;
    for action in actions {
        serde_json::to_writer(&mut file, &action)?;
        file.write_all(b"\n")?;
    }
    Ok(())
}

/// Single-column nullable `id: int` schema.
pub fn get_simple_schema() -> SchemaRef {
    schema_ref! { nullable "id": INTEGER }
}

/// Builds a `RecordBatch` matching [`get_simple_schema`] from a vector of `id` values.
pub fn simple_id_batch(schema: &SchemaRef, values: Vec<i32>) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(schema.as_ref().try_into_arrow().unwrap()),
        vec![Arc::new(Int32Array::from(values))],
    )
    .unwrap()
}

/// Finds the single checkpoint parquet file in `_delta_log` for the given version.
///
/// Recognizes V1 single-part, V2 classic-named, and V2 UUID-named variants. Does NOT support
/// V1 multi-part checkpoints.
pub fn load_existing_single_file_checkpoint_path(
    table_path: &str,
    version: u64,
) -> std::path::PathBuf {
    let log_dir = std::path::Path::new(table_path).join("_delta_log");
    for entry in std::fs::read_dir(&log_dir).expect("failed to read _delta_log") {
        let entry = entry.unwrap();
        let url = Url::from_file_path(entry.path()).expect("entry path to url");
        let Some(parsed) = ParsedLogPath::new(url) else {
            continue;
        };
        if parsed.is_checkpoint() && parsed.version == version {
            return entry.path();
        }
    }
    panic!("checkpoint parquet file not found for version {version} in {log_dir:?}");
}

/// Open a parquet file and return its root schema.
pub fn read_parquet_root_schema(parquet_file: &std::path::Path) -> ParquetType {
    let file = std::fs::File::open(parquet_file).unwrap();
    let reader = SerializedFileReader::new(file).unwrap();
    reader
        .metadata()
        .file_metadata()
        .schema_descr()
        .root_schema()
        .clone()
}

/// Returns the native parquet `field_id` for a field at the given physical path in a parquet file,
/// or `None` if the field has no `field_id` set.
///
/// Panics if the file cannot be read or the physical path doesn't exist in the parquet schema.
pub fn get_parquet_field_id(
    parquet_file: &std::path::Path,
    physical_path: &[String],
) -> Option<i32> {
    let root = read_parquet_root_schema(parquet_file);
    let mut current = &root;
    for name in physical_path {
        current = current
            .get_fields()
            .iter()
            .find(|f| f.name() == name)
            .unwrap_or_else(|| panic!("parquet schema missing field '{name}'"));
    }

    let info = current.get_basic_info();
    info.has_id().then(|| info.id())
}

/// Recursively walks a parquet schema tree and returns a map from each node's absolute
/// dot-separated path to its `field_id`. Top-level fields appear under their bare name.
pub fn collect_all_parquet_field_ids(parquet_file: &std::path::Path) -> HashMap<String, i64> {
    fn walk(t: &ParquetType, path: &str, out: &mut HashMap<String, i64>) {
        let info = t.get_basic_info();
        if info.has_id() {
            out.insert(path.to_string(), info.id() as i64);
        }
        if let ParquetType::GroupType { fields, .. } = t {
            for f in fields {
                walk(f, &format!("{path}.{}", f.name()), out);
            }
        }
    }

    let mut ids = HashMap::new();
    if let ParquetType::GroupType { fields, .. } = &read_parquet_root_schema(parquet_file) {
        for f in fields {
            walk(f, f.name(), &mut ids);
        }
    }
    ids
}

/// Validate that `commitInfo["txnId"]` is a valid UUID.
pub fn validate_txn_id(commit_info: &serde_json::Value) {
    let txn_id = commit_info["txnId"]
        .as_str()
        .expect("txnId should be present in commitInfo");
    Uuid::parse_str(txn_id).expect("txnId should be valid UUID format");
}

/// Validate that `commitInfo["timestamp"]` is within the last two days.
pub fn validate_timestamp(commit_info: &serde_json::Value) {
    let timestamp = commit_info["timestamp"]
        .as_i64()
        .expect("timestamp should be present in commitInfo");
    let current_ts: i64 = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis()
        .try_into()
        .unwrap();
    let two_days_ms = Duration::from_secs(2 * 24 * 60 * 60).as_millis() as i64;
    assert!(
        (timestamp <= current_ts && timestamp > current_ts - two_days_ms),
        "commit timestamp should be at most 2 days behind current system time: got {timestamp}, now {current_ts}"
    );
}

/// Check that the timestamps in commit_info and add actions are within 10s of SystemTime::now().
pub fn check_action_timestamps<'a>(
    parsed_commits: impl Iterator<Item = &'a serde_json::Value>,
) -> KernelResult<(), Box<dyn std::error::Error>> {
    let now: i64 = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_millis()
        .try_into()
        .unwrap();

    parsed_commits.for_each(|commit| {
        if let Some(commit_info_ts) = &commit.pointer("/commitInfo/timestamp") {
            assert!((now - commit_info_ts.as_i64().unwrap()).abs() < 10_000);
        }
        if let Some(add_ts) = &commit.pointer("/add/modificationTime") {
            assert!((now - add_ts.as_i64().unwrap()).abs() < 10_000);
        }
    });

    Ok(())
}

/// List all the files at `path`, assert that exactly two are parquet files with matching sizes,
/// and return that size.
pub async fn get_and_check_all_parquet_sizes(store: Arc<DynObjectStore>, path: &str) -> u64 {
    use futures::stream::StreamExt;
    let files: Vec<_> = store.list(Some(&Path::from(path))).collect().await;
    let parquet_files = files
        .into_iter()
        .filter(|f| match f {
            Ok(f) => f.location.extension() == Some("parquet"),
            Err(_) => false,
        })
        .collect::<Vec<_>>();
    assert_eq!(parquet_files.len(), 2);
    let size = parquet_files.first().unwrap().as_ref().unwrap().size;
    assert!(
        parquet_files
            .iter()
            .all(|f| f.as_ref().unwrap().size == size)
    );
    size
}

/// Write two small parquet files to the table and verify commit-level post-commit stats.
pub async fn write_data_and_check_result_and_stats(
    table_url: Url,
    schema: SchemaRef,
    engine: Arc<DefaultEngine<TokioBackgroundExecutor>>,
    expected_since_commit: u64,
) -> delta_kernel::Result<()> {
    let mut txn = test_utils::load_and_begin_transaction_with(
        table_url.clone(),
        engine.as_ref(),
        UpdateTableOperation::Write,
        "test-engine",
        true,
        |builder| builder,
    )?;

    // create two new arrow record batches to append
    let append_data = [[1, 2, 3], [4, 5, 6]].map(|data| -> KernelResult<_> {
        let data = RecordBatch::try_new(
            Arc::new(schema.as_ref().try_into_arrow()?),
            vec![Arc::new(Int32Array::from(data.to_vec()))],
        )?;
        Ok(Box::new(ArrowEngineData::new(data)))
    });

    // write data out by spawning async tasks to simulate executors
    let write_context = Arc::new(txn.write_state()?.write_context_builder().build()?);
    let tasks = append_data.into_iter().map(|data| {
        // arc clones
        let engine = engine.clone();
        let write_context = write_context.clone();
        tokio::task::spawn(async move {
            engine
                .write_parquet(data.as_ref().unwrap(), write_context.as_ref())
                .await
        })
    });

    let add_files_metadata = futures::future::join_all(tasks).await.into_iter().flatten();
    for meta in add_files_metadata {
        txn.stage_file_additions(meta?);
    }

    // commit!
    match txn.commit(engine.as_ref(), &FileSystemCommitter)? {
        CommitResult::Committed(committed) => {
            assert_eq!(committed.commit_version(), expected_since_commit as Version);
            assert_eq!(
                committed.post_commit_stats().commits_since_checkpoint,
                expected_since_commit
            );
            assert_eq!(
                committed.post_commit_stats().commits_since_log_compaction,
                expected_since_commit
            );
        }
        _ => panic!("Commit should have succeeded"),
    };

    Ok(())
}

/// A simple schema with a single nullable INTEGER column named `number`.
pub fn get_simple_int_schema() -> Arc<StructType> {
    schema_ref! { nullable "number": INTEGER }
}

/// Write a metadata-update commit that sets a table property on the existing table.
/// Returns a fresh snapshot reflecting the new commit.
/// Used in tests as a hack to set table properties when create table doesn't support the property.
pub fn set_table_properties(
    table_path: &str,
    table_url: &Url,
    engine: &dyn Engine,
    current_version: Version,
    properties: &[(&str, &str)],
) -> delta_kernel::Result<Arc<Snapshot>> {
    let v0_path = std::path::Path::new(table_path).join("_delta_log/00000000000000000000.json");
    let mut meta: serde_json::Value = std::fs::read_to_string(&v0_path)
        .map_err(KernelError::from)?
        .lines()
        .find_map(|line| {
            serde_json::from_str::<serde_json::Value>(line)
                .ok()
                .filter(|v| v.get("metaData").is_some())
        })
        .expect("version 0 should contain a metaData action");

    for &(key, value) in properties {
        meta["metaData"]["configuration"][key] = json!(value);
    }

    let new_commit = std::path::Path::new(table_path)
        .join(format!("_delta_log/{:020}.json", current_version + 1));
    let meta = serde_json::to_string(&meta).map_err(KernelError::from)?;
    std::fs::write(&new_commit, meta).map_err(KernelError::from)?;
    Snapshot::builder_for(table_url.clone()).build(engine)
}

/// Assert that the snapshot's column mapping mode matches the given `cm_mode` string,
/// and return the resolved mode.
pub fn assert_column_mapping_mode(snapshot: &Snapshot, cm_mode: &str) -> ColumnMappingMode {
    let expected = match cm_mode {
        "none" => ColumnMappingMode::None,
        "name" => ColumnMappingMode::Name,
        "id" => ColumnMappingMode::Id,
        _ => panic!("unexpected cm_mode: {cm_mode}"),
    };
    let actual = snapshot
        .table_properties()
        .column_mapping_mode
        .expect("column mapping mode should be set");
    assert_eq!(actual, expected);
    actual
}

/// Resolve a nested column inside a [`StructArray`] by walking the given field-name path,
/// and downcast the leaf to the requested array type.
pub fn resolve_struct_field<'a, T: 'static>(root: &'a StructArray, path: &[String]) -> &'a T {
    assert!(!path.is_empty(), "path must be non-empty");
    let mut current: &StructArray = root;
    for (i, name) in path.iter().enumerate() {
        let col = current
            .column_by_name(name)
            .unwrap_or_else(|| panic!("missing field: {name}"));
        if i == path.len() - 1 {
            return col
                .as_any()
                .downcast_ref::<T>()
                .expect("leaf array type mismatch");
        }
        current = col
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap_or_else(|| panic!("expected StructArray at field: {name}"));
    }
    unreachable!()
}

/// Navigate into a nested JSON value by following a sequence of object keys.
/// E.g. `resolve_json_path(stats, &["address", "street"])` returns `stats["address"]["street"]`.
pub fn resolve_json_path<'a>(
    root: &'a serde_json::Value,
    path: &[String],
) -> &'a serde_json::Value {
    path.iter().fold(root, |v, key| &v[key])
}

/// Assert that `stats["minValues"]` and `stats["maxValues"]` at the given physical path equal the
/// expected values.
pub fn assert_min_max_stats(
    stats: &serde_json::Value,
    physical_path: &[String],
    expected_min: impl Into<serde_json::Value>,
    expected_max: impl Into<serde_json::Value>,
) {
    assert_eq!(
        *resolve_json_path(&stats[MIN_VALUES], physical_path),
        expected_min.into()
    );
    assert_eq!(
        *resolve_json_path(&stats[MAX_VALUES], physical_path),
        expected_max.into()
    );
}

/// Creates a table with deletion vector support and writes files with `partition_values`.
/// An empty `partition_values` creates an unpartitioned table.
pub async fn create_dv_table_with_files(
    table_name: &str,
    schema: Arc<StructType>,
    partition_values: &[(&str, Option<&str>)],
    file_paths: &[&str],
) -> delta_kernel::Result<(
    Arc<DynObjectStore>,
    Arc<dyn delta_kernel::Engine>,
    Url,
    Vec<String>,
)> {
    let (store, engine, table_url) = engine_store_setup(table_name, None);
    let engine = Arc::new(engine);
    let partition_columns: Vec<_> = partition_values.iter().map(|(key, _)| *key).collect();

    // Create table with DV support (protocol 3/7 with deletionVectors feature)
    create_table(
        store.clone(),
        table_url.clone(),
        schema.clone(),
        &partition_columns,
        true, // use_37_protocol
        vec!["deletionVectors"],
        vec!["deletionVectors"],
    )
    .await?;

    // Write files
    let snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    let mut txn = snapshot
        .update_table(UpdateTableOperation::Write, "test engine", true)
        .build(engine.as_ref())?;

    let add_files_schema = txn.add_files_schema();

    // Build metadata for all files at once
    let files: Vec<(&str, i64, i64, Option<i64>)> = file_paths
        .iter()
        .enumerate()
        .map(|(i, &path)| {
            (
                path,
                1024 + i as i64 * 100, // size
                1000000 + i as i64,    // mod_time
                Some(3),               // num_records
            )
        })
        .collect();
    let metadata = create_add_files_metadata(add_files_schema, files)?;
    let metadata = if partition_values.is_empty() {
        metadata
    } else {
        let modifications: Vec<_> = partition_values
            .iter()
            .map(|(key, value)| AddFilePartitionKeyModify::Insert { key, value: *value })
            .collect();
        Box::new(ArrowEngineData::new(modify_add_file_partition_keys(
            into_record_batch(metadata),
            &modifications,
        )))
    };
    txn.stage_file_additions(metadata);

    let _ = txn.commit(engine.as_ref(), &FileSystemCommitter)?;

    let paths: Vec<String> = file_paths.iter().map(|&s| s.to_string()).collect();
    Ok((store, engine, table_url, paths))
}

/// Build a `path -> descriptor` map assigning each file a distinct synthetic DV descriptor.
pub fn sequential_dv_descriptors(
    file_paths: &[String],
) -> HashMap<String, DeletionVectorDescriptor> {
    file_paths
        .iter()
        .enumerate()
        .map(|(idx, path)| {
            (
                path.clone(),
                DeletionVectorDescriptor {
                    storage_type: DeletionVectorStorageType::PersistedRelative,
                    path_or_inline_dv: format!("dv_file_{idx}.bin"),
                    offset: Some(idx as i32 * 10),
                    size_in_bytes: 40 + idx as i32,
                    cardinality: idx as i64 + 1,
                },
            )
        })
        .collect()
}

/// Extracts scan files from a snapshot for use in deletion vector updates.
pub fn get_scan_files(
    snapshot: Arc<Snapshot>,
    engine: &dyn delta_kernel::Engine,
) -> delta_kernel::Result<Vec<FilteredEngineData>> {
    let scan = snapshot.scan_builder().build()?;
    let all_scan_metadata: Vec<_> = scan.scan_metadata(engine)?.collect::<Result<Vec<_>, _>>()?;

    Ok(all_scan_metadata
        .into_iter()
        .map(|sm| sm.scan_files)
        .collect())
}

/// Serialize a deletion vector, write it to the object store, and return its descriptor.
pub async fn write_deletion_vector_to_store(
    store: &Arc<dyn ObjectStore>,
    write_context: &BoundWriteContext,
    dv: KernelDeletionVector,
    prefix: &str,
) -> KernelResult<DeletionVectorDescriptor> {
    let dv_path = write_context.new_deletion_vector_path(String::from(prefix));
    let dv_object_path = Path::parse(dv_path.absolute_path()?.path())?;

    let mut dv_buffer = Vec::new();
    let mut dv_writer = StreamingDeletionVectorWriter::new(&mut dv_buffer);
    let dv_write_result = dv_writer.write_deletion_vector(dv)?;
    dv_writer.finalize()?;

    ObjectStoreExt::put(store, &dv_object_path, dv_buffer.into()).await?;

    Ok(dv_write_result.to_descriptor(&dv_path))
}

/// Begin a transaction set up for deletion vector updates.
pub fn create_dv_update_transaction(
    table_url: &Url,
    engine: &dyn Engine,
) -> delta_kernel::Result<Transaction> {
    Snapshot::builder_for(table_url.clone())
        .build(engine)?
        .update_table(UpdateTableOperation::Delete, "test engine", true)
        .build(engine)
}

/// Writes a log compaction with the declarative planner when enabled, otherwise
/// [`LogCompactionWriter`](delta_kernel::LogCompactionWriter).
pub fn write_log_compaction(
    snapshot: &Arc<Snapshot>,
    engine: &dyn Engine,
    store: Arc<DynObjectStore>,
    start: Version,
    end: Version,
) -> delta_kernel::Result<Url> {
    #[cfg(feature = "declarative-plans")]
    {
        let _ = engine;
        // Use file URL handling to preserve Windows drive letters in listed paths.
        let store = (snapshot.table_root().scheme() != "file").then_some(store);
        // Use a counting engine to ensure that the plan executor does all the I/O.
        let inner = CountingEngine::new_no_io(Arc::new(SyncEngine::new()));
        let engine = DelegatingEngine::new(Arc::new(inner))
            .with_plan_executor(Arc::new(SyncPlanExecutor::new(store)));
        Ok(snapshot.compact_log(&engine, start, end)?.location)
    }
    #[cfg(not(feature = "declarative-plans"))]
    {
        let _ = store;
        let mut writer = snapshot.clone().log_compaction_writer(start, end)?;
        let path = writer.compaction_path().clone();
        engine.json_handler().write_json_file(
            &path,
            Box::new(writer.compaction_data(engine)?),
            false,
        )?;
        Ok(path)
    }
}

/// Fails the first commit call with an IO error, then reports a conflict on the retried call.
#[derive(Default)]
pub struct FailFirstThenConflict {
    /// Shared so that a second instance can continue the count of the first.
    pub calls: Arc<AtomicUsize>,
}

impl Committer for FailFirstThenConflict {
    fn commit(
        &self,
        _engine: &dyn Engine,
        _actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            return Err(KernelError::IOError(std::io::Error::other(
                "simulated commit error",
            )));
        }
        Ok(CommitResponse::Conflict {
            version: commit_metadata.version(),
        })
    }

    fn get_winning_commits(
        &self,
        _engine: &dyn Engine,
        _table_root: &Url,
        _conflict_version: Version,
    ) -> delta_kernel::Result<WinningCommits> {
        Err(KernelError::unsupported("a retried commit call lists no winners").into())
    }

    fn is_catalog_committer(&self) -> bool {
        false
    }

    fn publish(&self, _engine: &dyn Engine, _metadata: PublishMetadata) -> KernelResult<()> {
        Ok(())
    }
}

/// Writes the commit, then reports a conflict at that version. A resent request gets this reply
/// when the first request landed.
pub struct LandedThenConflict;

impl Committer for LandedThenConflict {
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        let version = commit_metadata.version();
        FileSystemCommitter::new().commit(engine, actions, commit_metadata)?;
        Ok(CommitResponse::Conflict { version })
    }

    fn get_winning_commits(
        &self,
        engine: &dyn Engine,
        table_root: &Url,
        conflict_version: Version,
    ) -> delta_kernel::Result<WinningCommits> {
        FileSystemCommitter::new().get_winning_commits(engine, table_root, conflict_version)
    }

    fn is_catalog_committer(&self) -> bool {
        false
    }

    fn publish(&self, _engine: &dyn Engine, _metadata: PublishMetadata) -> KernelResult<()> {
        Ok(())
    }
}
