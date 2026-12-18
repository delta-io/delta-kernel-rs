//! Fixtures shared by the `occ` tests.

use std::path::Path;
use std::sync::Arc;

use delta_kernel::arrow::array::{RecordBatch, StringArray};
use delta_kernel::arrow::datatypes::{
    DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema,
};
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::engine::sync::plan::SyncPlanExecutor;
use delta_kernel::engine_data::FilteredEngineData;
use delta_kernel::expressions::{Predicate, PredicateRef, Scalar, col, lit};
use delta_kernel::object_store::local::LocalFileSystem;
use delta_kernel::scan::Scan;
use delta_kernel::schema::{PrimitiveType, SchemaRef, schema_ref};
use delta_kernel::transaction::create_table::create_table;
use delta_kernel::transaction::data_layout::DataLayout;
use delta_kernel::transaction::{ConflictView, UpdateTableOperation};
use delta_kernel::{Engine, KernelResult, Snapshot, SnapshotRef, Version};
use serde_json::{Value, json};
use tempfile::TempDir;
use test_utils::{
    AddFilePartitionKeyModify, add_commit, copy_directory, create_add_files_metadata,
    into_record_batch, load_test_data, modify_add_file_partition_keys,
};
use url::Url;

use super::winner_facts::{WinnerFacts, read_winner_facts};
use super::{ReadFiles, ReadScope, TxnInputs};
use crate::DefaultEngine;
use crate::executor::tokio::TokioBackgroundExecutor;

// === Actions of the winner commits ===

pub(crate) fn commit_info(operation: &str) -> Value {
    json!({"commitInfo": {"timestamp": 0, "operation": operation, "isBlindAppend": false}})
}

pub(crate) fn protocol() -> Value {
    json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}})
}

/// A `metaData` that keeps the table's schema and partition column.
pub(crate) fn metadata() -> Value {
    let schema = schema_ref! { nullable "id": INTEGER, nullable "date": DATE };
    let schema_string = serde_json::to_string(schema.as_ref()).unwrap();
    json!({"metaData": {
        "id": "test-table",
        "format": {"provider": "parquet", "options": {}},
        "schemaString": schema_string,
        "partitionColumns": ["date"],
        "configuration": {},
        "createdTime": 0,
    }})
}

/// A `remove` of `path`.
pub(crate) fn remove(path: &str, data_change: bool) -> Value {
    json!({"remove": {"path": path, "deletionTimestamp": 0, "dataChange": data_change}})
}

/// An `add` of `path` in partition `date`.
pub(crate) fn add(path: &str, date: &str) -> Value {
    add_with_partition_values(path, json!({"date": date}))
}

/// The `DATE` partition scalar that `value` parses to.
pub(crate) fn date(value: &str) -> Scalar {
    PrimitiveType::Date.parse_scalar(value).unwrap()
}

/// The partition predicate `date = value`.
pub(crate) fn date_is(value: &str) -> PredicateRef {
    Arc::new(col!("date").eq(lit(date(value))))
}

/// An `add` of `path` with the `partitionValues` JSON `partition_values`.
pub(crate) fn add_with_partition_values(path: &str, partition_values: Value) -> Value {
    json!({"add": {
        "path": path,
        "partitionValues": partition_values,
        "size": 1,
        "modificationTime": 0,
        "dataChange": true,
    }})
}

pub(crate) fn domain(name: &str, configuration: &str) -> Value {
    json!({"domainMetadata": {"domain": name, "configuration": configuration, "removed": false}})
}

pub(crate) fn removed_domain(name: &str) -> Value {
    json!({"domainMetadata": {"domain": name, "configuration": "{}", "removed": true}})
}

pub(crate) fn txn(app_id: &str) -> Value {
    json!({"txn": {"appId": app_id, "version": 3, "lastUpdated": 0}})
}

/// A manifest commit's `checkpoint` action.
pub(crate) fn manifest_checkpoint(version: Version) -> Value {
    json!({"checkpoint": [{"checkpointMetadata": {"version": version}}]})
}

/// Engine data with one `path` column, as the staged rows of T have. `None` is a NULL path.
pub(crate) fn path_rows(paths: &[Option<&str>]) -> ArrowEngineData {
    let schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
        "path",
        ArrowDataType::Utf8,
        true,
    )]));
    let array = StringArray::from(paths.to_vec());
    ArrowEngineData::new(RecordBatch::try_new(schema, vec![Arc::new(array)]).unwrap())
}

/// One add of `path` in the partition `key=value`.
pub(crate) fn partitioned_add_batch(
    add_files_schema: &SchemaRef,
    key: &str,
    path: &str,
    value: &str,
) -> ArrowEngineData {
    let add_files =
        create_add_files_metadata(add_files_schema, vec![(path, 1, 0, Some(1))]).unwrap();
    let batch = modify_add_file_partition_keys(
        into_record_batch(add_files),
        &[AddFilePartitionKeyModify::Insert {
            key,
            value: Some(value),
        }],
    );
    ArrowEngineData::new(batch)
}

/// Removes `paths` from T.
pub(crate) fn with_removed(txn: TxnInputs, paths: &[&str]) -> TxnInputs {
    let files = FilteredEngineData::with_all_rows_selected(Box::new(path_rows(&some(paths))));
    txn.with_removed_files(&files).unwrap()
}

/// Updates the deletion vector of each of `paths` in T.
pub(crate) fn with_dv_updated(txn: TxnInputs, paths: &[&str]) -> TxnInputs {
    txn.with_dv_updated_files(paths.iter().copied())
}

/// Adds `paths` to T.
pub(crate) fn with_added(txn: TxnInputs, paths: &[&str]) -> TxnInputs {
    txn.with_added_files(&path_rows(&some(paths))).unwrap()
}

fn some<'a>(paths: &[&'a str]) -> Vec<Option<&'a str>> {
    paths.iter().map(|path| Some(*path)).collect()
}

/// A winner table: a table at version 0, partitioned by `date`, with winner commits written after
/// it, and the conflict view of a transaction that read version 0 and lost to those winners.
///
/// The winners must start at version 1.
pub(crate) struct WinnerTable {
    _dir: TempDir,
    url: Url,
    read: SnapshotRef,
    view: ConflictView,
}

impl WinnerTable {
    pub(crate) fn new(winners: &[(Version, Vec<Value>)]) -> Self {
        Self::build(None, winners)
    }

    /// Like [`Self::new`], with `delta.isolationLevel` set to `level` in the table. Kernel refuses
    /// to set the property, so the first commit is edited.
    pub(crate) fn with_isolation_level(level: &str, winners: &[(Version, Vec<Value>)]) -> Self {
        Self::build(Some(level), winners)
    }

    fn build(isolation_level: Option<&str>, winners: &[(Version, Vec<Value>)]) -> Self {
        let engine = test_engine();
        let dir = tempfile::tempdir().unwrap();
        let url = Url::from_directory_path(dir.path()).unwrap();
        let schema = schema_ref! { nullable "id": INTEGER, nullable "date": DATE };
        let read = create_table(url.as_str(), schema, "test-engine", true)
            .with_data_layout(DataLayout::partitioned(["date"]))
            .build(&engine)
            .unwrap()
            .commit(&engine, &FileSystemCommitter::new())
            .unwrap()
            .unwrap_post_commit_snapshot();
        let read = match isolation_level {
            Some(level) => {
                set_first_commit_isolation_level(dir.path(), level);
                Snapshot::builder_for(url.clone()).build(&engine).unwrap()
            }
            None => read,
        };
        let store = LocalFileSystem::new();
        for (version, actions) in winners {
            let body = Vec::from_iter(actions.iter().map(Value::to_string)).join("\n");
            futures::executor::block_on(add_commit(url.as_str(), &store, *version, body)).unwrap();
        }
        let view = read
            .clone()
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .build(&engine)
            .unwrap()
            .commit(&engine, &FileSystemCommitter::new())
            .unwrap()
            .unwrap_conflicted();
        Self {
            _dir: dir,
            url,
            read,
            view,
        }
    }

    /// The table root.
    pub(crate) fn url(&self) -> &Url {
        &self.url
    }

    /// The snapshot that T read, at version 0.
    pub(crate) fn read(&self) -> &SnapshotRef {
        &self.read
    }

    pub(crate) fn view(&self) -> &ConflictView {
        &self.view
    }

    /// The facts of every winner, in version order.
    pub(crate) fn facts(&self) -> Vec<WinnerFacts> {
        self.try_facts().unwrap()
    }

    /// Reads the facts of every winner, in version order, against the partition columns of the
    /// read snapshot.
    pub(crate) fn try_facts(&self) -> KernelResult<Vec<WinnerFacts>> {
        let read_partition_columns = self
            .read
            .table_configuration()
            .metadata()
            .partition_columns();
        read_winner_facts(
            &SyncPlanExecutor::default(),
            &self.view,
            read_partition_columns,
        )
    }
}

/// The default engine of the `occ` tests, over the local file system.
pub(crate) fn test_engine() -> DefaultEngine<TokioBackgroundExecutor> {
    DefaultEngine::builder(Arc::new(LocalFileSystem::new())).build()
}

/// Copies the kernel test table `name` from `kernel/tests/data` into a new temporary directory.
/// The table is a directory there, or a `.tar.zst` archive that is unpacked.
pub(crate) fn copy_table(name: &str) -> delta_kernel::Result<(Url, TempDir)> {
    let parent = concat!(env!("CARGO_MANIFEST_DIR"), "/../kernel/tests/data");
    let dir = if Path::new(parent).join(name).is_dir() {
        let dir = tempfile::tempdir().map_err(delta_kernel::KernelError::from)?;
        copy_directory(&Path::new(parent).join(name), &dir.path().join(name))?;
        dir
    } else {
        load_test_data(parent, name)?
    };
    let url = Url::from_directory_path(dir.path().join(name)).unwrap();
    Ok((url, dir))
}

pub(crate) fn latest_snapshot(engine: &dyn Engine, url: &Url) -> delta_kernel::Result<SnapshotRef> {
    Snapshot::builder_for(url.clone()).build(engine)
}

/// Commits an empty write on the latest version of the table at `url`.
pub(crate) fn commit_winner(engine: &dyn Engine, url: &Url) -> delta_kernel::Result<()> {
    latest_snapshot(engine, url)?
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .build(engine)?
        .commit(engine, &FileSystemCommitter::new())?
        .unwrap_committed();
    Ok(())
}

/// Returns the conflict view of an empty write on `snapshot` that loses to a winner committed
/// after `snapshot`.
pub(crate) fn conflict_view(
    engine: &dyn Engine,
    url: &Url,
    snapshot: &SnapshotRef,
) -> delta_kernel::Result<ConflictView> {
    let txn = snapshot
        .clone()
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .build(engine)?;
    commit_winner(engine, url)?;
    Ok(txn
        .commit(engine, &FileSystemCommitter::new())?
        .unwrap_conflicted())
}

/// Sets `delta.isolationLevel` in the `metaData` action of commit 0 of the table at `root`.
pub(crate) fn set_first_commit_isolation_level(root: &Path, level: &str) {
    let commit = root.join("_delta_log/00000000000000000000.json");
    let text = std::fs::read_to_string(&commit).unwrap();
    let lines: Vec<String> = text
        .lines()
        .map(|line| {
            let mut action: Value = serde_json::from_str(line).unwrap();
            if let Some(configuration) = action
                .pointer_mut("/metaData/configuration")
                .and_then(Value::as_object_mut)
            {
                configuration.insert("delta.isolationLevel".into(), level.into());
            }
            action.to_string()
        })
        .collect();
    std::fs::write(&commit, lines.join("\n") + "\n").unwrap();
}

/// Creates a table partitioned by the `INTEGER` column `id` and the `STRING` column `name`.
pub(crate) fn create_partitioned_table(
    engine: &dyn Engine,
    column_mapping: &str,
) -> delta_kernel::Result<(Url, TempDir, SnapshotRef)> {
    let tempdir = tempfile::tempdir().map_err(delta_kernel::KernelError::from)?;
    let url = Url::from_directory_path(tempdir.path()).unwrap();
    let schema: SchemaRef = schema_ref! {
        nullable "id": INTEGER, nullable "name": STRING, nullable "v": LONG
    };
    let snapshot = create_table(url.as_str(), schema, "test-engine", true)
        .with_table_properties([("delta.columnMapping.mode", column_mapping)])
        .with_data_layout(DataLayout::partitioned(["id", "name"]))
        .build(engine)?
        .commit(engine, &FileSystemCommitter::new())?
        .unwrap_post_commit_snapshot();
    Ok((url, tempdir, snapshot))
}

/// Declares the reads of a scan of `snapshot` that uses `predicate`, with no read files.
pub(crate) fn read_files_of_scan(
    snapshot: &SnapshotRef,
    predicate: Option<PredicateRef>,
) -> delta_kernel::Result<ReadFiles> {
    let scan = snapshot
        .clone()
        .scan_builder()
        .with_predicate(predicate)
        .build()?;
    Ok(ReadFiles::from_scan(&scan)?)
}

/// Declares the reads of `scan` with the files of each of its scan metadata batches.
pub(crate) fn read_files_of(scan: &Scan, engine: &dyn Engine) -> delta_kernel::Result<ReadFiles> {
    let mut files = ReadFiles::from_scan(scan)?;
    for metadata in scan.scan_metadata(engine)? {
        files = files.with_scan_metadata(&metadata?)?;
    }
    Ok(files)
}

/// A `Files` read scope of the table at `table_root`, which is partitioned by the `DATE` column
/// `date`. It reads `read_files`, with `predicate` as its partition predicate, if any.
pub(crate) fn files_scope(
    table_root: &Url,
    read_files: &[&str],
    predicate: Option<PredicateRef>,
) -> ReadScope {
    let partition_schema = schema_ref! { nullable "date": DATE };
    let read_files = read_files.iter().map(|path| path.to_string()).collect();
    let mut files = ReadFiles::new(read_files, partition_schema, 0, table_root.clone());
    if let Some(predicate) = predicate {
        files = files.with_partition_predicate(predicate);
    }
    ReadScope::Files(files)
}

pub(crate) fn id_eq() -> Predicate {
    col!("id").eq(lit(1))
}

pub(crate) fn name_eq() -> Predicate {
    col!("name").eq(lit("x"))
}

pub(crate) fn v_eq() -> Predicate {
    col!("v").eq(lit(2i64))
}
