//! Fixtures shared by the `occ` tests.

use std::path::Path;
use std::sync::Arc;

use delta_kernel::arrow::array::{RecordBatch, StringArray};
use delta_kernel::arrow::datatypes::{
    DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema,
};
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::expressions::{Predicate, PredicateRef, col, lit};
use delta_kernel::object_store::local::LocalFileSystem;
use delta_kernel::schema::{SchemaRef, schema_ref};
use delta_kernel::transaction::create_table::create_table;
use delta_kernel::transaction::data_layout::DataLayout;
use delta_kernel::transaction::{ConflictView, UpdateTableOperation};
use delta_kernel::{Engine, Snapshot, SnapshotRef};
use serde_json::Value;
use tempfile::TempDir;
use test_utils::{copy_directory, load_test_data};
use url::Url;

use super::ReadFiles;
use crate::DefaultEngine;
use crate::executor::tokio::TokioBackgroundExecutor;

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
        .build(engine, Box::new(FileSystemCommitter::new()))?
        .commit(engine)?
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
        .build(engine, Box::new(FileSystemCommitter::new()))?;
    commit_winner(engine, url)?;
    Ok(txn.commit(engine)?.unwrap_conflicted())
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
        .build(engine, Box::new(FileSystemCommitter::new()))?
        .commit(engine)?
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

pub(crate) fn id_eq() -> Predicate {
    col!("id").eq(lit(1))
}

pub(crate) fn name_eq() -> Predicate {
    col!("name").eq(lit("x"))
}

pub(crate) fn v_eq() -> Predicate {
    col!("v").eq(lit(2i64))
}
