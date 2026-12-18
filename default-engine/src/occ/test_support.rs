//! Fixtures shared by the `occ` tests.

use std::path::Path;
use std::sync::Arc;

use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::expressions::{Predicate, PredicateRef, col, lit};
use delta_kernel::object_store::local::LocalFileSystem;
use delta_kernel::schema::{SchemaRef, schema_ref};
use delta_kernel::transaction::create_table::create_table;
use delta_kernel::transaction::data_layout::DataLayout;
use delta_kernel::{Engine, Snapshot, SnapshotRef};
use tempfile::TempDir;
use test_utils::{copy_directory, load_test_data};
use url::Url;

use super::ReadFiles;
use crate::DefaultEngine;
use crate::executor::tokio::TokioBackgroundExecutor;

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
