//! Helpers shared by the conflict tests.

use tempfile::TempDir;
use url::Url;

use crate::transaction::{Transaction, UpdateTableOperation};
use crate::unit_test_utils::copy_test_table;
use crate::{Engine, Result, Snapshot, SnapshotRef};

/// The snapshot of the latest version of the table at `url`.
pub(super) fn latest_snapshot(engine: &dyn Engine, url: &Url) -> Result<SnapshotRef> {
    Snapshot::builder_for(url.clone()).build(engine)
}

/// A write transaction on `snapshot`. The test passes its committer to `commit`.
pub(super) fn write_txn(engine: &dyn Engine, snapshot: &SnapshotRef) -> Result<Transaction> {
    snapshot
        .clone()
        .update_table(
            UpdateTableOperation::Write,
            "test-engine",
            true, /* data_change */
        )
        .build(engine)
}

/// Copies a small path-based table without deletion vectors. The table is at version 0.
///
/// The URL uses the resolved path, so it matches the paths Kernel lists (on macOS the temp
/// directory lives under the `/var` symlink to `/private/var`).
pub(super) fn copy_small_table() -> Result<(Url, TempDir)> {
    let (url, tempdir) = copy_test_table("table-without-dv-small")?;
    let table_path = std::fs::canonicalize(url.to_file_path().unwrap()).unwrap();
    let url = Url::from_directory_path(table_path).unwrap();
    Ok((url, tempdir))
}
