//! Helpers shared by the conflict tests.

#[cfg(feature = "declarative-plans")]
use std::path::Path;

#[cfg(feature = "declarative-plans")]
use serde_json::Value;
use tempfile::TempDir;
use url::Url;

use crate::transaction::{Transaction, UpdateTableOperation};
use crate::unit_test_utils::copy_test_table;
use crate::{Engine, Result, Snapshot, SnapshotRef};
#[cfg(feature = "declarative-plans")]
use crate::{FileMeta, KernelError, KernelResult, LogPath, Version};

/// Writes one commit file at `version`, with one JSON action per line.
#[cfg(feature = "declarative-plans")]
pub(super) fn write_commit(log: &Path, version: Version, actions: &[Value]) -> Result<()> {
    let lines: Vec<String> = actions.iter().map(Value::to_string).collect();
    std::fs::write(log.join(format!("{version:020}.json")), lines.join("\n"))
        .map_err(KernelError::from)?;
    Ok(())
}

/// Writes one commit file at `version` with `body` as its text. Use it for input that is not
/// valid JSON lines.
#[cfg(feature = "declarative-plans")]
pub(super) fn write_commit_text(log: &Path, version: Version, body: &str) -> Result<()> {
    std::fs::write(log.join(format!("{version:020}.json")), body).map_err(KernelError::from)?;
    Ok(())
}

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

/// Writes a staged commit at `version` in the table's `_staged_commits` folder and returns its
/// log path. The commit file holds `{}`: the tests read only its version.
#[cfg(feature = "declarative-plans")]
pub(super) fn write_staged_winner(url: &Url, version: Version) -> KernelResult<LogPath> {
    let staged_dir = url
        .to_file_path()
        .unwrap()
        .join("_delta_log/_staged_commits");
    std::fs::create_dir_all(&staged_dir).map_err(KernelError::from)?;
    let uuid = format!("00000000-0000-0000-0000-{version:012}");
    let file_name = format!("{version:020}.{uuid}.json");
    std::fs::write(staged_dir.join(&file_name), "{}").map_err(KernelError::from)?;
    let location = url.join(&format!("_delta_log/_staged_commits/{file_name}"))?;
    LogPath::try_new(FileMeta {
        location,
        last_modified: 0,
        size: 2,
    })
}

#[cfg(feature = "declarative-plans")]
mod plan_fixtures {
    use std::path::PathBuf;

    use serde_json::{Value, json};
    use tempfile::TempDir;
    use url::Url;

    use super::write_commit;
    use crate::engine::sync::SyncEngine;
    use crate::{KernelError, Result};

    /// A table at version 0 with the given actions, and winners written after it.
    pub(in crate::transaction::conflict) struct TestTable {
        pub(in crate::transaction::conflict) engine: SyncEngine,
        pub(in crate::transaction::conflict) url: Url,
        pub(in crate::transaction::conflict) log: PathBuf,
        _dir: TempDir,
    }

    impl TestTable {
        pub(in crate::transaction::conflict) fn new(base: &[Value]) -> Result<Self> {
            let dir = tempfile::tempdir().map_err(KernelError::from)?;
            let table_path = std::fs::canonicalize(dir.path()).map_err(KernelError::from)?;
            let url = Url::from_directory_path(table_path).unwrap();
            let log = dir.path().join("_delta_log");
            std::fs::create_dir(&log).map_err(KernelError::from)?;
            write_commit(&log, 0 /* version */, base)?;
            Ok(Self {
                engine: SyncEngine::new(),
                url,
                log,
                _dir: dir,
            })
        }
    }

    /// An `add` action for `path`.
    pub(in crate::transaction::conflict) fn add(path: &str) -> Value {
        json!({"add": {"path": path, "partitionValues": {}, "dataChange": true}})
    }
}

#[cfg(feature = "declarative-plans")]
pub(super) use plan_fixtures::{TestTable, add};
