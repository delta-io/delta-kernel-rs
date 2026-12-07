//! Shared action builders and fixtures. T is the losing transaction.

mod winner_check_plan;

use std::sync::Arc;

use delta_kernel::committer::{Committer, FileSystemCommitter, WinningCommit};
use delta_kernel::engine::sync::plan::SyncPlanExecutor;
use delta_kernel::expressions::MapToStructOptions;
use delta_kernel::object_store::local::LocalFileSystem;
use delta_kernel::plans::PlanExecutor as _;
use delta_kernel::transaction::winner_relations;
use serde_json::{Value, json};
use tempfile::TempDir;
use test_utils::{add_commit, assert_result_error_with_message, create_log_path, delta_path_for_version};
use url::Url;

use super::*;
use crate::DefaultEngine;
use crate::executor::tokio::TokioBackgroundExecutor;

/// The engine that runs the table reads and commits of these tests.
type TestEngine = DefaultEngine<TokioBackgroundExecutor>;

fn test_engine() -> TestEngine {
    DefaultEngine::builder(Arc::new(LocalFileSystem::new())).build()
}

const READ_VERSION: Version = 6;

// === Actions ===

fn commit_info(operation: &str) -> Value {
    json!({"commitInfo": {"timestamp": 0, "operation": operation, "isBlindAppend": false}})
}

fn remove(path: &str, data_change: bool) -> Value {
    json!({"remove": {"path": path, "deletionTimestamp": 0, "dataChange": data_change}})
}

// === Fixtures ===

/// Writes `commits` to a new table, and returns the table and the winners after `read_version`.
fn table_winners(
    read_version: Version,
    commits: &[(Version, Vec<Value>)],
) -> (TempDir, WinningCommits) {
    let dir = tempfile::tempdir().unwrap();
    let root = Url::from_directory_path(dir.path()).unwrap();
    let store = LocalFileSystem::new();
    for (version, actions) in commits {
        let body = Vec::from_iter(actions.iter().map(Value::to_string)).join("\n");
        futures::executor::block_on(add_commit(root.as_str(), &store, *version, body)).unwrap();
    }
    (dir, winners_after(&root, read_version))
}

/// The winners of a conflict at `read_version + 1` in the table at `root`.
fn winners_after(root: &Url, read_version: Version) -> WinningCommits {
    FileSystemCommitter::new()
        .get_winning_commits(&test_engine(), root, read_version + 1)
        .unwrap()
}

/// A winner for checks that don't read its commit file.
fn fake_winner(version: Version) -> WinningCommit {
    let log_path = create_log_path("memory:///", delta_path_for_version(version, "json"));
    WinningCommit { version, log_path }
}

fn fake_summary(version: Version, operation: &str, is_blind_append: bool) -> WinnerSummary {
    WinnerSummary {
        version,
        operation: Some(operation.to_string()),
        is_blind_append,
        is_manifest_commit: false,
    }
}

/// The winner summaries of `winners`, read from the kernel's `winner_commits` relation.
fn try_winner_summaries(winners: &WinningCommits) -> KernelResult<Vec<WinnerSummary>> {
    let commits = winner_relations(winners, None, MapToStructOptions::default())?.commits;
    let result = SyncPlanExecutor::default().execute_op(Operation::QueryPlan(commits.build()?));
    read_winner_summaries(result?, winners.commits())
}

fn winner_summaries(winners: &WinningCommits) -> Vec<WinnerSummary> {
    try_winner_summaries(winners).unwrap()
}
