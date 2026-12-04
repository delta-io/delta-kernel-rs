//! Shared action builders and fixtures.

mod winner_check_plan;

use std::sync::Arc;

use delta_kernel::committer::{Committer as _, FileSystemCommitter, WinningCommit, WinningCommits};
use delta_kernel::engine::sync::plan::SyncPlanExecutor;
use delta_kernel::expressions::Scalar;
use delta_kernel::object_store::local::LocalFileSystem;
use delta_kernel::plans::{Operation, PlanExecutor as _};
use delta_kernel::schema::schema;
use serde_json::{Value, json};
use tempfile::TempDir;
use test_utils::{
    add_commit, assert_result_error_with_message, create_log_path, delta_path_for_version,
};
use url::Url;

use super::winner_check_plan::{WinnerSummary, read_winner_summaries, winner_check_plan};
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

fn protocol() -> Value {
    json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}})
}

fn metadata() -> Value {
    let schema = schema! { nullable "date": DATE };
    let schema_string = serde_json::to_string(&schema).unwrap();
    json!({"metaData": {
        "id": "test-table",
        "format": {"provider": "parquet", "options": {}},
        "schemaString": schema_string,
        "partitionColumns": ["date"],
        "configuration": {},
        "createdTime": 0,
    }})
}

fn domain(name: &str, configuration: &str) -> Value {
    json!({"domainMetadata": {"domain": name, "configuration": configuration, "removed": false}})
}

fn removed_domain(name: &str) -> Value {
    json!({"domainMetadata": {"domain": name, "configuration": "{}", "removed": true}})
}

fn txn(app_id: &str) -> Value {
    json!({"txn": {"appId": app_id, "version": 3, "lastUpdated": 0}})
}

/// A manifest commit's `checkpoint` action.
///
/// Its one element holds only `checkpointMetadata.version`.
fn manifest_checkpoint(version: Version) -> Value {
    json!({"checkpoint": [{"checkpointMetadata": {"version": version}}]})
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
        removes_row_tracking: false,
        first_violation: None,
    }
}

/// The facts of a DELETE that writes no metadata, domain or app ID.
fn default_facts() -> LoserFacts {
    LoserFacts {
        changes_metadata: false,
        rewrites_files: false,
        written_domains: vec![],
        read_app_ids: vec![],
    }
}

/// Runs the winner check plan on `winners` and reads its summaries.
fn try_winner_summaries(
    facts: &LoserFacts,
    winners: &[WinningCommit],
) -> KernelResult<Vec<WinnerSummary>> {
    let plan = winner_check_plan(facts, winners)?;
    let result = SyncPlanExecutor::default().execute_op(Operation::QueryPlan(plan));
    read_winner_summaries(result?, winners)
}

fn winner_summaries(facts: &LoserFacts, winners: &[WinningCommit]) -> Vec<WinnerSummary> {
    try_winner_summaries(facts, winners).unwrap()
}

// === Expected results ===

fn conflict(version: Version, operation: Option<&str>, kind: ConflictKind) -> Option<Conflict> {
    Some(Conflict {
        version,
        operation: operation.map(str::to_string),
        kind,
    })
}
