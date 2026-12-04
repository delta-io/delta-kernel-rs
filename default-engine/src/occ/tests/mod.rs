//! Shared action builders and fixtures. T is the losing transaction. By default, T is a DELETE of
//! the partition `DELETED_DATE`. `delete_conflict` also makes T read and remove `DELETED_FILE`.

mod detect_conflicts;
mod occ_plan;
mod winner_check_plan;

use std::sync::Arc;

use delta_kernel::committer::{Committer as _, FileSystemCommitter, WinningCommit, WinningCommits};
use delta_kernel::engine::sync::plan::SyncPlanExecutor;
use delta_kernel::expressions::{Expression, PredicateRef, Scalar, lit};
use delta_kernel::object_store::local::LocalFileSystem;
use delta_kernel::plans::{Operation, PlanExecutor as _};
use delta_kernel::schema::{PrimitiveType, SchemaRef, schema, schema_ref};
use delta_kernel::transaction::ReadFiles;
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
const DELETED_DATE: &str = "2026-10-01";
const OTHER_DATE: &str = "2026-10-02";
const DELETED_FILE: &str = "date=2026-10-01/part-a.parquet";

// === Actions ===

fn commit_info(operation: &str) -> Value {
    json!({"commitInfo": {"timestamp": 0, "operation": operation, "isBlindAppend": false}})
}

fn add_with_partition_values(path: &str, partition_values: Value) -> Value {
    json!({"add": {
        "path": path,
        "partitionValues": partition_values,
        "size": 1,
        "modificationTime": 0,
        "dataChange": true,
    }})
}

fn add(path: &str, date: &str) -> Value {
    add_with_partition_values(path, json!({"date": date}))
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

/// T's file actions and read files, as the plans read them.
struct TestRelations {
    removed: Vec<String>,
    added: Vec<String>,
    read: Vec<String>,
}

impl TestRelations {
    /// T removes the files in `removed` and reads the files in `read`. The plans read the paths of
    /// T's removes, deletion-vector updates and adds.
    fn new(removed: &[&str], read: &[&str]) -> Self {
        Self {
            removed: Vec::from_iter(removed.iter().map(|path| path.to_string())),
            added: Vec::new(),
            read: Vec::from_iter(read.iter().map(|path| path.to_string())),
        }
    }

    /// T also adds the files in `added`.
    fn with_added(mut self, added: &[&str]) -> Self {
        self.added = Vec::from_iter(added.iter().map(|path| path.to_string()));
        self
    }

    fn detect(
        &self,
        facts: &LoserFacts,
        winners: &WinningCommits,
    ) -> KernelResult<ConflictDetection> {
        ensure_supported_loser(facts)?;
        let relations =
            LoserRelations::from_paths(&self.removed, self.added.clone(), Some(&self.read));
        check_winners(&SyncPlanExecutor::default(), facts, winners, relations)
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

/// A `Files` read scope of `read_files`, under `partition_schema` and `partition_predicate`.
fn files_scope(
    read_files: Vec<String>,
    partition_schema: SchemaRef,
    partition_predicate: Option<PredicateRef>,
) -> ReadScope {
    let table_root = Url::parse("memory:///").unwrap();
    let mut files = ReadFiles::new(read_files, partition_schema, READ_VERSION, table_root);
    if let Some(predicate) = partition_predicate {
        files = files.with_partition_predicate(predicate);
    }
    ReadScope::Files(files)
}

/// The `Files` read scope of a DELETE of partition `DELETED_DATE` that read `read_files`.
fn deleted_date_scope(read_files: &[&str]) -> ReadScope {
    files_scope(
        read_files.iter().map(|path| path.to_string()).collect(),
        schema_ref! { nullable "date": DATE },
        Some(equals("date", date(DELETED_DATE))),
    )
}

/// The facts of a DELETE under WriteSerializable that reads and rewrites files, with `read_scope`.
fn partitioned_delete_facts(read_scope: &ReadScope) -> LoserFacts<'_> {
    LoserFacts {
        isolation_level: IsolationLevel::WriteSerializable,
        is_manifest_commit: false,
        has_data_change: true,
        operation_changes_data: true,
        changes_metadata: false,
        has_other_actions: false,
        rewrites_files: true,
        written_domains: vec![],
        read_app_ids: vec![],
        read_scope,
    }
}

/// Makes `facts` an OPTIMIZE, which drops to SnapshotIsolation under WriteSerializable.
fn make_optimize(facts: &mut LoserFacts<'_>) {
    facts.has_data_change = false;
    facts.operation_changes_data = false;
}

fn equals(column: &str, value: impl Into<Scalar>) -> PredicateRef {
    Arc::new(Expression::column([column]).eq(lit(value)))
}

fn date(value: &str) -> Scalar {
    PrimitiveType::Date.parse_scalar(value).unwrap()
}

// === Expected results ===

fn outcome(detection: ConflictDetection) -> Option<Conflict> {
    match detection {
        ConflictDetection::NoConflict(_) => None,
        ConflictDetection::Conflict(conflict) => Some(conflict),
    }
}

fn conflict(version: Version, operation: Option<&str>, kind: ConflictKind) -> Option<Conflict> {
    Some(Conflict {
        version,
        operation: operation.map(str::to_string),
        kind,
    })
}
