//! Shared action builders and fixtures. T is the losing transaction. By default, T is a DELETE of
//! the partition `DELETED_DATE`. `delete_conflict` also makes T read and remove `DELETED_FILE`.

mod detect_conflicts;
mod end_to_end;
mod occ_plan;
mod real_table;
mod winner_check_plan;

use std::path::Path;
use std::sync::Arc;

use delta_kernel::committer::{Committer, FileSystemCommitter, WinningCommit};
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::engine::sync::plan::SyncPlanExecutor;
use delta_kernel::expressions::{Expression, PredicateRef, Scalar, lit};
use delta_kernel::object_store::local::LocalFileSystem;
use delta_kernel::plans::PlanExecutor as _;
use delta_kernel::scan::state::ScanFile as ScanStateFile;
use delta_kernel::schema::{PrimitiveType, schema, schema_ref};
use delta_kernel::transaction::create_table::create_table;
use delta_kernel::transaction::data_layout::DataLayout;
use delta_kernel::transaction::{ReadFiles, UpdateTableOperation};
use delta_kernel::{Snapshot, SnapshotRef};
use serde_json::{Value, json};
use tempfile::TempDir;
use test_utils::{
    AddFilePartitionKeyModify, add_commit, assert_result_error_with_message, copy_directory,
    create_add_files_metadata, create_log_path, delta_path_for_version, into_record_batch,
    load_test_data, modify_add_file_partition_keys, read_actions_from_commit,
};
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

/// Sets `delta.isolationLevel` to `level` in a metadata commit at the version after the latest.
fn set_isolation_level(url: &Url, level: &str) {
    let mut metadata = read_actions_from_commit(url, 0, "metaData")
        .unwrap()
        .remove(0);
    metadata["configuration"]["delta.isolationLevel"] = level.into();
    let latest = Snapshot::builder_for(url.as_str())
        .build(&test_engine())
        .unwrap()
        .version();
    // The table has in-commit timestamps, so the commit carries one.
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let commit_info = json!({"commitInfo": {
        "inCommitTimestamp": now_ms,
        "timestamp": now_ms,
        "operation": "SET TBLPROPERTIES",
    }});
    let body = [
        commit_info.to_string(),
        json!({ "metaData": metadata }).to_string(),
    ]
    .join("\n");
    let store = LocalFileSystem::new();
    futures::executor::block_on(add_commit(url.as_str(), &store, latest + 1, body)).unwrap();
}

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

// === Table and commit helpers ===

/// Creates a table partitioned by `part`, with row tracking and in-commit timestamps. At version 1,
/// it has one file in partition `a` and one in partition `b`.
fn kernel_table() -> (Url, TempDir) {
    kernel_table_with(&[])
}

/// Like [`kernel_table`], with the extra table `properties`.
fn kernel_table_with(properties: &[(&str, &str)]) -> (Url, TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let url = Url::from_directory_path(dir.path()).unwrap();
    let engine = test_engine();
    let mut table_properties = vec![
        ("delta.enableRowTracking", "true"),
        ("delta.enableInCommitTimestamps", "true"),
    ];
    table_properties.extend_from_slice(properties);
    create_table(
        url.as_str(),
        schema_ref! { nullable "id": INTEGER, nullable "part": STRING },
        "Test/1.0",
        true,
    )
    .with_data_layout(DataLayout::partitioned(["part"]))
    .with_table_properties(table_properties)
    .build(&engine, Box::new(FileSystemCommitter::new()))
    .unwrap()
    .commit(&engine)
    .unwrap()
    .unwrap_committed();
    let files = [
        ("part=a/file-a.parquet", "a"),
        ("part=b/file-b.parquet", "b"),
    ];
    let version = commit_adds(&url, "part", &files);
    assert_eq!(version, 1);
    (url, dir)
}

/// Commits a Kernel WRITE that adds `files` to the latest version of the table at `url`.
///
/// Each file is a `(path, value)` pair, and `value` is its value of partition column `key`.
fn commit_adds(url: &Url, key: &str, files: &[(&str, &str)]) -> Version {
    let engine = test_engine();
    let snapshot = Snapshot::builder_for(url.as_str()).build(&engine).unwrap();
    let mut txn = snapshot
        .update_table(UpdateTableOperation::Write, "Test/1.0", true)
        .build(&engine, Box::new(FileSystemCommitter::new()))
        .unwrap();
    for (path, value) in files {
        let add_files =
            create_add_files_metadata(txn.add_files_schema(), vec![(*path, 1, 0, Some(1))])
                .unwrap();
        let batch = modify_add_file_partition_keys(
            into_record_batch(add_files),
            &[AddFilePartitionKeyModify::Insert {
                key,
                value: Some(value),
            }],
        );
        txn.add_files(Box::new(ArrowEngineData::new(batch)));
    }
    txn.commit(&engine)
        .unwrap()
        .unwrap_committed()
        .commit_version()
}

/// Copies the test table `name` from `kernel/tests/data` into a temporary directory.
fn copy_test_table(name: &str) -> (Url, TempDir) {
    let parent = concat!(env!("CARGO_MANIFEST_DIR"), "/../kernel/tests/data");
    let dir = if Path::new(parent).join(name).is_dir() {
        let dir = tempfile::tempdir().unwrap();
        copy_directory(&Path::new(parent).join(name), &dir.path().join(name)).unwrap();
        dir
    } else {
        load_test_data(parent, name).unwrap()
    };
    let url = Url::from_directory_path(dir.path().join(name)).unwrap();
    (url, dir)
}

// === Read-side helpers ===

fn snapshot_at(url: &Url, version: Version) -> SnapshotRef {
    Snapshot::builder_for(url.as_str())
        .at_version(version)
        .build(&test_engine())
        .unwrap()
}

/// The `path` values that a scan of `snapshot` returns for `predicate`, as written in the log.
fn scan_paths(snapshot: &SnapshotRef, predicate: Option<PredicateRef>) -> Vec<String> {
    let engine = test_engine();
    let scan = snapshot
        .clone()
        .scan_builder()
        .with_predicate(predicate)
        .build()
        .unwrap();
    let mut paths = Vec::new();
    for metadata in scan.scan_metadata(&engine).unwrap() {
        paths = metadata
            .unwrap()
            .visit_scan_files(paths, |paths: &mut Vec<String>, file: ScanStateFile| {
                paths.push(file.path)
            })
            .unwrap();
    }
    paths
}

/// Relations and read scope of a DELETE that reads and removes the files that
/// `partition_predicate` selects. With no predicate, the DELETE reads and removes every file.
fn delete_selecting(
    snapshot: &SnapshotRef,
    partition_schema: SchemaRef,
    partition_predicate: Option<PredicateRef>,
) -> (TestRelations, ReadScope) {
    let paths = scan_paths(snapshot, partition_predicate.clone());
    let read: Vec<&str> = paths.iter().map(String::as_str).collect();
    let relations = TestRelations::new(&read, &read);
    let scope = files_scope(paths.clone(), partition_schema, partition_predicate);
    (relations, scope)
}

/// Detects a conflict of `facts`, with the winners after `read_version` in the table at `url`.
fn detect_in_table(
    relations: &TestRelations,
    facts: &LoserFacts,
    url: &Url,
    read_version: Version,
) -> Option<Conflict> {
    let winners = winners_after(url, read_version);
    outcome(relations.detect(facts, &winners).unwrap())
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

/// The `rowIdHighWaterMark` of the row-tracking domain that commit `version` writes.
fn row_id_high_water_mark(url: &Url, version: Version) -> i64 {
    let domains = read_actions_from_commit(url, version, "domainMetadata").unwrap();
    let domain = domains
        .iter()
        .find(|domain| domain["domain"] == "delta.rowTracking")
        .unwrap();
    let configuration: Value =
        serde_json::from_str(domain["configuration"].as_str().unwrap()).unwrap();
    configuration["rowIdHighWaterMark"].as_i64().unwrap()
}

/// The `baseRowId` of the add action of `path` in commit `version`.
fn base_row_id(url: &Url, version: Version, path: &str) -> i64 {
    let adds = read_actions_from_commit(url, version, "add").unwrap();
    let add = adds.iter().find(|add| add["path"] == path).unwrap();
    add["baseRowId"].as_i64().unwrap()
}

/// The `inCommitTimestamp` of commit `version`.
fn in_commit_timestamp(url: &Url, version: Version) -> i64 {
    let commit_info = read_actions_from_commit(url, version, "commitInfo").unwrap();
    commit_info[0]["inCommitTimestamp"].as_i64().unwrap()
}
