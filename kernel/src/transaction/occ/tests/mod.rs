//! Shared action builders and fixtures. T is the losing transaction. By default, T is a DELETE of
//! the partition `DELETED_DATE`. `delete_conflict` also makes T read and remove `DELETED_FILE`.

mod detect_conflicts;
mod occ_plan;
mod real_table;
mod winner_facts;
mod winner_rules;

use std::collections::HashMap;
use std::sync::Arc;

use ::test_utils::add_commit;
use futures::executor::block_on;
use serde_json::{Value, json};
use tempfile::TempDir;
use url::Url;

use super::*;
use crate::PredicateRef;
use crate::actions::{Add, CommitInfo, DomainMetadata, Protocol, Remove, SetTransaction};
use crate::commit_range::CommitRange;
use crate::engine::sync::SyncEngine;
use crate::engine::sync::plan::{ScopedSyncPlanExecutor, SyncPlanExecutor};
use crate::expressions::{Expression, Scalar, lit};
use crate::log_path::LogPath;
use crate::object_store::local::LocalFileSystem;
use crate::path::ParsedLogPath;
use crate::plans::{PlanBuilder, PlanExecutor as _, RelationRef, ScopedPlanExecutor};
use crate::row_tracking::RowTrackingDomainMetadata;
use crate::schema::{PrimitiveType, schema, schema_ref};
use crate::transaction::conflict_view::sealed::Sealed;
use crate::transaction::conflict_view::{
    CHANGE_KIND_REMOVE, ConflictView, FILE_CONFLICTS_SCHEMA, TXN_FILE_CHANGES_SCHEMA,
    TXN_READ_FILES_SCHEMA, WINNER_COMMITS_SCHEMA, winner_file_changes_schema,
};
use crate::unit_test_utils::{Action, metadata_action};

const READ_VERSION: Version = 6;
const DELETED_DATE: &str = "2026-10-01";
const OTHER_DATE: &str = "2026-10-02";
const DELETED_FILE: &str = "date=2026-10-01/part-a.parquet";

// === Actions ===

fn line(action: Action) -> Value {
    serde_json::to_value(action).unwrap()
}

/// The `commitInfo` of a commit that runs `operation` and isn't a blind append.
fn base_commit_info(operation: &str) -> CommitInfo {
    CommitInfo {
        timestamp: Some(0),
        operation: Some(operation.into()),
        is_blind_append: Some(false),
        ..Default::default()
    }
}

fn commit_info(operation: &str) -> Value {
    line(Action::CommitInfo(base_commit_info(operation)))
}

fn base_add(path: &str, partition_values: &[(&str, &str)]) -> Add {
    let partition_values = partition_values.iter().map(|&(k, v)| (k.into(), v.into()));
    Add {
        path: path.into(),
        partition_values: HashMap::from_iter(partition_values),
        size: 1,
        data_change: true,
        ..Default::default()
    }
}

fn add(path: &str, date: &str) -> Value {
    line(Action::Add(base_add(path, &[("date", date)])))
}

fn remove(path: &str, data_change: bool) -> Value {
    line(Action::Remove(Remove {
        path: path.into(),
        deletion_timestamp: Some(0),
        data_change,
        ..Default::default()
    }))
}

fn protocol() -> Value {
    line(Action::Protocol(Protocol::try_new_legacy(1, 2).unwrap()))
}

fn metadata() -> Value {
    line(metadata_action(
        "test-table",
        &schema! { nullable "date": DATE },
        0,
    ))
}

fn domain(name: &str, configuration: &str) -> Value {
    let domain = DomainMetadata::new(name.into(), configuration.into());
    line(Action::DomainMetadata(domain))
}

fn removed_domain(name: &str) -> Value {
    let domain = DomainMetadata::remove(name.into(), "{}".into());
    line(Action::DomainMetadata(domain))
}

fn row_tracking(high_water_mark: i64) -> Value {
    let domain = RowTrackingDomainMetadata::new(high_water_mark);
    line(Action::DomainMetadata(domain.try_into().unwrap()))
}

fn txn(app_id: &str) -> Value {
    line(Action::Txn(SetTransaction::new(app_id.into(), 3, Some(0))))
}

/// A manifest commit's `checkpoint` action.
///
/// Its one element holds only `checkpointMetadata.version`.
fn manifest_checkpoint(version: Version) -> Value {
    json!({"checkpoint": [{"checkpointMetadata": {"version": version}}]})
}

// === Fixtures ===

/// Writes `commits` to a new table, and returns the table and its commits after `read_version`.
fn table_winners(
    read_version: Version,
    commits: &[(Version, Vec<Value>)],
) -> (TempDir, Vec<WinningCommit>) {
    let dir = tempfile::tempdir().unwrap();
    let root = Url::from_directory_path(dir.path()).unwrap().to_string();
    let store = LocalFileSystem::new();
    for (version, actions) in commits {
        let body = Vec::from_iter(actions.iter().map(Value::to_string)).join("\n");
        block_on(add_commit(&root, &store, *version, body)).unwrap();
    }
    let winners = if commits.is_empty() {
        Vec::new()
    } else {
        winners_after(&root, read_version)
    };
    (dir, winners)
}

fn winners_after(root: &str, read_version: Version) -> Vec<WinningCommit> {
    let range = CommitRange::builder_for(root, read_version + 1)
        .build(&SyncEngine::new())
        .unwrap();
    let commits = range.commit_files().unwrap().map(|result| {
        let commit = result.unwrap();
        WinningCommit {
            version: commit.version,
            log_path: LogPath::try_new(commit.location).unwrap(),
        }
    });
    Vec::from_iter(commits)
}

/// A winner for checks that don't read its commit file.
fn fake_winner(version: Version) -> WinningCommit {
    let root = Url::parse("memory:///").unwrap();
    let commit = ParsedLogPath::create_parsed_published_commit(&root, version);
    let log_path = LogPath::try_new(commit.location).unwrap();
    WinningCommit { version, log_path }
}

/// The facts of a winner that has only a `commitInfo`.
fn fake_winner_facts(version: Version, operation: &str, is_blind_append: bool) -> WinnerFacts {
    WinnerFacts {
        version,
        txn_id: None,
        operation: Some(operation.to_string()),
        is_blind_append: Some(is_blind_append),
        in_commit_timestamp: None,
        tags: None,
        has_protocol: false,
        has_metadata: false,
        is_manifest_commit: false,
        domains: Vec::new(),
        app_ids: Vec::new(),
    }
}

/// Makes `facts` an OPTIMIZE, which drops to SnapshotIsolation under WriteSerializable.
fn make_optimize(facts: &mut LoserFacts) {
    facts.has_data_change = false;
    facts.operation_changes_data = false;
}

/// The facts of the default T, as the winner rules and the OCC plan read them. Unlike the view
/// path, these keep T's read predicate as the partition predicate.
fn deleted_date_facts() -> LoserFacts {
    let txn = deleted_date_txn(READ_VERSION);
    let mut facts = LoserFacts::new(&txn, read_scope(&txn));
    facts.read_scope = ReadScope::Files {
        partition_schema: txn.logical_partition_schema().clone(),
        partition_predicate: txn.read_predicate().cloned(),
        map_to_struct_options: MapToStructOptions::default(),
    };
    facts
}

/// The facts of T for a DELETE of `DELETED_FILE` that reads `partition_schema` through
/// `predicate`, under WriteSerializable.
fn delete_txn(
    read_version: Version,
    partition_schema: SchemaRef,
    predicate: Option<PredicateRef>,
) -> TxnFacts {
    TxnFacts {
        snapshot_version: read_version,
        isolation_level: IsolationLevel::WriteSerializable,
        operation: "DELETE".into(),
        txn_id: "txn-t".into(),
        commit_tags: HashMap::new(),
        read_predicate: predicate,
        reads_whole_table: false,
        has_read_files: true,
        domain_changes: Vec::new(),
        app_ids: Vec::new(),
        changes_metadata: false,
        changes_protocol: false,
        data_change: true,
        rewrites_files: true,
        stages_adds: false,
        logical_partition_schema: partition_schema,
    }
}

/// The default T, which reads `date = DELETED_DATE` on a table partitioned by `date`.
fn deleted_date_txn(read_version: Version) -> TxnFacts {
    delete_txn(
        read_version,
        schema_ref! { nullable "date": DATE },
        Some(equals("date", date(DELETED_DATE))),
    )
}

/// Runs conflict detection for the default T after `adjust`, against the winners in `commits`.
/// T removes the files in `removed` and reads the files in `read`.
fn detect_with(
    adjust: impl FnOnce(&mut TxnFacts),
    commits: &[(Version, Vec<Value>)],
    removed: &[&str],
    read: &[&str],
) -> KernelResult<Option<Conflict>> {
    let mut facts = deleted_date_txn(READ_VERSION);
    adjust(&mut facts);
    FakeView::new(commits, facts, removed, read)?.detect()
}

/// A conflict view whose relations are built from rows, not from a commit conflict.
///
/// A real conflict needs a table at T's read version with the winners after it. This view takes
/// the facts of T and the rows of each relation from the test. Its winner file changes come from
/// the commit actions of the winners, as `winner_file_change_rows` reads them.
struct FakeView {
    /// Keeps the commit files of `winning_commits` alive, because the base checks scan them.
    _table: TempDir,
    winners: Vec<WinnerFacts>,
    winning_commits: Vec<WinningCommit>,
    txn: TxnFacts,
    txn_file_changes: Vec<Vec<Scalar>>,
    txn_read_files: Vec<Vec<Scalar>>,
}

impl FakeView {
    /// A view of `txn`, whose winners are `commits`. T removes the files in `removed` and reads the
    /// files in `read`.
    fn new(
        commits: &[(Version, Vec<Value>)],
        txn: TxnFacts,
        removed: &[&str],
        read: &[&str],
    ) -> KernelResult<Self> {
        let (table, winning_commits) = table_winners(txn.snapshot_version, commits);
        let winners = if winning_commits.is_empty() {
            Vec::new()
        } else {
            try_winner_facts(&winning_commits)?
        };
        let txn_file_changes = Vec::from_iter(removed.iter().map(|&path| removed_file_row(path)));
        let txn_read_files = Vec::from_iter(read.iter().map(|&path| vec![path.into()]));
        Ok(Self {
            _table: table,
            winners,
            winning_commits,
            txn,
            txn_file_changes,
            txn_read_files,
        })
    }

    /// The first conflict of T in this view, from [`detect_conflicts`].
    fn detect(&self) -> KernelResult<Option<Conflict>> {
        let executor = SyncPlanExecutor::default().get_scoped();
        detect_conflicts(self, &self.winning_commits, &executor)
    }
}

impl Sealed for FakeView {
    fn winner_facts(&self) -> &[WinnerFacts] {
        &self.winners
    }
}

impl ConflictView for FakeView {
    fn winner_commits(&self) -> PlanBuilder {
        PlanBuilder::values(WINNER_COMMITS_SCHEMA.clone(), Vec::new()).unwrap()
    }

    fn winner_file_changes(&self, ex: &dyn ScopedPlanExecutor) -> KernelResult<RelationRef> {
        let schema = winner_file_changes_schema(&self.txn.logical_partition_schema)?;
        retain_rows(ex, "winner_file_changes", schema, Vec::new())
    }

    fn txn_file_changes(&self, ex: &dyn ScopedPlanExecutor) -> KernelResult<RelationRef> {
        retain_rows(
            ex,
            "txn_file_changes",
            TXN_FILE_CHANGES_SCHEMA.clone(),
            self.txn_file_changes.clone(),
        )
    }

    fn txn_read_files(&self, ex: &dyn ScopedPlanExecutor) -> KernelResult<RelationRef> {
        retain_rows(
            ex,
            "txn_read_files",
            TXN_READ_FILES_SCHEMA.clone(),
            self.txn_read_files.clone(),
        )
    }

    fn file_conflicts(&self, ex: &dyn ScopedPlanExecutor) -> KernelResult<RelationRef> {
        retain_rows(
            ex,
            "file_conflicts",
            FILE_CONFLICTS_SCHEMA.clone(),
            Vec::new(),
        )
    }

    fn txn(&self) -> &TxnFacts {
        &self.txn
    }
}

fn retain_rows(
    ex: &dyn ScopedPlanExecutor,
    name: &str,
    schema: SchemaRef,
    rows: Vec<Vec<Scalar>>,
) -> KernelResult<RelationRef> {
    ex.execute_and_retain(name, PlanBuilder::values(schema, rows)?.build()?)
}

fn equals(column: &str, value: impl Into<Scalar>) -> PredicateRef {
    Arc::new(Expression::column([column]).eq(lit(value)))
}

fn date(value: &str) -> Scalar {
    PrimitiveType::Date.parse_scalar(value).unwrap()
}

/// The facts of `winners`, read from their commit files.
fn try_winner_facts(winners: &[WinningCommit]) -> KernelResult<Vec<WinnerFacts>> {
    let executor = SyncPlanExecutor::default().get_scoped();
    read_winner_facts(&executor, winners)
}

/// T's file changes and read files, retained in a fresh scoped executor.
struct LoserRelations {
    executor: ScopedSyncPlanExecutor,
    file_actions: RelationRef,
    read_files: RelationRef,
}

impl LoserRelations {
    /// T removes the files in `removed` and reads the files in `read`.
    fn new(removed: &[&str], read: &[&str]) -> Self {
        let executor = SyncPlanExecutor::default().get_scoped();
        let removes = Vec::from_iter(removed.iter().map(|&path| removed_file_row(path)));
        let file_actions = retain(
            &executor,
            "file_actions",
            TXN_FILE_CHANGES_SCHEMA.clone(),
            removes,
        );
        let reads = Vec::from_iter(read.iter().map(|&path| vec![path.into()]));
        let read_files = retain(
            &executor,
            "read_files",
            TXN_READ_FILES_SCHEMA.clone(),
            reads,
        );
        Self {
            executor,
            file_actions,
            read_files,
        }
    }
}

/// The row of `txn_file_changes` for T's remove of `path`.
fn removed_file_row(path: &str) -> Vec<Scalar> {
    vec![path.into(), CHANGE_KIND_REMOVE.into()]
}

fn retain(
    executor: &dyn ScopedPlanExecutor,
    name: &str,
    schema: SchemaRef,
    rows: Vec<Vec<Scalar>>,
) -> RelationRef {
    let plan = PlanBuilder::values(schema, rows).unwrap().build().unwrap();
    executor.execute_and_retain(name, plan).unwrap()
}

// === Expected results ===

fn conflict(version: Version, operation: Option<&str>, kind: ConflictKind) -> Option<Conflict> {
    Some(Conflict {
        version,
        operation: operation.map(str::to_string),
        kind,
    })
}
