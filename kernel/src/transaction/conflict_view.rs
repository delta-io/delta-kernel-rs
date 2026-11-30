//! The conflict view: the facts of T and of its winning commits after a declarative conflict.
//!
//! [`ConflictedTransaction<UpdateTable, Declarative>`](crate::transaction::ConflictedTransaction)
//! implements [`ConflictView`]. A conflict check reads the view to decide whether T can commit on
//! top of the winners. [`TxnFacts`] describes T, and the winner relations describe the winners.

use std::cell::OnceCell;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use crate::actions::DomainMetadata;
use crate::expressions::{Expression, Scalar, col};
use crate::plans::{PlanBuilder, RelationRef, ScopedPlanExecutor};
use crate::schema::{DataType, SchemaRef, StructType, lazy_schema_ref};
use crate::table_configuration::TableConfiguration;
use crate::table_properties::{ISOLATION_LEVEL, IsolationLevel};
use crate::transaction::exec_mode::StagedDataChanges;
use crate::transaction::occ::WinnerFacts;
use crate::transaction::{ConflictedTransaction, Declarative, UpdateTable};
use crate::{KernelError, KernelResult, PredicateRef, Version, version_as_i64};

use super::TransactionState;

/// The facts of the winners and of T after a declarative conflict, as plan relations and getters.
///
/// # Executor scope
///
/// Each method that takes `ex` must get the same [`ScopedPlanExecutor`] scope that
/// `commit_declarative` got. A method that reads a relation of T fails with the executor's
/// unknown-relation error in another scope. A returned [`RelationRef`] is valid while that scope
/// lives.
///
/// This trait is sealed. Kernel implements it for the declarative conflict state.
pub trait ConflictView: sealed::Sealed {
    /// One row for each winning commit, in version order. The plan holds the rows that
    /// `commit_declarative` built when the commit conflicted, so a clone of it reads the same rows.
    fn winner_commits(&self) -> PlanBuilder;

    /// One row for each file that T read, with the schema of [`TXN_READ_FILES_SCHEMA`].
    ///
    /// The relation is empty when T ran no scan. Use [`TxnFacts::reads_whole_table`] and
    /// [`TxnFacts::has_read_files`] to tell "no scan" from "whole table". The first call retains
    /// the relation in `ex`, and later calls return that relation.
    fn txn_read_files(&self, ex: &dyn ScopedPlanExecutor) -> KernelResult<RelationRef>;

    /// The facts of T.
    fn txn(&self) -> &TxnFacts;
}

mod sealed {
    pub trait Sealed {}
    impl Sealed for super::ConflictedTransaction<super::UpdateTable, super::Declarative> {}
}

impl ConflictView for ConflictedTransaction<UpdateTable, Declarative> {
    fn winner_commits(&self) -> PlanBuilder {
        self.conflict.winner_commits.clone()
    }

    fn txn_read_files(&self, ex: &dyn ScopedPlanExecutor) -> KernelResult<RelationRef> {
        cached(&self.conflict.txn_read_files, || {
            let files = self
                .transaction
                .staged_data_changes
                .reads
                .as_ref()
                .and_then(|reads| reads.files.clone());
            let plan = match files {
                Some(files) => PlanBuilder::relation_source(files).project(
                    Expression::struct_from([col!("file_id")]),
                    TXN_READ_FILES_SCHEMA.clone(),
                )?,
                None => PlanBuilder::values(TXN_READ_FILES_SCHEMA.clone(), Vec::new())?,
            };
            ex.execute_and_retain("txn_read_files", plan.build()?)
        })
    }

    fn txn(&self) -> &TxnFacts {
        &self.conflict.txn_facts
    }
}

/// The facts of T that a conflict check reads.
///
/// `DeclarativeConflict` builds it when a declarative commit conflicts. The getters return the
/// facts that T would commit with.
#[derive(Debug)]
pub struct TxnFacts {
    snapshot_version: Version,
    isolation_level: IsolationLevel,
    operation: String,
    txn_id: String,
    commit_tags: HashMap<String, Option<String>>,
    read_predicate: Option<PredicateRef>,
    reads_whole_table: bool,
    has_read_files: bool,
    domain_changes: Vec<DomainChange>,
    app_ids: Vec<String>,
    changes_metadata: bool,
    changes_protocol: bool,
    data_change: bool,
    rewrites_files: bool,
    logical_partition_schema: SchemaRef,
}

impl TxnFacts {
    /// The version that T read: the version of the snapshot that T committed on top of.
    pub fn snapshot_version(&self) -> Version {
        self.snapshot_version
    }

    /// The isolation level of the table. The value of `delta.isolationLevel` is read without
    /// regard to case, so `WriteSerializable` and `writeSerializable` both give WriteSerializable.
    /// An unset value means Serializable. An unknown value fails the conflict, so `TxnFacts`
    /// never holds one.
    pub fn isolation_level(&self) -> IsolationLevel {
        self.isolation_level
    }

    /// The `commitInfo.operation` of T, such as `WRITE`.
    pub fn operation(&self) -> &str {
        &self.operation
    }

    /// The `txnId` of T. Every attempt of T writes the same `txnId`.
    pub fn txn_id(&self) -> &str {
        &self.txn_id
    }

    /// The `commitInfo.tags` that the failed attempt of T wrote.
    pub fn commit_tags(&self) -> &HashMap<String, Option<String>> {
        &self.commit_tags
    }

    /// The read predicate of T, over logical columns. `None` when T read with no predicate.
    pub fn read_predicate(&self) -> Option<&PredicateRef> {
        self.read_predicate.as_ref()
    }

    /// Whether T read the whole table.
    pub fn reads_whole_table(&self) -> bool {
        self.reads_whole_table
    }

    /// Whether T staged read files. `false` when `Reads::files` is `None`, which also holds for a
    /// whole-table read.
    pub fn has_read_files(&self) -> bool {
        self.has_read_files
    }

    /// The domain metadata changes of T. A change with no configuration removes its domain. The
    /// list leaves out the `delta.rowTracking` domain that the commit writes.
    pub fn domain_changes(&self) -> &[DomainChange] {
        &self.domain_changes
    }

    /// The app IDs of the `txn` actions of T.
    pub fn app_ids(&self) -> &[String] {
        &self.app_ids
    }

    /// Whether T writes a `metaData` action.
    pub fn changes_metadata(&self) -> bool {
        self.changes_metadata
    }

    /// Whether T writes a `protocol` action.
    pub fn changes_protocol(&self) -> bool {
        self.changes_protocol
    }

    /// Whether T commits with `dataChange` set.
    pub fn data_change(&self) -> bool {
        self.data_change
    }

    /// Whether T's operation changes data. The value is the same as
    /// [`data_change`](Self::data_change). `data_change` set to `false` makes every action of T
    /// `dataChange = false`, which tells readers and streams that T changed no data. So a DML that
    /// sets it is already wrong. For a compaction, this rule gives Delta Spark's downgrade to
    /// SnapshotIsolation.
    pub fn operation_changes_data(&self) -> bool {
        self.data_change
    }

    /// Whether T removes a file or updates a deletion vector. The value is `true` even when the
    /// staged relation of those changes has no rows.
    pub fn rewrites_files(&self) -> bool {
        self.rewrites_files
    }

    /// Whether T writes a top-level `checkpoint` action. T can't write a manifest commit, so this
    /// is always `false`.
    pub fn is_manifest_commit(&self) -> bool {
        false
    }

    /// The logical schema of the partition columns of the table, in partition order. It has no
    /// fields on an unpartitioned table.
    pub fn logical_partition_schema(&self) -> &SchemaRef {
        &self.logical_partition_schema
    }

    /// Reads the facts of T from its state, its staged changes and the `commitInfo.tags` of the
    /// failed attempt.
    pub(super) fn new(
        state: &TransactionState,
        staged: &Declarative,
        commit_tags: Option<HashMap<String, Option<String>>>,
    ) -> KernelResult<Self> {
        let reads = staged.reads.as_ref();
        let config = &state.effective_table_config;
        Ok(Self {
            snapshot_version: state.read_snapshot()?.version(),
            isolation_level: isolation_level(config)?,
            operation: state.operation.as_str().to_string(),
            txn_id: state.txn_id.clone(),
            commit_tags: commit_tags.unwrap_or_default(),
            read_predicate: reads.and_then(|reads| reads.predicate.clone()),
            reads_whole_table: reads.is_some_and(|reads| reads.whole_table),
            has_read_files: reads.is_some_and(|reads| reads.files.is_some()),
            domain_changes: domain_changes(state),
            app_ids: state
                .set_transactions
                .iter()
                .map(|txn| txn.app_id().to_string())
                .collect(),
            changes_metadata: state.should_emit_metadata,
            changes_protocol: state.should_emit_protocol,
            data_change: state.data_change,
            rewrites_files: staged.has_removes() || staged.has_dv_inputs(),
            logical_partition_schema: logical_partition_schema(config)?,
        })
    }
}

/// A domain metadata change of T. `configuration` is `None` for a removal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DomainChange {
    domain: String,
    configuration: Option<String>,
}

impl DomainChange {
    /// The name of the domain.
    pub fn domain(&self) -> &str {
        &self.domain
    }

    /// The configuration that T sets, or `None` when T removes the domain.
    pub fn configuration(&self) -> Option<&str> {
        self.configuration.as_deref()
    }
}

/// The rows of [`ConflictView::winner_commits`]: one row for each winning commit.
///
/// - `version`: the winner's version.
/// - `operation`, `txn_id`, `is_blind_append`, `in_commit_timestamp`: the fields of the winner's
///   `commitInfo`. NULL when the field is absent, or when the winner has no `commitInfo`.
/// - `has_protocol`, `has_metadata`: the winner writes a `protocol` or `metaData` action.
/// - `is_manifest_commit`: the winner writes a top-level `checkpoint` action.
pub static WINNER_COMMITS_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null "version": LONG,
    nullable "operation": STRING,
    nullable "txn_id": STRING,
    nullable "is_blind_append": BOOLEAN,
    nullable "in_commit_timestamp": LONG,
    not_null "has_protocol": BOOLEAN,
    not_null "has_metadata": BOOLEAN,
    not_null "is_manifest_commit": BOOLEAN,
};

/// The rows of [`ConflictView::txn_read_files`]: one row for each file that T read.
///
/// - `file_id`: the `path` of the file's scan row. It is the same value as the `file_id` of the
///   staged changes.
pub static TXN_READ_FILES_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null "file_id": STRING,
};

/// Builds the `Values` relation of [`WINNER_COMMITS_SCHEMA`], with one row for each winner.
///
/// Returns an error when a row doesn't match the schema.
pub(super) fn winner_commits_plan(winners: &[WinnerFacts]) -> KernelResult<PlanBuilder> {
    let rows = winners
        .iter()
        .map(winner_commit_row)
        .collect::<KernelResult<Vec<_>>>()?;
    PlanBuilder::values(WINNER_COMMITS_SCHEMA.clone(), rows)
}

/// Returns the values of one winner's row, in the order of [`WINNER_COMMITS_SCHEMA`].
fn winner_commit_row(facts: &WinnerFacts) -> KernelResult<Vec<Scalar>> {
    Ok(vec![
        Scalar::Long(version_as_i64(facts.version)?),
        optional(facts.operation.as_deref(), DataType::STRING),
        optional(facts.txn_id.as_deref(), DataType::STRING),
        optional(facts.is_blind_append, DataType::BOOLEAN),
        optional(facts.in_commit_timestamp, DataType::LONG),
        Scalar::Boolean(facts.has_protocol),
        Scalar::Boolean(facts.has_metadata),
        Scalar::Boolean(facts.is_manifest_commit),
    ])
}

/// Returns `value` as a scalar, or a null of `data_type` when it is absent.
fn optional<T: Into<Scalar>>(value: Option<T>, data_type: DataType) -> Scalar {
    value.map_or(Scalar::Null(data_type), Into::into)
}

/// Returns the relation in `cell`. Otherwise it builds the relation and stores it there.
fn cached(
    cell: &OnceCell<RelationRef>,
    build: impl FnOnce() -> KernelResult<RelationRef>,
) -> KernelResult<RelationRef> {
    if let Some(relation) = cell.get() {
        return Ok(relation.clone());
    }
    let relation = build()?;
    Ok(cell.get_or_init(|| relation).clone())
}

/// Returns the domain changes of T: the user and system additions with their configuration, then
/// the removals.
fn domain_changes(state: &TransactionState) -> Vec<DomainChange> {
    let additions = state
        .user_domain_metadata_additions
        .iter()
        .chain(&state.system_domain_metadata_additions)
        .map(|metadata: &DomainMetadata| DomainChange {
            domain: metadata.domain().to_string(),
            configuration: (!metadata.is_removed()).then(|| metadata.configuration().to_string()),
        });
    let removals = state
        .user_domain_removals
        .iter()
        .map(|domain| DomainChange {
            domain: domain.clone(),
            configuration: None,
        });
    additions.chain(removals).collect()
}

/// Returns the isolation level of the table. An unset `delta.isolationLevel` means Serializable.
/// A value that the table properties don't parse is an error that names the value.
fn isolation_level(config: &TableConfiguration) -> KernelResult<IsolationLevel> {
    let parsed = config.table_properties().isolation_level;
    match (
        config.metadata().configuration().get(ISOLATION_LEVEL),
        parsed,
    ) {
        (Some(raw), None) => Err(KernelError::unsupported(format!(
            "The value {raw:?} of `{ISOLATION_LEVEL}` is not a known isolation level"
        ))),
        (_, parsed) => Ok(parsed.unwrap_or_default()),
    }
}

/// Returns the struct of the logical partition columns of the table, in partition order.
fn logical_partition_schema(config: &TableConfiguration) -> KernelResult<SchemaRef> {
    let schema = config.logical_schema();
    let fields = config
        .logical_partition_columns()
        .iter()
        .map(|name| {
            schema.field(name).cloned().ok_or_else(|| {
                KernelError::internal_error(format!(
                    "Partition column {name} is not in the table schema"
                ))
            })
        })
        .collect::<KernelResult<Vec<_>>>()?;
    Ok(Arc::new(StructType::try_new(fields)?))
}

#[cfg(test)]
mod tests {
    use ::test_utils::add_commit;
    use futures::executor::block_on;
    use rstest::rstest;
    use serde_json::{Value, json};
    use url::Url;

    use super::*;
    use crate::arrow::array::{AsArray, RecordBatch};
    use crate::arrow::compute::concat_batches;
    use crate::arrow::datatypes::Int64Type;
    use crate::committer::FileSystemCommitter;
    use crate::engine::arrow_data::EngineDataArrowExt;
    use crate::engine::sync::SyncEngine;
    use crate::engine::sync::plan::{ScopedSyncPlanExecutor, SyncPlanExecutor};
    use crate::object_store::local::LocalFileSystem;
    use crate::plans::{Operation, Plan};
    use crate::snapshot::Snapshot;
    use crate::transaction::declarative::test_utils::{
        commit_actions, create_test_table, declarative_append, stage_add,
    };
    use crate::transaction::{
        CommitResult, FILE_ID_SCHEMA, Reads, Transaction, UpdateTableOperation,
    };
    use crate::{Error, Result};

    /// The winning commits of the first test table. Version 1 has `commitInfo`, domain and `txn`
    /// actions. Version 2 has `protocol` and `metaData` actions and no `commitInfo`.
    fn winner_actions() -> Vec<(Version, Vec<Value>)> {
        vec![
            (
                1,
                vec![
                    json!({"commitInfo": {
                        "operation": "WRITE",
                        "isBlindAppend": true,
                        "txnId": "winner-txn",
                        "tags": {
                            "noRowsCopied": "false",
                            "restoresDeletedRows": "true",
                            "delta.identity.schemaUpdate": "true",
                        },
                    }}),
                    json!({"domainMetadata": {
                        "domain": "my.domain",
                        "configuration": "{\"k\":\"v\"}",
                        "removed": false,
                    }}),
                    json!({"domainMetadata": {
                        "domain": "removed.domain",
                        "configuration": "{}",
                        "removed": true,
                    }}),
                    json!({"domainMetadata": {
                        "domain": "delta.rowTracking",
                        "configuration": "{\"rowIdHighWaterMark\":42}",
                        "removed": false,
                    }}),
                    json!({"txn": {"appId": "app-b", "version": 7}}),
                    json!({"txn": {"appId": "app-a", "version": 3}}),
                ],
            ),
            (
                2,
                vec![
                    json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
                    json!({"metaData": {"id": "table-id"}}),
                ],
            ),
        ]
    }

    /// Writes `winners` as commit files of the table at `url`.
    fn write_winners(url: &Url, winners: &[(Version, Vec<Value>)]) {
        let store = LocalFileSystem::new();
        for (version, actions) in winners {
            let body = actions
                .iter()
                .map(Value::to_string)
                .collect::<Vec<_>>()
                .join("\n");
            block_on(add_commit(url.as_str(), &store, *version, body)).unwrap();
        }
    }

    /// Writes version 1 of the table at `url`: version 0's metadata, with `delta.isolationLevel`
    /// set to `value`, or removed when `value` is `None`.
    fn write_isolation_level(url: &Url, value: Option<&str>) -> Result<()> {
        let mut metadata = commit_actions(url, 0, "metaData")?
            .into_iter()
            .next()
            .ok_or_else(|| KernelError::generic("Version 0 has no metaData action"))?;
        let configuration = &mut metadata["configuration"];
        match value {
            Some(value) => configuration[ISOLATION_LEVEL] = json!(value),
            None => {
                if let Some(map) = configuration.as_object_mut() {
                    map.remove(ISOLATION_LEVEL);
                }
            }
        }
        write_winners(url, &[(1, vec![json!({"metaData": metadata})])]);
        Ok(())
    }

    /// Stages one add in `txn`, writes `winners`, and commits `txn`.
    fn commit_after_winners(
        url: &Url,
        engine: &SyncEngine,
        executor: &ScopedSyncPlanExecutor,
        mut txn: Transaction<UpdateTable, Declarative>,
        winners: &[(Version, Vec<Value>)],
    ) -> Result<CommitResult<UpdateTable, Declarative>> {
        let stats_schema = txn.stats_schema()?;
        txn.add_files_ref(stage_add(
            executor,
            &stats_schema,
            "a.parquet",
            10,
            Some(1),
        )?);
        write_winners(url, winners);
        txn.commit_declarative(engine, executor)
    }

    /// Like [`commit_after_winners`], and returns the conflicted transaction.
    fn conflict_after_winners(
        url: &Url,
        engine: &SyncEngine,
        executor: &ScopedSyncPlanExecutor,
        txn: Transaction<UpdateTable, Declarative>,
        winners: &[(Version, Vec<Value>)],
    ) -> Result<ConflictedTransaction<UpdateTable, Declarative>> {
        let CommitResult::Conflicted(conflicted) =
            commit_after_winners(url, engine, executor, txn, winners)?
        else {
            return Err(KernelError::generic("Expected a conflicted commit").into());
        };
        Ok(conflicted)
    }

    /// Returns the record batches that `plan` produces.
    fn execute_batches(executor: &dyn ScopedPlanExecutor, plan: Plan) -> Result<Vec<RecordBatch>> {
        executor
            .execute_op(Operation::QueryPlan(plan))?
            .into_data()?
            .map(|batch| Ok(batch?.try_into_record_batch()?))
            .collect()
    }

    /// Returns the rows of `plan` as one record batch.
    fn execute_one_batch(executor: &dyn ScopedPlanExecutor, plan: Plan) -> Result<RecordBatch> {
        let batches = execute_batches(executor, plan)?;
        let first = batches
            .first()
            .ok_or_else(|| KernelError::generic("The plan returned no batch"))?;
        concat_batches(&first.schema(), &batches)
            .map_err(|error| KernelError::generic(error.to_string()).into())
    }

    fn strings(batch: &RecordBatch, name: &str) -> Vec<Option<String>> {
        let column = batch.column_by_name(name).unwrap().as_string::<i32>();
        column
            .iter()
            .map(|value| value.map(str::to_string))
            .collect()
    }

    fn bools(batch: &RecordBatch, name: &str) -> Vec<Option<bool>> {
        batch
            .column_by_name(name)
            .unwrap()
            .as_boolean()
            .iter()
            .collect()
    }

    fn longs(batch: &RecordBatch, name: &str) -> Vec<Option<i64>> {
        batch
            .column_by_name(name)
            .unwrap()
            .as_primitive::<Int64Type>()
            .iter()
            .collect()
    }

    #[test]
    fn winner_commits_rows_hold_the_winner_facts() -> Result<()> {
        let (url, _dir) = create_test_table(&[])?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        let txn = declarative_append(&url, &engine)?;
        let conflicted = conflict_after_winners(&url, &engine, &executor, txn, &winner_actions())?;

        let batch = execute_one_batch(&executor, conflicted.winner_commits().build()?)?;

        assert_eq!(longs(&batch, "version"), vec![Some(1), Some(2)]);
        assert_eq!(
            strings(&batch, "operation"),
            vec![Some("WRITE".to_string()), None]
        );
        assert_eq!(
            strings(&batch, "txn_id"),
            vec![Some("winner-txn".to_string()), None]
        );
        assert_eq!(bools(&batch, "is_blind_append"), vec![Some(true), None]);
        assert_eq!(bools(&batch, "has_protocol"), vec![Some(false), Some(true)]);
        assert_eq!(bools(&batch, "has_metadata"), vec![Some(false), Some(true)]);
        assert_eq!(
            bools(&batch, "is_manifest_commit"),
            vec![Some(false), Some(false)]
        );
        Ok(())
    }

    #[rstest]
    #[case::unset(None, IsolationLevel::Serializable)]
    #[case::write_serializable(Some("writeSerializable"), IsolationLevel::WriteSerializable)]
    fn txn_facts_read_the_isolation_level(
        #[case] configured: Option<&str>,
        #[case] expected: IsolationLevel,
    ) -> Result<()> {
        let (url, _dir) = create_test_table(&[])?;
        write_isolation_level(&url, configured)?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        let txn = declarative_append(&url, &engine)?;
        let winners = [(2, vec![json!({"commitInfo": {"operation": "WRITE"}})])];

        let conflicted = conflict_after_winners(&url, &engine, &executor, txn, &winners)?;

        assert_eq!(conflicted.txn().isolation_level(), expected);
        Ok(())
    }

    #[test]
    fn unknown_isolation_level_fails_the_conflict() -> Result<()> {
        let (url, _dir) = create_test_table(&[])?;
        write_isolation_level(&url, Some("snapshotIsolationPlus"))?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        let txn = declarative_append(&url, &engine)?;
        let winners = [(2, vec![json!({"commitInfo": {"operation": "WRITE"}})])];

        let result = commit_after_winners(&url, &engine, &executor, txn, &winners);

        assert!(matches!(
            result,
            Err(Error::Kernel(KernelError::Unsupported(msg)))
                if msg.contains("snapshotIsolationPlus")
        ));
        Ok(())
    }

    #[test]
    fn txn_read_files_returns_the_retained_relation_on_every_call() -> Result<()> {
        let (url, _dir) = create_test_table(&[])?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        let txn = declarative_append(&url, &engine)?;
        let winners = [(1, vec![json!({"commitInfo": {"operation": "WRITE"}})])];
        let conflicted = conflict_after_winners(&url, &engine, &executor, txn, &winners)?;

        let first = conflicted.txn_read_files(&executor)?;
        let second = conflicted.txn_read_files(&executor)?;

        assert_eq!(first.id(), second.id());
        Ok(())
    }

    #[rstest]
    #[case::data_change(true)]
    #[case::no_data_change(false)]
    fn txn_facts_read_the_staged_changes(#[case] data_change: bool) -> Result<()> {
        let (url, _dir) = create_test_table(&[("delta.feature.domainMetadata", "supported")])?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        // Commit the domain that T removes, so that the removal has a configuration to read.
        Snapshot::builder_for(url.clone())
            .build(&engine)?
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .build(&engine, Box::new(FileSystemCommitter::new()))?
            .with_domain_metadata("old.domain".to_string(), "{}".to_string())
            .commit(&engine)?
            .unwrap_committed();
        let txn = Snapshot::builder_for(url.clone())
            .build(&engine)?
            .update_table(UpdateTableOperation::Write, "test-engine", data_change)
            .with_execution_mode::<Declarative>()
            .build(&engine, Box::new(FileSystemCommitter::new()))?
            .with_transaction_id("app-1".to_string(), 4)
            .with_domain_metadata("my.domain".to_string(), "{\"a\":1}".to_string())
            .with_domain_metadata_removed("old.domain".to_string());
        let winners = [(2, vec![json!({"commitInfo": {"operation": "WRITE"}})])];

        let conflicted = conflict_after_winners(&url, &engine, &executor, txn, &winners)?;
        let facts = conflicted.txn();

        assert_eq!(facts.snapshot_version(), 1);
        assert_eq!(facts.operation(), "WRITE");
        assert!(!facts.txn_id().is_empty());
        assert_eq!(facts.data_change(), data_change);
        assert_eq!(facts.operation_changes_data(), data_change);
        assert_eq!(
            facts
                .domain_changes()
                .iter()
                .map(|change| (change.domain(), change.configuration()))
                .collect::<Vec<_>>(),
            vec![("my.domain", Some("{\"a\":1}")), ("old.domain", None)]
        );
        assert_eq!(facts.app_ids(), ["app-1".to_string()]);
        assert!(!facts.rewrites_files());
        assert!(!facts.is_manifest_commit());
        assert_eq!(facts.logical_partition_schema().num_fields(), 0);
        Ok(())
    }

    /// The `file_id` values of the rows of `relation`.
    fn file_ids(executor: &dyn ScopedPlanExecutor, relation: RelationRef) -> Result<Vec<String>> {
        let plan = PlanBuilder::relation_source(relation).build()?;
        let batches = execute_batches(executor, plan)?;
        let mut ids = Vec::new();
        for batch in &batches {
            ids.extend(strings(batch, "file_id").into_iter().flatten());
        }
        Ok(ids)
    }

    #[rstest]
    #[case::with_files(true)]
    #[case::no_scan(false)]
    fn txn_read_files_lists_the_files_that_t_read(#[case] scanned: bool) -> Result<()> {
        let (url, _dir) = create_test_table(&[])?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        let mut txn = declarative_append(&url, &engine)?;
        if scanned {
            let rows = vec![vec!["a.parquet".into()], vec!["b.parquet".into()]];
            let plan = PlanBuilder::values(FILE_ID_SCHEMA.clone(), rows)?.build()?;
            let files = executor.execute_and_retain("files", plan)?;
            txn.reads(Reads {
                predicate: None,
                files: Some(files),
                whole_table: false,
            });
        }
        let winners = [(1, vec![json!({"commitInfo": {"operation": "WRITE"}})])];
        let conflicted = conflict_after_winners(&url, &engine, &executor, txn, &winners)?;

        let relation = conflicted.txn_read_files(&executor)?;

        let expected: Vec<String> = if scanned {
            vec!["a.parquet".to_string(), "b.parquet".to_string()]
        } else {
            Vec::new()
        };
        assert_eq!(file_ids(&executor, relation)?, expected);
        assert_eq!(conflicted.txn().has_read_files(), scanned);
        Ok(())
    }

    #[test]
    fn txn_read_files_in_another_scope_fails() -> Result<()> {
        let (url, _dir) = create_test_table(&[])?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        let mut txn = declarative_append(&url, &engine)?;
        let rows = vec![vec!["a.parquet".into()]];
        let plan = PlanBuilder::values(FILE_ID_SCHEMA.clone(), rows)?.build()?;
        let files = executor.execute_and_retain("files", plan)?;
        txn.reads(Reads {
            predicate: None,
            files: Some(files),
            whole_table: false,
        });
        let winners = [(1, vec![json!({"commitInfo": {"operation": "WRITE"}})])];
        let conflicted = conflict_after_winners(&url, &engine, &executor, txn, &winners)?;
        let other_scope = SyncPlanExecutor::default().get_scoped();

        let result = conflicted.txn_read_files(&other_scope);

        assert!(matches!(
            result,
            Err(KernelError::Generic(msg)) if msg.contains("unknown relation id")
        ));
        Ok(())
    }
}
