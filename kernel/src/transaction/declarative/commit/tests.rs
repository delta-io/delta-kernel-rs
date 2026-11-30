use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use futures::executor::block_on;
use rstest::rstest;
use serde_json::{Value, json};
use tempfile::TempDir;
use test_utils::add_commit;
use url::Url;

use super::*;
use crate::committer::{
    CommitMetadata, CommitResponse, Committer, FileSystemCommitter, PublishMetadata,
};
use crate::crc::FileStats;
use crate::engine::sync::SyncEngine;
use crate::engine::sync::plan::{ScopedSyncPlanExecutor, SyncPlanExecutor};
use crate::expressions::{MapData, MapToStructOptions, Predicate, UnaryExpressionOp};
use crate::metrics::{CommitFailureReason, MetricEvent};
use crate::object_store::local::LocalFileSystem;
use crate::plans::ir::nodes::Operator;
use crate::plans::{Operation, Plan, PlanExecutor, PlanResult};
use crate::scan::scan_row_schema;
use crate::schema::{DataType, MapType, ToSchema, schema_ref};
use crate::snapshot::{Snapshot, SnapshotRef};
use crate::transaction::data_layout::DataLayout;
use crate::transaction::declarative::test_utils::{
    ConflictCommitter, assert_no_version_written, commit_actions, create_test_table,
    create_test_table_with, declarative_append, declarative_append_with, dv_descriptor,
    imperative_append, lookup_row_values, retain_lookup_relation, stage_add, stage_add_row,
    stage_new_dv, stage_new_dv_batches, stage_removes, stage_scan_rows,
};
use crate::transaction::{
    CommitFailure, CommittedTransaction, ExecutionMode, FILE_ID_SCHEMA, Reads, UpdateTableOperation,
};
use crate::unit_test_utils::{
    CapturingReporter, assert_result_error_with_message, install_thread_local_metrics_reporter,
};
use crate::{EngineData, FilteredEngineData, KernelResultIterator, Result, create_row};

// === Fixtures ===

/// The `txnId` of a commit's commitInfo row.
#[derive(ToSchema, TryFromStructData)]
struct TxnIdRow {
    txn_id: Option<String>,
}

/// Records the `txnId` of each declarative commit attempt, and fails the first attempt with an
/// IO error.
struct FailFirstAttempt {
    inner: FileSystemCommitter,
    txn_ids: Arc<Mutex<Vec<String>>>,
}

impl Committer for FailFirstAttempt {
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        self.inner.commit(engine, actions, commit_metadata)
    }

    fn commit_declarative(
        &self,
        executor: &dyn ScopedPlanExecutor,
        actions: Box<dyn Iterator<Item = RelationRef> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        let relations: Vec<RelationRef> = actions.collect();
        let commit_info = relations
            .first()
            .ok_or_else(|| KernelError::generic("Commit has no action relations"))?;
        let plan = PlanBuilder::relation_source(commit_info.clone())
            .project(
                Expression::struct_from([col!("commitInfo.txnId")]),
                TxnIdRow::schema_ref().clone(),
            )?
            .build()?;
        let row: TxnIdRow = executor.execute_plan_into(plan)?;
        let attempt = {
            let mut txn_ids = self
                .txn_ids
                .lock()
                .map_err(|_| KernelError::generic("txn id record is poisoned"))?;
            txn_ids.push(row.txn_id.unwrap_or_default());
            txn_ids.len()
        };
        if attempt == 1 {
            return Err(KernelError::IOError(std::io::Error::other(
                "simulated IO error",
            )));
        }
        self.inner
            .commit_declarative(executor, Box::new(relations.into_iter()), commit_metadata)
    }

    fn is_catalog_committer(&self) -> bool {
        false
    }

    fn publish(
        &self,
        _engine: &dyn Engine,
        _publish_metadata: PublishMetadata,
    ) -> KernelResult<()> {
        Ok(())
    }
}

/// The commitInfo of version 1 without the fields that differ between commits.
fn commit_info_without_per_commit_fields(url: &Url) -> KernelResult<Vec<Value>> {
    let commit_infos = commit_actions(url, 1, "commitInfo")?;
    Ok(commit_infos
        .into_iter()
        .map(|mut info| {
            if let Value::Object(fields) = &mut info {
                for key in ["timestamp", "inCommitTimestamp", "txnId"] {
                    fields.remove(key);
                }
            }
            info
        })
        .collect())
}

/// The batches of `relation` as engine data, so that the imperative path stages the same rows.
fn relation_batches(
    executor: &dyn ScopedPlanExecutor,
    relation: &RelationRef,
) -> KernelResult<Vec<Box<dyn EngineData>>> {
    let plan = PlanBuilder::relation_source(relation.clone()).build()?;
    executor
        .execute_op(Operation::QueryPlan(plan))?
        .into_data()?
        .collect::<KernelResult<Vec<_>>>()
}

// === Commit behaviour ===

#[test]
fn staged_add_tags_are_committed() -> Result<()> {
    let (url, _dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut txn = declarative_append(&url, &engine)?;
    let stats_schema = txn.stats_schema()?;
    let add = stage_add(&executor, &stats_schema, "a.parquet", 10, Some(1))?;
    let tags = Scalar::Map(MapData::try_new(
        MapType::new(DataType::STRING, DataType::STRING, true),
        vec![("k", "v")],
    )?);
    let tagged = PlanBuilder::relation_source(add)
        .project_patch(|patch| {
            patch.append(
                StructField::nullable("tags", tags.data_type()),
                lit(tags.clone()),
            )
        })?
        .build()?;
    txn.add_files_ref(executor.execute_and_retain("tagged_adds", tagged)?);
    txn.commit_declarative(&engine, &executor)?
        .unwrap_committed();

    let adds = commit_actions(&url, 1, "add")?;
    assert_eq!(adds[0]["tags"], serde_json::json!({"k": "v"}));
    Ok(())
}

#[rstest]
fn blind_append_writes_the_actions_of_the_imperative_append(
    #[values(false, true)] in_commit_timestamps: bool,
) -> Result<()> {
    let properties: &[(&str, &str)] = if in_commit_timestamps {
        &[("delta.enableInCommitTimestamps", "true")]
    } else {
        &[]
    };
    let (declarative_url, _declarative_dir) = create_test_table(properties)?;
    let (imperative_url, _imperative_dir) = create_test_table(properties)?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();

    let mut declarative = declarative_append(&declarative_url, &engine)?;
    let stats_schema = declarative.stats_schema()?;
    let add = stage_add(&executor, &stats_schema, "part-0.parquet", 10, Some(1))?;
    declarative.add_files_ref(add.clone());
    let committed = declarative
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();
    assert_eq!(committed.commit_version(), 1);
    assert_eq!(
        committed
            .post_commit_snapshot()
            .map(|snapshot| snapshot.version()),
        Some(1)
    );

    let mut imperative = imperative_append(&imperative_url, &engine)?;
    for batch in relation_batches(&executor, &add)? {
        imperative.add_files(batch);
    }
    imperative.commit(&engine)?.unwrap_committed();

    // The whole add action must match, so a field that the add schema gains fails this check.
    assert_eq!(
        commit_actions(&declarative_url, 1, "add")?,
        commit_actions(&imperative_url, 1, "add")?
    );
    assert_eq!(
        commit_info_without_per_commit_fields(&declarative_url)?,
        commit_info_without_per_commit_fields(&imperative_url)?
    );
    Ok(())
}

/// Stages an add of `path` whose `stats` struct has the fields of `stats_schema`, with `values`.
fn stage_add_with_stats(
    executor: &dyn ScopedPlanExecutor,
    path: &str,
    stats_schema: SchemaRef,
    values: Vec<Scalar>,
) -> KernelResult<RelationRef> {
    stage_add_row(executor, path, &[], &stats_schema, values, 10)
}

/// The values of a `stats` struct of `schema` for a file with `num_records` rows. Every field
/// other than `numRecords` is null.
fn stats_values(schema: &StructType, num_records: i64) -> Vec<Scalar> {
    schema
        .fields()
        .map(|field| {
            if field.name() == "numRecords" {
                Scalar::Long(num_records)
            } else {
                Scalar::Null(field.data_type().clone())
            }
        })
        .collect()
}

/// The `stats` of each add action, keyed by path.
fn stats_by_path(actions: Vec<Value>) -> BTreeMap<String, Value> {
    actions
        .into_iter()
        .map(|add| {
            (
                add["path"].as_str().unwrap_or_default().to_string(),
                add["stats"].clone(),
            )
        })
        .collect()
}

#[test]
fn staged_stats_are_written_as_given_like_the_imperative_append() -> Result<()> {
    let (declarative_url, _declarative_dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();

    // Relation B adds a field, `extra`, that the table's stats schema does not name.
    let table_stats = declarative_append(&declarative_url, &engine)?.stats_schema()?;
    let extended = Arc::new(StructType::try_new(
        table_stats
            .fields()
            .cloned()
            .chain([StructField::nullable("extra", DataType::STRING)]),
    )?);
    let mut extended_values = stats_values(&table_stats, 2);
    extended_values.push(Scalar::String("x".into()));
    let add_a = stage_add_with_stats(
        &executor,
        "a.parquet",
        table_stats.clone(),
        stats_values(&table_stats, 1),
    )?;
    let add_b = stage_add_with_stats(&executor, "b.parquet", extended, extended_values)?;

    let mut declarative = declarative_append(&declarative_url, &engine)?;
    declarative.add_files_ref(add_a.clone());
    declarative.add_files_ref(add_b.clone());
    declarative
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();

    // The imperative path accepts the same batches, so its commit is the reference.
    let (imperative_url, _imperative_dir) = create_test_table(&[])?;
    let mut imperative = imperative_append(&imperative_url, &engine)?;
    for relation in [&add_a, &add_b] {
        for batch in relation_batches(&executor, relation)? {
            imperative.add_files(batch);
        }
    }
    imperative.commit(&engine)?.unwrap_committed();

    let expected = stats_by_path(commit_actions(&imperative_url, 1, "add")?);
    let declarative_stats = stats_by_path(commit_actions(&declarative_url, 1, "add")?);
    assert!(
        declarative_stats["b.parquet"]
            .as_str()
            .is_some_and(|stats| stats.contains("extra")),
        "Expected the stats outside the table's schema, got {:?}",
        declarative_stats["b.parquet"]
    );
    assert_eq!(declarative_stats, expected);
    Ok(())
}

/// A row of a relation's path and its `stats` as JSON.
#[derive(ToSchema, TryFromStructData)]
struct PathStats {
    path: String,
    stats: Option<String>,
}

/// The `stats` of the one add in `relation`, as the imperative add projection writes them:
/// `TO_JSON(stats)` on the batch's own struct.
fn imperative_stats_of(
    executor: &dyn ScopedPlanExecutor,
    relation: &RelationRef,
) -> KernelResult<BTreeMap<String, Value>> {
    let plan = PlanBuilder::relation_source(relation.clone())
        .project(
            Expression::struct_from([
                col!("path"),
                Expression::unary(UnaryExpressionOp::TO_JSON, col!("stats")),
            ]),
            schema_ref! {
                not_null "path": STRING,
                nullable "stats": STRING,
            },
        )?
        .build()?;
    let row: PathStats = executor.execute_plan_into(plan)?;
    let stats = row.stats.map_or(Value::Null, Value::String);
    Ok(BTreeMap::from([(row.path, stats)]))
}

#[test]
fn append_post_commit_stats_match_the_imperative_append() -> Result<()> {
    let (declarative_url, _declarative_dir) = create_test_table(&[])?;
    let (imperative_url, _imperative_dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();

    let mut declarative = declarative_append(&declarative_url, &engine)?;
    let stats_schema = declarative.stats_schema()?;
    declarative.add_files_ref(stage_add(
        &executor,
        &stats_schema,
        "a.parquet",
        10,
        Some(1),
    )?);
    declarative.add_files_ref(stage_add(
        &executor,
        &stats_schema,
        "b.parquet",
        25,
        Some(2),
    )?);
    let declarative_committed = declarative
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();

    let mut imperative = imperative_append(&imperative_url, &engine)?;
    let add_a = stage_add(&executor, &stats_schema, "a.parquet", 10, Some(1))?;
    let add_b = stage_add(&executor, &stats_schema, "b.parquet", 25, Some(2))?;
    for batch in relation_batches(&executor, &add_a)? {
        imperative.add_files(batch);
    }
    for batch in relation_batches(&executor, &add_b)? {
        imperative.add_files(batch);
    }
    let imperative_committed = imperative.commit(&engine)?.unwrap_committed();

    let declarative_stats = checksum_file_stats(&declarative_committed, &engine)?;
    let imperative_stats = checksum_file_stats(&imperative_committed, &engine)?;
    assert_eq!(declarative_stats.num_files, 2);
    assert_eq!(declarative_stats.table_size_bytes, 35);
    assert_eq!(declarative_stats.num_files, imperative_stats.num_files);
    assert_eq!(
        declarative_stats.table_size_bytes,
        imperative_stats.table_size_bytes
    );
    Ok(())
}

/// The file count and total size of the post-commit snapshot, read from its checksum.
fn checksum_file_stats(committed: &CommittedTransaction, engine: &dyn Engine) -> Result<FileStats> {
    let snapshot = committed
        .post_commit_snapshot()
        .ok_or_else(|| KernelError::generic("Commit has no post-commit snapshot"))?;
    let (_, snapshot) = snapshot.write_checksum(engine)?;
    snapshot
        .get_file_stats_if_present()
        .ok_or_else(|| KernelError::generic("Snapshot has no file stats").into())
}

/// The `timestamp` of the commitInfo of version 1 at `url`.
fn commit_info_timestamp(url: &Url) -> Result<i64> {
    let commit_info = commit_actions(url, 1, "commitInfo")?;
    commit_info[0]["timestamp"]
        .as_i64()
        .ok_or_else(|| KernelError::generic("commitInfo has no timestamp").into())
}

/// The modification time that [`FixedModificationTime`] reports.
const CUSTOM_MODIFICATION_TIME: i64 = 1_000;

/// Delegates to `FileSystemCommitter`, and reports [`CUSTOM_MODIFICATION_TIME`] as the
/// modification time of each declarative commit.
struct FixedModificationTime {
    inner: FileSystemCommitter,
}

impl Committer for FixedModificationTime {
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        self.inner.commit(engine, actions, commit_metadata)
    }

    fn commit_declarative(
        &self,
        executor: &dyn ScopedPlanExecutor,
        actions: Box<dyn Iterator<Item = RelationRef> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        match self
            .inner
            .commit_declarative(executor, actions, commit_metadata)?
        {
            CommitResponse::Committed { mut file_meta } => {
                file_meta.last_modified = CUSTOM_MODIFICATION_TIME;
                Ok(CommitResponse::Committed { file_meta })
            }
            response => Ok(response),
        }
    }

    fn is_catalog_committer(&self) -> bool {
        false
    }

    fn publish(
        &self,
        _engine: &dyn Engine,
        _publish_metadata: PublishMetadata,
    ) -> KernelResult<()> {
        Ok(())
    }
}

/// `expected_time` is the modification time that `committer` reports. With `None`, the committer
/// reports the commit timestamp.
#[rstest]
#[case::filesystem_committer(Box::new(FileSystemCommitter::new()), None)]
#[case::fixed_modification_time(
    Box::new(FixedModificationTime { inner: FileSystemCommitter::new() }),
    Some(CUSTOM_MODIFICATION_TIME)
)]
fn committed_file_keeps_the_modification_time_of_its_committer(
    #[case] committer: Box<dyn Committer>,
    #[case] expected_time: Option<i64>,
) -> Result<()> {
    let (url, _dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut txn = declarative_append_with(&url, &engine, committer)?;
    let stats_schema = txn.stats_schema()?;
    txn.add_files_ref(stage_add(
        &executor,
        &stats_schema,
        "a.parquet",
        10,
        Some(1),
    )?);
    let snapshot = txn
        .commit_declarative(&engine, &executor)?
        .unwrap_post_commit_snapshot();

    let expected_time = match expected_time {
        Some(time) => time,
        None => commit_info_timestamp(&url)?,
    };
    let latest = snapshot
        .log_segment()
        .listed
        .latest_commit_file
        .as_ref()
        .ok_or_else(|| KernelError::generic("Snapshot has no latest commit file"))?;
    assert_eq!(latest.location.last_modified, expected_time);
    Ok(())
}

#[test]
fn retry_after_io_error_writes_the_same_txn_id() -> Result<()> {
    let (url, _dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let txn_ids = Arc::new(Mutex::new(Vec::new()));
    let committer = FailFirstAttempt {
        inner: FileSystemCommitter::new(),
        txn_ids: Arc::clone(&txn_ids),
    };
    let mut txn = declarative_append_with(&url, &engine, Box::new(committer))?;
    let stats_schema = txn.stats_schema()?;
    txn.add_files_ref(stage_add(
        &executor,
        &stats_schema,
        "a.parquet",
        10,
        Some(1),
    )?);

    let CommitResult::Retryable(retryable) = txn.commit_declarative(&engine, &executor)? else {
        return Err(KernelError::generic("Expected a retryable commit").into());
    };
    retryable
        .transaction
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();

    let attempts = txn_ids
        .lock()
        .map_err(|_| KernelError::generic("txn id record is poisoned"))?
        .clone();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0], attempts[1]);
    assert!(!attempts[0].is_empty());
    let written = commit_actions(&url, 1, "commitInfo")?;
    assert_eq!(written[0]["txnId"], attempts[1]);
    Ok(())
}

/// A change to the staging of a retried transaction. Each variant changes one part of the
/// retry fingerprint.
#[derive(Clone, Copy, Debug)]
enum RetryChange {
    /// A second staged add relation.
    AddedRelation,
    /// A staged remove relation.
    RemovedRelation,
    /// A staged deletion vector update.
    DvUpdate,
    /// A read predicate.
    Predicate,
    /// A relation of read files.
    ReadFiles,
    /// A whole-table read.
    WholeTable,
    /// An operation metric.
    OperationMetrics,
    /// A user domain metadata action.
    DomainMetadata,
    /// A system domain metadata action.
    SystemDomainMetadata,
    /// A user domain removal.
    DomainRemoval,
    /// A txn app version.
    TransactionVersion,
    /// A provided row-tracking high-water mark.
    RowTrackingHighWaterMark,
    /// The partition-value options of the reads.
    PartitionValueOptions,
}

impl RetryChange {
    /// The properties of the table that the test commits to. Only a table with row tracking
    /// writes a provided row-tracking high-water mark.
    fn table_properties(self) -> &'static [(&'static str, &'static str)] {
        match self {
            RetryChange::RowTrackingHighWaterMark => &[("delta.enableRowTracking", "true")],
            _ => &[],
        }
    }
}

/// Applies `change` to a retried transaction. Each change differs from the staging of the first
/// attempt in one part of the fingerprint.
fn apply_retry_change(
    mut txn: Transaction<UpdateTable, Declarative>,
    change: RetryChange,
    executor: &dyn ScopedPlanExecutor,
    stats_schema: &SchemaRef,
) -> Result<Transaction<UpdateTable, Declarative>> {
    match change {
        RetryChange::AddedRelation => {
            txn.add_files_ref(stage_add(executor, stats_schema, "b.parquet", 10, Some(1))?)
        }
        RetryChange::Predicate => txn.reads(Reads {
            predicate: Some(Arc::new(Predicate::TRUE)),
            files: Some(RelationRef::new("reads", FILE_ID_SCHEMA.clone())),
            ..Default::default()
        }),
        RetryChange::ReadFiles => txn.reads(Reads {
            files: Some(RelationRef::new("reads", FILE_ID_SCHEMA.clone())),
            ..Default::default()
        }),
        RetryChange::WholeTable => txn.reads(Reads {
            whole_table: true,
            ..Default::default()
        }),
        RetryChange::RemovedRelation => {
            txn.remove_files_ref(RelationRef::new("removes", FILE_ID_SCHEMA.clone()))
        }
        RetryChange::DvUpdate => txn.update_deletion_vectors_ref(
            RelationRef::new("new_dvs", FILE_ID_SCHEMA.clone()),
            RelationRef::new("files", scan_row_schema()),
        ),
        RetryChange::OperationMetrics => {
            txn = txn.with_operation_metrics([("numFiles", Some("2"))])
        }
        RetryChange::DomainMetadata => {
            txn = txn.with_domain_metadata("app.domain".to_string(), "{}".to_string())
        }
        RetryChange::SystemDomainMetadata => {
            // No public method stages a system domain, so the test sets the state directly.
            txn.state
                .system_domain_metadata_additions
                .push(DomainMetadata::new(
                    "delta.test".to_string(),
                    "{}".to_string(),
                ))
        }
        RetryChange::DomainRemoval => {
            txn = txn.with_domain_metadata_removed("app.removed".to_string())
        }
        RetryChange::TransactionVersion => txn = txn.with_transaction_id("app".to_string(), 1),
        RetryChange::RowTrackingHighWaterMark => {
            txn = txn.with_row_tracking_high_water_mark(200)?
        }
        RetryChange::PartitionValueOptions => txn.reads(Reads {
            partition_value_options: MapToStructOptions::default()
                .with_timestamp_timezone("America/Los_Angeles"),
            ..Default::default()
        }),
    }
    Ok(txn)
}

/// How the first attempt of a retry test ends. Both end in an IO error.
#[derive(Clone, Copy, Debug)]
enum FirstAttempt {
    /// The committer fails before it writes version 1.
    FailsBeforeTheWrite,
    /// The committer writes version 1, then fails.
    LandsThenFails,
}

impl FirstAttempt {
    /// A committer whose first declarative commit ends this way.
    fn committer(self) -> Box<dyn Committer> {
        match self {
            FirstAttempt::FailsBeforeTheWrite => Box::new(FailFirstAttempt {
                inner: FileSystemCommitter::new(),
                txn_ids: Arc::new(Mutex::new(Vec::new())),
            }),
            FirstAttempt::LandsThenFails => Box::new(ConflictCommitter::new(true, false)),
        }
    }
}

/// Stages one add on the table at `url` and commits it once, with the committer of
/// `first_attempt`. Returns the transaction of the `Retryable` result and the table's stats
/// schema.
fn retryable_append(
    url: &Url,
    engine: &dyn Engine,
    executor: &dyn ScopedPlanExecutor,
    first_attempt: FirstAttempt,
) -> Result<(Transaction<UpdateTable, Declarative>, SchemaRef)> {
    let mut txn = declarative_append_with(url, engine, first_attempt.committer())?;
    let stats_schema = txn.stats_schema()?;
    txn.add_files_ref(stage_add(
        executor,
        &stats_schema,
        "a.parquet",
        10,
        Some(1),
    )?);
    let CommitResult::Retryable(retryable) = txn.commit_declarative(engine, executor)? else {
        return Err(KernelError::generic("Expected a retryable commit").into());
    };
    Ok((retryable.transaction, stats_schema))
}

#[rstest]
fn retry_with_changed_staging_fails_before_any_write(
    #[values(FirstAttempt::FailsBeforeTheWrite, FirstAttempt::LandsThenFails)]
    first_attempt: FirstAttempt,
    #[values(
        RetryChange::AddedRelation,
        RetryChange::RemovedRelation,
        RetryChange::DvUpdate,
        RetryChange::Predicate,
        RetryChange::ReadFiles,
        RetryChange::WholeTable,
        RetryChange::OperationMetrics,
        RetryChange::DomainMetadata,
        RetryChange::SystemDomainMetadata,
        RetryChange::DomainRemoval,
        RetryChange::TransactionVersion,
        RetryChange::RowTrackingHighWaterMark,
        RetryChange::PartitionValueOptions
    )]
    change: RetryChange,
) -> Result<()> {
    let (url, _dir) = create_test_table(change.table_properties())?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let (txn, stats_schema) = retryable_append(&url, &engine, &executor, first_attempt)?;

    let changed = apply_retry_change(txn, change, &executor, &stats_schema)?;
    let result = changed.commit_declarative(&engine, &executor);
    assert!(
        matches!(
            &result,
            Err(crate::Error::Kernel(KernelError::InvalidTransactionState(
                _
            )))
        ),
        "Expected InvalidTransactionState, got {result:?}"
    );
    match first_attempt {
        FirstAttempt::FailsBeforeTheWrite => assert_no_version_written(&url, 1),
        FirstAttempt::LandsThenFails => {
            assert_eq!(commit_actions(&url, 1, "add")?.len(), 1);
            assert_no_version_written(&url, 2)
        }
    }
}

#[rstest]
fn retry_with_default_reads_after_no_reads_call_commits(
    #[values(FirstAttempt::FailsBeforeTheWrite, FirstAttempt::LandsThenFails)]
    first_attempt: FirstAttempt,
) -> Result<()> {
    let (url, _dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let (mut txn, _) = retryable_append(&url, &engine, &executor, first_attempt)?;

    txn.reads(Reads::default());
    let committed = txn
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();
    assert_eq!(committed.commit_version(), 1);
    assert_eq!(commit_actions(&url, 1, "add")?.len(), 1);
    assert_no_version_written(&url, 2)
}

/// Delegates every method except `get_winning_commits`, which keeps the default
/// `Unsupported`.
struct WithoutDiscovery {
    inner: FileSystemCommitter,
}

impl Committer for WithoutDiscovery {
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        self.inner.commit(engine, actions, commit_metadata)
    }

    fn commit_declarative(
        &self,
        executor: &dyn ScopedPlanExecutor,
        actions: Box<dyn Iterator<Item = RelationRef> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        self.inner
            .commit_declarative(executor, actions, commit_metadata)
    }

    fn is_catalog_committer(&self) -> bool {
        false
    }

    fn publish(
        &self,
        _engine: &dyn Engine,
        _publish_metadata: PublishMetadata,
    ) -> KernelResult<()> {
        Ok(())
    }
}

/// Reports a conflict at version 2 for every declarative commit, and writes nothing.
struct ConflictAtVersionTwo {
    inner: FileSystemCommitter,
}

impl Committer for ConflictAtVersionTwo {
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        self.inner.commit(engine, actions, commit_metadata)
    }

    fn commit_declarative(
        &self,
        _executor: &dyn ScopedPlanExecutor,
        _actions: Box<dyn Iterator<Item = RelationRef> + '_>,
        _commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        Ok(CommitResponse::Conflict { version: 2 })
    }

    fn is_catalog_committer(&self) -> bool {
        false
    }

    fn publish(
        &self,
        _engine: &dyn Engine,
        _publish_metadata: PublishMetadata,
    ) -> KernelResult<()> {
        Ok(())
    }
}

/// Fails the first read of the commit file of version 1 with an IO error. Every other operation
/// runs on the inner executor.
struct FailFirstWinnerRead {
    inner: ScopedSyncPlanExecutor,
    failed: AtomicBool,
}

impl PlanExecutor for FailFirstWinnerRead {
    fn execute_op(&self, op: Operation) -> KernelResult<PlanResult> {
        if scans_version_one(&op, false) && self.failed.swap(false, Ordering::SeqCst) {
            return Err(KernelError::IOError(std::io::Error::other(
                "simulated IO error reading the winner facts",
            )));
        }
        self.inner.execute_op(op)
    }
}

impl ScopedPlanExecutor for FailFirstWinnerRead {
    fn execute_and_retain(&self, name: &str, plan: Plan) -> KernelResult<RelationRef> {
        self.inner.execute_and_retain(name, plan)
    }
}

/// Fails each scan of only the commit file of version 1 with an IO error. A scan of several
/// winners, and every other operation, runs on the inner executor.
struct FailLoneWinnerScan {
    inner: ScopedSyncPlanExecutor,
}

impl PlanExecutor for FailLoneWinnerScan {
    fn execute_op(&self, op: Operation) -> KernelResult<PlanResult> {
        if scans_version_one(&op, true) {
            return Err(KernelError::IOError(std::io::Error::other(
                "simulated IO error reading one winner",
            )));
        }
        self.inner.execute_op(op)
    }
}

impl ScopedPlanExecutor for FailLoneWinnerScan {
    fn execute_and_retain(&self, name: &str, plan: Plan) -> KernelResult<RelationRef> {
        self.inner.execute_and_retain(name, plan)
    }
}

/// Returns true when `op` scans the commit file of version 1. With `alone`, the scan must read no
/// other file.
fn scans_version_one(op: &Operation, alone: bool) -> bool {
    let Operation::QueryPlan(plan) = op else {
        return false;
    };
    plan.nodes.iter().any(|node| match &node.op {
        Operator::ScanJson(scan) => {
            (!alone || scan.files.len() == 1)
                && scan.files.iter().any(|file| {
                    file.meta
                        .location
                        .path()
                        .ends_with("00000000000000000001.json")
                })
        }
        _ => false,
    })
}

#[test]
fn conflict_lists_the_winners() -> Result<()> {
    let (url, _dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut txn = declarative_append(&url, &engine)?;
    let stats_schema = txn.stats_schema()?;
    txn.add_files_ref(stage_add(
        &executor,
        &stats_schema,
        "a.parquet",
        10,
        Some(1),
    )?);
    imperative_append(&url, &engine)?
        .commit(&engine)?
        .unwrap_committed();
    imperative_append(&url, &engine)?
        .commit(&engine)?
        .unwrap_committed();

    let CommitResult::Conflicted(conflicted) = txn.commit_declarative(&engine, &executor)? else {
        return Err(KernelError::generic("Expected a conflicted commit").into());
    };
    assert_eq!(conflicted.conflict_version(), 1);
    let versions: Vec<Version> = conflicted
        .winning_commits()
        .iter()
        .map(|winner| winner.version)
        .collect();
    assert_eq!(versions, vec![1, 2]);
    assert_no_version_written(&url, 3)
}

/// The first attempt writes version 1, then reports an IO error. The retry finds its own `txnId`
/// in winner 1, so it returns `Committed` with the metrics of its staging.
#[test]
fn landed_attempt_returns_committed_on_retry_with_one_commit() -> Result<()> {
    let (url, _dir) = create_test_table(&[])?;
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let (txn, _) = retryable_append(&url, &engine, &executor, FirstAttempt::LandsThenFails)?;
    let committed = txn
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();

    assert_eq!(committed.commit_version(), 1);
    assert!(committed.post_commit_snapshot().is_none());
    // Version 0 has no checkpoint, so version 1 is the only commit since the last checkpoint.
    assert_eq!(committed.post_commit_stats().commits_since_checkpoint, 1);
    assert_eq!(commit_actions(&url, 1, "add")?.len(), 1);
    // The landed attempt records the same success metrics as any other commit. Only the first
    // attempt records a failure.
    assert_eq!(
        commit_success_file_totals(&reporter),
        vec![(1, 0, 0, 10, 0)]
    );
    assert_eq!(
        commit_failure_reasons(&reporter),
        vec![CommitFailureReason::RetryableIo]
    );
    assert_no_version_written(&url, 2)
}

#[rstest]
#[case::no_action(&[])]
#[case::two_commit_infos(&[
    r#"{"commitInfo":{"timestamp":1,"operation":"WRITE"}}"#,
    r#"{"commitInfo":{"timestamp":1,"operation":"WRITE"}}"#,
])]
#[case::object_txn_id(&[r#"{"commitInfo":{"timestamp":1,"txnId":{"id":"a"}}}"#])]
#[case::mistyped_metadata(&[
    r#"{"commitInfo":{"timestamp":1,"operation":"WRITE"}}"#,
    r#"{"metaData":"not an object"}"#,
])]
fn landed_attempt_returns_committed_before_a_later_winner_is_checked(
    #[case] later_winner: &[&str],
) -> Result<()> {
    let (url, _dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let (txn, _) = retryable_append(&url, &engine, &executor, FirstAttempt::LandsThenFails)?;
    // A later winner at version 2 fails the winner checks.
    write_commit(&url, 2, later_winner)?;
    let committed = txn
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();

    assert_eq!(committed.commit_version(), 1);
    assert_eq!(commit_actions(&url, 1, "add")?.len(), 1);
    assert_no_version_written(&url, 3)
}

#[test]
fn winner_listing_io_error_is_retryable_and_the_retry_conflicts() -> Result<()> {
    let (url, _dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut txn =
        declarative_append_with(&url, &engine, Box::new(ConflictCommitter::new(false, true)))?;
    let stats_schema = txn.stats_schema()?;
    txn.add_files_ref(stage_add(
        &executor,
        &stats_schema,
        "a.parquet",
        10,
        Some(1),
    )?);
    imperative_append(&url, &engine)?
        .commit(&engine)?
        .unwrap_committed();

    let CommitResult::Retryable(retryable) = txn.commit_declarative(&engine, &executor)? else {
        return Err(KernelError::generic("Expected a retryable commit").into());
    };
    let CommitResult::Conflicted(conflicted) = retryable
        .transaction
        .commit_declarative(&engine, &executor)?
    else {
        return Err(KernelError::generic("Expected a conflicted commit").into());
    };
    assert_eq!(conflicted.conflict_version(), 1);
    assert_eq!(conflicted.winning_commits().len(), 1);
    assert_no_version_written(&url, 2)
}

#[test]
fn winner_facts_io_error_is_retryable_and_the_retry_conflicts() -> Result<()> {
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let (url, _dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = FailFirstWinnerRead {
        inner: SyncPlanExecutor::default().get_scoped(),
        failed: AtomicBool::new(true),
    };
    let mut txn = declarative_append(&url, &engine)?;
    let stats_schema = txn.stats_schema()?;
    txn.add_files_ref(stage_add(
        &executor,
        &stats_schema,
        "a.parquet",
        10,
        Some(1),
    )?);
    imperative_append(&url, &engine)?
        .commit(&engine)?
        .unwrap_committed();

    let CommitResult::Retryable(retryable) = txn.commit_declarative(&engine, &executor)? else {
        return Err(KernelError::generic("Expected a retryable commit").into());
    };
    let CommitResult::Conflicted(conflicted) = retryable
        .transaction
        .commit_declarative(&engine, &executor)?
    else {
        return Err(KernelError::generic("Expected a conflicted commit").into());
    };
    assert_eq!(conflicted.conflict_version(), 1);
    assert_eq!(conflicted.winning_commits().len(), 1);
    assert_eq!(
        commit_failure_reasons(&reporter),
        vec![
            CommitFailureReason::RetryableIo,
            CommitFailureReason::Conflict
        ]
    );
    assert_no_version_written(&url, 2)
}

#[test]
fn io_error_in_the_winner_by_winner_search_is_retryable() -> Result<()> {
    let (url, _dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = FailLoneWinnerScan {
        inner: SyncPlanExecutor::default().get_scoped(),
    };
    let mut txn = declarative_append(&url, &engine)?;
    let stats_schema = txn.stats_schema()?;
    txn.add_files_ref(stage_add(
        &executor,
        &stats_schema,
        "a.parquet",
        10,
        Some(1),
    )?);
    imperative_append(&url, &engine)?
        .commit(&engine)?
        .unwrap_committed();
    // The winner at version 2 fails the scan of all winners, so the search runs winner by winner.
    write_commit(
        &url,
        2,
        &[r#"{"commitInfo":{"timestamp":1,"txnId":{"id":"a"}}}"#],
    )?;

    let CommitResult::Retryable(_) = txn.commit_declarative(&engine, &executor)? else {
        return Err(KernelError::generic("Expected a retryable commit").into());
    };
    assert_no_version_written(&url, 3)
}

#[test]
fn conflicted_commit_records_the_conflict_failure_reason() -> Result<()> {
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let (url, _dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut txn = declarative_append(&url, &engine)?;
    let stats_schema = txn.stats_schema()?;
    txn.add_files_ref(stage_add(
        &executor,
        &stats_schema,
        "a.parquet",
        10,
        Some(1),
    )?);
    imperative_append(&url, &engine)?
        .commit(&engine)?
        .unwrap_committed();

    assert!(matches!(
        txn.commit_declarative(&engine, &executor)?,
        CommitResult::Conflicted(_)
    ));
    assert_eq!(
        commit_failure_reasons(&reporter),
        vec![CommitFailureReason::Conflict]
    );
    Ok(())
}

#[test]
fn conflict_with_unreadable_facts_records_the_error_failure_reason() -> Result<()> {
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let (url, _dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut txn = declarative_append(&url, &engine)?;
    let stats_schema = txn.stats_schema()?;
    txn.add_files_ref(stage_add(
        &executor,
        &stats_schema,
        "a.parquet",
        10,
        Some(1),
    )?);
    // A winner tag that is not `true` or `false` makes the conflict facts unreadable.
    let winner = json!({"commitInfo": {"operation": "WRITE", "tags": {"noRowsCopied": "yes"}}});
    block_on(add_commit(
        url.as_str(),
        &LocalFileSystem::new(),
        1,
        winner.to_string(),
    ))
    .unwrap();

    assert!(txn.commit_declarative(&engine, &executor).is_err());
    assert_eq!(
        commit_failure_reasons(&reporter),
        vec![CommitFailureReason::Error]
    );
    Ok(())
}

#[test]
fn winner_listing_io_error_records_the_retryable_io_failure_reason() -> Result<()> {
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let (url, _dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut txn =
        declarative_append_with(&url, &engine, Box::new(ConflictCommitter::new(false, true)))?;
    let stats_schema = txn.stats_schema()?;
    txn.add_files_ref(stage_add(
        &executor,
        &stats_schema,
        "a.parquet",
        10,
        Some(1),
    )?);
    imperative_append(&url, &engine)?
        .commit(&engine)?
        .unwrap_committed();

    assert!(matches!(
        txn.commit_declarative(&engine, &executor)?,
        CommitResult::Retryable(_)
    ));
    assert_eq!(
        commit_failure_reasons(&reporter),
        vec![CommitFailureReason::RetryableIo]
    );
    Ok(())
}

#[test]
fn committer_without_winner_discovery_fails_the_conflicting_commit() -> Result<()> {
    let (url, _dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut txn = declarative_append_with(
        &url,
        &engine,
        Box::new(WithoutDiscovery {
            inner: FileSystemCommitter::new(),
        }),
    )?;
    let stats_schema = txn.stats_schema()?;
    txn.add_files_ref(stage_add(
        &executor,
        &stats_schema,
        "a.parquet",
        10,
        Some(1),
    )?);
    imperative_append(&url, &engine)?
        .commit(&engine)?
        .unwrap_committed();

    let result = txn.commit_declarative(&engine, &executor);
    assert!(
        matches!(
            &result,
            Err(crate::Error::Kernel(KernelError::Unsupported(msg)))
                if msg.contains("winning commit")
        ),
        "Expected Unsupported, got {result:?}"
    );
    assert_no_version_written(&url, 2)
}

#[test]
fn committer_reporting_a_conflict_at_another_version_fails_before_discovery() -> Result<()> {
    let (url, _dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut txn = declarative_append_with(
        &url,
        &engine,
        Box::new(ConflictAtVersionTwo {
            inner: FileSystemCommitter::new(),
        }),
    )?;
    let stats_schema = txn.stats_schema()?;
    txn.add_files_ref(stage_add(
        &executor,
        &stats_schema,
        "a.parquet",
        10,
        Some(1),
    )?);

    let Err(err) = txn.commit_declarative(&engine, &executor) else {
        return Err(KernelError::generic("Expected the conflict to fail").into());
    };
    assert!(
        matches!(&err, crate::Error::Kernel(KernelError::InternalError(_))),
        "{err:?}"
    );
    assert!(
        err.to_string().contains("attempted version 1"),
        "Expected the attempted version, got {err}"
    );
    assert_no_version_written(&url, 1)
}

#[rstest]
#[case::no_action(&[], "read no action", |e: &KernelError| matches!(e, KernelError::Generic(_)))]
#[case::two_commit_infos(
    &[
        r#"{"commitInfo":{"timestamp":1,"operation":"WRITE"}}"#,
        r#"{"commitInfo":{"timestamp":1,"operation":"WRITE"}}"#,
    ],
    "more than one `commitInfo`",
    |e: &KernelError| matches!(e, KernelError::Generic(_))
)]
#[case::object_txn_id(
    &[r#"{"commitInfo":{"timestamp":1,"operation":"WRITE","txnId":{"id":"a"}}}"#],
    "expected string",
    |e: &KernelError| matches!(e, KernelError::Arrow(_))
)]
fn winner_that_cannot_be_checked_fails_the_conflicting_commit(
    #[case] winner_actions: &[&str],
    #[case] expected_message: &str,
    #[case] is_expected_kind: fn(&KernelError) -> bool,
) -> Result<()> {
    let (url, _dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut txn = declarative_append(&url, &engine)?;
    let stats_schema = txn.stats_schema()?;
    txn.add_files_ref(stage_add(
        &executor,
        &stats_schema,
        "a.parquet",
        10,
        Some(1),
    )?);
    write_commit(&url, 1, winner_actions)?;

    let Err(err) = txn.commit_declarative(&engine, &executor) else {
        return Err(KernelError::generic("Expected the conflict to fail").into());
    };
    assert!(
        matches!(&err, crate::Error::Kernel(error) if is_expected_kind(error)),
        "{err:?}"
    );
    assert!(err.to_string().contains(expected_message), "{err}");
    assert_no_version_written(&url, 2)
}

#[test]
fn winner_with_only_file_actions_conflicts() -> Result<()> {
    let (url, _dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut txn = declarative_append(&url, &engine)?;
    let stats_schema = txn.stats_schema()?;
    txn.add_files_ref(stage_add(
        &executor,
        &stats_schema,
        "a.parquet",
        10,
        Some(1),
    )?);
    let add = r#"{"add":{"path":"b.parquet","partitionValues":{},"size":10,"modificationTime":1,"dataChange":true}}"#;
    write_commit(&url, 1, &[add])?;

    let CommitResult::Conflicted(conflicted) = txn.commit_declarative(&engine, &executor)? else {
        return Err(KernelError::generic("Expected a conflicted commit").into());
    };
    assert_eq!(conflicted.conflict_version(), 1);
    assert_no_version_written(&url, 2)
}

#[rstest]
fn staged_input_without_commit_support_fails_before_any_write(
    #[values(Unsupported::DvUpdate, Unsupported::CommitInfo)] input: Unsupported,
) -> Result<()> {
    let (url, _dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut txn = declarative_append(&url, &engine)?;
    let stats_schema = txn.stats_schema()?;
    txn.add_files_ref(stage_add(
        &executor,
        &stats_schema,
        "a.parquet",
        10,
        Some(1),
    )?);
    match input {
        Unsupported::DvUpdate => txn.update_deletion_vectors_ref(
            RelationRef::new("dvs", scan_row_schema()),
            RelationRef::new("files", scan_row_schema()),
        ),
        Unsupported::CommitInfo => {
            let schema = schema_ref! { nullable "engineInfo": STRING };
            let info = create_row(&engine, schema.clone(), "connector")?;
            txn.state.engine_commit_info = Some((info, schema));
        }
    }

    let result = txn.commit_declarative(&engine, &executor);
    assert!(
        matches!(
            &result,
            Err(crate::Error::Kernel(KernelError::Unsupported(_)))
        ),
        "Expected Unsupported, got {result:?}"
    );
    assert_no_version_written(&url, 1)
}

/// The inputs that `commit_declarative` rejects before it writes.
#[derive(Clone, Copy, Debug)]
enum Unsupported {
    DvUpdate,
    CommitInfo,
}

#[test]
fn row_tracking_assigns_disjoint_row_ids_and_the_high_water_mark() -> Result<()> {
    let (url, _dir) = create_test_table(&[("delta.enableRowTracking", "true")])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut txn = declarative_append(&url, &engine)?;
    let stats_schema = txn.stats_schema()?;
    txn.add_files_ref(stage_add(
        &executor,
        &stats_schema,
        "a.parquet",
        10,
        Some(2),
    )?);
    txn.add_files_ref(stage_add(
        &executor,
        &stats_schema,
        "b.parquet",
        10,
        Some(3),
    )?);
    txn.commit_declarative(&engine, &executor)?
        .unwrap_committed();

    // The create-table high-water mark is -1, so the first row ID is 0. The two files hold
    // 2 and 3 rows, so their ranges are [0, 1] and [2, 4].
    let mut base_row_ids = Vec::new();
    for add in commit_actions(&url, 1, "add")? {
        assert_eq!(add["defaultRowCommitVersion"], 1);
        base_row_ids.push(
            add["baseRowId"]
                .as_i64()
                .ok_or_else(|| KernelError::generic("Add has no baseRowId"))?,
        );
    }
    base_row_ids.sort_unstable();
    assert_eq!(base_row_ids, vec![0, 2]);

    let domain = commit_actions(&url, 1, "domainMetadata")?
        .into_iter()
        .find(|domain| domain["domain"] == "delta.rowTracking")
        .ok_or_else(|| KernelError::generic("Commit has no row tracking domain"))?;
    let configuration: Value = serde_json::from_str(
        domain["configuration"]
            .as_str()
            .ok_or_else(|| KernelError::generic("Domain has no configuration"))?,
    )
    .map_err(|e| KernelError::generic(e.to_string()))?;
    assert_eq!(configuration["rowIdHighWaterMark"], 4);
    Ok(())
}

#[test]
fn null_num_records_on_row_tracking_table_fails_before_any_write() -> Result<()> {
    let (url, _dir) = create_test_table(&[("delta.enableRowTracking", "true")])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut txn = declarative_append(&url, &engine)?;
    let stats_schema = txn.stats_schema()?;
    txn.add_files_ref(stage_add(&executor, &stats_schema, "a.parquet", 10, None)?);

    let result = txn.commit_declarative(&engine, &executor);
    assert!(
        matches!(
            &result,
            Err(crate::Error::Kernel(KernelError::InvalidTransactionState(
                _
            )))
        ),
        "Expected InvalidTransactionState, got {result:?}"
    );
    assert_no_version_written(&url, 1)
}

/// A table partitioned by `letter`, with column mapping in name mode and row tracking. `properties`
/// are added to the table.
fn create_partitioned_table(properties: &[(&str, &str)]) -> Result<(Url, TempDir)> {
    let properties: Vec<(&str, &str)> = [
        ("delta.columnMapping.mode", "name"),
        ("delta.enableRowTracking", "true"),
    ]
    .into_iter()
    .chain(properties.iter().copied())
    .collect();
    create_test_table_with(
        schema_ref! { nullable "id": LONG, nullable "letter": STRING },
        DataLayout::partitioned(["letter"]),
        &properties,
    )
}

/// Replaces each `partitionValues` map with its values. The physical names of the partition
/// column differ between tables, so the keys are not compared.
fn without_partition_keys(actions: Vec<Value>) -> Vec<Value> {
    actions
        .into_iter()
        .map(|mut action| {
            if let Some(values) = action["partitionValues"].as_object() {
                let values: Vec<Value> = values.values().cloned().collect();
                action["partitionValues"] = Value::Array(values);
            }
            action
        })
        .collect()
}

/// Stages an add of `path` in the partition `letter = value`, with a `numRecords` of one.
fn stage_partitioned_add<M: ExecutionMode>(
    txn: &Transaction<UpdateTable, M>,
    executor: &dyn ScopedPlanExecutor,
    path: &str,
    value: &str,
) -> KernelResult<RelationRef> {
    let stats_schema = txn.stats_schema()?;
    let physical = txn
        .state
        .effective_table_config
        .physical_partition_columns()
        .next()
        .ok_or_else(|| KernelError::generic("The table has no partition column"))?;
    let stats = stats_values(&stats_schema, 1);
    stage_add_row(
        executor,
        path,
        &[(physical.as_str(), value)],
        &stats_schema,
        stats,
        10,
    )
}

#[test]
fn partitioned_row_tracked_append_writes_the_actions_of_the_imperative_append() -> Result<()> {
    let (declarative_url, _declarative_dir) = create_partitioned_table(&[])?;
    let (imperative_url, _imperative_dir) = create_partitioned_table(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();

    let mut declarative = declarative_append(&declarative_url, &engine)?;
    let add = stage_partitioned_add(&declarative, &executor, "letter=a/part-0.parquet", "a")?;
    declarative.add_files_ref(add.clone());
    declarative
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();

    // Each table has its own physical partition column name, so each path stages its own add.
    let mut imperative = imperative_append(&imperative_url, &engine)?;
    let imperative_add =
        stage_partitioned_add(&imperative, &executor, "letter=a/part-0.parquet", "a")?;
    for batch in relation_batches(&executor, &imperative_add)? {
        imperative.add_files(batch);
    }
    imperative.commit(&engine)?.unwrap_committed();

    assert_eq!(
        without_partition_keys(commit_actions(&declarative_url, 1, "add")?),
        without_partition_keys(commit_actions(&imperative_url, 1, "add")?)
    );
    Ok(())
}

#[test]
fn negative_file_size_fails_before_any_write() -> Result<()> {
    let (url, _dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut txn = declarative_append(&url, &engine)?;
    let stats_schema = txn.stats_schema()?;
    txn.add_files_ref(stage_add(
        &executor,
        &stats_schema,
        "a.parquet",
        -1,
        Some(1),
    )?);

    let result = txn.commit_declarative(&engine, &executor);
    assert!(
        matches!(
            &result,
            Err(crate::Error::Kernel(KernelError::InvalidTransactionState(
                _
            )))
        ),
        "Expected InvalidTransactionState, got {result:?}"
    );
    assert_no_version_written(&url, 1)
}

#[test]
fn stats_without_null_count_commit_to_an_unclustered_table() -> Result<()> {
    let (url, _dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    // No clustering check reads `nullCount`, so its absence does not fail the commit.
    let stats_schema = schema_ref! { nullable "numRecords": LONG };
    let add = stage_add_with_stats(&executor, "a.parquet", stats_schema, vec![Scalar::Long(1)])?;
    let mut txn = declarative_append(&url, &engine)?;
    txn.add_files_ref(add.clone());
    txn.commit_declarative(&engine, &executor)?
        .unwrap_committed();

    let mut expected = BTreeMap::new();
    expected.extend(imperative_stats_of(&executor, &add)?);
    assert_eq!(stats_by_path(commit_actions(&url, 1, "add")?), expected);
    Ok(())
}

/// Creates a table that requires `numRecords` on every add, as icebergCompatV2 does.
fn create_iceberg_table() -> Result<(Url, TempDir)> {
    create_test_table(&[
        ("delta.enableIcebergCompatV2", "true"),
        ("delta.columnMapping.mode", "name"),
    ])
}

#[test]
fn missing_num_records_fails_before_any_write_when_the_check_applies() -> Result<()> {
    let (url, _dir) = create_iceberg_table()?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut txn = declarative_append(&url, &engine)?;
    let stats_schema = schema_ref! { nullable "nullCount": LONG };
    txn.add_files_ref(stage_add_with_stats(
        &executor,
        "a.parquet",
        stats_schema,
        vec![Scalar::Long(0)],
    )?);

    let result = txn.commit_declarative(&engine, &executor);
    assert!(
        matches!(
            &result,
            Err(crate::Error::Kernel(KernelError::InvalidTransactionState(
                _
            )))
        ),
        "Expected InvalidTransactionState, got {result:?}"
    );
    assert_no_version_written(&url, 1)
}

#[test]
fn mistyped_num_records_fails_before_any_write() -> Result<()> {
    let (url, _dir) = create_iceberg_table()?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut txn = declarative_append(&url, &engine)?;
    let stats_schema = schema_ref! { nullable "numRecords": INTEGER };
    txn.add_files_ref(stage_add_with_stats(
        &executor,
        "a.parquet",
        stats_schema,
        vec![Scalar::Integer(1)],
    )?);

    let result = txn.commit_declarative(&engine, &executor);
    assert_result_error_with_message(result, "Unexpected input type at stats.numRecords");
    assert_no_version_written(&url, 1)
}

#[rstest]
#[case::predicate(Reads {
    predicate: Some(Arc::new(Predicate::TRUE)),
    ..Default::default()
})]
#[case::files(Reads {
    files: Some(RelationRef::new("reads", FILE_ID_SCHEMA.clone())),
    ..Default::default()
})]
#[case::whole_table(Reads { whole_table: true, ..Default::default() })]
fn blind_append_with_reads_fails_before_any_write(#[case] reads: Reads) -> Result<()> {
    let (url, _dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let snapshot: SnapshotRef = Snapshot::builder_for(url.clone()).build(&engine)?;
    let mut txn = snapshot
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .with_blind_append()
        .with_execution_mode::<Declarative>()
        .build(&engine, Box::new(FileSystemCommitter::new()))?;
    let stats_schema = txn.stats_schema()?;
    txn.add_files_ref(stage_add(
        &executor,
        &stats_schema,
        "a.parquet",
        10,
        Some(10),
    )?);
    txn.reads(reads);
    let result = txn.commit_declarative(&engine, &executor);
    assert!(
        matches!(
            &result,
            Err(crate::Error::Kernel(KernelError::InvalidTransactionState(
                _
            )))
        ),
        "Expected InvalidTransactionState, got {result:?}"
    );
    assert_no_version_written(&url, 1)
}

/// `expected_error` is the message of the `InvalidTransactionState` error. With `None`, the
/// commit lands.
#[rstest]
#[case::no_files(false, Some("A read predicate needs the files of its scan"))]
#[case::empty_files_relation(true, None)]
fn read_predicate_needs_the_files_of_its_scan(
    #[case] stage_files: bool,
    #[case] expected_error: Option<&str>,
) -> Result<()> {
    let (url, _dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let files = if stage_files {
        let no_files = PlanBuilder::values(FILE_ID_SCHEMA.clone(), Vec::new())?.build()?;
        Some(executor.execute_and_retain("reads", no_files)?)
    } else {
        None
    };
    let mut txn = declarative_append(&url, &engine)?;
    let stats_schema = txn.stats_schema()?;
    txn.add_files_ref(stage_add(
        &executor,
        &stats_schema,
        "a.parquet",
        10,
        Some(10),
    )?);
    txn.reads(Reads {
        predicate: Some(Arc::new(Predicate::TRUE)),
        files,
        ..Default::default()
    });

    let result = txn.commit_declarative(&engine, &executor);
    match expected_error {
        None => assert_eq!(result?.unwrap_committed().commit_version(), 1),
        Some(expected) => {
            assert!(
                matches!(
                    &result,
                    Err(crate::Error::Kernel(KernelError::InvalidTransactionState(message)))
                        if message.contains(expected)
                ),
                "Expected InvalidTransactionState, got {result:?}"
            );
            assert_no_version_written(&url, 1)?;
        }
    }
    Ok(())
}

/// Removes every live file of the table at `url` in one imperative commit.
fn remove_all_imperatively(url: &Url, engine: &SyncEngine) -> Result<()> {
    let snapshot: SnapshotRef = Snapshot::builder_for(url.clone()).build(engine)?;
    let scan = snapshot.scan_builder().build()?;
    let mut txn = imperative_append(url, engine)?;
    txn.ack_row_tracking_preservation();
    for metadata in scan.scan_metadata(engine)? {
        txn.remove_files(metadata?.scan_files);
    }
    txn.commit(engine)?.unwrap_committed();
    Ok(())
}

/// The remove actions of commit `version`, sorted by path, without `deletionTimestamp`. The
/// timestamp differs between two commits by design.
fn remove_actions_without_timestamp(url: &Url, version: u64) -> Result<Vec<Value>> {
    let mut removes = commit_actions(url, version, "remove")?;
    for remove in &mut removes {
        if let Value::Object(fields) = remove {
            fields.remove("deletionTimestamp");
        }
    }
    removes.sort_by_key(|remove| remove["path"].as_str().map(str::to_owned));
    Ok(removes)
}

#[test]
fn removes_write_the_actions_of_the_imperative_removes() -> Result<()> {
    let (declarative_url, _declarative_dir) = create_test_table(&[])?;
    let (imperative_url, _imperative_dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();

    let mut declarative = declarative_append(&declarative_url, &engine)?;
    let mut imperative = imperative_append(&imperative_url, &engine)?;
    let stats_schema = declarative.stats_schema()?;
    for path in ["a.parquet", "b.parquet"] {
        let add = stage_add(&executor, &stats_schema, path, 10, Some(1))?;
        declarative.add_files_ref(add.clone());
        for batch in relation_batches(&executor, &add)? {
            imperative.add_files(batch);
        }
    }
    declarative
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();
    imperative.commit(&engine)?.unwrap_committed();

    let mut removes = declarative_append(&declarative_url, &engine)?;
    stage_removes(&mut removes, &executor, &["a.parquet", "b.parquet"])?;
    removes
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();
    remove_all_imperatively(&imperative_url, &engine)?;

    let declarative_removes = remove_actions_without_timestamp(&declarative_url, 2)?;
    assert_eq!(declarative_removes.len(), 2);
    assert_eq!(
        declarative_removes,
        remove_actions_without_timestamp(&imperative_url, 2)?
    );
    Ok(())
}

/// Creates a test table with the given extra table properties.
type CreateTestTable = fn(&[(&str, &str)]) -> Result<(Url, TempDir)>;

#[rstest]
#[case::string_partition(create_partitioned_table, "letter=a/part-0.parquet", "a")]
#[case::timestamp_partition(
    create_timestamp_partitioned_table,
    "ts=20240101/part-0.parquet",
    "2024-01-01 00:00:00"
)]
fn partitioned_row_tracked_removes_write_the_actions_of_the_imperative_removes(
    #[case] create_partitioned: CreateTestTable,
    #[case] path: &str,
    #[case] partition_value: &str,
) -> Result<()> {
    let (declarative_url, _declarative_dir) = create_partitioned(&[])?;
    let (imperative_url, _imperative_dir) = create_partitioned(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    for url in [&declarative_url, &imperative_url] {
        let mut txn = declarative_append(url, &engine)?;
        let add = stage_partitioned_add(&txn, &executor, path, partition_value)?;
        txn.add_files_ref(add);
        txn.commit_declarative(&engine, &executor)?
            .unwrap_committed();
    }

    let mut declarative = declarative_append(&declarative_url, &engine)?;
    declarative.ack_row_tracking_preservation();
    stage_removes(&mut declarative, &executor, &[path])?;
    declarative
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();
    remove_all_imperatively(&imperative_url, &engine)?;

    assert_eq!(
        without_partition_keys(remove_actions_without_timestamp(&declarative_url, 2)?),
        without_partition_keys(remove_actions_without_timestamp(&imperative_url, 2)?)
    );
    Ok(())
}

#[test]
fn remove_of_a_file_removed_before_the_read_snapshot_fails_before_any_write() -> Result<()> {
    let (url, _dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut add = declarative_append(&url, &engine)?;
    let stats_schema = add.stats_schema()?;
    add.add_files_ref(stage_add(
        &executor,
        &stats_schema,
        "a.parquet",
        10,
        Some(1),
    )?);
    add.commit_declarative(&engine, &executor)?
        .unwrap_committed();
    remove_all_imperatively(&url, &engine)?;

    // The transaction is built on version 2, where `a.parquet` is gone.
    let mut remove = declarative_append(&url, &engine)?;
    stage_removes(&mut remove, &executor, &["a.parquet"])?;
    let CommitResult::Failed(failure) = remove.commit_declarative(&engine, &executor)? else {
        return Err(KernelError::generic("Expected a failed commit").into());
    };
    assert_eq!(
        failure,
        CommitFailure::FileGone {
            file_id: "a.parquet".to_string()
        }
    );
    assert_no_version_written(&url, 3)
}

#[rstest]
#[case::every_row_valid(10, None)]
#[case::negative_size_in_second_batch(-1, Some("RemoveFile for 'c.parquet' has negative size -1"))]
fn lookup_removes_are_checked_in_every_batch(
    #[case] c_size: i64,
    #[case] error: Option<&str>,
) -> Result<()> {
    let (url, _dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let txn = declarative_append(&url, &engine)?;
    let remove = |file_id: &str, size: i64| {
        lookup_row_values(&[
            ("file_id", file_id.into()),
            ("change", REMOVE_CHANGE.into()),
            ("path", file_id.into()),
            ("size", size.into()),
            ("live_adds", 1i64.into()),
        ])
    };
    let lookup = retain_lookup_relation(
        &executor,
        vec![
            vec![remove("a.parquet", 10)?, remove("b.parquet", 10)?],
            vec![remove("c.parquet", c_size)?],
        ],
    )?;
    assert_eq!(relation_batches(&executor, &lookup)?.len(), 2);

    let result = txn.validate_lookup_removes(&executor, &lookup);
    match error {
        None => result?,
        Some(message) => assert_result_error_with_message(result, message),
    }
    Ok(())
}

#[test]
fn two_live_adds_of_one_path_fail_before_any_write() -> Result<()> {
    let (url, _dir) = create_test_table(&[("delta.enableDeletionVectors", "true")])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    // Replay keys an add by its path and deletion vector, so two adds of one path with
    // different deletion vectors are both live. The table is corrupt.
    let plain = r#"{"add":{"path":"a.parquet","partitionValues":{},"size":10,"modificationTime":1,"dataChange":true}}"#;
    let with_dv = r#"{"add":{"path":"a.parquet","partitionValues":{},"size":10,"modificationTime":1,"dataChange":true,"deletionVector":{"storageType":"u","pathOrInlineDv":"vBn[lx{q8@P<9BNH/UT{","offset":1,"sizeInBytes":4,"cardinality":1}}}"#;
    let table_path = url
        .to_file_path()
        .map_err(|_| KernelError::generic("Table URL is not a file URL"))?;
    std::fs::write(
        table_path.join("_delta_log/00000000000000000001.json"),
        format!("{plain}\n{with_dv}\n"),
    )
    .map_err(KernelError::from)?;

    let mut remove = declarative_append(&url, &engine)?;
    stage_removes(&mut remove, &executor, &["a.parquet"])?;
    assert_result_error_with_message(
        remove.commit_declarative(&engine, &executor),
        "more than one live add",
    );
    assert_no_version_written(&url, 2)
}

#[test]
fn remove_on_append_only_table_fails_before_any_write() -> Result<()> {
    let (url, _dir) = create_test_table(&[("delta.appendOnly", "true")])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut remove = declarative_append(&url, &engine)?;
    stage_removes(&mut remove, &executor, &["a.parquet"])?;

    let result = remove.commit_declarative(&engine, &executor);
    assert!(
        matches!(
            &result,
            Err(crate::Error::Kernel(KernelError::InvalidTransactionState(
                _
            )))
        ),
        "Expected InvalidTransactionState, got {result:?}"
    );
    assert_no_version_written(&url, 1)
}

/// Writes commit `version` with one JSON action per entry of `actions`.
fn write_commit(url: &Url, version: u64, actions: &[&str]) -> Result<()> {
    let table_path = url
        .to_file_path()
        .map_err(|_| KernelError::generic("Table URL is not a file URL"))?;
    let commit = table_path.join(format!("_delta_log/{version:020}.json"));
    std::fs::write(commit, actions.join("\n")).map_err(KernelError::from)?;
    Ok(())
}

#[test]
fn remove_of_a_file_without_row_ids_fails_before_any_write() -> Result<()> {
    let (url, _dir) = create_test_table(&[("delta.enableRowTracking", "true")])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    // The live add has no `baseRowId` or `defaultRowCommitVersion`.
    let add = r#"{"add":{"path":"a.parquet","partitionValues":{},"size":10,"modificationTime":1,"dataChange":true,"stats":"{\"numRecords\":1}"}}"#;
    write_commit(&url, 1, &[add])?;

    let mut remove = declarative_append(&url, &engine)?;
    remove.ack_row_tracking_preservation();
    stage_removes(&mut remove, &executor, &["a.parquet"])?;
    assert_result_error_with_message(
        remove.commit_declarative(&engine, &executor),
        "missing required row-tracking field 'baseRowId'",
    );
    assert_no_version_written(&url, 2)
}

#[test]
fn remove_copies_the_row_tracking_fields_of_the_live_add() -> Result<()> {
    let (url, _dir) = create_test_table(&[("delta.enableRowTracking", "true")])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut add = declarative_append(&url, &engine)?;
    let stats_schema = add.stats_schema()?;
    add.add_files_ref(stage_add(
        &executor,
        &stats_schema,
        "a.parquet",
        10,
        Some(2),
    )?);
    add.commit_declarative(&engine, &executor)?
        .unwrap_committed();

    let mut remove = declarative_append(&url, &engine)?;
    remove.ack_row_tracking_preservation();
    stage_removes(&mut remove, &executor, &["a.parquet"])?;
    remove
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();

    let added = commit_actions(&url, 1, "add")?;
    let removed = commit_actions(&url, 2, "remove")?;
    assert_eq!(removed.len(), 1);
    assert_eq!(removed[0]["baseRowId"], added[0]["baseRowId"]);
    assert_eq!(
        removed[0]["defaultRowCommitVersion"],
        added[0]["defaultRowCommitVersion"]
    );
    Ok(())
}

#[test]
fn remove_takes_the_newest_add_of_a_re_added_path() -> Result<()> {
    let (url, _dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut add = declarative_append(&url, &engine)?;
    let stats_schema = add.stats_schema()?;
    add.add_files_ref(stage_add(
        &executor,
        &stats_schema,
        "a.parquet",
        10,
        Some(1),
    )?);
    add.commit_declarative(&engine, &executor)?
        .unwrap_committed();

    // Version 2 removes the first add of `a.parquet`.
    let mut removal = declarative_append(&url, &engine)?;
    stage_removes(&mut removal, &executor, &["a.parquet"])?;
    removal
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();

    // Version 3 adds the path again with a new size.
    let mut readd = declarative_append(&url, &engine)?;
    readd.add_files_ref(stage_add(
        &executor,
        &stats_schema,
        "a.parquet",
        20,
        Some(1),
    )?);
    readd
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();

    // Version 4 removes the live add, so its remove carries the new size.
    let mut remove = declarative_append(&url, &engine)?;
    stage_removes(&mut remove, &executor, &["a.parquet"])?;
    remove
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();

    let removed = commit_actions(&url, 4, "remove")?;
    assert_eq!(removed.len(), 1);
    assert_eq!(removed[0]["size"], 20);
    Ok(())
}

/// The failure reasons that the failed commit spans of `reporter` recorded.
fn commit_failure_reasons(reporter: &CapturingReporter) -> Vec<CommitFailureReason> {
    reporter
        .events()
        .into_iter()
        .filter_map(|event| match event {
            MetricEvent::TransactionCommitFailure(failure) => Some(failure.reason),
            _ => None,
        })
        .collect()
}

#[test]
fn file_gone_commit_records_the_file_gone_failure_reason() -> Result<()> {
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let (url, _dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut remove = declarative_append(&url, &engine)?;
    stage_removes(&mut remove, &executor, &["a.parquet"])?;

    assert!(matches!(
        remove.commit_declarative(&engine, &executor)?,
        CommitResult::Failed(CommitFailure::FileGone { .. })
    ));
    assert_eq!(
        commit_failure_reasons(&reporter),
        vec![CommitFailureReason::FileGone]
    );
    Ok(())
}

/// Stages one remove relation for each entry of `relations`. Each relation has its own ID, so the
/// executor keeps every relation.
fn stage_remove_relations(
    txn: &mut Transaction<UpdateTable, Declarative>,
    executor: &dyn ScopedPlanExecutor,
    relations: &[Vec<&str>],
) -> Result<()> {
    for (index, file_ids) in relations.iter().enumerate() {
        let rows = file_ids.iter().map(|id| vec![(*id).into()]).collect();
        let plan = PlanBuilder::values(FILE_ID_SCHEMA.clone(), rows)?.build()?;
        txn.remove_files_ref(executor.execute_and_retain(&format!("removes_{index}"), plan)?);
    }
    Ok(())
}

#[test]
fn removes_only_commit_writes_the_checksum_and_the_commit_metrics() -> Result<()> {
    let (url, _dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut add = declarative_append(&url, &engine)?;
    let stats_schema = add.stats_schema()?;
    add.add_files_ref(stage_add(
        &executor,
        &stats_schema,
        "a.parquet",
        10,
        Some(1),
    )?);
    add.add_files_ref(stage_add(
        &executor,
        &stats_schema,
        "b.parquet",
        25,
        Some(2),
    )?);
    add.commit_declarative(&engine, &executor)?
        .unwrap_committed();

    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let mut remove = declarative_append(&url, &engine)?;
    stage_removes(&mut remove, &executor, &["a.parquet"])?;
    let committed = remove
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();

    let stats = checksum_file_stats(&committed, &engine)?;
    assert_eq!(stats.num_files, 1);
    assert_eq!(stats.table_size_bytes, 25);

    let successes: Vec<_> = reporter
        .events()
        .into_iter()
        .filter_map(|event| match event {
            MetricEvent::TransactionCommitSuccess(success) => Some(success),
            _ => None,
        })
        .collect();
    let [success] = successes.as_slice() else {
        return Err(KernelError::generic("Expected one commit success event").into());
    };
    assert_eq!(success.commit_version, 2);
    assert_eq!(success.num_add_files, 0);
    assert_eq!(success.num_remove_files, 1);
    assert_eq!(success.remove_files_bytes, 10);

    let commit_timestamp = commit_actions(&url, 2, "commitInfo")?[0]["timestamp"].clone();
    let removes = commit_actions(&url, 2, "remove")?;
    assert_eq!(removes.len(), 1);
    assert_eq!(removes[0]["deletionTimestamp"], commit_timestamp);
    Ok(())
}

#[test]
fn file_gone_reports_the_least_missing_file_across_relations() -> Result<()> {
    let (url, _dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut remove = declarative_append(&url, &engine)?;
    stage_remove_relations(
        &mut remove,
        &executor,
        &[vec!["c.parquet", "b.parquet"], vec!["a.parquet"]],
    )?;

    let CommitResult::Failed(failure) = remove.commit_declarative(&engine, &executor)? else {
        return Err(KernelError::generic("Expected a failed commit").into());
    };
    assert_eq!(
        failure,
        CommitFailure::FileGone {
            file_id: "a.parquet".to_string()
        }
    );
    assert_no_version_written(&url, 1)
}

#[test]
fn remove_of_a_file_without_row_ids_in_a_later_relation_fails_before_any_write() -> Result<()> {
    let (url, _dir) = create_test_table(&[("delta.enableRowTracking", "true")])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let with_row_ids = r#"{"add":{"path":"good.parquet","partitionValues":{},"size":10,"modificationTime":1,"dataChange":true,"stats":"{\"numRecords\":1}","baseRowId":0,"defaultRowCommitVersion":1}}"#;
    // The live add of `bad.parquet` has no `baseRowId` or `defaultRowCommitVersion`.
    let without_row_ids = r#"{"add":{"path":"bad.parquet","partitionValues":{},"size":10,"modificationTime":1,"dataChange":true,"stats":"{\"numRecords\":1}"}}"#;
    write_commit(&url, 1, &[with_row_ids, without_row_ids])?;

    let mut remove = declarative_append(&url, &engine)?;
    remove.ack_row_tracking_preservation();
    stage_remove_relations(
        &mut remove,
        &executor,
        &[vec!["good.parquet"], vec!["bad.parquet"]],
    )?;
    assert_result_error_with_message(
        remove.commit_declarative(&engine, &executor),
        "missing required row-tracking field 'baseRowId'",
    );
    assert_no_version_written(&url, 2)
}

/// A table partitioned by `ts`, a TIMESTAMP column, with column mapping in name mode and row
/// tracking. `properties` are added to the table.
fn create_timestamp_partitioned_table(properties: &[(&str, &str)]) -> Result<(Url, TempDir)> {
    let properties: Vec<(&str, &str)> = [
        ("delta.columnMapping.mode", "name"),
        ("delta.enableRowTracking", "true"),
    ]
    .into_iter()
    .chain(properties.iter().copied())
    .collect();
    create_test_table_with(
        schema_ref! { nullable "id": LONG, nullable "ts": TIMESTAMP },
        DataLayout::partitioned(["ts"]),
        &properties,
    )
}

// === Deletion vector updates ===

/// A table with deletion vectors and one file `a.parquet` of `num_records` rows, committed at
/// version 1.
fn dv_table_with_a_file(num_records: Option<i64>) -> Result<(Url, TempDir)> {
    let (url, dir) = create_test_table(&[("delta.enableDeletionVectors", "true")])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut add = declarative_append(&url, &engine)?;
    let stats_schema = add.stats_schema()?;
    add.add_files_ref(stage_add(
        &executor,
        &stats_schema,
        "a.parquet",
        10,
        num_records,
    )?);
    add.commit_declarative(&engine, &executor)?
        .unwrap_committed();
    Ok((url, dir))
}

/// The JSON of an add action of `path`, with the stats text `stats`.
fn add_action_json(path: &str, stats: &str) -> Result<String> {
    let stats = serde_json::to_string(stats).map_err(|e| KernelError::generic(e.to_string()))?;
    Ok(format!(
        r#"{{"add":{{"path":"{path}","partitionValues":{{}},"size":10,"modificationTime":1,"dataChange":true,"stats":{stats}}}}}"#
    ))
}

#[rstest]
#[case::least_file_malformed("a.parquet")]
#[case::greatest_file_malformed("b.parquet")]
fn dv_update_of_a_file_with_malformed_stats_fails_and_names_that_file(
    #[case] malformed: &str,
) -> Result<()> {
    let (url, _dir) = create_test_table(&[("delta.enableDeletionVectors", "true")])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut adds = Vec::new();
    for path in ["a.parquet", "b.parquet"] {
        let stats = if path == malformed {
            r#"{"numRecords":10"#
        } else {
            r#"{"numRecords":10}"#
        };
        adds.push(add_action_json(path, stats)?);
    }
    let add_refs: Vec<&str> = adds.iter().map(String::as_str).collect();
    write_commit(&url, 1, &add_refs)?;
    let snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
    let files = stage_scan_rows(&executor, &engine, &snapshot)?;

    // The lookup holds both files in one batch, so their stats are parsed together.
    let mut txn = declarative_append(&url, &engine)?;
    let dv = dv_descriptor("ab^-aqEH.-t@S}K{vb[*k^", 1)?;
    for path in ["a.parquet", "b.parquet"] {
        txn.update_deletion_vectors_ref(stage_new_dv(&executor, path, &dv)?, files.clone());
    }
    assert_result_error_with_message(
        txn.commit_declarative(&engine, &executor),
        &format!("no non-negative stats.numRecords for file {malformed}"),
    );
    assert_no_version_written(&url, 2)?;

    // The file with valid stats commits alone.
    let valid = if malformed == "a.parquet" {
        "b.parquet"
    } else {
        "a.parquet"
    };
    let mut txn = declarative_append(&url, &engine)?;
    txn.update_deletion_vectors_ref(stage_new_dv(&executor, valid, &dv)?, files);
    let committed = txn
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();
    assert_eq!(committed.commit_version(), 2);
    Ok(())
}

#[rstest]
#[case::every_row_valid(r#"{"numRecords":10}"#, None)]
#[case::missing_num_records_in_second_batch("{}", Some("c.parquet"))]
fn lookup_dv_updates_are_checked_in_every_batch(
    #[case] c_stats: &str,
    #[case] failing_file: Option<&str>,
) -> Result<()> {
    let executor = SyncPlanExecutor::default().get_scoped();
    let new_dv = Scalar::from(dv_descriptor("ab^-aqEH.-t@S}K{vb[*k^", 1)?);
    let dv_update = |file_id: &str, stats: &str| {
        lookup_row_values(&[
            ("file_id", file_id.into()),
            ("change", DV_UPDATE_CHANGE.into()),
            ("new_deletion_vector", new_dv.clone()),
            ("path", file_id.into()),
            ("stats", stats.into()),
            ("live_adds", 1i64.into()),
        ])
    };
    let valid_stats = r#"{"numRecords":10}"#;
    let lookup = retain_lookup_relation(
        &executor,
        vec![
            vec![
                dv_update("a.parquet", valid_stats)?,
                dv_update("b.parquet", valid_stats)?,
            ],
            vec![dv_update("c.parquet", c_stats)?],
        ],
    )?;
    assert_eq!(relation_batches(&executor, &lookup)?.len(), 2);

    let result = check_dv_update_rows(&executor, &lookup, RowTrackingEnablement::Disabled);
    match failing_file {
        None => result?,
        Some(file) => assert_result_error_with_message(
            result,
            &format!("no non-negative stats.numRecords for file {file}"),
        ),
    }
    Ok(())
}

#[test]
fn dv_update_on_a_table_without_deletion_vectors_fails_before_any_write() -> Result<()> {
    let (url, _dir) = create_test_table(&[])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut add = declarative_append(&url, &engine)?;
    let stats_schema = add.stats_schema()?;
    add.add_files_ref(stage_add(
        &executor,
        &stats_schema,
        "a.parquet",
        10,
        Some(10),
    )?);
    add.commit_declarative(&engine, &executor)?
        .unwrap_committed();
    let snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
    let files = stage_scan_rows(&executor, &engine, &snapshot)?;

    let mut txn = declarative_append(&url, &engine)?;
    let dv = dv_descriptor("ab^-aqEH.-t@S}K{vb[*k^", 1)?;
    txn.update_deletion_vectors_ref(stage_new_dv(&executor, "a.parquet", &dv)?, files);
    let result = txn.commit_declarative(&engine, &executor);
    assert!(
        matches!(
            &result,
            Err(crate::Error::Kernel(KernelError::Unsupported(msg)))
                if msg.contains("delta.enableDeletionVectors")
        ),
        "Expected Unsupported, got {result:?}"
    );
    assert_no_version_written(&url, 2)
}

#[rstest]
#[case::without_num_records(false, "{}", "numRecords")]
#[case::negative_num_records(false, r#"{"numRecords":-1}"#, "numRecords")]
#[case::stats_json_array(false, "[10]", "numRecords")]
#[case::stats_not_json(false, "not json", "numRecords")]
#[case::fractional_num_records(false, r#"{"numRecords":5.7}"#, "no non-negative stats.numRecords")]
#[case::integral_float_num_records(
    false,
    r#"{"numRecords":10.0}"#,
    "no non-negative stats.numRecords"
)]
#[case::string_num_records(false, r#"{"numRecords":"10"}"#, "no non-negative stats.numRecords")]
#[case::without_row_ids(
    true,
    r#"{"numRecords":10}"#,
    "missing required row-tracking field 'baseRowId'"
)]
fn dv_update_of_an_invalid_live_add_fails_before_any_write(
    #[case] row_tracking: bool,
    #[case] stats: &str,
    #[case] message: &str,
) -> Result<()> {
    let mut properties = vec![("delta.enableDeletionVectors", "true")];
    if row_tracking {
        properties.push(("delta.enableRowTracking", "true"));
    }
    let (url, _dir) = create_test_table(&properties)?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    // The live add has no `baseRowId` or `defaultRowCommitVersion`, which only row tracking needs.
    let add = add_action_json("a.parquet", stats)?;
    write_commit(&url, 1, &[add.as_str()])?;
    let snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
    let files = stage_scan_rows(&executor, &engine, &snapshot)?;

    let mut txn = declarative_append(&url, &engine)?;
    txn.ack_row_tracking_preservation();
    let dv = dv_descriptor("ab^-aqEH.-t@S}K{vb[*k^", 1)?;
    txn.update_deletion_vectors_ref(stage_new_dv(&executor, "a.parquet", &dv)?, files);
    let Err(error) = txn.commit_declarative(&engine, &executor) else {
        return Err(KernelError::generic("Expected the commit to fail").into());
    };
    // A missing row ID is `MissingData`. The `numRecords` cases are `InvalidTransactionState`.
    let is_expected_variant = match &error {
        crate::Error::Kernel(KernelError::MissingData(_)) => row_tracking,
        crate::Error::Kernel(KernelError::InvalidTransactionState(_)) => !row_tracking,
        _ => false,
    };
    assert!(is_expected_variant, "Unexpected error variant: {error}");
    let error = error.to_string();
    assert!(
        error.contains("a.parquet") && error.contains(message),
        "Unexpected error: {error}"
    );
    assert_no_version_written(&url, 2)
}

#[test]
fn dv_update_with_the_current_deletion_vector_fails_before_any_write() -> Result<()> {
    let (url, _dir) = create_test_table(&[("delta.enableDeletionVectors", "true")])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    // `a.parquet` has the deletion vector that the update stages again.
    let add = r#"{"add":{"path":"a.parquet","partitionValues":{},"size":10,"modificationTime":1,"dataChange":true,"stats":"{\"numRecords\":10}","deletionVector":{"storageType":"i","pathOrInlineDv":"ab^-aqEH.-t@S}K{vb[*k^","sizeInBytes":10,"cardinality":1}}}"#;
    write_commit(&url, 1, &[add])?;
    let snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
    let files = stage_scan_rows(&executor, &engine, &snapshot)?;

    let mut txn = declarative_append(&url, &engine)?;
    let dv = dv_descriptor("ab^-aqEH.-t@S}K{vb[*k^", 1)?;
    txn.update_deletion_vectors_ref(stage_new_dv(&executor, "a.parquet", &dv)?, files);
    let Err(error) = txn.commit_declarative(&engine, &executor) else {
        return Err(KernelError::generic("Expected the commit to fail").into());
    };
    assert!(
        matches!(
            &error,
            crate::Error::Kernel(KernelError::InvalidTransactionState(_))
        ),
        "Unexpected error variant: {error}"
    );
    assert!(
        error.to_string().contains("same deletion vector ID"),
        "Unexpected error: {error}"
    );
    assert_no_version_written(&url, 2)
}

#[test]
fn dv_update_of_a_file_removed_by_a_later_commit_fails_before_any_write() -> Result<()> {
    let (url, _dir) = dv_table_with_a_file(Some(10))?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let read_snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
    let read_files = stage_scan_rows(&executor, &engine, &read_snapshot)?;
    remove_all_imperatively(&url, &engine)?;

    // The transaction is built on version 2, where `a.parquet` is gone.
    let mut txn = declarative_append(&url, &engine)?;
    let dv = dv_descriptor("ab^-aqEH.-t@S}K{vb[*k^", 1)?;
    txn.update_deletion_vectors_ref(stage_new_dv(&executor, "a.parquet", &dv)?, read_files);
    let CommitResult::Failed(failure) = txn.commit_declarative(&engine, &executor)? else {
        return Err(KernelError::generic("Expected a failed commit").into());
    };
    assert_eq!(
        failure,
        CommitFailure::FileGone {
            file_id: "a.parquet".to_string()
        }
    );
    assert_no_version_written(&url, 3)
}

/// The actions of type `action_type` in commit `version`, sorted by path, without
/// `deletionTimestamp`. Each `stats` stays text, so a comparison checks its exact bytes.
fn normalised_actions(url: &Url, version: u64, action_type: &str) -> Result<Vec<Value>> {
    let mut actions = commit_actions(url, version, action_type)?;
    for action in &mut actions {
        if let Value::Object(fields) = action {
            fields.remove("deletionTimestamp");
        }
    }
    actions.sort_by_key(|action| action["path"].as_str().map(str::to_owned));
    Ok(actions)
}

/// The gross add file count, remove file count, DV update count, and gross add and remove bytes of
/// each successful commit that `reporter` recorded.
fn commit_success_file_totals(reporter: &CapturingReporter) -> Vec<(u64, u64, u64, u64, u64)> {
    reporter
        .events()
        .into_iter()
        .filter_map(|event| match event {
            MetricEvent::TransactionCommitSuccess(metrics) => Some((
                metrics.num_add_files,
                metrics.num_remove_files,
                metrics.num_dv_updates,
                metrics.add_files_bytes,
                metrics.remove_files_bytes,
            )),
            _ => None,
        })
        .collect()
}

/// Builds a table with `a.parquet` of size 10 at version 1, and retains its scan rows as read at
/// version 1. Version 2 removes `a.parquet`, and version 3 adds it again with size 20, so the read
/// file has changed. The table is at version 3 when this returns.
fn table_with_a_file_resized_after_the_read(
    executor: &ScopedSyncPlanExecutor,
) -> Result<(Url, TempDir, RelationRef)> {
    let (url, dir) = create_test_table(&[("delta.enableDeletionVectors", "true")])?;
    let engine = SyncEngine::new();
    let add = r#"{"add":{"path":"a.parquet","partitionValues":{},"size":10,"modificationTime":1,"dataChange":true,"stats":"{\"numRecords\":10}"}}"#;
    write_commit(&url, 1, &[add])?;
    let read_snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
    let read_files = stage_scan_rows(executor, &engine, &read_snapshot)?;
    let remove = r#"{"remove":{"path":"a.parquet","deletionTimestamp":2,"dataChange":true}}"#;
    write_commit(&url, 2, &[remove])?;
    let resized = r#"{"add":{"path":"a.parquet","partitionValues":{},"size":20,"modificationTime":3,"dataChange":true,"stats":"{\"numRecords\":10}"}}"#;
    write_commit(&url, 3, &[resized])?;
    Ok((url, dir, read_files))
}

#[test]
fn dv_update_of_a_file_with_a_changed_deletion_vector_returns_cannot_rebase() -> Result<()> {
    let (url, _dir) = dv_table_with_a_file(Some(10))?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();

    // T's scan reads version 1, where `a.parquet` has no deletion vector.
    let read_snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
    let read_files = stage_scan_rows(&executor, &engine, &read_snapshot)?;

    // A winner gives `a.parquet` a deletion vector at version 2.
    let winner_dv = dv_descriptor("ab^-aqEH.-t@S}K{vb[*k^", 1)?;
    let mut winner = imperative_append(&url, &engine)?;
    let existing_files = read_snapshot
        .scan_builder()
        .build()?
        .scan_metadata(&engine)?
        .map(|metadata| metadata.map(|metadata| metadata.scan_files));
    winner.update_deletion_vectors(
        HashMap::from([("a.parquet".to_string(), winner_dv)]),
        existing_files,
    )?;
    winner.commit(&engine)?.unwrap_committed();

    // T is built on version 2, but its scan read version 1.
    let mut txn = declarative_append(&url, &engine)?;
    let dv = dv_descriptor("AAAAAAAA", 0)?;
    txn.update_deletion_vectors_ref(stage_new_dv(&executor, "a.parquet", &dv)?, read_files);
    let CommitResult::Failed(failure) = txn.commit_declarative(&engine, &executor)? else {
        return Err(KernelError::generic("Expected a failed commit").into());
    };
    assert_eq!(
        failure,
        CommitFailure::CannotRebase {
            file_id: "a.parquet".to_string()
        }
    );
    assert_no_version_written(&url, 3)
}

#[test]
fn dv_update_of_a_file_resized_after_the_read_returns_cannot_rebase() -> Result<()> {
    let executor = SyncPlanExecutor::default().get_scoped();
    let (url, _dir, read_files) = table_with_a_file_resized_after_the_read(&executor)?;
    let engine = SyncEngine::new();

    let mut txn = declarative_append(&url, &engine)?;
    let dv = dv_descriptor("ab^-aqEH.-t@S}K{vb[*k^", 1)?;
    txn.update_deletion_vectors_ref(stage_new_dv(&executor, "a.parquet", &dv)?, read_files);
    let CommitResult::Failed(failure) = txn.commit_declarative(&engine, &executor)? else {
        return Err(KernelError::generic("Expected a failed commit").into());
    };
    assert_eq!(
        failure,
        CommitFailure::CannotRebase {
            file_id: "a.parquet".to_string()
        }
    );
    assert_no_version_written(&url, 4)
}

#[rstest]
#[case::a_first(["a.parquet", "b.parquet"])]
#[case::b_first(["b.parquet", "a.parquet"])]
fn dv_updates_of_two_changed_files_in_one_batch_return_cannot_rebase_for_the_least(
    #[case] staged_order: [&str; 2],
) -> Result<()> {
    let (url, _dir) = create_test_table(&[("delta.enableDeletionVectors", "true")])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let add_a = add_action_json("a.parquet", r#"{"numRecords":10}"#)?;
    let add_b = add_action_json("b.parquet", r#"{"numRecords":10}"#)?;
    write_commit(&url, 1, &[add_a.as_str(), add_b.as_str()])?;

    // T's scan reads version 1, where neither file has a deletion vector.
    let read_snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
    let read_files = stage_scan_rows(&executor, &engine, &read_snapshot)?;

    // A winner gives both files a deletion vector at version 2.
    let winner_dv = dv_descriptor("ab^-aqEH.-t@S}K{vb[*k^", 1)?;
    let mut winner = imperative_append(&url, &engine)?;
    let existing_files = read_snapshot
        .scan_builder()
        .build()?
        .scan_metadata(&engine)?
        .map(|metadata| metadata.map(|metadata| metadata.scan_files));
    winner.update_deletion_vectors(
        HashMap::from([
            ("a.parquet".to_string(), winner_dv.clone()),
            ("b.parquet".to_string(), winner_dv),
        ]),
        existing_files,
    )?;
    winner.commit(&engine)?.unwrap_committed();

    // T stages both deletion vector updates in one batch of one relation.
    let mut txn = declarative_append(&url, &engine)?;
    let dv = dv_descriptor("AAAAAAAA", 0)?;
    let rows = Vec::from_iter(staged_order.map(|path| (path, &dv)));
    txn.update_deletion_vectors_ref(stage_new_dv_batches(&executor, &[rows])?, read_files);
    let CommitResult::Failed(failure) = txn.commit_declarative(&engine, &executor)? else {
        return Err(KernelError::generic("Expected a failed commit").into());
    };
    assert_eq!(
        failure,
        CommitFailure::CannotRebase {
            file_id: "a.parquet".to_string()
        }
    );
    assert_no_version_written(&url, 3)
}

#[rstest]
#[case::a_first(vec![vec![("a.parquet", 20), ("b.parquet", 20)]], Some("a.parquet"))]
#[case::b_first(vec![vec![("b.parquet", 20), ("a.parquet", 20)]], Some("a.parquet"))]
#[case::changed_file_in_second_batch(
    vec![vec![("a.parquet", 10), ("b.parquet", 10)], vec![("c.parquet", 20)]],
    Some("c.parquet")
)]
#[case::no_changed_file(vec![vec![("a.parquet", 10)], vec![("b.parquet", 10)]], None)]
fn cannot_rebase_names_the_least_changed_file_in_any_row_order_or_batch(
    #[case] batches: Vec<Vec<(&str, i64)>>,
    #[case] least_changed: Option<&str>,
) -> Result<()> {
    let executor = SyncPlanExecutor::default().get_scoped();
    // Each file was read with size 10, so a file with another current size has changed.
    let dv_update = |&(file_id, size): &(&str, i64)| {
        lookup_row_values(&[
            ("file_id", file_id.into()),
            ("change", DV_UPDATE_CHANGE.into()),
            ("path", file_id.into()),
            ("size", size.into()),
            ("read_size", 10i64.into()),
            ("live_adds", 1i64.into()),
        ])
    };
    let rows = batches
        .iter()
        .map(|batch| {
            batch
                .iter()
                .map(dv_update)
                .collect::<KernelResult<Vec<_>>>()
        })
        .collect::<KernelResult<Vec<_>>>()?;
    let lookup = retain_lookup_relation(&executor, rows)?;
    assert_eq!(relation_batches(&executor, &lookup)?.len(), batches.len());

    assert_eq!(
        check_lookup(&executor, &lookup)?,
        least_changed.map(|file_id| CommitFailure::CannotRebase {
            file_id: file_id.to_string()
        })
    );
    Ok(())
}

#[test]
fn cannot_rebase_commit_records_the_cannot_rebase_failure_reason() -> Result<()> {
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let executor = SyncPlanExecutor::default().get_scoped();
    let (url, _dir, read_files) = table_with_a_file_resized_after_the_read(&executor)?;
    let engine = SyncEngine::new();

    let mut txn = declarative_append(&url, &engine)?;
    let dv = dv_descriptor("ab^-aqEH.-t@S}K{vb[*k^", 1)?;
    txn.update_deletion_vectors_ref(stage_new_dv(&executor, "a.parquet", &dv)?, read_files);
    assert!(matches!(
        txn.commit_declarative(&engine, &executor)?,
        CommitResult::Failed(CommitFailure::CannotRebase { .. })
    ));
    assert_eq!(
        commit_failure_reasons(&reporter),
        vec![CommitFailureReason::CannotRebase]
    );
    Ok(())
}

#[test]
fn file_gone_takes_precedence_over_cannot_rebase_in_one_commit() -> Result<()> {
    let executor = SyncPlanExecutor::default().get_scoped();
    let (url, _dir) = create_test_table(&[("delta.enableDeletionVectors", "true")])?;
    let engine = SyncEngine::new();
    // Version 1 has `a.parquet` and `b.parquet`, each with 10 records.
    let add_a = r#"{"add":{"path":"a.parquet","partitionValues":{},"size":10,"modificationTime":1,"dataChange":true,"stats":"{\"numRecords\":10}"}}"#;
    let add_b = r#"{"add":{"path":"b.parquet","partitionValues":{},"size":10,"modificationTime":1,"dataChange":true,"stats":"{\"numRecords\":10}"}}"#;
    write_commit(&url, 1, &[add_a, add_b])?;
    let read_snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
    let read_files = stage_scan_rows(&executor, &engine, &read_snapshot)?;
    // Version 2 gives `a.parquet` a deletion vector and removes `b.parquet`.
    let remove_a = r#"{"remove":{"path":"a.parquet","deletionTimestamp":2,"dataChange":true}}"#;
    let add_a_with_dv = r#"{"add":{"path":"a.parquet","partitionValues":{},"size":10,"modificationTime":2,"dataChange":true,"stats":"{\"numRecords\":10}","deletionVector":{"storageType":"i","pathOrInlineDv":"ab^-aqEH.-t@S}K{vb[*k^","sizeInBytes":10,"cardinality":1}}}"#;
    let remove_b = r#"{"remove":{"path":"b.parquet","deletionTimestamp":2,"dataChange":true}}"#;
    write_commit(&url, 2, &[remove_a, add_a_with_dv, remove_b])?;

    // T is built on version 2, and reads version 1.
    let mut txn = declarative_append(&url, &engine)?;
    let dv = dv_descriptor("AAAAAAAA", 0)?;
    txn.update_deletion_vectors_ref(stage_new_dv(&executor, "a.parquet", &dv)?, read_files);
    stage_removes(&mut txn, &executor, &["b.parquet"])?;
    let CommitResult::Failed(failure) = txn.commit_declarative(&engine, &executor)? else {
        return Err(KernelError::generic("Expected a failed commit").into());
    };
    assert_eq!(
        failure,
        CommitFailure::FileGone {
            file_id: "b.parquet".to_string()
        }
    );
    assert_no_version_written(&url, 3)
}

#[test]
fn dv_update_of_a_file_read_with_its_current_deletion_vector_commits() -> Result<()> {
    let (url, _dir) = dv_table_with_a_file(Some(10))?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();

    // A commit gives `a.parquet` a deletion vector at version 2.
    let first_dv = dv_descriptor("ab^-aqEH.-t@S}K{vb[*k^", 1)?;
    let snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
    let mut first = imperative_append(&url, &engine)?;
    let existing_files = snapshot
        .scan_builder()
        .build()?
        .scan_metadata(&engine)?
        .map(|metadata| metadata.map(|metadata| metadata.scan_files));
    first.update_deletion_vectors(
        HashMap::from([("a.parquet".to_string(), first_dv.clone())]),
        existing_files,
    )?;
    first.commit(&engine)?.unwrap_committed();

    // T reads version 2, so the deletion vector that T saw is the current one.
    let read_snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
    let read_files = stage_scan_rows(&executor, &engine, &read_snapshot)?;
    let mut txn = declarative_append(&url, &engine)?;
    let dv = dv_descriptor("AAAAAAAA", 0)?;
    txn.update_deletion_vectors_ref(stage_new_dv(&executor, "a.parquet", &dv)?, read_files);
    txn.commit_declarative(&engine, &executor)?
        .unwrap_committed();

    let removes = commit_actions(&url, 3, "remove")?;
    assert_eq!(removes.len(), 1);
    assert_eq!(
        removes[0]["deletionVector"]["pathOrInlineDv"],
        first_dv.path_or_inline_dv.as_str()
    );
    let adds = commit_actions(&url, 3, "add")?;
    assert_eq!(adds.len(), 1);
    assert_eq!(
        adds[0]["deletionVector"]["pathOrInlineDv"],
        dv.path_or_inline_dv.as_str()
    );
    Ok(())
}

#[test]
fn dv_update_of_stats_with_duplicate_keys_commits_with_every_tight_bounds_false() -> Result<()> {
    let (url, _dir) = create_test_table(&[("delta.enableDeletionVectors", "true")])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let add = add_action_json(
        "a.parquet",
        r#"{"numRecords":10,"tightBounds":true,"numRecords":10,"tightBounds":true}"#,
    )?;
    write_commit(&url, 1, &[add.as_str()])?;
    let snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
    let files = stage_scan_rows(&executor, &engine, &snapshot)?;

    let mut txn = declarative_append(&url, &engine)?;
    let dv = dv_descriptor("ab^-aqEH.-t@S}K{vb[*k^", 1)?;
    txn.update_deletion_vectors_ref(stage_new_dv(&executor, "a.parquet", &dv)?, files);
    txn.commit_declarative(&engine, &executor)?
        .unwrap_committed();

    let adds = commit_actions(&url, 2, "add")?;
    assert_eq!(adds.len(), 1);
    assert_eq!(
        adds[0]["stats"].as_str(),
        Some(r#"{"numRecords":10,"tightBounds":false,"numRecords":10,"tightBounds":false}"#)
    );
    Ok(())
}

#[test]
fn dv_update_writes_the_actions_of_the_imperative_dv_update() -> Result<()> {
    let properties = [("delta.enableDeletionVectors", "true")];
    let (declarative_url, _declarative_dir) = create_test_table(&properties)?;
    let (imperative_url, _imperative_dir) = create_test_table(&properties)?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();

    let mut declarative = declarative_append(&declarative_url, &engine)?;
    let mut imperative = imperative_append(&imperative_url, &engine)?;
    let stats_schema = declarative.stats_schema()?;
    let add = stage_add(&executor, &stats_schema, "a.parquet", 10, Some(10))?;
    declarative.add_files_ref(add.clone());
    for batch in relation_batches(&executor, &add)? {
        imperative.add_files(batch);
    }
    declarative
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();
    imperative.commit(&engine)?.unwrap_committed();

    let dv = dv_descriptor("ab^-aqEH.-t@S}K{vb[*k^", 1)?;
    let declarative_snapshot = Snapshot::builder_for(declarative_url.clone()).build(&engine)?;
    let mut update = declarative_append(&declarative_url, &engine)?;
    update.update_deletion_vectors_ref(
        stage_new_dv(&executor, "a.parquet", &dv)?,
        stage_scan_rows(&executor, &engine, &declarative_snapshot)?,
    );
    update
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();

    let imperative_snapshot = Snapshot::builder_for(imperative_url.clone()).build(&engine)?;
    let mut update = imperative_append(&imperative_url, &engine)?;
    let existing_files = imperative_snapshot
        .scan_builder()
        .build()?
        .scan_metadata(&engine)?
        .map(|metadata| metadata.map(|metadata| metadata.scan_files));
    update.update_deletion_vectors(
        HashMap::from([("a.parquet".to_string(), dv)]),
        existing_files,
    )?;
    update.commit(&engine)?.unwrap_committed();

    let adds = normalised_actions(&declarative_url, 2, "add")?;
    assert_eq!(adds.len(), 1);
    assert_eq!(adds, normalised_actions(&imperative_url, 2, "add")?);
    assert_eq!(
        normalised_actions(&declarative_url, 2, "remove")?,
        normalised_actions(&imperative_url, 2, "remove")?
    );
    Ok(())
}

#[test]
fn partitioned_row_tracked_dv_update_writes_the_actions_of_the_imperative_dv_update() -> Result<()>
{
    let properties = [("delta.enableDeletionVectors", "true")];
    let (declarative_url, _declarative_dir) = create_partitioned_table(&properties)?;
    let (imperative_url, _imperative_dir) = create_partitioned_table(&properties)?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();

    let mut declarative = declarative_append(&declarative_url, &engine)?;
    let add = stage_partitioned_add(&declarative, &executor, "letter=a/part-0.parquet", "a")?;
    declarative.add_files_ref(add);
    declarative
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();
    let mut imperative = imperative_append(&imperative_url, &engine)?;
    let imperative_add =
        stage_partitioned_add(&imperative, &executor, "letter=a/part-0.parquet", "a")?;
    for batch in relation_batches(&executor, &imperative_add)? {
        imperative.add_files(batch);
    }
    imperative.commit(&engine)?.unwrap_committed();

    let dv = dv_descriptor("ab^-aqEH.-t@S}K{vb[*k^", 1)?;
    let declarative_snapshot = Snapshot::builder_for(declarative_url.clone()).build(&engine)?;
    let mut update = declarative_append(&declarative_url, &engine)?;
    update.ack_row_tracking_preservation();
    update.update_deletion_vectors_ref(
        stage_new_dv(&executor, "letter=a/part-0.parquet", &dv)?,
        stage_scan_rows(&executor, &engine, &declarative_snapshot)?,
    );
    update
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();

    let imperative_snapshot = Snapshot::builder_for(imperative_url.clone()).build(&engine)?;
    let mut update = imperative_append(&imperative_url, &engine)?;
    update.ack_row_tracking_preservation();
    let existing_files = imperative_snapshot
        .scan_builder()
        .build()?
        .scan_metadata(&engine)?
        .map(|metadata| metadata.map(|metadata| metadata.scan_files));
    update.update_deletion_vectors(
        HashMap::from([("letter=a/part-0.parquet".to_string(), dv)]),
        existing_files,
    )?;
    update.commit(&engine)?.unwrap_committed();

    let adds = without_partition_keys(normalised_actions(&declarative_url, 2, "add")?);
    assert_eq!(adds.len(), 1);
    assert_eq!(
        adds,
        without_partition_keys(normalised_actions(&imperative_url, 2, "add")?)
    );
    // The new add keeps the row IDs of the file that it replaces.
    let original = commit_actions(&declarative_url, 1, "add")?;
    assert!(adds[0]["baseRowId"].is_i64());
    assert_eq!(adds[0]["baseRowId"], original[0]["baseRowId"]);
    assert_eq!(
        adds[0]["defaultRowCommitVersion"],
        original[0]["defaultRowCommitVersion"]
    );
    assert_eq!(
        without_partition_keys(normalised_actions(&declarative_url, 2, "remove")?),
        without_partition_keys(normalised_actions(&imperative_url, 2, "remove")?)
    );
    Ok(())
}

#[test]
fn dv_update_post_commit_stats_match_the_imperative_dv_update() -> Result<()> {
    let (declarative_url, _declarative_dir) = dv_table_with_a_file(Some(10))?;
    let (imperative_url, _imperative_dir) = dv_table_with_a_file(Some(10))?;
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let dv = dv_descriptor("ab^-aqEH.-t@S}K{vb[*k^", 1)?;

    let declarative_snapshot = Snapshot::builder_for(declarative_url.clone()).build(&engine)?;
    let mut update = declarative_append(&declarative_url, &engine)?;
    update.update_deletion_vectors_ref(
        stage_new_dv(&executor, "a.parquet", &dv)?,
        stage_scan_rows(&executor, &engine, &declarative_snapshot)?,
    );
    let declarative_committed = update
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();

    let imperative_snapshot = Snapshot::builder_for(imperative_url.clone()).build(&engine)?;
    let mut update = imperative_append(&imperative_url, &engine)?;
    let existing_files = imperative_snapshot
        .scan_builder()
        .build()?
        .scan_metadata(&engine)?
        .map(|metadata| metadata.map(|metadata| metadata.scan_files));
    update.update_deletion_vectors(
        HashMap::from([("a.parquet".to_string(), dv)]),
        existing_files,
    )?;
    let imperative_committed = update.commit(&engine)?.unwrap_committed();

    let declarative_stats = checksum_file_stats(&declarative_committed, &engine)?;
    let imperative_stats = checksum_file_stats(&imperative_committed, &engine)?;
    assert_eq!(declarative_stats.num_files, 1);
    assert_eq!(declarative_stats.num_files, imperative_stats.num_files);
    assert_eq!(
        declarative_stats.table_size_bytes,
        imperative_stats.table_size_bytes
    );
    // As the imperative path does, a DV update counts as one DV update and no gross add or remove.
    assert_eq!(
        commit_success_file_totals(&reporter),
        vec![(0, 0, 1, 0, 0), (0, 0, 1, 0, 0)]
    );
    Ok(())
}

#[test]
fn timestamp_partitioned_dv_update_writes_the_actions_of_the_imperative_dv_update() -> Result<()> {
    let properties = [("delta.enableDeletionVectors", "true")];
    let (declarative_url, _declarative_dir) = create_timestamp_partitioned_table(&properties)?;
    let (imperative_url, _imperative_dir) = create_timestamp_partitioned_table(&properties)?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    const PATH: &str = "ts=20240101/part-0.parquet";

    let mut declarative = declarative_append(&declarative_url, &engine)?;
    let add = stage_partitioned_add(&declarative, &executor, PATH, "2024-01-01 00:00:00")?;
    declarative.add_files_ref(add);
    declarative
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();
    let mut imperative = imperative_append(&imperative_url, &engine)?;
    let imperative_add =
        stage_partitioned_add(&imperative, &executor, PATH, "2024-01-01 00:00:00")?;
    for batch in relation_batches(&executor, &imperative_add)? {
        imperative.add_files(batch);
    }
    imperative.commit(&engine)?.unwrap_committed();

    let dv = dv_descriptor("ab^-aqEH.-t@S}K{vb[*k^", 1)?;
    let declarative_snapshot = Snapshot::builder_for(declarative_url.clone()).build(&engine)?;
    let mut update = declarative_append(&declarative_url, &engine)?;
    update.ack_row_tracking_preservation();
    update.update_deletion_vectors_ref(
        stage_new_dv(&executor, PATH, &dv)?,
        stage_scan_rows(&executor, &engine, &declarative_snapshot)?,
    );
    update
        .commit_declarative(&engine, &executor)?
        .unwrap_committed();

    let imperative_snapshot = Snapshot::builder_for(imperative_url.clone()).build(&engine)?;
    let mut update = imperative_append(&imperative_url, &engine)?;
    update.ack_row_tracking_preservation();
    let existing_files = imperative_snapshot
        .scan_builder()
        .build()?
        .scan_metadata(&engine)?
        .map(|metadata| metadata.map(|metadata| metadata.scan_files));
    update.update_deletion_vectors(HashMap::from([(PATH.to_string(), dv)]), existing_files)?;
    update.commit(&engine)?.unwrap_committed();

    let adds = without_partition_keys(normalised_actions(&declarative_url, 2, "add")?);
    assert_eq!(adds.len(), 1);
    assert_eq!(
        adds,
        without_partition_keys(normalised_actions(&imperative_url, 2, "add")?)
    );
    assert_eq!(
        without_partition_keys(normalised_actions(&declarative_url, 2, "remove")?),
        without_partition_keys(normalised_actions(&imperative_url, 2, "remove")?)
    );
    Ok(())
}

#[rstest]
#[case::every_row_valid(None)]
#[case::missing_num_records_in_first_batch(Some("a.parquet"))]
#[case::missing_num_records_in_second_batch(Some("c.parquet"))]
fn dv_update_rows_are_checked_in_every_batch(
    #[case] missing_num_records: Option<&str>,
) -> Result<()> {
    let (url, _dir) = create_test_table(&[("delta.enableDeletionVectors", "true")])?;
    let engine = SyncEngine::new();
    let executor = SyncPlanExecutor::default().get_scoped();
    let mut adds = Vec::new();
    for path in ["a.parquet", "b.parquet", "c.parquet"] {
        let stats = if missing_num_records == Some(path) {
            "{}"
        } else {
            r#"{"numRecords":10}"#
        };
        adds.push(add_action_json(path, stats)?);
    }
    let add_refs: Vec<&str> = adds.iter().map(String::as_str).collect();
    write_commit(&url, 1, &add_refs)?;
    let snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
    let files = stage_scan_rows(&executor, &engine, &snapshot)?;

    let dv = dv_descriptor("ab^-aqEH.-t@S}K{vb[*k^", 1)?;
    let new_dvs = stage_new_dv_batches(
        &executor,
        &[
            vec![("a.parquet", &dv), ("b.parquet", &dv)],
            vec![("c.parquet", &dv)],
        ],
    )?;
    let mut txn = declarative_append(&url, &engine)?;
    txn.update_deletion_vectors_ref(new_dvs, files);
    let result = txn.commit_declarative(&engine, &executor);
    match missing_num_records {
        None => assert!(result?.is_committed()),
        Some(path) => {
            assert_result_error_with_message(
                result,
                &format!("no non-negative stats.numRecords for file {path}"),
            );
            assert_no_version_written(&url, 2)?;
        }
    }
    Ok(())
}
