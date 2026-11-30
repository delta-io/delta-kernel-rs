//! The conflict view: the facts of T and of its winning commits after a declarative conflict.
//!
//! [`ConflictedTransaction<UpdateTable, Declarative>`](crate::transaction::ConflictedTransaction)
//! implements [`ConflictView`]. A conflict check reads the view to decide whether T can commit on
//! top of the winners. [`TxnFacts`] describes T, and the winner relations describe the winners.

use std::cell::OnceCell;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, LazyLock};

use delta_kernel_derive::{ToSchema, TryFromStructData};

use crate::action_reconciliation::file_metadata::PARTITION_VALUES_FIELD;
use crate::action_reconciliation::plan::VERSION;
use crate::actions::{ADD_NAME, DomainMetadata, REMOVE_NAME};
use crate::expressions::{
    ArrayData, ColumnName, Expression, MapData, MapToStructOptions, Predicate, Scalar, StructData,
    col, column_name, lit, null_lit,
};
use crate::plans::{PlanBuilder, PlanExecutorExt, RelationRef, ScopedPlanExecutor};
use crate::schema::{
    ArrayType, DataType, MapType, SchemaRef, StructField, StructType, lazy_schema_ref,
};
use crate::table_configuration::TableConfiguration;
use crate::table_properties::{ISOLATION_LEVEL, IsolationLevel};
use crate::transaction::declarative::{DV_UPDATE_CHANGE, FILE_ID_NAME};
use crate::transaction::exec_mode::StagedDataChanges;
use crate::transaction::occ::{WinnerDomain, WinnerFacts, scan_winners_with_constants};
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

    /// One row for each file that a winner adds, removes or changes with a deletion vector. The
    /// columns are those of [`WINNER_FILE_CHANGES_SCHEMA`], and a partitioned table adds a
    /// `partition` column.
    ///
    /// The first call retains the relation in `ex`. Later calls return the same relation, so they
    /// are valid only in the scope of that first call.
    fn winner_file_changes(&self, ex: &dyn ScopedPlanExecutor) -> KernelResult<RelationRef>;

    /// One row for each file that T removes or changes with a deletion vector, with the schema of
    /// [`TXN_FILE_CHANGES_SCHEMA`].
    ///
    /// The relation is empty when T staged no file change. Each call retains a new relation in
    /// `ex`.
    fn txn_file_changes(&self, ex: &dyn ScopedPlanExecutor) -> KernelResult<RelationRef>;

    /// The files that T read after the winners, with the schema of [`TXN_READ_FILES_SCHEMA`]. These
    /// are the files of T's scans, and each file that a winner adds when it rewrites one of them
    /// and copies rows. A winner with `noRowsCopied` true adds no file. The relation may hold a
    /// file more than once. If no winner adds a file, it keeps the rows of T's scans, so a file
    /// that T lists twice appears twice.
    ///
    /// For example, T reads `A`. Winner 1 rewrites `A` into `B` and copies its rows. Winner 2
    /// updates the deletion vector of `B`. The relation holds `A` and `B`, so winner 2 removes or
    /// changes a file that T read.
    ///
    /// The relation holds every per-winner set. It equals each of them when no winner adds a path
    /// again. A path added again can only widen the set, so the check fails closed.
    ///
    /// The relation is empty when T ran no scan. Use [`TxnFacts::reads_whole_table`] and
    /// [`TxnFacts::has_read_files`] to tell "no scan" from "whole table". The first call retains
    /// the relation in `ex`, and later calls return that relation.
    fn txn_read_files(&self, ex: &dyn ScopedPlanExecutor) -> KernelResult<RelationRef>;

    /// One row for each winner and file that both T and that winner changed, with the schema of
    /// [`FILE_CONFLICTS_SCHEMA`].
    ///
    /// The plan has one branch for each winner, so its size grows with the number of winners. A
    /// winner `add` never produces a row, because T changes only files that already exist. A
    /// winner's remove and add of one path form one `dv_update`.
    ///
    /// Each call retains a new relation in `ex`.
    fn file_conflicts(&self, ex: &dyn ScopedPlanExecutor) -> KernelResult<RelationRef>;

    /// The facts of T.
    fn txn(&self) -> &TxnFacts;
}

pub(crate) mod sealed {
    use crate::transaction::occ::WinnerFacts;

    pub trait Sealed {
        /// The facts of the winners, in ascending version order. The base OCC checks read them
        /// on the driver.
        fn winner_facts(&self) -> &[WinnerFacts];
    }

    impl Sealed for super::ConflictedTransaction<super::UpdateTable, super::Declarative> {
        fn winner_facts(&self) -> &[WinnerFacts] {
            &self.conflict.winner_facts
        }
    }
}

impl ConflictView for ConflictedTransaction<UpdateTable, Declarative> {
    fn winner_commits(&self) -> PlanBuilder {
        self.conflict.winner_commits.clone()
    }

    fn winner_file_changes(&self, ex: &dyn ScopedPlanExecutor) -> KernelResult<RelationRef> {
        cached(&self.conflict.winner_file_changes_retained, || {
            let plan = self.winner_file_changes_plan()?.build()?;
            ex.execute_and_retain("winner_file_changes", plan)
        })
    }

    fn file_conflicts(&self, ex: &dyn ScopedPlanExecutor) -> KernelResult<RelationRef> {
        let txn_changes = self.txn_file_changes(ex)?;
        let winner_changes = self.winner_file_changes(ex)?;
        let versions: Vec<Version> = self
            .conflict
            .winners
            .commits()
            .iter()
            .map(|winner| winner.version)
            .collect();
        let plan = file_conflicts_plan(&txn_changes, &winner_changes, &versions)?;
        ex.execute_and_retain("file_conflicts", plan.build()?)
    }

    fn txn_file_changes(&self, ex: &dyn ScopedPlanExecutor) -> KernelResult<RelationRef> {
        let plan = match &self.conflict.lookup {
            Some(lookup) => txn_file_changes_plan(lookup)?,
            None => empty_relation(TXN_FILE_CHANGES_SCHEMA.clone())?,
        };
        ex.execute_and_retain("txn_file_changes", plan.build()?)
    }

    fn txn_read_files(&self, ex: &dyn ScopedPlanExecutor) -> KernelResult<RelationRef> {
        cached(&self.conflict.txn_read_files, || self.grown_read_files(ex))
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
    pub(crate) snapshot_version: Version,
    pub(crate) isolation_level: IsolationLevel,
    pub(crate) operation: String,
    pub(crate) txn_id: String,
    pub(crate) commit_tags: HashMap<String, Option<String>>,
    pub(crate) read_predicate: Option<PredicateRef>,
    pub(crate) reads_whole_table: bool,
    pub(crate) has_read_files: bool,
    pub(crate) domain_changes: Vec<DomainChange>,
    pub(crate) app_ids: Vec<String>,
    pub(crate) changes_metadata: bool,
    pub(crate) changes_protocol: bool,
    pub(crate) data_change: bool,
    pub(crate) rewrites_files: bool,
    /// Whether T stages an added file.
    pub(crate) stages_adds: bool,
    pub(crate) logical_partition_schema: SchemaRef,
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

    /// Whether T stages an added file.
    pub(crate) fn stages_adds(&self) -> bool {
        self.stages_adds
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
            stages_adds: staged.has_adds(),
            logical_partition_schema: logical_partition_schema(config)?,
        })
    }
}

/// A domain metadata change of T. `configuration` is `None` for a removal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DomainChange {
    pub(crate) domain: String,
    pub(crate) configuration: Option<String>,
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
/// - `tags`: the `commitInfo.tags`. NULL when the winner has no `commitInfo` or no tags. A tag
///   with a NULL value is a NULL map value.
/// - `no_rows_copied`: the `noRowsCopied` tag. NULL means the tag is absent or has a NULL value.
///   `true` and `false` are read in any case. Any other value fails the conflict with an error.
/// - `identity_only_metadata_update`: true when the `delta.identity.schemaUpdate` tag is exactly
///   `true`, and false for any other value. NULL means the tag is absent or has a NULL value.
/// - `has_protocol`, `has_metadata`: the winner writes a `protocol` or `metaData` action.
/// - `is_manifest_commit`: the winner writes a top-level `checkpoint` action.
/// - `domains`: the `domainMetadata` actions, sorted by domain. A removal has `removed` true.
/// - `app_ids`: the `txn` app IDs, sorted.
/// - `row_id_high_water_mark`: the `rowIdHighWaterMark` of the live `delta.rowTracking` domain.
pub static WINNER_COMMITS_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null "version": LONG,
    nullable "operation": STRING,
    nullable "txn_id": STRING,
    nullable "is_blind_append": BOOLEAN,
    nullable "in_commit_timestamp": LONG,
    nullable "tags": { STRING => nullable STRING },
    nullable "no_rows_copied": BOOLEAN,
    nullable "identity_only_metadata_update": BOOLEAN,
    not_null "has_protocol": BOOLEAN,
    not_null "has_metadata": BOOLEAN,
    not_null "is_manifest_commit": BOOLEAN,
    not_null "domains": (ArrayType::new(WINNER_DOMAIN_SCHEMA.as_ref().clone(), false)),
    not_null "app_ids": (ArrayType::new(DataType::STRING, false)),
    nullable "row_id_high_water_mark": LONG,
};

/// The rows of [`ConflictView::txn_read_files`]: a row for each file that T read, or that a
/// winner wrote when it rewrote one of them and copied rows. The relation may hold a file more
/// than once, as [`ConflictView::txn_read_files`] describes.
///
/// - `file_id`: the `path` of the file's scan row. It is the same value as the `file_id` of the
///   staged changes.
pub static TXN_READ_FILES_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null "file_id": STRING,
};

/// The rows of [`ConflictView::winner_file_changes`]: one row for each file that a winner adds,
/// removes or changes with a deletion vector.
///
/// This constant holds the fixed columns. On a partitioned table, the relation also has a
/// `partition` struct column. Its type is the logical partition schema of the table, with nullable
/// fields. The struct is never NULL. A field is NULL when its partition value is NULL or absent. A
/// remove may lack `partitionValues`, as `PROTOCOL.md` allows. Its row then has NULL fields, unless
/// an add of the same path in the same commit gives the values. An unpartitioned table has no
/// `partition` column. Offset-less `TIMESTAMP` partition values are read with
/// `Reads::partition_value_options` of T, or in UTC when T ran no scan.
///
/// - `version`: the winner's version.
/// - `file_id`: the `path` of the file. A remove and an add of one path in one commit make one row.
/// - `change_kind`: `add`, `remove`, or `dv_update`. A remove and an add of one path is a
///   `dv_update`.
/// - `data_change`: whether the file's actions change data. A NULL `dataChange` counts as true. A
///   `dv_update` row changes data when either of its actions does.
/// - `no_rows_copied`: the `noRowsCopied` tag of the winner. NULL when the tag is absent.
///
/// Callers read the columns by name. Kernel may add columns and `change_kind` values.
pub static WINNER_FILE_CHANGES_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null "version": LONG,
    not_null "file_id": STRING,
    not_null "change_kind": STRING,
    not_null "data_change": BOOLEAN,
    nullable "no_rows_copied": BOOLEAN,
};

/// The rows of [`ConflictView::txn_file_changes`]: one row for each file that T removes or
/// changes with a deletion vector.
///
/// - `file_id`: the file.
/// - `change_kind`: `remove` or `dv_update`.
///
/// Callers read the columns by name. Kernel may add columns and `change_kind` values.
pub static TXN_FILE_CHANGES_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null "file_id": STRING,
    not_null "change_kind": STRING,
};

/// The name of the struct column of the logical partition values in [`WINNER_FILE_CHANGES_SCHEMA`].
pub(crate) const PARTITION: &str = "partition";

/// The `change_kind` of a winner add in [`WINNER_FILE_CHANGES_SCHEMA`].
pub(crate) const CHANGE_KIND_ADD: &str = "add";
/// The `change_kind` of a remove in [`WINNER_FILE_CHANGES_SCHEMA`] and [`TXN_FILE_CHANGES_SCHEMA`].
pub(crate) const CHANGE_KIND_REMOVE: &str = "remove";
/// The `change_kind` of a deletion-vector update, in [`WINNER_FILE_CHANGES_SCHEMA`] and in
/// [`TXN_FILE_CHANGES_SCHEMA`].
pub(crate) const CHANGE_KIND_DV_UPDATE: &str = "dv_update";

/// Returns the predicate of the winner file changes that remove a file: a remove, or a
/// deletion-vector update.
pub(crate) fn removes_file_predicate() -> Predicate {
    Predicate::or(
        Predicate::eq(col!("change_kind"), lit(CHANGE_KIND_REMOVE)),
        Predicate::eq(col!("change_kind"), lit(CHANGE_KIND_DV_UPDATE)),
    )
}

/// The rows of [`ConflictView::file_conflicts`]: one row for each winner and file that both T and
/// that winner changed.
///
/// - `file_id`: the file.
/// - `version`: the winner's version.
/// - `winner_change`: the winner's change to the file, `remove` or `dv_update`.
/// - `txn_change`: T's change to the file, `remove` or `dv_update`.
///
/// Callers read the columns by name. Kernel may add columns and values of `winner_change` and
/// `txn_change`.
pub static FILE_CONFLICTS_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null "file_id": STRING,
    not_null "version": LONG,
    not_null "winner_change": STRING,
    not_null "txn_change": STRING,
};

/// The schema of one element of the `domains` array of [`WINNER_COMMITS_SCHEMA`].
static WINNER_DOMAIN_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null "domain": STRING,
    nullable "configuration": STRING,
    not_null "removed": BOOLEAN,
};

/// The `commitInfo.tags` key of the flag that marks a commit that copies no rows.
const NO_ROWS_COPIED_TAG: &str = "noRowsCopied";

/// Builds the `Values` relation of [`WINNER_COMMITS_SCHEMA`], with one row for each winner.
///
/// Returns an error when a winner's tag is malformed, or when a row doesn't match the schema.
pub(super) fn winner_commits_plan(winners: &[WinnerFacts]) -> KernelResult<PlanBuilder> {
    let rows = winners
        .iter()
        .map(winner_commit_row)
        .collect::<KernelResult<Vec<_>>>()?;
    PlanBuilder::values(WINNER_COMMITS_SCHEMA.clone(), rows)
}

/// Returns the `noRowsCopied` tag of each winner that sets it, keyed by winner version.
pub(super) fn winner_no_rows_copied(
    winners: &[WinnerFacts],
) -> KernelResult<BTreeMap<Version, bool>> {
    let mut flags = BTreeMap::new();
    for winner in winners {
        if let Some(flag) = typed_tag(winner.tags.as_ref(), NO_ROWS_COPIED_TAG, winner.version)? {
            flags.insert(winner.version, flag);
        }
    }
    Ok(flags)
}

/// Returns the schema of [`ConflictView::winner_file_changes`]: the fixed columns, then the
/// `partition` struct on a partitioned table.
pub(crate) fn winner_file_changes_schema(logical_partition: &SchemaRef) -> KernelResult<SchemaRef> {
    let partition = (logical_partition.num_fields() > 0)
        .then(|| {
            let fields = logical_partition
                .fields()
                .map(|field| StructField::nullable(field.name(), field.data_type().clone()));
            StructType::try_new(fields).map(|partition| StructField::nullable(PARTITION, partition))
        })
        .transpose()?;
    let fields = WINNER_FILE_CHANGES_SCHEMA
        .fields()
        .cloned()
        .chain(partition);
    Ok(Arc::new(StructType::try_new(fields)?))
}

/// Returns the values of one winner's row, in the order of [`WINNER_COMMITS_SCHEMA`].
///
/// The typed tags are read here, after the landed-attempt check, so a malformed tag of a winner
/// fails only a conflict that Kernel reports.
fn winner_commit_row(facts: &WinnerFacts) -> KernelResult<Vec<Scalar>> {
    let tags = facts.tags.as_ref();
    Ok(vec![
        Scalar::Long(version_as_i64(facts.version)?),
        optional(facts.operation.as_deref(), DataType::STRING),
        optional(facts.txn_id.as_deref(), DataType::STRING),
        optional(facts.is_blind_append, DataType::BOOLEAN),
        optional(facts.in_commit_timestamp, DataType::LONG),
        tags_scalar(tags)?,
        optional(
            typed_tag(tags, NO_ROWS_COPIED_TAG, facts.version)?,
            DataType::BOOLEAN,
        ),
        optional(facts.identity_only_metadata_update(), DataType::BOOLEAN),
        Scalar::Boolean(facts.has_protocol),
        Scalar::Boolean(facts.has_metadata),
        Scalar::Boolean(facts.is_manifest_commit),
        domains_scalar(&facts.domains)?,
        app_ids_scalar(&facts.app_ids)?,
        optional(facts.row_id_high_water_mark()?, DataType::LONG),
    ])
}

/// Returns `value` as a scalar, or a null of `data_type` when it is absent.
fn optional<T: Into<Scalar>>(value: Option<T>, data_type: DataType) -> Scalar {
    value.map_or(Scalar::Null(data_type), Into::into)
}

/// Reads a `true` or `false` tag, in any case. Returns `None` when the tag is absent or has a NULL
/// value, and an error for any other value, which Kernel can't read.
fn typed_tag(
    tags: Option<&HashMap<String, Option<String>>>,
    name: &str,
    version: Version,
) -> KernelResult<Option<bool>> {
    let Some(value) = tags
        .and_then(|tags| tags.get(name))
        .and_then(|value| value.as_deref())
    else {
        return Ok(None);
    };
    match value.to_ascii_lowercase().as_str() {
        "true" => Ok(Some(true)),
        "false" => Ok(Some(false)),
        _ => Err(KernelError::generic(format!(
            "Conflict detection can't read the tag `{name}` of the winning commit at version \
             {version}, because its value {value:?} is not `true` or `false`"
        ))),
    }
}

/// Returns a relation with no rows and the columns of `schema`.
fn empty_relation(schema: SchemaRef) -> KernelResult<PlanBuilder> {
    PlanBuilder::values(schema, Vec::new())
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

/// Returns the `commitInfo.tags` as a map scalar, sorted by key. Absent tags are a null map.
fn tags_scalar(tags: Option<&HashMap<String, Option<String>>>) -> KernelResult<Scalar> {
    let map_type = MapType::new(DataType::STRING, DataType::STRING, true);
    let Some(tags) = tags else {
        return Ok(Scalar::Null(map_type.into()));
    };
    let mut entries: Vec<(&String, &Option<String>)> = tags.iter().collect();
    entries.sort_by(|a, b| a.0.cmp(b.0));
    Ok(Scalar::Map(MapData::try_new(
        map_type,
        entries
            .into_iter()
            .map(|(key, value)| (key.as_str(), optional(value.as_deref(), DataType::STRING))),
    )?))
}

/// Returns the winner's domain actions as an array scalar.
fn domains_scalar(domains: &[WinnerDomain]) -> KernelResult<Scalar> {
    let elements = domains
        .iter()
        .map(|domain| {
            Ok(Scalar::Struct(StructData::try_new(
                WINNER_DOMAIN_SCHEMA.clone(),
                vec![
                    domain.domain.as_str().into(),
                    optional(domain.configuration.as_deref(), DataType::STRING),
                    Scalar::Boolean(domain.removed),
                ],
            )?))
        })
        .collect::<KernelResult<Vec<_>>>()?;
    Ok(Scalar::Array(ArrayData::try_new(
        ArrayType::new(WINNER_DOMAIN_SCHEMA.as_ref().clone(), false),
        elements,
    )?))
}

/// Returns the winner's app IDs as an array scalar.
fn app_ids_scalar(app_ids: &[String]) -> KernelResult<Scalar> {
    Ok(Scalar::Array(ArrayData::try_new(
        ArrayType::new(DataType::STRING, false),
        app_ids.iter().map(String::as_str),
    )?))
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

/// The `add` and `remove` actions of a winner commit, with the winner version and `noRowsCopied`
/// as file constants.
static WINNER_ACTIONS_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    nullable (ADD_NAME): {
        not_null "path": STRING,
        not_null "dataChange": BOOLEAN,
        not_null (PARTITION_VALUES_FIELD): { STRING => nullable STRING },
    },
    nullable (REMOVE_NAME): {
        not_null "path": STRING,
        not_null "dataChange": BOOLEAN,
        nullable (PARTITION_VALUES_FIELD): { STRING => nullable STRING },
    },
    nullable (NO_ROWS_COPIED): BOOLEAN,
};

/// One row for each winner add or remove. An add sets `has_add` and the add's columns, and a
/// remove sets `has_remove` and the remove's columns. The aggregate of the winner file changes
/// takes the first non-null value of each column, so an add and a remove of one path meet in one
/// row. The add and the remove keep their partition values apart, so the add's values take
/// precedence whatever the row order.
static WINNER_FILE_ROW_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    not_null (FILE_ID_NAME): STRING,
    nullable (HAS_ADD): BOOLEAN,
    nullable (HAS_REMOVE): BOOLEAN,
    nullable (ADD_DATA_CHANGE): BOOLEAN,
    nullable (REMOVE_DATA_CHANGE): BOOLEAN,
    nullable (ADD_PARTITION_VALUES): { STRING => nullable STRING },
    nullable (REMOVE_PARTITION_VALUES): { STRING => nullable STRING },
    nullable (NO_ROWS_COPIED): BOOLEAN,
};

/// The columns of [`WINNER_FILE_ROW_SCHEMA`] that the aggregate keeps.
const FILE_ROW_VALUE_COLUMNS: [&str; 7] = [
    HAS_ADD,
    HAS_REMOVE,
    ADD_DATA_CHANGE,
    REMOVE_DATA_CHANGE,
    ADD_PARTITION_VALUES,
    REMOVE_PARTITION_VALUES,
    NO_ROWS_COPIED,
];

const HAS_ADD: &str = "has_add";
const HAS_REMOVE: &str = "has_remove";
const ADD_DATA_CHANGE: &str = "add_data_change";
const REMOVE_DATA_CHANGE: &str = "remove_data_change";
const ADD_PARTITION_VALUES: &str = "add_partition_values";
const REMOVE_PARTITION_VALUES: &str = "remove_partition_values";
const NO_ROWS_COPIED: &str = "no_rows_copied";
/// The struct that holds the physical partition values, before it is renamed to `partition`.
const PHYSICAL_PARTITION: &str = "physical_partition";

impl ConflictedTransaction<UpdateTable, Declarative> {
    /// Returns the options that parse the partition values of the winners. T without reads uses
    /// the default options.
    fn partition_value_options(&self) -> MapToStructOptions {
        self.transaction
            .staged_data_changes
            .reads
            .as_ref()
            .map(|reads| reads.partition_value_options.clone())
            .unwrap_or_default()
    }

    /// Builds the plan of the winner file changes. The plan reads each winner's commit file,
    /// pairs the add and the remove of each path, and adds the `partition` struct on a partitioned
    /// table.
    fn winner_file_changes_plan(&self) -> KernelResult<PlanBuilder> {
        let config = &self.transaction.state.effective_table_config;
        let winner_constants = self.conflict.winners.commits().iter().map(|winner| {
            let no_rows_copied = self.conflict.winner_no_rows_copied.get(&winner.version);
            (
                winner,
                vec![optional(no_rows_copied.copied(), DataType::BOOLEAN)],
            )
        });
        let actions = scan_winners_with_constants(
            winner_constants,
            &[NO_ROWS_COPIED],
            WINNER_ACTIONS_SCHEMA.clone(),
        )?;

        let partition_values =
            DataType::from(MapType::new(DataType::STRING, DataType::STRING, true));
        let adds = actions
            .clone()
            .filter(col!(ADD_NAME).is_not_null())?
            .project(
                Expression::struct_from([
                    col!(VERSION),
                    col!(ADD_NAME, "path"),
                    lit(true),
                    null_lit(DataType::BOOLEAN),
                    col!(ADD_NAME, "dataChange"),
                    null_lit(DataType::BOOLEAN),
                    col!(ADD_NAME, PARTITION_VALUES_FIELD),
                    null_lit(partition_values.clone()),
                    col!(NO_ROWS_COPIED),
                ]),
                WINNER_FILE_ROW_SCHEMA.clone(),
            )?;
        let removes = actions.filter(col!(REMOVE_NAME).is_not_null())?.project(
            Expression::struct_from([
                col!(VERSION),
                col!(REMOVE_NAME, "path"),
                null_lit(DataType::BOOLEAN),
                lit(true),
                null_lit(DataType::BOOLEAN),
                col!(REMOVE_NAME, "dataChange"),
                null_lit(partition_values),
                col!(REMOVE_NAME, PARTITION_VALUES_FIELD),
                col!(NO_ROWS_COPIED),
            ]),
            WINNER_FILE_ROW_SCHEMA.clone(),
        )?;

        let rows = PlanBuilder::union_all([adds, removes])?
            .aggregate_by(
                [column_name!(VERSION), column_name!(FILE_ID_NAME)],
                |aggs| {
                    FILE_ROW_VALUE_COLUMNS.iter().fold(aggs, |aggs, name| {
                        aggs.first_non_null(ColumnName::new([*name]))
                    })
                },
            )?;

        // The MapToStruct keys are physical names, and its output names come from the schema it
        // is given. So it builds the physical struct, and the final projection renames it.
        let logical = self.conflict.txn_facts.logical_partition_schema();
        let physical_names: Vec<String> = config.physical_partition_columns().collect();
        let partitioned = logical.num_fields() > 0;
        let rows = if partitioned {
            if physical_names.len() != logical.num_fields() {
                return Err(KernelError::internal_error(
                    "The physical and logical partition columns differ in number",
                ));
            }
            let physical = StructType::try_new(
                logical
                    .fields()
                    .zip(&physical_names)
                    .map(|(field, name)| StructField::nullable(name, field.data_type().clone())),
            )?;
            // The add's values come first. A remove may lack its values, so the add's
            // values fill the partition of a `dv_update` pair.
            let partition_values =
                Expression::coalesce([col!(ADD_PARTITION_VALUES), col!(REMOVE_PARTITION_VALUES)]);
            rows.project_patch(|patch| {
                patch.append(
                    StructField::nullable(PHYSICAL_PARTITION, physical),
                    Expression::map_to_struct(partition_values, self.partition_value_options()),
                )
            })?
        } else {
            rows
        };

        let mut columns = vec![
            col!(VERSION),
            col!(FILE_ID_NAME),
            Expression::case_when(
                [
                    (dv_update_predicate(), lit(CHANGE_KIND_DV_UPDATE)),
                    (
                        Predicate::eq(col!(HAS_ADD), lit(true)),
                        lit(CHANGE_KIND_ADD),
                    ),
                ],
                lit(CHANGE_KIND_REMOVE),
            ),
            Expression::from(Predicate::or_from([
                action_changes_data(HAS_ADD, ADD_DATA_CHANGE),
                action_changes_data(HAS_REMOVE, REMOVE_DATA_CHANGE),
            ])),
            col!(NO_ROWS_COPIED),
        ];
        if partitioned {
            columns.push(Expression::struct_from(
                physical_names
                    .iter()
                    .map(|name| Expression::column([PHYSICAL_PARTITION, name.as_str()])),
            ));
        }
        rows.project(
            Expression::struct_from(columns),
            winner_file_changes_schema(logical)?,
        )
    }
}

impl ConflictedTransaction<UpdateTable, Declarative> {
    /// Returns T's read files after the winners, as [`ConflictView::txn_read_files`] describes.
    ///
    /// The set starts with T's scan files. Each round runs [`grown_read_files_plan`] on the set of
    /// the round before. The rounds stop when a round adds no file. The round limit is one more
    /// than the number of winners, so a bug stops with an error.
    fn grown_read_files(&self, ex: &dyn ScopedPlanExecutor) -> KernelResult<RelationRef> {
        let Some(seed) = self
            .transaction
            .staged_data_changes
            .reads
            .as_ref()
            .and_then(|reads| reads.files.clone())
        else {
            let empty = empty_relation(TXN_READ_FILES_SCHEMA.clone())?;
            return ex.execute_and_retain("txn_read_files", empty.build()?);
        };
        let winners = self.winner_file_changes(ex)?;
        let mut current = ex.execute_and_retain(
            "txn_read_files",
            file_ids_plan(PlanBuilder::relation_source(seed))?.build()?,
        )?;
        // Each round's set contains the previous one, so equal distinct counts mean equal sets.
        let mut current_count = distinct_count(ex, &current)?;
        for _ in 0..=self.conflict.winners.commits().len() {
            let next = ex.execute_and_retain(
                "txn_read_files",
                grown_read_files_plan(&winners, &current)?.build()?,
            )?;
            let next_count = distinct_count(ex, &next)?;
            if next_count == current_count {
                return Ok(current);
            }
            current = next;
            current_count = next_count;
        }
        Err(KernelError::internal_error(
            "The read files of T did not reach a fixpoint within the number of winners plus one \
             rounds",
        ))
    }
}

/// The rows of one round of [`ConflictedTransaction::grown_read_files`]: the files of `current`,
/// and the files that a winner adds when it rewrites a file of `current` and copies rows.
///
/// A rewrite is a remove or a `dv_update` of a file in `current`, from a winner whose
/// `noRowsCopied` isn't true.
fn grown_read_files_plan(
    winners: &RelationRef,
    current: &RelationRef,
) -> KernelResult<PlanBuilder> {
    let rewriters = PlanBuilder::relation_source(winners.clone())
        .filter(Predicate::and(
            removes_file_predicate(),
            Predicate::distinct(col!("no_rows_copied"), lit(true)),
        ))?
        .semi_join(
            PlanBuilder::relation_source(current.clone()),
            [column_name!(FILE_ID_NAME)],
            [column_name!(FILE_ID_NAME)],
        )?;
    let added = PlanBuilder::relation_source(winners.clone())
        .filter(Predicate::eq(col!("change_kind"), lit(CHANGE_KIND_ADD)))?
        .semi_join(rewriters, [column_name!(VERSION)], [column_name!(VERSION)])?;
    deduplicated_files(PlanBuilder::union_all([
        PlanBuilder::relation_source(current.clone()),
        file_ids_plan(added)?,
    ])?)
}

/// Projects `files` to the `file_id` column of [`TXN_READ_FILES_SCHEMA`].
fn file_ids_plan(files: PlanBuilder) -> KernelResult<PlanBuilder> {
    files.project(
        Expression::struct_from([col!(FILE_ID_NAME)]),
        TXN_READ_FILES_SCHEMA.clone(),
    )
}

/// Returns `files` with each `file_id` once, with the schema of [`TXN_READ_FILES_SCHEMA`].
fn deduplicated_files(files: PlanBuilder) -> KernelResult<PlanBuilder> {
    file_ids_plan(files.aggregate_by([column_name!(FILE_ID_NAME)], |aggs| aggs)?)
}

/// The row count of a relation, as [`distinct_count`] returns it.
#[derive(ToSchema, TryFromStructData)]
struct RowCount {
    count: i64,
}

/// Returns the number of distinct `file_id` values of `files`, with one plan run.
fn distinct_count(ex: &dyn ScopedPlanExecutor, files: &RelationRef) -> KernelResult<i64> {
    let plan = deduplicated_files(PlanBuilder::relation_source(files.clone()))?
        .aggregate_ungrouped(|aggs| aggs.count_star())?
        .build()?;
    Ok(ex.execute_plan_into::<RowCount>(plan)?.count)
}

/// Returns whether a winner file has both an add and a remove of its path, which is a `dv_update`.
fn dv_update_predicate() -> Predicate {
    Predicate::and(
        Predicate::eq(col!(HAS_ADD), lit(true)),
        Predicate::eq(col!(HAS_REMOVE), lit(true)),
    )
}

/// Returns whether one action of a file row is a data change. The action must be present, and a
/// NULL `dataChange` counts as true.
fn action_changes_data(has_action: &str, data_change: &str) -> Predicate {
    Predicate::and(
        Predicate::eq(
            Expression::coalesce([Expression::column([has_action]), lit(false)]),
            lit(true),
        ),
        Predicate::eq(
            Expression::coalesce([Expression::column([data_change]), lit(true)]),
            lit(true),
        ),
    )
}

/// The column of the lookup that `txn_file_changes` reads.
const CHANGE: &str = "change";

/// Builds the rows of [`TXN_FILE_CHANGES_SCHEMA`] from the lookup of T's staged file changes.
/// The lookup holds only removes and deletion-vector updates, so every row that is not a
/// `dv_update` is a remove.
fn txn_file_changes_plan(lookup: &RelationRef) -> KernelResult<PlanBuilder> {
    let is_dv_update = Predicate::eq(col!(CHANGE), lit(DV_UPDATE_CHANGE));
    PlanBuilder::relation_source(lookup.clone()).project(
        Expression::struct_from([
            col!(FILE_ID_NAME),
            Expression::case_when(
                [(is_dv_update, lit(CHANGE_KIND_DV_UPDATE))],
                lit(CHANGE_KIND_REMOVE),
            ),
        ]),
        TXN_FILE_CHANGES_SCHEMA.clone(),
    )
}

/// The rows of one file pair before the aggregate of [`file_conflicts_plan`]. A side sets its own
/// columns, and the other side's columns are NULL. The aggregate keeps the first non-null value of
/// each column, so a file that both sides changed has the values of both.
static FILE_PAIR_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (FILE_ID_NAME): STRING,
    nullable (TXN_PRESENT): BOOLEAN,
    nullable (TXN_CHANGE): STRING,
    nullable (WINNER_PRESENT): BOOLEAN,
    nullable (WINNER_CHANGE): STRING,
};

/// The columns of [`FILE_PAIR_SCHEMA`] that the aggregate keeps.
const FILE_PAIR_VALUE_COLUMNS: [&str; 4] = [
    TXN_PRESENT,
    TXN_CHANGE,
    WINNER_PRESENT,
    WINNER_CHANGE,
];

/// The presence markers and the change columns of a T side or a winner side in
/// [`FILE_PAIR_SCHEMA`].
const TXN_PRESENT: &str = "txn_present";
const TXN_CHANGE: &str = "txn_change";
const WINNER_PRESENT: &str = "winner_present";
const WINNER_CHANGE: &str = "winner_change";

/// Builds the rows of [`FILE_CONFLICTS_SCHEMA`] for the winners at `versions`.
///
/// The IR has no inner join, so each winner has one branch. A branch pairs the rows of
/// `txn_changes` with the `remove` and `dv_update` rows of that winner in `winner_changes`, by
/// `file_id`. It keeps the files that both sides hold. The plan size grows with the number of
/// winners.
fn file_conflicts_plan(
    txn_changes: &RelationRef,
    winner_changes: &RelationRef,
    versions: &[Version],
) -> KernelResult<PlanBuilder> {
    if versions.is_empty() {
        return empty_relation(FILE_CONFLICTS_SCHEMA.clone());
    }
    let branches = versions
        .iter()
        .map(|&version| file_conflicts_at(txn_changes, winner_changes, version))
        .collect::<KernelResult<Vec<_>>>()?;
    PlanBuilder::union_all(branches)
}

/// Builds the branch of [`file_conflicts_plan`] for the winner at `version`.
fn file_conflicts_at(
    txn_changes: &RelationRef,
    winner_changes: &RelationRef,
    version: Version,
) -> KernelResult<PlanBuilder> {
    let version = version_as_i64(version)?;
    let txn_side = PlanBuilder::relation_source(txn_changes.clone()).project(
        Expression::struct_from([
            col!(FILE_ID_NAME),
            lit(true),
            col!("change_kind"),
            null_lit(DataType::BOOLEAN),
            null_lit(DataType::STRING),
        ]),
        FILE_PAIR_SCHEMA.clone(),
    )?;
    let winner_side = PlanBuilder::relation_source(winner_changes.clone())
        .filter(Predicate::and(
            Predicate::eq(col!(VERSION), lit(version)),
            removes_file_predicate(),
        ))?
        .project(
            Expression::struct_from([
                col!(FILE_ID_NAME),
                null_lit(DataType::BOOLEAN),
                null_lit(DataType::STRING),
                lit(true),
                col!("change_kind"),
            ]),
            FILE_PAIR_SCHEMA.clone(),
        )?;

    PlanBuilder::union_all([txn_side, winner_side])?
        .aggregate_by([column_name!(FILE_ID_NAME)], |aggs| {
            FILE_PAIR_VALUE_COLUMNS.iter().fold(aggs, |aggs, name| {
                aggs.first_non_null(ColumnName::new([*name]))
            })
        })?
        .filter(Predicate::and(
            col!(TXN_PRESENT).is_not_null(),
            col!(WINNER_PRESENT).is_not_null(),
        ))?
        .project(
            Expression::struct_from([
                col!(FILE_ID_NAME),
                lit(version),
                col!(WINNER_CHANGE),
                col!(TXN_CHANGE),
            ]),
            FILE_CONFLICTS_SCHEMA.clone(),
        )
}

#[cfg(test)]
mod tests {
    use ::test_utils::add_commit;
    use futures::executor::block_on;
    use rstest::rstest;
    use serde_json::{Value, json};
    use url::Url;

    use super::*;
    use crate::actions::deletion_vector::DeletionVectorDescriptor;
    use crate::arrow::array::{Array, AsArray, RecordBatch};
    use crate::arrow::compute::concat_batches;
    use crate::arrow::datatypes::{Int64Type, TimestampMicrosecondType};
    use crate::committer::FileSystemCommitter;
    use crate::engine::arrow_data::EngineDataArrowExt;
    use crate::engine::sync::SyncEngine;
    use crate::engine::sync::plan::{ScopedSyncPlanExecutor, SyncPlanExecutor};
    use crate::object_store::local::LocalFileSystem;
    use crate::plans::{Operation, Plan};
    use crate::schema::{StructField, schema_ref};
    use crate::snapshot::Snapshot;
    use crate::table_features::ColumnMappingMode;
    use crate::transaction::occ::{Conflict, ConflictKind, OccCheck, WinnerRule, detect_conflicts};
    use crate::unit_test_utils::metadata_action;
    use crate::transaction::create_table::create_table;
    use crate::transaction::data_layout::DataLayout;
    use crate::transaction::declarative::lookup::STAGED_FILE_LOOKUP_SCHEMA;
    use crate::transaction::declarative::test_utils::{
        commit_actions, create_test_table, declarative_append, inline_dv, stage_add, stage_new_dv,
        stage_removes, stage_scan_rows,
    };
    use crate::transaction::{
        CommitResult, FILE_ID_SCHEMA, Reads, Transaction, UpdateTableOperation,
    };
    use crate::{Error, Result};
    use tempfile::TempDir;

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

    /// Writes the metadata commit at `version` of the table at `url`: version 0's metadata, with
    /// `delta.isolationLevel` set to `value`, or removed when `value` is `None`.
    fn write_isolation_level(url: &Url, version: Version, value: Option<&str>) -> Result<()> {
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
        write_winners(url, &[(version, vec![json!({"metaData": metadata})])]);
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

    /// Returns the conflicted transaction, or an error when `result` is not a conflict.
    fn into_conflicted(
        result: CommitResult<UpdateTable, Declarative>,
    ) -> Result<ConflictedTransaction<UpdateTable, Declarative>> {
        let CommitResult::Conflicted(conflicted) = result else {
            return Err(KernelError::generic("Expected a conflicted commit").into());
        };
        Ok(conflicted)
    }

    /// Like [`commit_after_winners`], and returns the conflicted transaction.
    fn conflict_after_winners(
        url: &Url,
        engine: &SyncEngine,
        executor: &ScopedSyncPlanExecutor,
        txn: Transaction<UpdateTable, Declarative>,
        winners: &[(Version, Vec<Value>)],
    ) -> Result<ConflictedTransaction<UpdateTable, Declarative>> {
        into_conflicted(commit_after_winners(url, engine, executor, txn, winners)?)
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

    /// The `tags` map of `row`, or `None` when the map is null. A NULL value is `None`.
    fn tags(batch: &RecordBatch, row: usize) -> Option<Vec<(String, Option<String>)>> {
        let map = batch.column_by_name("tags").unwrap().as_map();
        if map.is_null(row) {
            return None;
        }
        let entries = map.value(row);
        let keys = entries.column(0).as_string::<i32>();
        let values = entries.column(1).as_string::<i32>();
        Some(
            keys.iter()
                .zip(values.iter())
                .map(|(key, value)| (key.unwrap().to_string(), value.map(str::to_string)))
                .collect(),
        )
    }

    /// The `domains` of `row`, as `(domain, configuration, removed)`.
    fn domains(batch: &RecordBatch, row: usize) -> Vec<(String, Option<String>, bool)> {
        let list = batch.column_by_name("domains").unwrap().as_list::<i32>();
        let elements = list.value(row);
        let elements = elements.as_struct();
        let domain = elements
            .column_by_name("domain")
            .unwrap()
            .as_string::<i32>();
        let configuration = elements
            .column_by_name("configuration")
            .unwrap()
            .as_string::<i32>();
        let removed = elements.column_by_name("removed").unwrap().as_boolean();
        (0..elements.len())
            .map(|i| {
                (
                    domain.value(i).to_string(),
                    configuration
                        .is_valid(i)
                        .then(|| configuration.value(i).to_string()),
                    removed.value(i),
                )
            })
            .collect()
    }

    /// The `app_ids` of `row`.
    fn app_ids(batch: &RecordBatch, row: usize) -> Vec<String> {
        let list = batch.column_by_name("app_ids").unwrap().as_list::<i32>();
        list.value(row)
            .as_string::<i32>()
            .iter()
            .map(|id| id.unwrap().to_string())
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
        // Row 2 has no `commitInfo`, so its tags are absent.
        assert_eq!(bools(&batch, "no_rows_copied"), vec![Some(false), None]);
        assert_eq!(
            bools(&batch, "identity_only_metadata_update"),
            vec![Some(true), None]
        );
        assert_eq!(
            tags(&batch, 0),
            Some(vec![
                (
                    "delta.identity.schemaUpdate".to_string(),
                    Some("true".to_string())
                ),
                ("noRowsCopied".to_string(), Some("false".to_string())),
                ("restoresDeletedRows".to_string(), Some("true".to_string())),
            ])
        );
        assert_eq!(tags(&batch, 1), None);
        assert_eq!(bools(&batch, "has_protocol"), vec![Some(false), Some(true)]);
        assert_eq!(bools(&batch, "has_metadata"), vec![Some(false), Some(true)]);
        assert_eq!(
            bools(&batch, "is_manifest_commit"),
            vec![Some(false), Some(false)]
        );
        assert_eq!(
            domains(&batch, 0),
            vec![
                (
                    "delta.rowTracking".to_string(),
                    Some("{\"rowIdHighWaterMark\":42}".to_string()),
                    false,
                ),
                (
                    "my.domain".to_string(),
                    Some("{\"k\":\"v\"}".to_string()),
                    false
                ),
                ("removed.domain".to_string(), Some("{}".to_string()), true),
            ]
        );
        assert!(domains(&batch, 1).is_empty());
        assert_eq!(app_ids(&batch, 0), vec!["app-a", "app-b"]);
        assert!(app_ids(&batch, 1).is_empty());
        assert_eq!(
            longs(&batch, "row_id_high_water_mark"),
            vec![Some(42), None]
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
        write_isolation_level(&url, 1, configured)?;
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
        write_isolation_level(&url, 1, Some("snapshotIsolationPlus"))?;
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

    #[rstest]
    #[case::lower_case("true", true)]
    #[case::mixed_case("True", true)]
    #[case::upper_case_false("FALSE", false)]
    fn winner_boolean_tag_is_read_in_any_case(
        #[case] value: &str,
        #[case] expected: bool,
    ) -> Result<()> {
        let (url, _dir) = create_test_table(&[])?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        let txn = declarative_append(&url, &engine)?;
        let winners = [(
            1,
            vec![json!({"commitInfo": {"operation": "WRITE", "tags": {"noRowsCopied": value}}})],
        )];
        let conflicted = conflict_after_winners(&url, &engine, &executor, txn, &winners)?;

        let batch = execute_one_batch(&executor, conflicted.winner_commits().build()?)?;

        assert_eq!(bools(&batch, "no_rows_copied"), vec![Some(expected)]);
        Ok(())
    }

    #[test]
    fn winner_tag_that_is_not_a_boolean_fails_the_conflict() -> Result<()> {
        let (url, _dir) = create_test_table(&[])?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        let txn = declarative_append(&url, &engine)?;
        let winners = [(
            1,
            vec![json!({"commitInfo": {"operation": "WRITE", "tags": {"noRowsCopied": "yes"}}})],
        )];

        let result = commit_after_winners(&url, &engine, &executor, txn, &winners);

        assert!(matches!(
            result,
            Err(Error::Kernel(KernelError::Generic(msg))) if msg.contains("noRowsCopied")
        ));
        Ok(())
    }

    #[test]
    fn winner_tag_with_a_null_value_is_a_null_map_value() -> Result<()> {
        let (url, _dir) = create_test_table(&[])?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        let txn = declarative_append(&url, &engine)?;
        let winners = [(
            1,
            vec![json!({"commitInfo": {
                "operation": "WRITE",
                "tags": {"noRowsCopied": "true", "custom": null},
            }})],
        )];
        let conflicted = conflict_after_winners(&url, &engine, &executor, txn, &winners)?;

        let batch = execute_one_batch(&executor, conflicted.winner_commits().build()?)?;

        assert_eq!(
            tags(&batch, 0),
            Some(vec![
                ("custom".to_string(), None),
                ("noRowsCopied".to_string(), Some("true".to_string())),
            ])
        );
        assert_eq!(bools(&batch, "no_rows_copied"), vec![Some(true)]);
        Ok(())
    }

    #[test]
    fn winner_with_a_null_tag_value_still_reports_a_landed_attempt() -> Result<()> {
        let (url, _dir) = create_test_table(&[])?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        let txn = declarative_append(&url, &engine)?;
        let txn_id = txn.state.txn_id.clone();
        let winners = [(
            1,
            vec![json!({"commitInfo": {
                "operation": "WRITE",
                "txnId": txn_id,
                "tags": {"custom": null},
            }})],
        )];

        let result = commit_after_winners(&url, &engine, &executor, txn, &winners)?;

        result.unwrap_committed();
        Ok(())
    }

    /// A landed attempt is found before a later winner's malformed configuration is read.
    #[test]
    fn landed_attempt_wins_over_a_malformed_row_tracking_configuration_in_a_later_winner()
    -> Result<()> {
        let (url, _dir) = create_test_table(&[])?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        let txn = declarative_append(&url, &engine)?;
        let txn_id = txn.state.txn_id.clone();
        let winners = [
            (
                1,
                vec![json!({"commitInfo": {"operation": "WRITE", "txnId": txn_id}})],
            ),
            (
                2,
                vec![
                    json!({"commitInfo": {"operation": "WRITE"}}),
                    json!({"domainMetadata": {
                        "domain": "delta.rowTracking",
                        "configuration": "{\"rowIdHighWaterMark\":",
                        "removed": false,
                    }}),
                ],
            ),
        ];

        let result = commit_after_winners(&url, &engine, &executor, txn, &winners)?;

        result.unwrap_committed();
        Ok(())
    }

    /// A malformed live row-tracking configuration fails the conflict and names its winner. The
    /// winner at version 1 keeps a valid mark, and that mark is not returned.
    #[rstest]
    #[case::invalid_json("{\"rowIdHighWaterMark\":")]
    #[case::mark_not_a_long("{\"rowIdHighWaterMark\":\"42\"}")]
    fn malformed_row_tracking_configuration_fails_the_conflict_naming_its_winner(
        #[case] configuration: &str,
    ) -> Result<()> {
        let (url, _dir) = create_test_table(&[])?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        let txn = declarative_append(&url, &engine)?;
        let winners = [
            (
                1,
                vec![
                    json!({"commitInfo": {"operation": "WRITE"}}),
                    json!({"domainMetadata": {
                        "domain": "delta.rowTracking",
                        "configuration": "{\"rowIdHighWaterMark\":42}",
                        "removed": false,
                    }}),
                ],
            ),
            (
                2,
                vec![
                    json!({"commitInfo": {"operation": "WRITE"}}),
                    json!({"domainMetadata": {
                        "domain": "delta.rowTracking",
                        "configuration": configuration,
                        "removed": false,
                    }}),
                ],
            ),
        ];

        let result = commit_after_winners(&url, &engine, &executor, txn, &winners);

        assert!(matches!(
            result,
            Err(Error::Kernel(KernelError::Generic(msg))) if msg.contains("version 2")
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

    /// The `file_id` values of the rows of `relation`, sorted. A relation has no row order, and
    /// `txn_read_files` deduplicates its files with an aggregate.
    fn file_ids(executor: &dyn ScopedPlanExecutor, relation: RelationRef) -> Result<Vec<String>> {
        let plan = PlanBuilder::relation_source(relation).build()?;
        let batches = execute_batches(executor, plan)?;
        let mut ids = Vec::new();
        for batch in &batches {
            ids.extend(strings(batch, "file_id").into_iter().flatten());
        }
        ids.sort();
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
                ..Default::default()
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
            ..Default::default()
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

    /// Writes `winners`, then commits `txn` as staged, which conflicts with them.
    fn conflict_with_winners(
        url: &Url,
        engine: &SyncEngine,
        executor: &ScopedSyncPlanExecutor,
        txn: Transaction<UpdateTable, Declarative>,
        winners: &[(Version, Vec<Value>)],
    ) -> Result<ConflictedTransaction<UpdateTable, Declarative>> {
        write_winners(url, winners);
        into_conflicted(txn.commit_declarative(engine, executor)?)
    }

    /// A winner `commitInfo` with the given `tags`, if any.
    fn commit_info(tags: Option<Value>) -> Value {
        let mut info = json!({"operation": "WRITE"});
        if let Some(tags) = tags {
            info["tags"] = tags;
        }
        json!({"commitInfo": info})
    }

    /// The `deletionVector` JSON of `dv`.
    fn dv_json(dv: &DeletionVectorDescriptor) -> Value {
        json!({
            "storageType": dv.storage_type.to_string(),
            "pathOrInlineDv": dv.path_or_inline_dv,
            "sizeInBytes": dv.size_in_bytes,
            "cardinality": dv.cardinality,
        })
    }

    /// A winner `add` with a deletion vector, if `deletion_vector` is set.
    fn add_json(
        path: &str,
        deletion_vector: Option<&DeletionVectorDescriptor>,
        data_change: bool,
    ) -> Value {
        json!({"add": {
            "path": path,
            "partitionValues": {},
            "size": 1,
            "modificationTime": 1,
            "dataChange": data_change,
            "deletionVector": deletion_vector.map(dv_json),
        }})
    }

    /// A winner `remove` with a deletion vector, if `deletion_vector` is set.
    fn remove_json(
        path: &str,
        deletion_vector: Option<&DeletionVectorDescriptor>,
        data_change: bool,
    ) -> Value {
        json!({"remove": {
            "path": path,
            "partitionValues": {},
            "dataChange": data_change,
            "deletionVector": deletion_vector.map(dv_json),
        }})
    }

    /// The winners of the winner file change tests, at versions 1 to 6. Each row of
    /// `winner_file_changes` comes from one of these actions.
    fn file_change_winners() -> Result<Vec<(Version, Vec<Value>)>> {
        Ok(vec![
            (
                1,
                vec![commit_info(None), add_json("new.parquet", None, false)],
            ),
            (
                2,
                vec![
                    commit_info(Some(json!({"noRowsCopied": "false"}))),
                    remove_json("gone.parquet", None, true),
                ],
            ),
            (
                3,
                vec![
                    commit_info(Some(json!({"noRowsCopied": "true"}))),
                    remove_json("delete.parquet", Some(&inline_dv(&[2])?), true),
                    add_json("delete.parquet", Some(&inline_dv(&[2, 5, 7])?), true),
                ],
            ),
            (
                4,
                vec![
                    commit_info(Some(json!({"restoresDeletedRows": "true"}))),
                    remove_json("restore.parquet", Some(&inline_dv(&[2, 4])?), true),
                    add_json("restore.parquet", Some(&inline_dv(&[4])?), true),
                ],
            ),
            (
                5,
                vec![
                    commit_info(None),
                    remove_json("first.parquet", None, true),
                    add_json("first.parquet", Some(&inline_dv(&[1])?), true),
                ],
            ),
            (
                6,
                vec![
                    commit_info(None),
                    remove_json("partial.parquet", None, true),
                    add_json("partial.parquet", Some(&inline_dv(&[9])?), false),
                ],
            ),
        ])
    }

    /// Commits a DV-update T that reads `read_paths`, after `winners`. Returns the file IDs of
    /// `txn_read_files`.
    fn read_files_after_winners(
        read_paths: &[&str],
        winners: &[(Version, Vec<Value>)],
    ) -> Result<Vec<String>> {
        let (url, _dir) = create_test_table(&[("delta.enableDeletionVectors", "true")])?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        // Version 1 adds `a.parquet` and `b.parquet`, and T reads version 1.
        let mut setup = declarative_append(&url, &engine)?;
        let stats_schema = setup.stats_schema()?;
        setup.add_files_ref(stage_add(
            &executor,
            &stats_schema,
            "a.parquet",
            10,
            Some(10),
        )?);
        setup.add_files_ref(stage_add(
            &executor,
            &stats_schema,
            "b.parquet",
            10,
            Some(10),
        )?);
        setup
            .commit_declarative(&engine, &executor)?
            .unwrap_committed();

        let read_snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
        let mut txn = declarative_append(&url, &engine)?;
        let rows = read_paths.iter().map(|path| vec![(*path).into()]).collect();
        let read_files = executor.execute_and_retain(
            "read_files",
            PlanBuilder::values(FILE_ID_SCHEMA.clone(), rows)?.build()?,
        )?;
        txn.reads(Reads {
            files: Some(read_files),
            ..Default::default()
        });
        txn.update_deletion_vectors_ref(
            stage_new_dv(&executor, "b.parquet", &inline_dv(&[1, 4])?)?,
            stage_scan_rows(&executor, &engine, &read_snapshot)?,
        );
        let conflicted = conflict_with_winners(&url, &engine, &executor, txn, winners)?;

        let relation = conflicted.txn_read_files(&executor)?;
        file_ids(&executor, relation)
    }

    /// A winner that rewrites a file that T read adds the file it writes, so the read files of T
    /// hold both files.
    #[test]
    fn txn_read_files_grows_with_the_file_that_a_winner_rewrites() -> Result<()> {
        let winner = vec![
            commit_info(None),
            remove_json("a.parquet", None, true),
            add_json("c.parquet", None, true),
        ];
        let files = read_files_after_winners(&["a.parquet"], &[(2, winner)])?;
        assert_eq!(files, vec!["a.parquet", "c.parquet"]);
        Ok(())
    }

    /// A winner with `noRowsCopied` set adds no file to the read files of T.
    #[test]
    fn txn_read_files_does_not_grow_with_a_winner_that_copies_no_rows() -> Result<()> {
        let winner = vec![
            commit_info(Some(json!({"noRowsCopied": "true"}))),
            remove_json("a.parquet", None, true),
            add_json("c.parquet", None, true),
        ];
        let files = read_files_after_winners(&["a.parquet"], &[(2, winner)])?;
        assert_eq!(files, vec!["a.parquet"]);
        Ok(())
    }

    /// A winner that rewrites `a.parquet` into `c.parquet` adds `c.parquet` to the read files of
    /// T, unless the winner sets `noRowsCopied` to true. A DV update of `a.parquet` counts as a
    /// rewrite.
    #[rstest]
    #[case::remove_tag_absent(None, false, true)]
    #[case::remove_tag_false(Some("false"), false, true)]
    #[case::remove_tag_true(Some("true"), false, false)]
    #[case::dv_update_tag_absent(None, true, true)]
    #[case::dv_update_tag_false(Some("false"), true, true)]
    #[case::dv_update_tag_true(Some("true"), true, false)]
    fn read_files_grow_through_a_rewrite_unless_it_copies_no_rows(
        #[case] no_rows_copied: Option<&str>,
        #[case] dv_update: bool,
        #[case] grows: bool,
    ) -> Result<()> {
        let mut winner = vec![commit_info(
            no_rows_copied.map(|value| json!({"noRowsCopied": value})),
        )];
        winner.push(remove_json("a.parquet", None, true));
        if dv_update {
            winner.push(add_json("a.parquet", Some(&inline_dv(&[2])?), true));
        }
        winner.push(add_json("c.parquet", None, true));
        let files = read_files_after_winners(&["a.parquet"], &[(2, winner)])?;
        let expected = if grows {
            vec!["a.parquet", "c.parquet"]
        } else {
            vec!["a.parquet"]
        };
        assert_eq!(files, expected);
        Ok(())
    }

    /// Winner 2 rewrites `a.parquet` into `c.parquet`, and winner 3 rewrites `c.parquet` into
    /// `e.parquet`. Winner 4 updates the deletion vector of `e.parquet`. Each round adds one file,
    /// so the read files need two rounds to reach `a.parquet`, `c.parquet` and `e.parquet`.
    #[test]
    fn read_files_grow_through_a_chain_of_rewrites() -> Result<()> {
        let winners = [
            (
                2,
                vec![
                    commit_info(None),
                    remove_json("a.parquet", None, true),
                    add_json("c.parquet", None, true),
                ],
            ),
            (
                3,
                vec![
                    commit_info(None),
                    remove_json("c.parquet", None, true),
                    add_json("e.parquet", None, true),
                ],
            ),
            (
                4,
                vec![
                    commit_info(None),
                    remove_json("e.parquet", None, true),
                    add_json("e.parquet", Some(&inline_dv(&[1])?), true),
                ],
            ),
        ];
        let files = read_files_after_winners(&["a.parquet"], &winners)?;
        assert_eq!(files, vec!["a.parquet", "c.parquet", "e.parquet"]);
        Ok(())
    }

    /// T lists `a.parquet` twice. Winner 2 rewrites it into `c.parquet`, and the duplicate
    /// `a.parquet` counts once.
    #[test]
    fn read_files_grow_when_t_lists_a_read_file_twice() -> Result<()> {
        let winner = vec![
            commit_info(None),
            remove_json("a.parquet", None, true),
            add_json("c.parquet", None, true),
        ];
        let files = read_files_after_winners(&["a.parquet", "a.parquet"], &[(2, winner)])?;
        assert_eq!(files, vec!["a.parquet", "c.parquet"]);
        Ok(())
    }

    /// A T whose scan returned no file has no read files, and no winner can grow the set.
    #[test]
    fn read_files_of_a_scan_with_no_file_are_empty() -> Result<()> {
        // The winner rewrites `a.parquet`, which T did not read, and adds `c.parquet`.
        let winner = vec![
            commit_info(None),
            remove_json("a.parquet", None, true),
            add_json("c.parquet", None, true),
        ];
        let files = read_files_after_winners(&[], &[(2, winner)])?;
        assert!(files.is_empty());
        Ok(())
    }

    /// The version, operation and kind of a conflict, for comparison.
    type ConflictSummary = (Version, Option<String>, ConflictKind);

    fn conflict_summary(conflict: Option<Conflict>) -> Option<ConflictSummary> {
        conflict.map(|conflict| {
            (
                conflict.version(),
                conflict.operation().map(str::to_string),
                conflict.kind(),
            )
        })
    }

    /// A winner that deletes rows of `path`: its deletion vector goes from `before` to `after`.
    fn delete_winner(path: &str, before: Option<&[u64]>, after: &[u64]) -> Result<Vec<Value>> {
        let before = before.map(inline_dv).transpose()?;
        Ok(vec![
            json!({"commitInfo": {"operation": "DELETE", "tags": {"noRowsCopied": "true"}}}),
            remove_json(path, before.as_ref(), true),
            add_json(path, Some(&inline_dv(after)?), true),
        ])
    }

    /// A winner that re-adds `a.parquet` with a deletion vector that T's deletion-vector update
    /// read. The winner's add is a read-append conflict for T.
    #[test]
    fn dv_update_winner_reports_a_read_append_conflict() -> Result<()> {
        let (url, _dir) = create_test_table(&[("delta.enableDeletionVectors", "true")])?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        // Version 1 adds `a.parquet`, and T reads version 1.
        let mut setup = declarative_append(&url, &engine)?;
        let stats_schema = setup.stats_schema()?;
        setup.add_files_ref(stage_add(
            &executor,
            &stats_schema,
            "a.parquet",
            10,
            Some(10),
        )?);
        setup
            .commit_declarative(&engine, &executor)?
            .unwrap_committed();

        let read_snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
        let mut txn = declarative_append(&url, &engine)?;
        let read_files = executor.execute_and_retain(
            "read_files",
            PlanBuilder::values(FILE_ID_SCHEMA.clone(), vec![vec!["a.parquet".into()]])?.build()?,
        )?;
        txn.reads(Reads {
            files: Some(read_files),
            ..Default::default()
        });
        txn.update_deletion_vectors_ref(
            stage_new_dv(&executor, "a.parquet", &inline_dv(&[5, 7])?)?,
            stage_scan_rows(&executor, &engine, &read_snapshot)?,
        );
        let winners = [(2, delete_winner("a.parquet", None, &[2, 3, 8])?)];
        let conflicted = conflict_with_winners(&url, &engine, &executor, txn, &winners)?;

        let detected = conflict_summary(detect_conflicts(
            &conflicted,
            &executor,
        )?);
        let expected = (
            2,
            Some("DELETE".to_string()),
            ConflictKind::Occ(OccCheck::ReadAppend),
        );
        assert_eq!(detected, Some(expected));
        Ok(())
    }

    /// A winner that changes the table metadata breaks the metadata rule.
    #[test]
    fn metadata_winner_reports_a_metadata_conflict() -> Result<()> {
        let (url, _dir) = create_test_table(&[])?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        let txn = declarative_append(&url, &engine)?;
        let metadata = metadata_action("test-table", &schema_ref! { nullable "id": LONG }, 0);
        let winners = [(
            1,
            vec![commit_info(None), serde_json::to_value(metadata).unwrap()],
        )];
        let conflicted = conflict_with_winners(&url, &engine, &executor, txn, &winners)?;

        let detected = conflict_summary(detect_conflicts(
            &conflicted,
            &executor,
        )?);
        let expected = (
            1,
            Some("WRITE".to_string()),
            ConflictKind::Winner(WinnerRule::MetadataChanged),
        );
        assert_eq!(detected, Some(expected));
        Ok(())
    }

    /// Under WriteSerializable, a blind-append winner gives no conflict when T changes no metadata.
    #[test]
    fn blind_append_winner_under_write_serializable_gives_no_conflict() -> Result<()> {
        let (url, _dir) = create_test_table(&[])?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        // Version 1 sets the isolation level, and T reads version 1.
        write_isolation_level(&url, 1, Some("WriteSerializable"))?;
        let txn = declarative_append(&url, &engine)?;
        let blind_append = json!({"commitInfo": {"operation": "WRITE", "isBlindAppend": true}});
        let winners = [(2, vec![blind_append, add_json("h", None, true)])];
        let conflicted = conflict_with_winners(&url, &engine, &executor, txn, &winners)?;

        let detected = conflict_summary(detect_conflicts(
            &conflicted,
            &executor,
        )?);
        assert_eq!(detected, None);
        Ok(())
    }

    /// One row of [`ConflictView::file_conflicts`].
    #[derive(Debug, PartialEq)]
    struct FileConflictRow {
        file_id: String,
        version: i64,
        winner_change: String,
        txn_change: String,
    }

    /// A row of [`TXN_FILE_CHANGES_SCHEMA`] for T's `change_kind` of `file_id`.
    fn txn_row(file_id: &str, change_kind: &str) -> Vec<Scalar> {
        vec![file_id.into(), change_kind.into()]
    }

    /// A row of [`WINNER_FILE_CHANGES_SCHEMA`] for the winner at `version`. The helper always
    /// sets `data_change` to true.
    fn winner_row(
        version: i64,
        file_id: &str,
        change_kind: &str,
        no_rows_copied: Option<bool>,
    ) -> Vec<Scalar> {
        vec![
            version.into(),
            file_id.into(),
            change_kind.into(),
            true.into(),
            optional(no_rows_copied, DataType::BOOLEAN),
        ]
    }

    /// Reads the rows of the `file_conflicts` `plan`, sorted by `file_id` and version.
    fn read_file_conflicts(
        executor: &dyn ScopedPlanExecutor,
        plan: Plan,
    ) -> Result<Vec<FileConflictRow>> {
        let mut rows = Vec::new();
        for batch in execute_batches(executor, plan)? {
            let file_ids = strings(&batch, "file_id");
            let versions = longs(&batch, "version");
            let winner_kinds = strings(&batch, "winner_change");
            let txn_kinds = strings(&batch, "txn_change");
            for row in 0..batch.num_rows() {
                rows.push(FileConflictRow {
                    file_id: file_ids[row].clone().unwrap(),
                    version: versions[row].unwrap(),
                    winner_change: winner_kinds[row].clone().unwrap(),
                    txn_change: txn_kinds[row].clone().unwrap(),
                });
            }
        }
        rows.sort_by_key(|row| (row.file_id.clone(), row.version));
        Ok(rows)
    }

    /// Retains `txn_rows` and `winner_rows` in `executor`, and reads the `file_conflicts` rows of
    /// the winners at `versions`.
    fn file_conflict_rows(
        executor: &dyn ScopedPlanExecutor,
        txn_rows: Vec<Vec<Scalar>>,
        winner_rows: Vec<Vec<Scalar>>,
        versions: &[Version],
    ) -> Result<Vec<FileConflictRow>> {
        let txn_changes = executor.execute_and_retain(
            "txn_changes",
            PlanBuilder::values(TXN_FILE_CHANGES_SCHEMA.clone(), txn_rows)?.build()?,
        )?;
        let winner_changes = executor.execute_and_retain(
            "winner_changes",
            PlanBuilder::values(WINNER_FILE_CHANGES_SCHEMA.clone(), winner_rows)?.build()?,
        )?;
        let plan = file_conflicts_plan(&txn_changes, &winner_changes, versions)?.build()?;
        read_file_conflicts(executor, plan)
    }

    #[test]
    fn each_winner_that_changes_a_file_gives_one_row() -> Result<()> {
        let executor = SyncPlanExecutor::default().get_scoped();
        let rows = file_conflict_rows(
            &executor,
            vec![txn_row("f.parquet", "dv_update")],
            vec![
                winner_row(1, "f.parquet", "dv_update", Some(true)),
                winner_row(2, "f.parquet", "dv_update", Some(false)),
            ],
            &[1, 2],
        )?;

        assert_eq!(
            rows,
            vec![
                FileConflictRow {
                    file_id: "f.parquet".to_string(),
                    version: 1,
                    winner_change: "dv_update".to_string(),
                    txn_change: "dv_update".to_string(),
                },
                FileConflictRow {
                    file_id: "f.parquet".to_string(),
                    version: 2,
                    winner_change: "dv_update".to_string(),
                    txn_change: "dv_update".to_string(),
                },
            ]
        );
        Ok(())
    }

    #[test]
    fn only_one_side_or_a_winner_add_gives_no_row() -> Result<()> {
        let executor = SyncPlanExecutor::default().get_scoped();
        let rows = file_conflict_rows(
            &executor,
            vec![
                txn_row("t.parquet", "dv_update"),
                txn_row("added.parquet", "remove"),
            ],
            vec![
                winner_row(1, "w.parquet", "remove", None),
                winner_row(1, "added.parquet", "add", None),
            ],
            &[1],
        )?;

        assert!(rows.is_empty());
        Ok(())
    }

    #[test]
    fn no_winner_versions_give_no_rows() -> Result<()> {
        let executor = SyncPlanExecutor::default().get_scoped();
        let rows = file_conflict_rows(
            &executor,
            vec![txn_row("f.parquet", "dv_update")],
            vec![winner_row(1, "f.parquet", "dv_update", Some(true))],
            &[],
        )?;

        assert!(rows.is_empty());
        Ok(())
    }

    #[test]
    fn file_conflicts_pairs_the_changes_of_a_real_conflict() -> Result<()> {
        let (url, _dir) = create_test_table(&[("delta.enableDeletionVectors", "true")])?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        // Version 1 adds `a.parquet` and `b.parquet`, and T reads version 1.
        let mut setup = declarative_append(&url, &engine)?;
        let stats_schema = setup.stats_schema()?;
        setup.add_files_ref(stage_add(
            &executor,
            &stats_schema,
            "a.parquet",
            10,
            Some(10),
        )?);
        setup.add_files_ref(stage_add(
            &executor,
            &stats_schema,
            "b.parquet",
            10,
            Some(10),
        )?);
        setup
            .commit_declarative(&engine, &executor)?
            .unwrap_committed();

        let read_snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
        let mut txn = declarative_append(&url, &engine)?;
        stage_removes(&mut txn, &executor, &["a.parquet"])?;
        txn.update_deletion_vectors_ref(
            stage_new_dv(&executor, "b.parquet", &inline_dv(&[1, 4])?)?,
            stage_scan_rows(&executor, &engine, &read_snapshot)?,
        );
        // Winner 2 removes `a.parquet`. Winner 3 gives `b.parquet` a new deletion vector.
        let winners = [
            (
                2,
                vec![commit_info(None), remove_json("a.parquet", None, true)],
            ),
            (
                3,
                vec![
                    commit_info(Some(json!({"noRowsCopied": "true"}))),
                    remove_json("b.parquet", None, true),
                    add_json("b.parquet", Some(&inline_dv(&[1, 4, 6])?), true),
                ],
            ),
        ];
        let conflicted = conflict_with_winners(&url, &engine, &executor, txn, &winners)?;

        let relation = conflicted.file_conflicts(&executor)?;
        let rows = read_file_conflicts(&executor, PlanBuilder::relation_source(relation).build()?)?;

        assert_eq!(
            rows,
            vec![
                FileConflictRow {
                    file_id: "a.parquet".to_string(),
                    version: 2,
                    winner_change: "remove".to_string(),
                    txn_change: "remove".to_string(),
                },
                FileConflictRow {
                    file_id: "b.parquet".to_string(),
                    version: 3,
                    winner_change: "dv_update".to_string(),
                    txn_change: "dv_update".to_string(),
                },
            ]
        );
        Ok(())
    }

    /// One row of [`ConflictView::winner_file_changes`].
    #[derive(Debug, PartialEq)]
    struct FileChangeRow {
        version: i64,
        file_id: String,
        change_kind: String,
        data_change: bool,
        no_rows_copied: Option<bool>,
    }

    /// Reads the rows of `plan`, sorted by version and `file_id`.
    fn file_change_rows(
        executor: &dyn ScopedPlanExecutor,
        plan: Plan,
    ) -> Result<Vec<FileChangeRow>> {
        let mut rows = Vec::new();
        for batch in execute_batches(executor, plan)? {
            let versions = longs(&batch, "version");
            let file_ids = strings(&batch, "file_id");
            let kinds = strings(&batch, "change_kind");
            let data_changes = bools(&batch, "data_change");
            let copied = bools(&batch, "no_rows_copied");
            for row in 0..batch.num_rows() {
                rows.push(FileChangeRow {
                    version: versions[row].unwrap(),
                    file_id: file_ids[row].clone().unwrap(),
                    change_kind: kinds[row].clone().unwrap(),
                    data_change: data_changes[row].unwrap(),
                    no_rows_copied: copied[row],
                });
            }
        }
        rows.sort_by_key(|row| (row.version, row.file_id.clone()));
        Ok(rows)
    }

    #[test]
    fn winner_file_changes_classifies_each_winner_file_change() -> Result<()> {
        let (url, _dir) = create_test_table(&[("delta.enableDeletionVectors", "true")])?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        let txn = declarative_append(&url, &engine)?;
        let conflicted =
            conflict_with_winners(&url, &engine, &executor, txn, &file_change_winners()?)?;

        let relation = conflicted.winner_file_changes(&executor)?;
        let rows = file_change_rows(&executor, PlanBuilder::relation_source(relation).build()?)?;

        let row = |version, file: &str, kind: &str| FileChangeRow {
            version,
            file_id: file.to_string(),
            change_kind: kind.to_string(),
            data_change: true,
            no_rows_copied: None,
        };
        assert_eq!(
            rows,
            vec![
                FileChangeRow {
                    data_change: false,
                    ..row(1, "new.parquet", "add")
                },
                FileChangeRow {
                    no_rows_copied: Some(false),
                    ..row(2, "gone.parquet", "remove")
                },
                FileChangeRow {
                    no_rows_copied: Some(true),
                    ..row(3, "delete.parquet", "dv_update")
                },
                row(4, "restore.parquet", "dv_update"),
                row(5, "first.parquet", "dv_update"),
                // The remove has `dataChange` true and the add has it false: a data change.
                row(6, "partial.parquet", "dv_update"),
            ]
        );
        Ok(())
    }

    #[test]
    fn winner_file_changes_returns_the_same_relation_on_a_second_call() -> Result<()> {
        let (url, _dir) = create_test_table(&[])?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        let txn = declarative_append(&url, &engine)?;
        let winners = [(
            1,
            vec![commit_info(None), add_json("a.parquet", None, true)],
        )];
        let conflicted = conflict_with_winners(&url, &engine, &executor, txn, &winners)?;

        let first = conflicted.winner_file_changes(&executor)?;
        let second = conflicted.winner_file_changes(&executor)?;

        assert_eq!(first.id(), second.id());
        Ok(())
    }

    #[test]
    fn winner_file_changes_relation_fails_in_another_executor_scope() -> Result<()> {
        let (url, _dir) = create_test_table(&[])?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        let txn = declarative_append(&url, &engine)?;
        let winners = [(
            1,
            vec![commit_info(None), add_json("a.parquet", None, true)],
        )];
        let conflicted = conflict_with_winners(&url, &engine, &executor, txn, &winners)?;
        let relation = conflicted.winner_file_changes(&executor)?;
        let other_scope = SyncPlanExecutor::default().get_scoped();

        // The second call returns the relation that the first scope retains.
        let cached = conflicted.winner_file_changes(&other_scope)?;
        assert_eq!(cached.id(), relation.id());
        let result = execute_batches(&other_scope, PlanBuilder::relation_source(cached).build()?);

        assert!(matches!(
            result,
            Err(Error::Kernel(KernelError::Generic(msg))) if msg.contains("unknown relation id")
        ));
        Ok(())
    }

    #[test]
    fn winner_file_changes_has_no_partition_column_on_an_unpartitioned_table() -> Result<()> {
        let (url, _dir) = create_test_table(&[])?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        let txn = declarative_append(&url, &engine)?;
        let winners = [(
            1,
            vec![commit_info(None), add_json("a.parquet", None, true)],
        )];
        let conflicted = conflict_with_winners(&url, &engine, &executor, txn, &winners)?;

        let relation = conflicted.winner_file_changes(&executor)?;

        assert_eq!(relation.schema(), &*WINNER_FILE_CHANGES_SCHEMA);
        Ok(())
    }

    /// A table partitioned by `letter`, with column mapping in name mode.
    fn create_partitioned_table() -> Result<(Url, TempDir)> {
        create_table_partitioned_by(StructField::nullable("letter", DataType::STRING), "letter")
    }

    /// Creates a table with the columns `id` and `partition`, partitioned by `column`.
    fn create_table_partitioned_by(partition: StructField, column: &str) -> Result<(Url, TempDir)> {
        let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
        let engine = SyncEngine::new();
        let schema = Arc::new(StructType::try_new([
            StructField::nullable("id", DataType::LONG),
            partition,
        ])?);
        create_table(
            tempdir.path().to_string_lossy(),
            schema,
            "test-engine",
            true,
        )
        .with_data_layout(DataLayout::partitioned([column]))
        .with_table_properties([("delta.columnMapping.mode", "name")])
        .build(&engine, Box::new(FileSystemCommitter::new()))?
        .commit(&engine)?
        .unwrap_committed();
        let url = Url::from_directory_path(tempdir.path())
            .map_err(|_| KernelError::generic("Temporary directory is not a file URL"))?;
        Ok((url, tempdir))
    }

    /// Returns the physical name of the `letter` column of the table at `url`.
    fn letter_physical_name(url: &Url, engine: &SyncEngine) -> Result<String> {
        let snapshot = Snapshot::builder_for(url.clone()).build(engine)?;
        let physical = snapshot
            .schema()
            .field("letter")
            .ok_or_else(|| KernelError::generic("The table has no `letter` column"))?
            .physical_name(ColumnMappingMode::Name)
            .to_string();
        Ok(physical)
    }

    /// Returns the `letter` field of the `partition` struct of the first row of `batch`.
    fn first_letter_of_partition(batch: &RecordBatch) -> Option<String> {
        let partition = batch.column_by_name("partition").unwrap().as_struct();
        let letter = partition
            .column_by_name("letter")
            .unwrap()
            .as_string::<i32>();
        letter.is_valid(0).then(|| letter.value(0).to_string())
    }

    #[test]
    fn winner_file_changes_renames_the_partition_values_to_logical_names() -> Result<()> {
        let (url, _dir) = create_partitioned_table()?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        let physical = letter_physical_name(&url, &engine)?;
        let winners = [(
            1,
            vec![
                commit_info(None),
                json!({"add": {
                    "path": "letter=a/part-0.parquet",
                    "partitionValues": {physical: "a"},
                    "size": 1,
                    "modificationTime": 1,
                    "dataChange": true,
                }}),
            ],
        )];
        let txn = declarative_append(&url, &engine)?;
        let conflicted = conflict_with_winners(&url, &engine, &executor, txn, &winners)?;

        let relation = conflicted.winner_file_changes(&executor)?;
        let partition_field = relation
            .schema()
            .field("partition")
            .ok_or_else(|| KernelError::generic("The relation has no `partition` column"))?;
        assert_eq!(
            partition_field.data_type(),
            &DataType::from(StructType::try_new([StructField::nullable(
                "letter",
                DataType::STRING
            )])?)
        );
        let batch = execute_one_batch(&executor, PlanBuilder::relation_source(relation).build()?)?;

        let partition = batch.column_by_name("partition").unwrap().as_struct();
        assert_eq!(partition.column_names(), vec!["letter"]);
        assert_eq!(
            partition
                .column_by_name("letter")
                .unwrap()
                .as_string::<i32>()
                .value(0),
            "a"
        );
        Ok(())
    }

    /// A `dv_update` pair takes the partition values of its add, even when its remove has other
    /// values.
    #[test]
    fn winner_file_changes_takes_the_partition_of_a_dv_update_from_its_add() -> Result<()> {
        let (url, _dir) = create_partitioned_table()?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        let physical = letter_physical_name(&url, &engine)?;
        let path = "letter=a/part-0.parquet";
        let winners = [(
            1,
            vec![
                commit_info(None),
                json!({"remove": {
                    "path": path,
                    "partitionValues": {physical.clone(): "b"},
                    "dataChange": true,
                    "deletionVector": dv_json(&inline_dv(&[1])?),
                }}),
                json!({"add": {
                    "path": path,
                    "partitionValues": {physical: "a"},
                    "size": 1,
                    "modificationTime": 1,
                    "dataChange": true,
                    "deletionVector": dv_json(&inline_dv(&[1, 2])?),
                }}),
            ],
        )];
        let txn = declarative_append(&url, &engine)?;
        let conflicted = conflict_with_winners(&url, &engine, &executor, txn, &winners)?;

        let relation = conflicted.winner_file_changes(&executor)?;
        let batch = execute_one_batch(&executor, PlanBuilder::relation_source(relation).build()?)?;

        assert_eq!(
            strings(&batch, "change_kind"),
            [Some("dv_update".to_string())]
        );
        assert_eq!(first_letter_of_partition(&batch), Some("a".to_string()));
        Ok(())
    }

    /// A NULL partition value gives a NULL field, and the `partition` struct stays non-NULL.
    #[test]
    fn winner_file_changes_gives_a_null_field_for_a_null_partition_value() -> Result<()> {
        let (url, _dir) = create_partitioned_table()?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        let physical = letter_physical_name(&url, &engine)?;
        let winners = [(
            1,
            vec![
                commit_info(None),
                json!({"add": {
                    "path": "letter=a/part-0.parquet",
                    "partitionValues": {physical: null},
                    "size": 1,
                    "modificationTime": 1,
                    "dataChange": true,
                }}),
            ],
        )];
        let txn = declarative_append(&url, &engine)?;
        let conflicted = conflict_with_winners(&url, &engine, &executor, txn, &winners)?;

        let relation = conflicted.winner_file_changes(&executor)?;
        let batch = execute_one_batch(&executor, PlanBuilder::relation_source(relation).build()?)?;

        let partition = batch.column_by_name("partition").unwrap().as_struct();
        assert!(!partition.is_null(0));
        assert_eq!(first_letter_of_partition(&batch), None);
        Ok(())
    }

    /// A remove without `partitionValues` gives NULL fields, because no add supplies the values.
    #[test]
    fn winner_file_changes_gives_null_fields_for_a_remove_without_partition_values() -> Result<()> {
        let (url, _dir) = create_partitioned_table()?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        let winners = [(
            1,
            vec![
                commit_info(None),
                json!({"remove": {
                    "path": "letter=a/part-0.parquet",
                    "dataChange": true,
                }}),
            ],
        )];
        let txn = declarative_append(&url, &engine)?;
        let conflicted = conflict_with_winners(&url, &engine, &executor, txn, &winners)?;

        let relation = conflicted.winner_file_changes(&executor)?;
        let batch = execute_one_batch(&executor, PlanBuilder::relation_source(relation).build()?)?;

        assert_eq!(strings(&batch, "change_kind"), [Some("remove".to_string())]);
        let partition = batch.column_by_name("partition").unwrap().as_struct();
        assert!(!partition.is_null(0));
        assert_eq!(first_letter_of_partition(&batch), None);
        Ok(())
    }

    #[rstest]
    #[case::utc_by_default(None, 1_704_096_000_000_000)]
    #[case::scan_time_zone(Some("America/Los_Angeles"), 1_704_124_800_000_000)]
    fn winner_file_changes_reads_offset_less_timestamps_in_the_scan_time_zone(
        #[case] time_zone: Option<&str>,
        #[case] expected_micros: i64,
    ) -> Result<()> {
        let (url, _dir) =
            create_table_partitioned_by(StructField::nullable("ts", DataType::TIMESTAMP), "ts")?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        let snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
        let physical = snapshot
            .schema()
            .field("ts")
            .ok_or_else(|| KernelError::generic("The table has no `ts` column"))?
            .physical_name(ColumnMappingMode::Name)
            .to_string();
        let winners = [(
            1,
            vec![
                commit_info(None),
                json!({"add": {
                    "path": "ts=2024-01-01 08:00:00/part-0.parquet",
                    "partitionValues": {physical: "2024-01-01 08:00:00"},
                    "size": 1,
                    "modificationTime": 1,
                    "dataChange": true,
                }}),
            ],
        )];
        let mut txn = declarative_append(&url, &engine)?;
        let partition_value_options = match time_zone {
            Some(zone) => MapToStructOptions::default().with_timestamp_timezone(zone),
            None => MapToStructOptions::default(),
        };
        txn.reads(Reads {
            partition_value_options,
            ..Default::default()
        });
        let conflicted = conflict_with_winners(&url, &engine, &executor, txn, &winners)?;

        let relation = conflicted.winner_file_changes(&executor)?;
        let batch = execute_one_batch(&executor, PlanBuilder::relation_source(relation).build()?)?;

        let partition = batch.column_by_name("partition").unwrap().as_struct();
        let ts = partition
            .column_by_name("ts")
            .unwrap()
            .as_primitive::<TimestampMicrosecondType>();
        assert_eq!(ts.value(0), expected_micros);
        Ok(())
    }

    /// One row of [`ConflictView::txn_file_changes`].
    #[derive(Debug, PartialEq)]
    struct TxnFileChangeRow {
        file_id: String,
        change_kind: String,
    }

    /// Reads the rows of `plan`, sorted by `file_id`.
    fn txn_file_change_rows(
        executor: &dyn ScopedPlanExecutor,
        plan: Plan,
    ) -> Result<Vec<TxnFileChangeRow>> {
        let mut rows = Vec::new();
        for batch in execute_batches(executor, plan)? {
            let file_ids = strings(&batch, "file_id");
            let kinds = strings(&batch, "change_kind");
            for row in 0..batch.num_rows() {
                rows.push(TxnFileChangeRow {
                    file_id: file_ids[row].clone().unwrap(),
                    change_kind: kinds[row].clone().unwrap(),
                });
            }
        }
        rows.sort_by_key(|row| row.file_id.clone());
        Ok(rows)
    }

    #[test]
    fn txn_file_changes_lists_the_removes_and_dv_updates_of_a_conflict() -> Result<()> {
        let (url, _dir) = create_test_table(&[("delta.enableDeletionVectors", "true")])?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        // Version 1 adds `a.parquet` and `b.parquet`, and T reads version 1.
        let mut setup = declarative_append(&url, &engine)?;
        let stats_schema = setup.stats_schema()?;
        setup.add_files_ref(stage_add(
            &executor,
            &stats_schema,
            "a.parquet",
            10,
            Some(10),
        )?);
        setup.add_files_ref(stage_add(
            &executor,
            &stats_schema,
            "b.parquet",
            10,
            Some(10),
        )?);
        setup
            .commit_declarative(&engine, &executor)?
            .unwrap_committed();

        let read_snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
        let mut txn = declarative_append(&url, &engine)?;
        stage_removes(&mut txn, &executor, &["a.parquet"])?;
        txn.update_deletion_vectors_ref(
            stage_new_dv(&executor, "b.parquet", &inline_dv(&[1, 4])?)?,
            stage_scan_rows(&executor, &engine, &read_snapshot)?,
        );
        let winners = [(2, vec![commit_info(None)])];
        let conflicted = conflict_with_winners(&url, &engine, &executor, txn, &winners)?;

        let relation = conflicted.txn_file_changes(&executor)?;
        let rows =
            txn_file_change_rows(&executor, PlanBuilder::relation_source(relation).build()?)?;

        assert_eq!(
            rows,
            vec![
                TxnFileChangeRow {
                    file_id: "a.parquet".to_string(),
                    change_kind: "remove".to_string(),
                },
                TxnFileChangeRow {
                    file_id: "b.parquet".to_string(),
                    change_kind: "dv_update".to_string(),
                },
            ]
        );
        Ok(())
    }

    #[test]
    fn txn_file_changes_is_empty_when_t_stages_no_file_change() -> Result<()> {
        let (url, _dir) = create_test_table(&[])?;
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        let txn = declarative_append(&url, &engine)?;
        let winners = [(1, vec![commit_info(None)])];
        let conflicted = conflict_with_winners(&url, &engine, &executor, txn, &winners)?;

        let relation = conflicted.txn_file_changes(&executor)?;

        assert!(
            txn_file_change_rows(&executor, PlanBuilder::relation_source(relation).build()?)?
                .is_empty()
        );
        Ok(())
    }

    /// A row of [`STAGED_FILE_LOOKUP_SCHEMA`] with one live add. `live_adds` is always 1, even
    /// when `overrides` names it. The other columns are NULL, except the `overrides`.
    fn lookup_row(overrides: Vec<(&str, Scalar)>) -> Vec<Scalar> {
        STAGED_FILE_LOOKUP_SCHEMA
            .fields()
            .map(|field| {
                let name = field.name().as_str();
                if name == "live_adds" {
                    return Scalar::Long(1);
                }
                overrides
                    .iter()
                    .find(|(column, _)| *column == name)
                    .map_or_else(
                        || Scalar::Null(field.data_type().clone()),
                        |(_, value)| value.clone(),
                    )
            })
            .collect()
    }

    #[test]
    fn txn_file_changes_plan_maps_each_lookup_change_to_a_change_kind() -> Result<()> {
        let executor = SyncPlanExecutor::default().get_scoped();
        let rows = vec![
            lookup_row(vec![
                ("file_id", "r.parquet".into()),
                ("change", "remove".into()),
            ]),
            lookup_row(vec![
                ("file_id", "u.parquet".into()),
                ("change", "dv_update".into()),
            ]),
        ];
        let lookup = executor.execute_and_retain(
            "lookup",
            PlanBuilder::values(STAGED_FILE_LOOKUP_SCHEMA.clone(), rows)?.build()?,
        )?;

        let plan = txn_file_changes_plan(&lookup)?.build()?;
        let rows = txn_file_change_rows(&executor, plan)?;

        assert_eq!(
            rows,
            vec![
                TxnFileChangeRow {
                    file_id: "r.parquet".to_string(),
                    change_kind: "remove".to_string(),
                },
                TxnFileChangeRow {
                    file_id: "u.parquet".to_string(),
                    change_kind: "dv_update".to_string(),
                },
            ]
        );
        Ok(())
    }
}
