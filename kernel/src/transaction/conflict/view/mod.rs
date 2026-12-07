//! The conflict view: the facts of a conflicted transaction and the relations of its winners.

#[cfg(test)]
mod tests;
mod winners;

use std::sync::LazyLock;

#[cfg(any(test, feature = "test-utils"))]
pub use winners::{WinnerRelations, winner_relations};

use self::conflict_view::column::{KIND, PATH};
use self::conflict_view::kind;
use crate::committer::WinningCommits;
use crate::engine_data::{
    FilteredRowVisitor, GetData, RowIndexIterator, RowVisitor, TypedGetData as _,
};
use crate::expressions::{ColumnName, Expression, MapToStructOptions, col, lit};
use crate::plans::{PlanBuilder, RelationRef};
use crate::schema::{
    ColumnNamesAndTypes, DataType, SchemaRef, StructField, StructType, lazy_schema_ref,
};
use crate::snapshot::Snapshot;
use crate::transaction::exec_mode::StagedDataChanges as _;
use crate::transaction::{
    ConflictedTransaction, Declarative, ExecutionMode, Imperative, ReadScope, Reads, TxnFacts,
    UpdateTable,
};
use crate::{KernelError, KernelResult};

impl<MODE: ExecutionMode> ConflictedTransaction<UpdateTable, MODE> {
    /// Returns the facts of T and the relations of `winners`, for conflict detection.
    ///
    /// `winners` must start at [`Self::conflict_version`]. Fails if they don't, or if T's facts
    /// can't be read, such as an unknown `delta.isolationLevel`. `winners` must come from
    /// [`Self::get_winning_commits`], which rejects T's landed attempt.
    pub fn conflict_view<'a>(
        &'a self,
        winners: &'a WinningCommits,
    ) -> KernelResult<ConflictView<'a, MODE>> {
        let conflict_version = self.conflict_version();
        let txn = self.txn_facts()?;
        if txn.read_version().checked_add(1) != Some(conflict_version) {
            return Err(KernelError::internal_error(format!(
                "Committer returned conflict version {conflict_version}, which does not follow \
                 read version {}",
                txn.read_version()
            )));
        }
        let table_root = self.transaction.effective_table_config.table_root();
        winners.validate_table_and_start_version(table_root, conflict_version)?;
        let partition = partition_schema(self.read_snapshot()?)?;
        Ok(ConflictView {
            conflicted: self,
            winners,
            txn,
            partition,
        })
    }
}

/// The facts of a conflicted transaction T and the relations of its winning commits.
///
/// The view reports facts as rows. The caller decides which facts are conflicts. Each data
/// method returns a plan. In `Declarative` mode, run the plans on the `ScopedPlanExecutor` that
/// holds T's relations.
#[derive(Debug)]
pub struct ConflictView<'a, MODE: ExecutionMode = Imperative> {
    conflicted: &'a ConflictedTransaction<UpdateTable, MODE>,
    winners: &'a WinningCommits,
    txn: TxnFacts,
    partition: Option<StructType>,
}

impl<MODE: ExecutionMode> ConflictView<'_, MODE> {
    /// The facts of T.
    pub fn txn(&self) -> &TxnFacts {
        &self.txn
    }

    /// The reads that T declared with `set_reads`, or the default reads when T declared none.
    pub fn reads(&self) -> &Reads {
        self.conflicted.reads()
    }

    /// The physical partition fields of T's read snapshot, as `winner_file_changes` gives them in
    /// `partition`. `None` when the table is unpartitioned, and then `winner_file_changes` has no
    /// `partition` column.
    pub fn partition_schema(&self) -> Option<&StructType> {
        self.partition.as_ref()
    }

    /// One row for each winner, including a winner with no action.
    ///
    /// - `version`: `LONG`, not NULL.
    /// - `operation`: `STRING`, nullable. NULL when the winner has no `commitInfo`, or no
    ///   `operation`.
    /// - `is_blind_append`, `changes_protocol`, `changes_metadata`, `identity_only_metadata_update`
    ///   and `is_manifest_commit`: `BOOLEAN`, not NULL.
    /// - `commit_info_count` and `action_count`: `LONG`, not NULL. `action_count` counts the
    ///   non-empty lines of the commit file, including actions that the view doesn't read. Treat a
    ///   row with an `action_count` of 0, or a `commit_info_count` above 1, as a conflict or an
    ///   error, never as no conflict.
    ///
    /// When `commit_info_count` is above 1, `operation`, `is_blind_append` and
    /// `identity_only_metadata_update` can come from different `commitInfo` actions.
    pub fn winner_commits(&self) -> KernelResult<PlanBuilder> {
        winners::winner_commits(self.winners)
    }

    /// One row for each `add` or `remove` action of a winner.
    ///
    /// - `version`: `LONG`, not NULL.
    /// - `kind`: `STRING`, not NULL. `kind::ADD` or `kind::REMOVE`. Treat an unknown kind as a
    ///   conflict or an error, never as no conflict.
    /// - `path`: `STRING`, nullable. The raw `path` string of the action, not resolved to a `Url`.
    ///   Treat a NULL `path` as a conflict or an error, never as no conflict.
    /// - `data_change`: `BOOLEAN`, nullable. NULL when the action has no `dataChange`.
    /// - `partition`: `STRUCT`, nullable. Present on a partitioned table only. Its fields have the
    ///   physical names of the partition columns, with the logical types. See
    ///   [`Self::partition_schema`]. A struct with NULL fields holds NULL values.
    ///
    /// The partition rule applies to every winner in the range. A NULL `partition` means the
    /// values are unknown, so treat it as a match. Two cases give this:
    ///
    /// - an `add` or `remove` without `partitionValues`.
    /// - a winner in the range with a `protocol` action, or with a `metaData` action that is not
    ///   identity-only. Then the partition of every file in the range is NULL.
    ///
    /// The view trusts the `delta.identity.schemaUpdate` tag, as Delta Spark does. The winner's
    /// writer sets the tag. A writer that sets it on a partition-changing `metaData` makes the view
    /// keep stale partition values.
    ///
    /// Partition values are parsed with the timestamp options of T's `ReadFiles` when T declared
    /// `Files`, and with the defaults otherwise. A value that can't be parsed fails the plan.
    pub fn winner_file_changes(&self) -> KernelResult<PlanBuilder> {
        let options = match self.reads().scope() {
            ReadScope::Files(files) => files.map_to_struct_options().clone(),
            _ => MapToStructOptions::default(),
        };
        winners::winner_file_changes(self.winners, self.partition.as_ref(), options)
    }

    /// One row for each `domainMetadata` action of a winner.
    ///
    /// - `version`: `LONG`, not NULL.
    /// - `domain`: `STRING`, nullable. Treat a NULL `domain` as a conflict or an error, never as no
    ///   conflict.
    /// - `removed`: `BOOLEAN`, not NULL. A NULL `removed` gives `true`, so a malformed action
    ///   counts as a removal.
    pub fn winner_domain_changes(&self) -> KernelResult<PlanBuilder> {
        winners::winner_domain_changes(self.winners)
    }

    /// One row for each `txn` action of a winner.
    ///
    /// - `version`: `LONG`, not NULL.
    /// - `app_id`: `STRING`, nullable. Treat a NULL `app_id` as a conflict or an error, never as no
    ///   conflict.
    pub fn winner_app_ids(&self) -> KernelResult<PlanBuilder> {
        winners::winner_app_ids(self.winners)
    }

    /// One row for each path in the file list of T's `ReadScope::Files`. The list keeps duplicates.
    ///
    /// Returns `None` for `ReadScope::WholeTable` and `ReadScope::Nothing`, and `Some` for
    /// `ReadScope::Files`, even when the list is empty. An empty relation would read as "T read
    /// no files", so the consumer checks the scope first.
    pub fn txn_read_files(&self) -> KernelResult<Option<PlanBuilder>> {
        let ReadScope::Files(files) = self.reads().scope() else {
            return Ok(None);
        };
        let rows = files
            .read_files()
            .iter()
            .map(|path| vec![path.as_str().into()])
            .collect();
        PlanBuilder::values(PATH_SCHEMA.clone(), rows).map(Some)
    }
}

impl ConflictView<'_, Imperative> {
    /// One row for each file action that T stages: `remove`, `dv_update` or `add`.
    ///
    /// - `path`: `STRING`, nullable. The raw `path` string of the staged action, not resolved to a
    ///   `Url`. A staged file with a NULL `path` fails this call.
    /// - `kind`: `STRING`, not NULL. `kind::REMOVE`, `kind::DV_UPDATE` or `kind::ADD`. Treat an
    ///   unknown kind as a conflict or an error, never as no conflict.
    pub fn txn_file_changes(&self) -> KernelResult<PlanBuilder> {
        imperative_file_change_plan(&self.conflicted.transaction.staged_data_changes)
    }
}

impl ConflictView<'_, Declarative> {
    /// One row for each file action that T stages: `remove` or `add`.
    ///
    /// - `path`: `STRING`, nullable. The raw `path` string of the staged action, not resolved to a
    ///   `Url`. The row has a NULL `path` when the action has none. Treat such a row as a conflict
    ///   or an error, never as no conflict.
    /// - `kind`: `STRING`, not NULL. `kind::REMOVE` or `kind::ADD`. Treat an unknown kind as a
    ///   conflict or an error, never as no conflict.
    ///
    /// Returns [`KernelError::Unsupported`] when T has deletion-vector updates.
    pub fn txn_file_changes(&self) -> KernelResult<PlanBuilder> {
        declarative_file_change_plan(&self.conflicted.transaction.staged_data_changes)
    }
}

/// The column names and kind values of the conflict view relations.
pub mod conflict_view {
    /// The column names of the conflict view relations. Each constant names the relations that
    /// have the column.
    pub mod column {
        /// The winner version, in every winner relation.
        pub const VERSION: &str = "version";
        /// The operation of the winner's `commitInfo`, in `winner_commits`.
        pub const OPERATION: &str = "operation";
        /// The `isBlindAppend` of the winner's `commitInfo`, in `winner_commits`.
        pub const IS_BLIND_APPEND: &str = "is_blind_append";
        /// The number of `commitInfo` actions of a winner, in `winner_commits`.
        pub const COMMIT_INFO_COUNT: &str = "commit_info_count";
        /// The number of non-empty lines of a winner's commit file, in `winner_commits`.
        pub const ACTION_COUNT: &str = "action_count";
        /// Whether a winner has a `protocol` action, in `winner_commits`.
        pub const CHANGES_PROTOCOL: &str = "changes_protocol";
        /// Whether a winner has a `metaData` action, in `winner_commits`.
        pub const CHANGES_METADATA: &str = "changes_metadata";
        /// Whether a winner has a `metaData` action, and its
        /// `commitInfo.tags."delta.identity.schemaUpdate"` is exactly `"true"`, in
        /// `winner_commits`.
        pub const IDENTITY_ONLY_METADATA_UPDATE: &str = "identity_only_metadata_update";
        /// Whether a winner has a `checkpoint` action, in `winner_commits`.
        pub const IS_MANIFEST_COMMIT: &str = "is_manifest_commit";
        /// The kind of a file action, in `winner_file_changes` and `txn_file_changes`.
        pub const KIND: &str = "kind";
        /// The path of a file action, in `winner_file_changes` and `txn_file_changes`. The path
        /// of a read file, in `txn_read_files`.
        pub const PATH: &str = "path";
        /// The `dataChange` of a file action, in `winner_file_changes`.
        pub const DATA_CHANGE: &str = "data_change";
        /// The partition values of a file action, in `winner_file_changes`.
        pub const PARTITION: &str = "partition";
        /// The domain of a `domainMetadata` action, in `winner_domain_changes`.
        pub const DOMAIN: &str = "domain";
        /// Whether a `domainMetadata` action removes its domain, in `winner_domain_changes`.
        pub const REMOVED: &str = "removed";
        /// The app ID of a `txn` action, in `winner_app_ids`.
        pub const APP_ID: &str = "app_id";
    }

    /// The values of the `kind` column. The set is open. Treat an unknown kind as a conflict or an
    /// error, never as no conflict.
    pub mod kind {
        /// An `add` action.
        pub const ADD: &str = "add";
        /// A `remove` action.
        pub const REMOVE: &str = "remove";
        /// A deletion-vector update of a file.
        pub const DV_UPDATE: &str = "dv_update";
    }
}

// === Staged file actions ===

/// The plan of the staged file actions of an `Imperative` transaction.
fn imperative_file_change_plan(staged: &Imperative) -> KernelResult<PlanBuilder> {
    let mut removes = PathVisitor::default();
    for batch in &staged.remove_files_metadata {
        FilteredRowVisitor::visit_rows_of(&mut removes, batch)?;
    }
    let mut updates = PathVisitor::default();
    for batch in &staged.dv_matched_files {
        FilteredRowVisitor::visit_rows_of(&mut updates, batch)?;
    }
    let mut adds = PathVisitor::default();
    for batch in &staged.add_files_metadata {
        RowVisitor::visit_rows_of(&mut adds, batch.as_ref())?;
    }
    let rows = [
        (kind::REMOVE, removes.0),
        (kind::DV_UPDATE, updates.0),
        (kind::ADD, adds.0),
    ]
    .into_iter()
    .flat_map(|(action_kind, paths)| {
        paths
            .into_iter()
            .map(move |path| vec![path.into(), action_kind.into()])
    })
    .collect();
    PlanBuilder::values(TXN_FILE_CHANGES_SCHEMA.clone(), rows)
}

/// The plan of the staged file actions of a `Declarative` transaction. Each staged relation
/// contributes its `path` rows, as `remove` or `add`.
fn declarative_file_change_plan(staged: &Declarative) -> KernelResult<PlanBuilder> {
    if staged.has_dv_inputs() {
        return Err(KernelError::unsupported(
            "The conflict view does not support deletion-vector updates of a declarative \
             transaction",
        ));
    }
    let inputs = staged
        .remove_files
        .iter()
        .map(|relation| relation_file_changes(relation, kind::REMOVE))
        .chain(
            staged
                .add_files
                .iter()
                .map(|relation| relation_file_changes(relation, kind::ADD)),
        )
        .collect::<KernelResult<Vec<_>>>()?;
    if inputs.is_empty() {
        return PlanBuilder::values(TXN_FILE_CHANGES_SCHEMA.clone(), vec![]);
    }
    PlanBuilder::union_all(inputs)
}

/// The `path` of each row of a staged relation, with the `kind` of the file action.
fn relation_file_changes(relation: &RelationRef, kind: &str) -> KernelResult<PlanBuilder> {
    PlanBuilder::relation_source(relation.clone()).project(
        Expression::struct_from([col!(PATH), lit(kind)]),
        TXN_FILE_CHANGES_SCHEMA.clone(),
    )
}

// === Helpers ===

/// The `path` and `kind` columns of the rows of `txn_file_changes`.
static TXN_FILE_CHANGES_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    nullable (PATH): STRING,
    not_null (KIND): STRING,
};

static PATH_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (PATH): STRING,
};

/// The physical partition fields of `snapshot` with their logical types. `None` when the table
/// is unpartitioned.
fn partition_schema(snapshot: &Snapshot) -> KernelResult<Option<StructType>> {
    let fields: Vec<StructField> = snapshot
        .table_configuration()
        .physical_partition_fields()
        .map(|(field, physical_name)| {
            StructField::nullable(physical_name, field.data_type().clone())
        })
        .collect();
    if fields.is_empty() {
        return Ok(None);
    }
    Ok(Some(StructType::try_new(fields)?))
}

/// Collects the `path` values of the visited rows.
#[derive(Default)]
struct PathVisitor(Vec<String>);

impl PathVisitor {
    /// Pushes the `path` of each row in `rows`. `getters` holds the single `path` getter.
    fn push_paths<'a>(
        &mut self,
        getters: &[&'a dyn GetData<'a>],
        rows: impl Iterator<Item = usize>,
    ) -> KernelResult<()> {
        let [path] = getters else {
            return Err(KernelError::internal_error(format!(
                "Unexpected path getter count {}",
                getters.len()
            )));
        };
        for row in rows {
            self.0.push(path.get(row, PATH)?);
        }
        Ok(())
    }
}

impl RowVisitor for PathVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static COLUMNS: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| PATH_SCHEMA.leaves(None));
        COLUMNS.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        self.push_paths(getters, 0..row_count)
    }
}

impl FilteredRowVisitor for PathVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        RowVisitor::selected_column_names_and_types(self)
    }

    fn visit_filtered<'a>(
        &mut self,
        getters: &[&'a dyn GetData<'a>],
        rows: RowIndexIterator<'_>,
    ) -> KernelResult<()> {
        self.push_paths(getters, rows)
    }
}
