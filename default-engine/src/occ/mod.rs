//! Conflict detection for a transaction T that lost a commit race.
//!
//! This module needs the `occ` feature. The feature enables `delta_kernel/declarative-plans`, so
//! the build runs `protoc` and `prost-build`. The plan executor must run every node that the plans
//! use: `ScanJson`, `Values`, `Project`, `Filter`, `SemiJoin`, `Aggregate` and `UnionAll`.
//! Detection takes an `Imperative` transaction only. A `Declarative` transaction stages relation
//! references, not the file batches whose paths detection reads.
//!
//! After [`ConflictedTransaction::get_winning_commits`], call [`detect_conflicts`] with the
//! winners. If it returns [`ConflictDetection::NoConflict`], call
//! [`ConflictedTransaction::get_rebaseable`]. That call reads the latest snapshot, so the rebased
//! transaction takes the row IDs and the in-commit timestamp of the winners itself.
//!
//! A winner is a commit after T's read version. [`detect_conflicts`] checks each winner against
//! the winner rules, then checks the winners' file actions against T's reads and removes. So the
//! reported winner can differ from Delta Spark's.
//!
//! Other differences from Delta Spark:
//! - Detection returns an error for a winner with more than one `commitInfo` action. Delta Spark
//!   uses the first one.
//! - Any winner `protocol` action fails T.
//! - A `metaData` winner fails T unless its `delta.identity.schemaUpdate` tag is exactly `true` and
//!   T changes no metadata.
//! - Detection returns an error, not a conflict, for a T or a winner that it can't check.
//!
//! A row-tracking backfill or unbackfill winner conflicts with a T that rewrites any file, or with
//! a T that adds a file that the winner also adds.
//!
//! [`detect_conflicts`] runs the checks in this order: the input checks on T and on the winner
//! list, the winner rules, the manifest-commit check, the OCC plan, and the `delta.rowTracking`
//! removal check. The first check that fails decides the result. So a winner-rule conflict at a
//! later version is reported before an OCC conflict at an earlier one, and a manifest-commit winner
//! fails detection even when an OCC check would fail T. A winner that removes `delta.rowTracking`
//! fails detection only when no OCC conflict is found.

mod occ_plan;
mod winner_check_plan;

#[cfg(test)]
mod tests;

use std::sync::LazyLock;

use delta_kernel::actions::{
    ADD_NAME, CHECKPOINT_METADATA_NAME, COMMIT_INFO_NAME, DOMAIN_METADATA_NAME, METADATA_NAME,
    PROTOCOL_NAME, REMOVE_NAME, SET_TRANSACTION_NAME,
};
use delta_kernel::committer::{WinningCommit, WinningCommits};
use delta_kernel::engine_data::{
    FilteredRowVisitor, GetData, RowIndexIterator, RowVisitor, TypedGetData as _,
};
use delta_kernel::expressions::{ColumnName, Scalar};
use delta_kernel::plans::ir::nodes::ScanFile;
use delta_kernel::plans::{Operation, PlanBuilder, PlanExecutor, PlanResult};
use delta_kernel::schema::{ColumnNamesAndTypes, DataType, SchemaRef, lazy_schema_ref};
use delta_kernel::table_properties::IsolationLevel;
use delta_kernel::transaction::{
    ConflictedTransaction, Imperative, ReadScope, TxnFacts, UpdateTable, UpdateTableOperation,
};
use delta_kernel::{KernelError, KernelResult, ROW_TRACKING_DOMAIN_NAME, Version};
pub use occ_plan::OccCheck;
use occ_plan::{first_occ_conflict, occ_plan, select_read_append_versions};
pub use winner_check_plan::WinnerRule;
use winner_check_plan::{
    WinnerSummary, first_winner_conflict, mark_backfill_path_overlaps, read_winner_summaries,
    winner_check_plan,
};

/// The result of [`detect_conflicts`].
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConflictDetection {
    /// No winner conflicts with T.
    NoConflict(NoConflict),
    /// A winner conflicts with T. The first conflict in the check order is reported.
    Conflict(Conflict),
}

/// The winners that [`detect_conflicts`] checked, with none in conflict.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NoConflict {
    /// The version of the last winner that was checked, the end version of the winning commits.
    pub version: Version,
}

/// A winner that conflicts with T.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Conflict {
    /// The version of the winning commit.
    pub version: Version,
    /// The winner's `commitInfo.operation`. `None` when the winner has no `commitInfo` action or
    /// no operation.
    pub operation: Option<String>,
    /// The check that the winner fails.
    pub kind: ConflictKind,
}

/// The check that a winning commit fails.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConflictKind {
    /// The winner breaks a winner rule.
    Winner(WinnerRule),
    /// The winner's file actions break an OCC check.
    Occ(OccCheck),
}

/// Checks T against `winners`, and returns the first conflict, or the no-conflict result with the
/// version of the last winner.
///
/// `winners` must start at `conflicted.conflict_version()`, as the list from
/// [`ConflictedTransaction::get_winning_commits`] does. After a [`ConflictDetection::NoConflict`],
/// pass the same `WinningCommits` value to [`ConflictedTransaction::get_rebaseable`]. Its
/// `NoConflict::version` is the end version of the winners.
///
/// The plans hold one row for each path that T adds, removes or reads. The plan size grows with
/// the file count of T.
///
/// An error means that detection couldn't check T or a winner, and the caller must fail T.
pub fn detect_conflicts(
    executor: &dyn PlanExecutor,
    conflicted: &ConflictedTransaction<UpdateTable, Imperative>,
    winners: &WinningCommits,
) -> KernelResult<ConflictDetection> {
    let facts = LoserFacts::new(conflicted, winners)?;
    ensure_supported_loser(&facts)?;
    let relations = LoserRelations::new(conflicted, facts.read_scope)?;
    check_winners(executor, &facts, winners, relations)
}

/// The facts about T that the plans read. Built from [`TxnFacts`] and the reads of T.
#[derive(Debug)]
struct LoserFacts<'a> {
    /// The table's `delta.isolationLevel`, or Serializable when the property is unset.
    isolation_level: IsolationLevel,
    /// T writes a top-level `checkpoint` action, as an adaptiveMetadata manifest commit does.
    is_manifest_commit: bool,
    /// At least one of T's file actions has `dataChange=true`.
    has_data_change: bool,
    /// T's operation changes data, like Delta Spark's `DeltaOperations.Operation.changesData`.
    operation_changes_data: bool,
    /// T writes a `metaData` action.
    changes_metadata: bool,
    /// T writes an action other than a file action, `metaData`, `domainMetadata` or `commitInfo`,
    /// such as `protocol` or `txn`.
    has_other_actions: bool,
    /// T removes a file or updates a deletion vector.
    rewrites_files: bool,
    /// The domains that T writes, including the domains of its removal tombstones.
    written_domains: Vec<String>,
    /// The app IDs whose `txn` version T read, plus every app ID that T writes in a `txn` action,
    /// because a writer reads the version first.
    read_app_ids: Vec<String>,
    /// The reads of T, borrowed from T.
    read_scope: &'a ReadScope,
}

impl<'a> LoserFacts<'a> {
    fn new(
        conflicted: &'a ConflictedTransaction<UpdateTable, Imperative>,
        winners: &WinningCommits,
    ) -> KernelResult<Self> {
        let conflict_version = conflicted.conflict_version();
        let txn = conflicted.txn_facts()?;
        if txn.read_version.checked_add(1) != Some(conflict_version) {
            return Err(KernelError::invalid_transaction_state(format!(
                "The conflict version {conflict_version} must follow the read version {}",
                txn.read_version
            )));
        }
        winners
            .validate_for_conflict(conflicted.read_snapshot()?.table_root(), conflict_version)
            .map_err(|error| winners_error(error, conflict_version))?;
        let reads = conflicted.reads();
        let TxnFacts {
            read_version: _,
            isolation_level,
            is_manifest_commit,
            has_data_change,
            operation,
            changes_metadata,
            has_other_actions,
            rewrites_files,
            written_domains,
            written_app_ids,
        } = txn;
        let facts = Self {
            isolation_level,
            is_manifest_commit,
            has_data_change,
            operation_changes_data: changes_data(&operation),
            changes_metadata,
            has_other_actions,
            rewrites_files,
            written_domains,
            read_app_ids: reads
                .app_ids()
                .iter()
                .cloned()
                .chain(written_app_ids)
                .collect(),
            read_scope: reads.scope(),
        };
        Ok(facts)
    }

    fn written_domains_except_row_tracking(&self) -> impl Iterator<Item = &str> {
        self.written_domains
            .iter()
            .map(String::as_str)
            .filter(|domain| *domain != ROW_TRACKING_DOMAIN_NAME)
    }
}

/// The rows of T's paths that the plans read. Each row is built once.
struct LoserRelations {
    /// The `path` of T's removes, deletion-vector updates and adds, one row for each.
    file_action_rows: Vec<Vec<Scalar>>,
    /// The paths of T's adds. Their rows are built only for a backfill winner.
    added_paths: Vec<String>,
    /// The `path` of the files that T read. Present only for `ReadScope::Files`.
    read_file_rows: Option<Vec<Vec<Scalar>>>,
}

impl LoserRelations {
    fn new(
        conflicted: &ConflictedTransaction<UpdateTable, Imperative>,
        read_scope: &ReadScope,
    ) -> KernelResult<Self> {
        let mut removed = PathVisitor::default();
        for batch in conflicted
            .staged_remove_files()
            .iter()
            .chain(conflicted.staged_dv_update_files())
        {
            FilteredRowVisitor::visit_rows_of(&mut removed, batch)?;
        }
        let mut added = PathVisitor::default();
        for batch in conflicted.staged_add_files() {
            RowVisitor::visit_rows_of(&mut added, batch.as_ref())?;
        }
        let read_files = match read_scope {
            ReadScope::Files(files) => Some(files.read_files()),
            _ => None,
        };
        Ok(Self::from_paths(&removed.0, added.0, read_files))
    }

    /// `removed` holds the paths of T's removes and DV updates. An add with the path of an
    /// existing file replaces that file, so `added` counts as removed too.
    fn from_paths(removed: &[String], added: Vec<String>, read_files: Option<&[String]>) -> Self {
        Self {
            file_action_rows: path_rows(removed.iter().chain(&added)),
            added_paths: added,
            read_file_rows: read_files.map(path_rows),
        }
    }
}

/// One row of a `path` column for each path.
fn path_rows<'a>(paths: impl IntoIterator<Item = &'a String>) -> Vec<Vec<Scalar>> {
    paths
        .into_iter()
        .map(|path| vec![path.as_str().into()])
        .collect()
}

/// Checks the winners in ascending version order against T. See the module docs for the order.
fn check_winners(
    executor: &dyn PlanExecutor,
    facts: &LoserFacts,
    winners: &WinningCommits,
    relations: LoserRelations,
) -> KernelResult<ConflictDetection> {
    let plan = winner_check_plan(facts, winners)?;
    let result = executor.execute_op(Operation::QueryPlan(plan))?;
    let mut summaries = read_winner_summaries(result, winners)?;
    mark_backfill_path_overlaps(executor, &mut summaries, winners, &relations.added_paths)?;
    if let Some(conflict) = first_winner_conflict(&summaries) {
        return Ok(ConflictDetection::Conflict(conflict));
    }
    ensure_no_manifest_commit(&summaries)?;
    let read_append_versions = select_read_append_versions(facts, &summaries);
    let plan = occ_plan(facts, winners, &read_append_versions, relations)?;
    let violations = executor.execute_op(Operation::QueryPlan(plan))?;
    if let Some(conflict) = first_occ_conflict(violations, &summaries)? {
        return Ok(ConflictDetection::Conflict(conflict));
    }
    ensure_no_row_tracking_removal(&summaries)?;
    Ok(ConflictDetection::NoConflict(NoConflict {
        version: winners.end_version(),
    }))
}

/// Rejects a T that detection can't check, or that read nothing but rewrites files.
///
/// Delta Spark doesn't let a writer set SnapshotIsolation as the table level. Detection can't check
/// T at that level. A manifest commit's `checkpoint` restates all txns and domains, so a retry
/// would drop a winner's changes.
fn ensure_supported_loser(facts: &LoserFacts<'_>) -> KernelResult<()> {
    if facts.isolation_level == IsolationLevel::SnapshotIsolation {
        return Err(KernelError::unsupported(
            "Conflict detection does not support the table isolation level SnapshotIsolation",
        ));
    }
    if facts.is_manifest_commit {
        return Err(KernelError::unsupported(
            "Conflict detection does not support a transaction that writes a manifest commit",
        ));
    }
    if *facts.read_scope == ReadScope::Nothing && facts.rewrites_files {
        return Err(KernelError::invalid_transaction_state(
            "A transaction that removes a file or updates a deletion vector must declare the files \
             that it read",
        ));
    }
    Ok(())
}

/// Returns an error when a winner is a manifest commit.
///
/// Its file changes can live in a content tree that the plans don't read, and its `checkpoint`
/// array holds the table state, not changes.
fn ensure_no_manifest_commit(summaries: &[WinnerSummary]) -> KernelResult<()> {
    if let Some(summary) = summaries.iter().find(|summary| summary.is_manifest_commit) {
        return Err(KernelError::unsupported(format!(
            "Conflict detection does not support the manifest commit at version {}",
            summary.version
        )));
    }
    Ok(())
}

/// Returns an error when a winner removes the `delta.rowTracking` domain.
///
/// A rebased transaction takes its row IDs from the latest high-water mark. A reset mark could
/// assign IDs that already exist.
fn ensure_no_row_tracking_removal(summaries: &[WinnerSummary]) -> KernelResult<()> {
    if let Some(summary) = summaries
        .iter()
        .find(|summary| summary.removes_row_tracking)
    {
        return Err(KernelError::unsupported(format!(
            "The winning commit at version {} removes the `delta.rowTracking` domain",
            summary.version
        )));
    }
    Ok(())
}

/// A JSON scan of the winners' commit files, with each row's winner version in `VERSION`.
fn scan_winners<'a>(
    winners: impl IntoIterator<Item = &'a WinningCommit>,
    schema: SchemaRef,
) -> KernelResult<PlanBuilder> {
    let files = winners
        .into_iter()
        .map(|winner| {
            let version = i64::try_from(winner.version).map_err(|_| {
                KernelError::internal_error(format!(
                    "Winner version {} is too large",
                    winner.version
                ))
            })?;
            Ok(ScanFile {
                meta: winner.log_path.file_meta().clone(),
                file_constants: vec![version.into()],
            })
        })
        .collect::<KernelResult<Vec<_>>>()?;
    PlanBuilder::scan_json(files, &[VERSION], schema)
}

/// Whether an operation changes data, as Delta Spark's `Operation.changesData`. AlterTable,
/// Optimize and Reorg don't. An operation that this version doesn't know counts as changing data,
/// so the append check stays.
fn changes_data(operation: &UpdateTableOperation) -> bool {
    !matches!(
        operation,
        UpdateTableOperation::AlterTable
            | UpdateTableOperation::Optimize
            | UpdateTableOperation::Reorg
    )
}

fn conflict_at(summaries: &[WinnerSummary], version: Version, kind: ConflictKind) -> Conflict {
    let operation = summaries
        .iter()
        .find(|summary| summary.version == version)
        .and_then(|summary| summary.operation.clone());
    Conflict {
        version,
        operation,
        kind,
    }
}

fn visit_batches<V: RowVisitor + Default>(result: PlanResult) -> KernelResult<V> {
    let mut visitor = V::default();
    for batch in result.into_data()? {
        visitor.visit_rows_of(batch?.as_ref())?;
    }
    Ok(visitor)
}

/// Maps a failed core check of the winners to detection's wording. Core's messages describe the
/// call that returns the winners, so detection names the winners it was given.
fn winners_error(error: KernelError, conflict_version: Version) -> KernelError {
    match error {
        KernelError::StartVersionNotFound { .. } => KernelError::invalid_transaction_state(
            format!("The winning commits don't start at the conflict version {conflict_version}"),
        ),
        KernelError::InternalError(_) => {
            KernelError::invalid_transaction_state("The winning commits are not of this table")
        }
        other => KernelError::invalid_transaction_state(other.to_string()),
    }
}

fn to_version(version: i64) -> KernelResult<Version> {
    Version::try_from(version)
        .map_err(|_| KernelError::internal_error(format!("Negative winner version {version}")))
}

/// Collects the `path` values of the selected rows of scan-file batches.
#[derive(Default)]
struct PathVisitor(Vec<String>);

impl RowVisitor for PathVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static COLUMNS: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| PATH_SCHEMA.leaves(None));
        COLUMNS.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        let [path] = getters else {
            return Err(KernelError::internal_error(format!(
                "Unexpected path getter count {}",
                getters.len()
            )));
        };
        for row in 0..row_count {
            self.0.push(path.get(row, PATH)?);
        }
        Ok(())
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

const PARTITION_VALUES_FIELD: &str = "partitionValues";
/// The top-level action that a manifest commit writes.
const CHECKPOINT_ACTION_NAME: &str = "checkpoint";

/// The column that holds each winner's version in the plans.
const VERSION: &str = "version";
const PATH: &str = "path";

static PATH_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (PATH): STRING,
};
