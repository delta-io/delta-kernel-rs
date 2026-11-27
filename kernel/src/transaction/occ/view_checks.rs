//! The file-level checks. Each check reads the winner file changes of the conflict view and T's
//! file relations. It returns the `{version, file_id}` rows of the winner files that conflict
//! with T.
//!
//! The partition filter runs only for `ReadScope::Files` with a partition predicate, and the
//! SemiJoin with the read files runs only for `ReadScope::Files`. No check filters on `dataChange`.
//!
//! For `ReadScope::Nothing`, `read_append` selects no version and `read_delete` has no read files.
//! `delete_delete` still runs, as a backstop for inconsistent facts.

use std::sync::LazyLock;

use strum::{EnumString, IntoStaticStr};

use super::winner_rules::is_row_tracking_backfill_or_unbackfill;
use super::{Conflict, LoserFacts, ReadScope, WinnerFacts, to_version, visit_batches};
use crate::action_reconciliation::plan::VERSION;
use crate::engine_data::{GetData, RowVisitor, TypedGetData as _};
use crate::expressions::{ColumnName, Expression, Predicate, col, column_name, lit};
use crate::plans::{PlanBuilder, PlanResult, ScopedPlanExecutor};
use crate::schema::{ColumnNamesAndTypes, DataType, SchemaRef, lazy_schema_ref};
use crate::table_properties::IsolationLevel;
use crate::transaction::conflict_view::{
    CHANGE_KIND_ADD, CHANGE_KIND_DV_UPDATE, ConflictView, removes_file_predicate,
};
use crate::transaction::declarative::FILE_ID_NAME;
use crate::{KernelError, KernelResult, Version, version_as_i64};

pub(super) const CHECK: &str = "check";
const CHANGE_KIND: &str = "change_kind";

static VIOLATION_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    not_null (CHECK): STRING,
};

/// The rows of a file-level check: one row for each winner file that conflicts with T.
static FILE_ROW_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    not_null (FILE_ID_NAME): STRING,
};

/// A file-level check. The variant order is the order in which Kernel reports one version's checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, EnumString, IntoStaticStr)]
#[non_exhaustive]
#[strum(serialize_all = "snake_case")]
pub enum OccCheck {
    /// The winner adds a file that T should have read. A deletion-vector update counts as an add
    /// of its file.
    ReadAppend,
    /// The winner removes a file that T read. A deletion-vector update counts as a removal.
    ReadDelete,
    /// The winner removes a file that T also changes, by a removal or a deletion-vector update.
    DeleteDelete,
}

/// Returns the winner adds, and the winner deletion-vector updates, at the versions that
/// `select_read_append_versions` keeps. On a partitioned table, only the rows that T's partition
/// predicate matches.
pub(crate) fn read_append(
    view: &dyn ConflictView,
    ex: &dyn ScopedPlanExecutor,
) -> KernelResult<PlanBuilder> {
    let facts = LoserFacts::from_view(view);
    let versions = select_read_append_versions(&facts, view.winner_facts());
    let winner_file_changes = PlanBuilder::relation_source(view.winner_file_changes(ex)?);
    let adds = if versions.is_empty() {
        winner_file_changes.filter(Predicate::FALSE)?
    } else {
        winner_file_changes.filter(Predicate::and(
            Predicate::or(
                change_kind_is(CHANGE_KIND_ADD),
                change_kind_is(CHANGE_KIND_DV_UPDATE),
            ),
            at_versions(&versions)?,
        ))?
    };
    let adds = match &facts.read_scope {
        ReadScope::Files {
            partition_predicate: Some(predicate),
            ..
        } => adds.filter(predicate.clone())?,
        _ => adds,
    };
    file_rows(adds)
}

/// Returns the winner removes, and the winner deletion-vector updates, of files that T read.
pub(crate) fn read_delete(
    view: &dyn ConflictView,
    ex: &dyn ScopedPlanExecutor,
) -> KernelResult<PlanBuilder> {
    let facts = LoserFacts::from_view(view);
    let removes = winner_removes(view, ex)?;
    let rows = match &facts.read_scope {
        ReadScope::WholeTable => removes,
        ReadScope::Files { .. } => {
            let read_files = view.txn_read_files(ex)?;
            removes.semi_join(
                PlanBuilder::relation_source(read_files),
                [column_name!(FILE_ID_NAME)],
                [column_name!(FILE_ID_NAME)],
            )?
        }
        ReadScope::Nothing => removes.filter(Predicate::FALSE)?,
    };
    file_rows(rows)
}

/// Returns the winner removes, and the winner deletion-vector updates, of files that T changes.
pub(crate) fn delete_delete(
    view: &dyn ConflictView,
    ex: &dyn ScopedPlanExecutor,
) -> KernelResult<PlanBuilder> {
    let txn_file_changes = view.txn_file_changes(ex)?;
    let removes = winner_removes(view, ex)?.semi_join(
        PlanBuilder::relation_source(txn_file_changes),
        [column_name!(FILE_ID_NAME)],
        [column_name!(FILE_ID_NAME)],
    )?;
    file_rows(removes)
}

/// Projects the rows of a file-level check to `{version, check}`, one row for each violation.
pub(super) fn violations(branch: PlanBuilder, check: OccCheck) -> KernelResult<PlanBuilder> {
    let name: &'static str = check.into();
    branch.project(
        Expression::struct_from([col!(VERSION), lit(name)]),
        VIOLATION_SCHEMA.clone(),
    )
}

/// Returns the winner versions that `read_append` checks.
///
/// If T read nothing, or T's effective isolation level is SnapshotIsolation, there are none. Under
/// WriteSerializable, a blind-append winner counts only if T changes metadata. A row-tracking
/// backfill or unbackfill never counts.
pub(super) fn select_read_append_versions(
    facts: &LoserFacts,
    winners: &[WinnerFacts],
) -> Vec<Version> {
    let isolation_level = effective_isolation_level(facts);
    if facts.read_scope.is_nothing() || isolation_level == IsolationLevel::SnapshotIsolation {
        return Vec::new();
    }
    Vec::from_iter(
        winners
            .iter()
            .filter(|winner| {
                let is_backfill = winner
                    .operation
                    .as_deref()
                    .is_some_and(is_row_tracking_backfill_or_unbackfill);
                let skipped_as_blind_append = isolation_level == IsolationLevel::WriteSerializable
                    && !facts.changes_metadata
                    && winner.is_blind_append.unwrap_or(false);
                !is_backfill && !skipped_as_blind_append
            })
            .map(|winner| winner.version),
    )
}

/// Returns the earliest violation of the file-level plan, in (version, [`OccCheck`]) order.
pub(super) fn first_occ_conflict(
    result: PlanResult,
    winners: &[WinnerFacts],
) -> KernelResult<Option<Conflict>> {
    let first = visit_batches::<OccViolationVisitor>(result)?
        .0
        .into_iter()
        .min();
    Ok(first.map(|(version, check)| Conflict::from_occ_check(winners, version, check)))
}

/// The winner rows that remove a file: the removes and the deletion-vector updates.
fn winner_removes(
    view: &dyn ConflictView,
    ex: &dyn ScopedPlanExecutor,
) -> KernelResult<PlanBuilder> {
    PlanBuilder::relation_source(view.winner_file_changes(ex)?).filter(removes_file_predicate())
}

/// Projects the rows of a file-level check to the `{version, file_id}` rows of [`FILE_ROW_SCHEMA`].
fn file_rows(rows: PlanBuilder) -> KernelResult<PlanBuilder> {
    rows.project(
        Expression::struct_from([col!(VERSION), col!(FILE_ID_NAME)]),
        FILE_ROW_SCHEMA.clone(),
    )
}

/// The predicate of the winner versions that `read_append` checks.
fn at_versions(versions: &[Version]) -> KernelResult<Predicate> {
    let versions = versions
        .iter()
        .map(|&version| Ok(Predicate::eq(col!(VERSION), lit(version_as_i64(version)?))))
        .collect::<KernelResult<Vec<_>>>()?;
    Ok(Predicate::or_from(versions))
}

fn change_kind_is(kind: &str) -> Predicate {
    Predicate::eq(col!(CHANGE_KIND), lit(kind))
}

/// Returns the isolation level that `read_append` uses.
///
/// T drops to SnapshotIsolation when no file action has `dataChange=true` and T writes only file
/// actions, `delta.rowTracking` domain metadata and `commitInfo`. Under WriteSerializable, T's
/// operation must also change no data. Kernel reads that as T's `data_change`. So a DML that sets
/// `data_change` to `false` is already wrong. For a compaction, the rule gives Delta Spark's
/// downgrade to SnapshotIsolation.
fn effective_isolation_level(facts: &LoserFacts) -> IsolationLevel {
    let blocks_downgrade = facts.has_other_actions
        || facts.changes_metadata
        || facts.written_domains_except_row_tracking().next().is_some();
    let can_downgrade = !facts.has_data_change
        && !blocks_downgrade
        && match facts.isolation_level {
            IsolationLevel::Serializable => true,
            IsolationLevel::WriteSerializable => !facts.operation_changes_data,
            IsolationLevel::SnapshotIsolation => false,
        };
    if can_downgrade {
        IsolationLevel::SnapshotIsolation
    } else {
        facts.isolation_level
    }
}

#[derive(Default)]
struct OccViolationVisitor(Vec<(Version, OccCheck)>);

impl RowVisitor for OccViolationVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static COLUMNS: LazyLock<ColumnNamesAndTypes> =
            LazyLock::new(|| VIOLATION_SCHEMA.leaves(None));
        COLUMNS.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        let [version, check] = getters else {
            return Err(KernelError::internal_error(format!(
                "Unexpected OCC getter count {}",
                getters.len()
            )));
        };
        for row in 0..row_count {
            let check_name: &str = check.get(row, CHECK)?;
            let occ_check = check_name.parse().map_err(|_| {
                KernelError::internal_error(format!("Unknown OCC check {check_name:?}"))
            })?;
            self.0
                .push((to_version(version.get(row, VERSION)?)?, occ_check));
        }
        Ok(())
    }
}
