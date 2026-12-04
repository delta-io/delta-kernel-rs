//! The OCC plan returns one row for each check and version whose file actions conflict with T.
//!
//! ```text
//! read_append: ScanJson -> Filter(add) -> Project(part) -> Filter(predicate) -> Project -> Agg
//! ```
//!
//! Project(part) and Filter(predicate) run only for a partitioned `ReadScope::Files` with a
//! predicate. No check filters on `dataChange`. For `ReadScope::Nothing`,
//! `select_read_append_versions` selects no version.

use std::sync::LazyLock;

use delta_kernel::actions::ADD_NAME;
use delta_kernel::committer::WinningCommit;
use delta_kernel::engine_data::{GetData, RowVisitor, TypedGetData as _};
use delta_kernel::expressions::{ColumnName, Expression, col, column_name, lit};
use delta_kernel::plans::{Plan, PlanBuilder, PlanResult};
use delta_kernel::scan::PrefixColumns;
use delta_kernel::schema::{
    ColumnNamesAndTypes, DataType, SchemaRef, StructField, StructType, lazy_schema_ref, try_schema,
};
use delta_kernel::table_properties::IsolationLevel;
use delta_kernel::transaction::ReadScope;
use delta_kernel::transforms::ExpressionTransform as _;
use delta_kernel::{KernelError, KernelResult, Version};

use super::winner_check_plan::{WinnerSummary, is_row_tracking_backfill_or_unbackfill};
use super::{
    Conflict, ConflictKind, LoserFacts, PARTITION_VALUES_FIELD, VERSION, conflict_at, scan_winners,
    to_version, visit_batches,
};

const CHECK: &str = "check";
const PART: &str = "part";

static WINNER_ADDS_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    nullable (ADD_NAME): {
        not_null (PARTITION_VALUES_FIELD): { STRING => nullable STRING },
    },
};

static VIOLATION_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    not_null (CHECK): STRING,
};

/// A file-level check. A check that isn't in `ALL` is never checked. `ALL` also decides the order
/// in which detection reports one version's checks.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OccCheck {
    /// The winner adds a file that T should have read.
    ReadAppend,
}

impl OccCheck {
    /// Every check, in the order in which detection reports one version's checks.
    pub(super) const ALL: [Self; 1] = [Self::ReadAppend];

    /// The check's name in the OCC plan.
    fn name(self) -> &'static str {
        match self {
            Self::ReadAppend => "read_append",
        }
    }

    /// The position of the check in the order that detection reports one version's checks.
    pub(super) fn priority(self) -> usize {
        match self {
            Self::ReadAppend => 0,
        }
    }

    fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|check| check.name() == name)
    }
}

/// Builds the OCC plan over `winners`.
///
/// `read_append` scans only the winners at `read_append_versions`.
pub(super) fn occ_plan(
    facts: &LoserFacts,
    winners: &[WinningCommit],
    read_append_versions: &[Version],
) -> KernelResult<Plan> {
    let read_append = read_append_branch(facts.read_scope, winners, read_append_versions)?;
    violations(read_append, OccCheck::ReadAppend)?
        // One row for each (check, version). Nothing reads the count.
        .aggregate_by([column_name!(CHECK), column_name!(VERSION)], |aggs| {
            aggs.count_star()
        })?
        .build()
}

/// Returns the winner versions that `read_append` checks.
///
/// If T read nothing, or T's effective isolation level is SnapshotIsolation, there are none. Under
/// WriteSerializable, a blind-append winner counts only if T changes metadata. A row-tracking
/// backfill or unbackfill never counts.
pub(super) fn select_read_append_versions(
    facts: &LoserFacts,
    summaries: &[WinnerSummary],
) -> Vec<Version> {
    let isolation_level = effective_isolation_level(facts);
    if *facts.read_scope == ReadScope::Nothing
        || isolation_level == IsolationLevel::SnapshotIsolation
    {
        return Vec::new();
    }
    Vec::from_iter(
        summaries
            .iter()
            .filter(|summary| {
                let is_backfill = summary
                    .operation
                    .as_deref()
                    .is_some_and(is_row_tracking_backfill_or_unbackfill);
                let skipped_as_blind_append = isolation_level == IsolationLevel::WriteSerializable
                    && !facts.changes_metadata
                    && summary.is_blind_append;
                !is_backfill && !skipped_as_blind_append
            })
            .map(|summary| summary.version),
    )
}

/// Returns the earliest violation of the OCC plan, in (version, [`OccCheck`]) order.
pub(super) fn first_occ_conflict(
    result: PlanResult,
    summaries: &[WinnerSummary],
) -> KernelResult<Option<Conflict>> {
    let first = visit_batches::<OccViolationVisitor>(result)?
        .0
        .into_iter()
        .min_by_key(|(version, check)| (*version, check.priority()));
    Ok(first.map(|(version, check)| conflict_at(summaries, version, ConflictKind::Occ(check))))
}

/// Winner adds that T should have read.
fn read_append_branch(
    read_scope: &ReadScope,
    winners: &[WinningCommit],
    versions: &[Version],
) -> KernelResult<PlanBuilder> {
    let checked_winners = winners
        .iter()
        .filter(|winner| versions.contains(&winner.version));
    let adds = scan_winners(checked_winners, WINNER_ADDS_SCHEMA.clone())?
        .filter(col!(ADD_NAME).is_not_null())?;
    let ReadScope::Files(files) = read_scope else {
        return Ok(adds);
    };
    let partition_schema = files.partition_schema();
    let (Some(partition_predicate), true) = (
        files.partition_predicate(),
        partition_schema.num_fields() > 0,
    ) else {
        return Ok(adds);
    };
    let map_to_struct_options = files.map_to_struct_options();
    // A winner add can hold a null or no value for any partition column.
    let part_type = StructType::try_new(
        partition_schema
            .fields()
            .map(|field| StructField::nullable(field.name(), field.data_type().clone())),
    )?;
    let part_schema = try_schema! {
        not_null (VERSION): LONG,
        nullable (PART): (part_type),
    }?;
    let part = Expression::struct_from([
        col!(VERSION),
        Expression::map_to_struct(
            col!(ADD_NAME, PARTITION_VALUES_FIELD),
            map_to_struct_options.clone(),
        ),
    ]);
    let mut prefixer = PrefixColumns::new(column_name!(PART));
    let predicate = prefixer.transform_pred(partition_predicate).into_owned();
    adds.project(part, part_schema)?.filter(predicate)
}

fn violations(branch: PlanBuilder, check: OccCheck) -> KernelResult<PlanBuilder> {
    let name = check.name();
    branch.project(
        Expression::struct_from([col!(VERSION), lit(name)]),
        VIOLATION_SCHEMA.clone(),
    )
}

/// Returns the isolation level that `read_append` uses.
///
/// T drops to SnapshotIsolation when no file action has `dataChange=true` and T writes only file
/// actions, `delta.rowTracking` domain metadata and `commitInfo`. Under WriteSerializable, T's
/// operation must also change no data.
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
            let occ_check = OccCheck::from_name(check_name).ok_or_else(|| {
                KernelError::internal_error(format!("Unknown OCC check {check_name:?}"))
            })?;
            self.0
                .push((to_version(version.get(row, VERSION)?)?, occ_check));
        }
        Ok(())
    }
}
