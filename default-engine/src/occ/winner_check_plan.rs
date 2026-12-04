//! The winner check plan returns one summary row for each winner that has an action. The row
//! includes the first winner rule that the winner breaks.
//!
//! ```text
//! ScanJson -> Project(action rows) -> Aggregate(version) -> Project(summary)
//! ```

use std::sync::LazyLock;

use delta_kernel::committer::WinningCommit;
use delta_kernel::engine_data::{GetData, RowVisitor, TypedGetData as _};
use delta_kernel::expressions::{
    ColumnName, Expression, Predicate, Scalar, col, column_name, lit, null_lit,
};
use delta_kernel::plans::{Operation, Plan, PlanBuilder, PlanExecutor, PlanResult};
use delta_kernel::schema::{ColumnNamesAndTypes, DataType, SchemaRef, lazy_schema_ref};
use delta_kernel::{KernelError, KernelResult, Version};

use super::{
    ADD_NAME, CHECKPOINT_ACTION_NAME, CHECKPOINT_METADATA_NAME, COMMIT_INFO_NAME, Conflict,
    ConflictKind, DOMAIN_METADATA_NAME, LoserFacts, METADATA_NAME, PATH, PATH_SCHEMA,
    PROTOCOL_NAME, ROW_TRACKING_DOMAIN_NAME, SET_TRANSACTION_NAME, VERSION, conflict_at, path_rows,
    scan_winners, to_version, visit_batches,
};

pub(super) const ROW_TRACKING_BACKFILL_OPERATION: &str = "ROW TRACKING BACKFILL";
pub(super) const ROW_TRACKING_UNBACKFILL_OPERATION: &str = "ROW TRACKING UNBACKFILL";
const ROW_TRACKING_BACKFILL_OPERATIONS: [&str; 2] = [
    ROW_TRACKING_BACKFILL_OPERATION,
    ROW_TRACKING_UNBACKFILL_OPERATION,
];
const IDENTITY_ONLY_METADATA_UPDATE_TAG: &str = "delta.identity.schemaUpdate";
const IDENTITY_ONLY_METADATA_UPDATE_TAG_VALUE: &str = "true";

const OPERATION: &str = "operation";
const IS_BLIND_APPEND: &str = "is_blind_append";
pub(super) const COMMIT_INFO_ACTIONS: &str = "commit_info_actions";
const IS_MANIFEST_COMMIT: &str = "is_manifest_commit";
const REMOVES_ROW_TRACKING: &str = "removes_row_tracking";
const FIRST_VIOLATION: &str = "first_violation";

const IDENTITY_ONLY_TAG: &str = "identity_only_tag";
const PROTOCOL_ACTIONS: &str = "protocol_actions";
const METADATA_ACTIONS: &str = "metadata_actions";
const CONFLICTING_DOMAIN_ACTIONS: &str = "conflicting_domain_actions";
const CONFLICTING_TXN_ACTIONS: &str = "conflicting_txn_actions";
const CHECKPOINT_ACTIONS: &str = "checkpoint_actions";
const ROW_TRACKING_TOMBSTONES: &str = "row_tracking_tombstones";

/// The output schema of the winner check plan: one row for each winner that has an action.
///
/// `first_violation` holds the snake_case name of the first [`WinnerRule`] that the winner breaks,
/// or NULL.
pub(super) static WINNER_CHECK_OUTPUT_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    nullable (OPERATION): STRING,
    nullable (IS_BLIND_APPEND): BOOLEAN,
    not_null (COMMIT_INFO_ACTIONS): LONG,
    not_null (IS_MANIFEST_COMMIT): BOOLEAN,
    not_null (REMOVES_ROW_TRACKING): BOOLEAN,
    nullable (FIRST_VIOLATION): STRING,
};

/// The action columns that the winner check plan reads from each winner.
///
/// Every action field is nullable, so an action that lacks a canonical field still gets a row.
/// The rules read the `commitInfo` operation, blind-append flag and identity tag, the domain and
/// removed flag of `domainMetadata`, and the `appId` of `txn`. For `protocol`, `metaData` and
/// `checkpoint` the rules test only whether the action is present.
static WINNER_ACTIONS_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    nullable (COMMIT_INFO_NAME): {
        nullable "operation": STRING,
        nullable "isBlindAppend": BOOLEAN,
        nullable "tags": {
            nullable (IDENTITY_ONLY_METADATA_UPDATE_TAG): STRING,
        },
    },
    nullable (PROTOCOL_NAME): {
        nullable "minReaderVersion": INTEGER,
    },
    nullable (METADATA_NAME): {
        nullable "id": STRING,
    },
    nullable (DOMAIN_METADATA_NAME): {
        nullable "domain": STRING,
        nullable "removed": BOOLEAN,
    },
    nullable (SET_TRANSACTION_NAME): {
        nullable "appId": STRING,
    },
    nullable (CHECKPOINT_ACTION_NAME): [ nullable {
        nullable (CHECKPOINT_METADATA_NAME): { nullable "version": LONG },
    } ],
};

static ACTION_ROW_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    nullable (OPERATION): STRING,
    nullable (IS_BLIND_APPEND): BOOLEAN,
    nullable (IDENTITY_ONLY_TAG): STRING,
    nullable (COMMIT_INFO_ACTIONS): LONG,
    nullable (PROTOCOL_ACTIONS): LONG,
    nullable (METADATA_ACTIONS): LONG,
    nullable (CONFLICTING_DOMAIN_ACTIONS): LONG,
    nullable (CONFLICTING_TXN_ACTIONS): LONG,
    nullable (CHECKPOINT_ACTIONS): LONG,
    nullable (ROW_TRACKING_TOMBSTONES): LONG,
};

/// A rule that fails T. A rule that isn't in `ALL` is never checked. `ALL` also decides the order
/// in which detection reports one winner's rules.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WinnerRule {
    /// The winner writes `protocol`.
    ProtocolChanged,
    /// The winner writes `metaData`.
    ///
    /// It doesn't count if its `delta.identity.schemaUpdate` tag is exactly `true` and T changes no
    /// metadata.
    MetadataChanged,
    /// The winner writes a domain that T writes, other than `delta.rowTracking`.
    ///
    /// Delta Spark exempts `delta.rowTracking`, because a retry assigns T's row IDs again.
    DomainConflict,
    /// The winner writes a `txn` for an app ID that T read.
    TxnConflict,
    /// The winner is a row-tracking backfill or unbackfill, and T rewrites files or adds a file
    /// that the winner also adds.
    BackfillConflict,
}

impl WinnerRule {
    /// Every rule, in the order in which detection reports one winner's rules. A rule that isn't
    /// in this list is never checked.
    pub(super) const ALL: [Self; 5] = [
        Self::ProtocolChanged,
        Self::MetadataChanged,
        Self::DomainConflict,
        Self::TxnConflict,
        Self::BackfillConflict,
    ];

    /// The rule's name in the winner check plan.
    fn name(self) -> &'static str {
        match self {
            Self::ProtocolChanged => "protocol_changed",
            Self::MetadataChanged => "metadata_changed",
            Self::DomainConflict => "domain_conflict",
            Self::TxnConflict => "txn_conflict",
            Self::BackfillConflict => "backfill_conflict",
        }
    }

    fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|rule| rule.name() == name)
    }
}

/// The summary of one winner: one row of the winner check plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct WinnerSummary {
    pub(super) version: Version,
    pub(super) operation: Option<String>,
    /// False when the winner has no `commitInfo.isBlindAppend`.
    pub(super) is_blind_append: bool,
    /// The winner has a top-level `checkpoint` action.
    pub(super) is_manifest_commit: bool,
    /// The winner removes the `delta.rowTracking` domain.
    pub(super) removes_row_tracking: bool,
    /// The first rule in [`WinnerRule`] order that the winner breaks.
    pub(super) first_violation: Option<WinnerRule>,
}

pub(super) fn winner_check_plan(
    facts: &LoserFacts,
    winners: &[WinningCommit],
) -> KernelResult<Plan> {
    scan_winners(winners, WINNER_ACTIONS_SCHEMA.clone())?
        .project(action_row_expr(facts), ACTION_ROW_SCHEMA.clone())?
        .aggregate_by([column_name!(VERSION)], |aggs| {
            aggs.first_non_null(column_name!(OPERATION))
                .first_non_null(column_name!(IS_BLIND_APPEND))
                .first_non_null(column_name!(IDENTITY_ONLY_TAG))
                .count(column_name!(COMMIT_INFO_ACTIONS))
                .count(column_name!(PROTOCOL_ACTIONS))
                .count(column_name!(METADATA_ACTIONS))
                .count(column_name!(CONFLICTING_DOMAIN_ACTIONS))
                .count(column_name!(CONFLICTING_TXN_ACTIONS))
                .count(column_name!(CHECKPOINT_ACTIONS))
                .count(column_name!(ROW_TRACKING_TOMBSTONES))
        })?
        .project(summary_expr(facts), WINNER_CHECK_OUTPUT_SCHEMA.clone())?
        .build()
}

/// Reads the winner check plan output into one summary for each winner, in ascending version
/// order. `winners` must be in ascending version order.
///
/// Returns an error for a winner that detection can't check: one whose commit file has no action,
/// such as an empty file, or one with more than one `commitInfo` action.
pub(super) fn read_winner_summaries(
    result: PlanResult,
    winners: &[WinningCommit],
) -> KernelResult<Vec<WinnerSummary>> {
    let WinnerSummaryVisitor {
        mut summaries,
        mut multi_commit_info_versions,
    } = visit_batches(result)?;
    // The engine can return the aggregate groups in any order.
    summaries.sort_by_key(|summary| summary.version);
    let returned = Vec::from_iter(summaries.iter().map(|summary| summary.version));
    let expected = Vec::from_iter(winners.iter().map(|winner| winner.version));
    if returned != expected {
        if let Some(missing) = expected.iter().find(|version| !returned.contains(version)) {
            return Err(KernelError::unsupported(format!(
                "Conflict detection read no action from the commit file of version {missing}"
            )));
        }
        return Err(KernelError::internal_error(format!(
            "The winner check returned summaries for versions {returned:?}, but the winning \
             commits are at versions {expected:?}"
        )));
    }
    // Each `first_non_null` aggregate picks its field on its own, so several `commitInfo` actions
    // could give a mixed summary.
    if !multi_commit_info_versions.is_empty() {
        multi_commit_info_versions.sort_unstable();
        return Err(KernelError::unsupported(format!(
            "Conflict detection can't check the winning commits at versions \
             {multi_commit_info_versions:?}, because each has more than one `commitInfo` action"
        )));
    }
    Ok(summaries)
}

/// Returns the earliest winner that breaks a winner rule. `summaries` must be in version order.
pub(super) fn first_winner_conflict(summaries: &[WinnerSummary]) -> Option<Conflict> {
    let (version, rule) = summaries
        .iter()
        .find_map(|summary| Some((summary.version, summary.first_violation?)))?;
    Some(conflict_at(summaries, version, ConflictKind::Winner(rule)))
}

/// Sets [`WinnerRule::BackfillConflict`] on each backfill winner whose add paths include a path
/// that T adds. Only winners that break no other rule are checked, because that rule comes last.
// Delta Spark's handling of a backfill that re-adds a path that T adds is not confirmed. The rule
// fails closed: a backfill winner that re-adds one of T's paths conflicts.
pub(super) fn mark_backfill_path_overlaps(
    executor: &dyn PlanExecutor,
    summaries: &mut [WinnerSummary],
    winners: &[WinningCommit],
    t_added_paths: &[String],
) -> KernelResult<()> {
    if t_added_paths.is_empty() {
        return Ok(());
    }
    let candidates = Vec::from_iter(winners.iter().filter(|winner| {
        summaries.iter().any(|summary| {
            summary.version == winner.version
                && summary.first_violation.is_none()
                && summary
                    .operation
                    .as_deref()
                    .is_some_and(is_row_tracking_backfill_or_unbackfill)
        })
    }));
    if candidates.is_empty() {
        return Ok(());
    }
    let plan = backfill_overlap_plan(&candidates, path_rows(t_added_paths))?;
    let result = executor.execute_op(Operation::QueryPlan(plan))?;
    let overlaps = visit_batches::<VersionVisitor>(result)?.0;
    for summary in summaries
        .iter_mut()
        .filter(|summary| overlaps.contains(&summary.version))
    {
        summary.first_violation = Some(WinnerRule::BackfillConflict);
    }
    Ok(())
}

pub(super) fn is_row_tracking_backfill_or_unbackfill(operation: &str) -> bool {
    ROW_TRACKING_BACKFILL_OPERATIONS.contains(&operation)
}

/// One row for each action. Columns that don't apply to the action are NULL.
fn action_row_expr(facts: &LoserFacts) -> Expression {
    let conflicting_domains = facts
        .written_domains_except_row_tracking()
        .map(|domain| col!(DOMAIN_METADATA_NAME, "domain").eq(lit(domain)));
    let is_row_tracking = col!(DOMAIN_METADATA_NAME, "domain").eq(lit(ROW_TRACKING_DOMAIN_NAME));
    let removed = col!(DOMAIN_METADATA_NAME, "removed").eq(lit(true));
    let conflicting_app_ids = facts
        .read_app_ids
        .iter()
        .map(|app_id| col!(SET_TRANSACTION_NAME, "appId").eq(lit(app_id.as_str())));
    Expression::struct_from([
        col!(VERSION),
        col!(COMMIT_INFO_NAME, "operation"),
        col!(COMMIT_INFO_NAME, "isBlindAppend"),
        Expression::column([COMMIT_INFO_NAME, "tags", IDENTITY_ONLY_METADATA_UPDATE_TAG]),
        marker(col!(COMMIT_INFO_NAME).is_not_null()),
        marker(col!(PROTOCOL_NAME).is_not_null()),
        marker(col!(METADATA_NAME).is_not_null()),
        marker(Predicate::or_from(conflicting_domains)),
        marker(Predicate::or_from(conflicting_app_ids)),
        marker(col!(CHECKPOINT_ACTION_NAME).is_not_null()),
        marker(Predicate::and(is_row_tracking, removed)),
    ])
}

fn summary_expr(facts: &LoserFacts) -> Expression {
    let first_violation = Expression::case_when(
        WinnerRule::ALL
            .into_iter()
            .map(|rule| (rule_predicate(rule, facts), lit(rule.name()))),
        null_lit(DataType::STRING),
    );
    Expression::struct_from([
        col!(VERSION),
        col!(OPERATION),
        col!(IS_BLIND_APPEND),
        col!(COMMIT_INFO_ACTIONS),
        Expression::from_pred(has_matches(CHECKPOINT_ACTIONS)),
        Expression::from_pred(has_matches(ROW_TRACKING_TOMBSTONES)),
        first_violation,
    ])
}

/// The predicate that holds when a winner breaks `rule`.
fn rule_predicate(rule: WinnerRule, facts: &LoserFacts) -> Predicate {
    match rule {
        WinnerRule::ProtocolChanged => has_matches(PROTOCOL_ACTIONS),
        WinnerRule::MetadataChanged if facts.changes_metadata => has_matches(METADATA_ACTIONS),
        WinnerRule::MetadataChanged => Predicate::and(
            has_matches(METADATA_ACTIONS),
            col!(IDENTITY_ONLY_TAG).distinct(lit(IDENTITY_ONLY_METADATA_UPDATE_TAG_VALUE)),
        ),
        WinnerRule::DomainConflict => has_matches(CONFLICTING_DOMAIN_ACTIONS),
        WinnerRule::TxnConflict => has_matches(CONFLICTING_TXN_ACTIONS),
        WinnerRule::BackfillConflict if facts.rewrites_files => Predicate::or_from(
            ROW_TRACKING_BACKFILL_OPERATIONS.map(|operation| col!(OPERATION).eq(lit(operation))),
        ),
        WinnerRule::BackfillConflict => Predicate::FALSE,
    }
}

fn has_matches(count: &str) -> Predicate {
    Expression::column([count]).gt(lit(0i64))
}

/// 1 when `predicate` holds, NULL otherwise, so `count` over a marker column gives the matches.
fn marker(predicate: Predicate) -> Expression {
    Expression::case_when([(predicate, lit(1i64))], null_lit(DataType::LONG))
}

/// The versions of the winners that re-add a file of T's adds.
static OVERLAP_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
};

static BACKFILL_ADDS_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    nullable (ADD_NAME): {
        not_null (PATH): STRING,
    },
};

/// Returns the versions of `winners` whose add paths are in `t_add_rows`.
fn backfill_overlap_plan(
    winners: &[&WinningCommit],
    t_add_rows: Vec<Vec<Scalar>>,
) -> KernelResult<Plan> {
    let adds = scan_winners(winners.iter().copied(), BACKFILL_ADDS_SCHEMA.clone())?
        .filter(col!(ADD_NAME).is_not_null())?;
    let t_adds = PlanBuilder::values(PATH_SCHEMA.clone(), t_add_rows)?;
    adds.semi_join(t_adds, [column_name!(ADD_NAME, PATH)], [column_name!(PATH)])?
        .project(
            Expression::struct_from([col!(VERSION)]),
            OVERLAP_SCHEMA.clone(),
        )?
        .build()
}

#[derive(Default)]
struct VersionVisitor(Vec<Version>);

impl RowVisitor for VersionVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static COLUMNS: LazyLock<ColumnNamesAndTypes> =
            LazyLock::new(|| OVERLAP_SCHEMA.leaves(None));
        COLUMNS.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        let [version] = getters else {
            return Err(KernelError::internal_error(format!(
                "Unexpected overlap getter count {}",
                getters.len()
            )));
        };
        for row in 0..row_count {
            self.0.push(to_version(version.get(row, VERSION)?)?);
        }
        Ok(())
    }
}

#[derive(Default)]
struct WinnerSummaryVisitor {
    summaries: Vec<WinnerSummary>,
    multi_commit_info_versions: Vec<Version>,
}

impl RowVisitor for WinnerSummaryVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static COLUMNS: LazyLock<ColumnNamesAndTypes> =
            LazyLock::new(|| WINNER_CHECK_OUTPUT_SCHEMA.leaves(None));
        COLUMNS.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        let [
            version,
            operation,
            is_blind_append,
            commit_info_actions,
            is_manifest_commit,
            removes_row_tracking,
            first_violation,
        ] = getters
        else {
            return Err(KernelError::internal_error(format!(
                "Unexpected winner check getter count {}",
                getters.len()
            )));
        };
        for row in 0..row_count {
            let version = to_version(version.get(row, VERSION)?)?;
            let commit_info_actions: i64 = commit_info_actions.get(row, COMMIT_INFO_ACTIONS)?;
            if commit_info_actions > 1 {
                self.multi_commit_info_versions.push(version);
            }
            let rule_name: Option<&str> = first_violation.get_opt(row, FIRST_VIOLATION)?;
            let rule = rule_name
                .map(|name| {
                    WinnerRule::from_name(name).ok_or_else(|| {
                        KernelError::internal_error(format!("Unknown winner rule {name:?}"))
                    })
                })
                .transpose()?;
            self.summaries.push(WinnerSummary {
                version,
                operation: operation.get_opt(row, OPERATION)?,
                is_blind_append: is_blind_append
                    .get_opt(row, IS_BLIND_APPEND)?
                    .unwrap_or(false),
                is_manifest_commit: is_manifest_commit.get(row, IS_MANIFEST_COMMIT)?,
                removes_row_tracking: removes_row_tracking.get(row, REMOVES_ROW_TRACKING)?,
                first_violation: rule,
            });
        }
        Ok(())
    }
}
