//! The `commitInfo` facts of each winning commit, which a declarative conflict reads.
//!
//! The plan scans the winners with [`WINNER_ACTIONS_SCHEMA`] and groups the action rows of each
//! winner by version. A winner has one row for each of its actions, file actions included, so a
//! winner with only file actions still has rows. A winner whose commit file has no action has no
//! row, so it fails [`WinnerCommitInfos::ensure_checkable`].
//!
//! [`read_winner_txn_id`] scans one winner with only `commitInfo.txnId`, so only a `txnId` that is
//! an object or an array fails it.

use std::collections::BTreeMap;
use std::sync::LazyLock;

use delta_kernel_derive::{ToSchema, TryFromStructData};

use super::winner_check_plan::{
    WINNER_ACTIONS_SCHEMA, ensure_single_commit_info, ensure_winner_versions, marker,
};
use super::{scan_winners, to_version};
use crate::action_reconciliation::plan::VERSION;
use crate::actions::COMMIT_INFO_NAME;
use crate::committer::WinningCommit;
use crate::expressions::{Expression, Predicate, col, column_name};
use crate::plans::{Plan, PlanExecutorExt, ScopedPlanExecutor};
use crate::schema::{SchemaRef, ToSchema, lazy_schema_ref};
use crate::{KernelResult, Version};

/// The field of [`WinnerActionRow`] that counts the `commitInfo` actions of a winner. The derived
/// schema names it in camelCase.
const COMMIT_INFO_COUNT_NAME: &str = "commitInfoCount";
/// The field of [`WinnerActionRow`] that holds the `txnId` of a winner's `commitInfo`.
const TXN_ID_NAME: &str = "txnId";

/// One winner's facts, as the plan returns them: its version, its number of `commitInfo` actions
/// and the `txnId` of its `commitInfo`.
#[derive(ToSchema, TryFromStructData)]
struct WinnerActionRow {
    version: i64,
    commit_info_count: Option<i64>,
    txn_id: Option<String>,
}

/// The `commitInfo` facts of the winners: for each winner with an action, its number of
/// `commitInfo` actions and its `commitInfo.txnId`.
#[derive(Debug)]
pub(crate) struct WinnerCommitInfos {
    by_version: BTreeMap<Version, (i64, Option<String>)>,
}

/// Reads the `commitInfo` facts of `winners`, with no check. A winner's `txnId` is `None` when the
/// commit has no `commitInfo` or the `commitInfo` has no `txnId`. An IO error from reading a
/// winner's file is returned as is.
pub(crate) fn read_winner_commit_infos(
    executor: &dyn ScopedPlanExecutor,
    winners: &[WinningCommit],
) -> KernelResult<WinnerCommitInfos> {
    read_commit_infos(executor, winners, &WINNER_ACTIONS_SCHEMA)
}

/// Reads the `commitInfo` facts of `winner` from a scan of only `commitInfo.txnId`, with no check.
/// A number or boolean `txnId` reads as its JSON text, and an object or array `txnId` fails the
/// scan. An IO error from reading the winner's file is returned as is.
pub(crate) fn read_winner_txn_id(
    executor: &dyn ScopedPlanExecutor,
    winner: &WinningCommit,
) -> KernelResult<WinnerCommitInfos> {
    read_commit_infos(
        executor,
        std::slice::from_ref(winner),
        &WINNER_TXN_ID_SCHEMA,
    )
}

impl WinnerCommitInfos {
    /// Returns the version of the winner whose `txnId` is `txn_id`, with no check on the other
    /// winners. Returns an error when that winner has more than one `commitInfo` action.
    pub(crate) fn landed_version(&self, txn_id: &str) -> KernelResult<Option<Version>> {
        let landed = self
            .by_version
            .iter()
            .find(|(_, (_, winner_txn_id))| winner_txn_id.as_deref() == Some(txn_id));
        let Some((&version, &(commit_info_count, _))) = landed else {
            return Ok(None);
        };
        if commit_info_count > 1 {
            ensure_single_commit_info(vec![version])?;
        }
        Ok(Some(version))
    }

    /// Returns an error when a winner of `winners` has no action, or more than one `commitInfo`
    /// action.
    pub(crate) fn ensure_checkable(&self, winners: &[WinningCommit]) -> KernelResult<()> {
        let returned = Vec::from_iter(self.by_version.keys().copied());
        ensure_winner_versions(&returned, winners)?;
        ensure_single_commit_info(
            self.by_version
                .iter()
                .filter(|(_, (count, _))| *count > 1)
                .map(|(version, _)| *version)
                .collect(),
        )
    }
}

/// The action columns that [`read_winner_txn_id`] scans.
static WINNER_TXN_ID_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    nullable (COMMIT_INFO_NAME): {
        nullable "txnId": STRING,
    },
};

/// Reads the `commitInfo` facts of `winners` from a scan with `schema`.
fn read_commit_infos(
    executor: &dyn ScopedPlanExecutor,
    winners: &[WinningCommit],
    schema: &SchemaRef,
) -> KernelResult<WinnerCommitInfos> {
    let plan = winner_facts_plan(winners, schema)?;
    let rows = executor.execute_plan_into::<Vec<WinnerActionRow>>(plan)?;
    let mut by_version = BTreeMap::new();
    for row in rows {
        let version = to_version(row.version)?;
        by_version.insert(version, (row.commit_info_count.unwrap_or(0), row.txn_id));
    }
    Ok(WinnerCommitInfos { by_version })
}

fn winner_facts_plan(winners: &[WinningCommit], schema: &SchemaRef) -> KernelResult<Plan> {
    scan_winners(winners, schema.clone())?
        .project(
            winner_action_row_expr(),
            WinnerActionRow::schema_ref().clone(),
        )?
        .aggregate_by([column_name!(VERSION)], |aggs| {
            aggs.count(column_name!(COMMIT_INFO_COUNT_NAME))
                .first_non_null(column_name!(TXN_ID_NAME))
        })?
        .project(
            Expression::struct_from([
                col!(VERSION),
                col!(COMMIT_INFO_COUNT_NAME),
                col!(TXN_ID_NAME),
            ]),
            WinnerActionRow::schema_ref().clone(),
        )?
        .build()
}

/// Projects each action row to its version, a marker for its `commitInfo` and the `txnId` of that
/// `commitInfo`. `count` over the marker gives the number of `commitInfo` actions.
fn winner_action_row_expr() -> Expression {
    Expression::struct_from([
        col!(VERSION),
        marker(Predicate::is_not_null(col!(COMMIT_INFO_NAME))),
        col!(COMMIT_INFO_NAME, "txnId"),
    ])
}
