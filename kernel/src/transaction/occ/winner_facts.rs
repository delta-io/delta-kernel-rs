//! The facts of each winning commit that a declarative conflict reads.
//!
//! The plan scans the winners with [`WINNER_FACTS_ACTIONS_SCHEMA`] and groups the action rows of
//! each winner by version. It counts the `commitInfo`, protocol, metadata and checkpoint actions
//! of each winner. A winner has one row for each of its actions, file actions included, so a
//! winner with only file actions still has rows. A winner whose commit file has no action has no
//! row, so it fails the read.
//!
//! [`read_winner_txn_id`] scans one winner with only `commitInfo.txnId`, so only a `txnId` that is
//! an object or an array fails it. A declarative conflict uses it to find a landed attempt when
//! [`read_winner_facts`] fails.

use std::collections::BTreeMap;
use std::sync::LazyLock;

use delta_kernel_derive::{ToSchema, TryFromStructData};

use super::winner_check_plan::{ensure_single_commit_info, ensure_winner_versions, marker};
use super::{scan_winners, to_version};
use crate::action_reconciliation::plan::VERSION;
use crate::actions::{
    CHECKPOINT_ACTION_NAME, CHECKPOINT_METADATA_NAME, COMMIT_INFO_NAME, METADATA_NAME,
    PROTOCOL_NAME,
};
use crate::committer::WinningCommit;
use crate::expressions::{Expression, col, column_name};
use crate::plans::{Plan, PlanExecutorExt, ScopedPlanExecutor};
use crate::schema::{SchemaRef, ToSchema, lazy_schema_ref};
use crate::{KernelError, KernelResult, Version};

/// The facts of one winning commit that a declarative conflict reads.
#[derive(Debug)]
pub(crate) struct WinnerFacts {
    pub(crate) version: Version,
    /// The `commitInfo.txnId`, which names the transaction that wrote the commit. `None` when the
    /// commit has no `commitInfo` or the `commitInfo` has no `txnId`.
    pub(crate) txn_id: Option<String>,
    /// The `commitInfo.operation`. `None` when the commit has no `commitInfo` or the `commitInfo`
    /// has no `operation`.
    pub(crate) operation: Option<String>,
    /// The `commitInfo.isBlindAppend`. `None` when it is absent.
    pub(crate) is_blind_append: Option<bool>,
    /// The `commitInfo.inCommitTimestamp`. `None` when it is absent.
    pub(crate) in_commit_timestamp: Option<i64>,
    pub(crate) has_protocol: bool,
    pub(crate) has_metadata: bool,
    /// The commit has a top-level `checkpoint` action.
    pub(crate) is_manifest_commit: bool,
}

/// Reads the facts of each winner, in the order of `winners`.
///
/// Returns an error when a winner has more than one `commitInfo` action, or when a winner has no
/// action at all. An IO error from reading a winner's file is returned as is.
pub(crate) fn read_winner_facts(
    executor: &dyn ScopedPlanExecutor,
    winners: &[WinningCommit],
) -> KernelResult<Vec<WinnerFacts>> {
    let rows = executor.execute_plan_into::<Vec<WinnerActionRow>>(winner_facts_plan(winners)?)?;
    group_by_winner(rows, winners)
}

/// The `commitInfo` facts of the winners: for each winner with an action, its number of
/// `commitInfo` actions and its `commitInfo.txnId`.
#[derive(Debug)]
pub(crate) struct WinnerCommitInfos {
    by_version: BTreeMap<Version, (i64, Option<String>)>,
}

/// Reads the `commitInfo` facts of `winner` from a scan of only `commitInfo.txnId`, with no check.
/// A number or boolean `txnId` reads as its JSON text, and an object or array `txnId` fails the
/// scan. An IO error from reading the winner's file is returned as is.
pub(crate) fn read_winner_txn_id(
    executor: &dyn ScopedPlanExecutor,
    winner: &WinningCommit,
) -> KernelResult<WinnerCommitInfos> {
    let plan = commit_info_plan(std::slice::from_ref(winner))?;
    let rows = executor.execute_plan_into::<Vec<CommitInfoRow>>(plan)?;
    let mut by_version = BTreeMap::new();
    for row in rows {
        let version = to_version(row.version)?;
        by_version.insert(version, (row.commit_info_count.unwrap_or(0), row.txn_id));
    }
    Ok(WinnerCommitInfos { by_version })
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
}

/// The action columns that [`read_winner_txn_id`] scans.
static WINNER_COMMIT_INFO_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    nullable (COMMIT_INFO_NAME): {
        nullable "txnId": STRING,
    },
};

/// The `commitInfo` count of a winner, and its `txnId`, as the `commitInfo` plan returns them.
#[derive(ToSchema, TryFromStructData)]
struct CommitInfoRow {
    version: i64,
    commit_info_count: Option<i64>,
    txn_id: Option<String>,
}

fn commit_info_plan(winners: &[WinningCommit]) -> KernelResult<Plan> {
    scan_winners(winners, WINNER_COMMIT_INFO_SCHEMA.clone())?
        .project(
            Expression::struct_from([
                col!(VERSION),
                marker(col!(COMMIT_INFO_NAME).is_not_null()),
                col!(COMMIT_INFO_NAME, "txnId"),
            ]),
            CommitInfoRow::schema_ref().clone(),
        )?
        .aggregate_by([column_name!(VERSION)], |aggs| {
            aggs.count(column_name!(COMMIT_INFO_COUNT_NAME))
                .first_non_null(column_name!("txnId"))
        })?
        .project(
            Expression::struct_from([col!(VERSION), col!(COMMIT_INFO_COUNT_NAME), col!("txnId")]),
            CommitInfoRow::schema_ref().clone(),
        )?
        .build()
}

/// The action columns that the facts plan reads from each winner.
static WINNER_FACTS_ACTIONS_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    nullable (COMMIT_INFO_NAME): {
        nullable "operation": STRING,
        nullable "isBlindAppend": BOOLEAN,
        nullable "inCommitTimestamp": LONG,
        nullable "txnId": STRING,
    },
    nullable (PROTOCOL_NAME): {
        nullable "minReaderVersion": INTEGER,
    },
    nullable (METADATA_NAME): {
        nullable "id": STRING,
    },
    nullable (CHECKPOINT_ACTION_NAME): [ nullable {
        nullable (CHECKPOINT_METADATA_NAME): { nullable "version": LONG },
    } ],
};

/// The `commitInfo` count column of the plans. Its marker is 1 for each `commitInfo`.
const COMMIT_INFO_COUNT_NAME: &str = "commitInfoCount";
const PROTOCOL_COUNT_NAME: &str = "protocolCount";
const METADATA_COUNT_NAME: &str = "metadataCount";
const CHECKPOINT_COUNT_NAME: &str = "checkpointCount";

/// One winner's aggregated action counts and `commitInfo` fields, as the facts plan returns them.
#[derive(ToSchema, TryFromStructData)]
struct WinnerActionRow {
    version: i64,
    commit_info_count: Option<i64>,
    txn_id: Option<String>,
    operation: Option<String>,
    is_blind_append: Option<bool>,
    in_commit_timestamp: Option<i64>,
    protocol_count: Option<i64>,
    metadata_count: Option<i64>,
    checkpoint_count: Option<i64>,
}

fn winner_facts_plan(winners: &[WinningCommit]) -> KernelResult<Plan> {
    scan_winners(winners, WINNER_FACTS_ACTIONS_SCHEMA.clone())?
        .project(
            winner_action_input_expr(),
            WinnerActionRow::schema_ref().clone(),
        )?
        .aggregate_by([column_name!(VERSION)], |aggs| {
            aggs.count(column_name!(COMMIT_INFO_COUNT_NAME))
                .first_non_null(column_name!("txnId"))
                .first_non_null(column_name!("operation"))
                .first_non_null(column_name!("isBlindAppend"))
                .first_non_null(column_name!("inCommitTimestamp"))
                .count(column_name!(PROTOCOL_COUNT_NAME))
                .count(column_name!(METADATA_COUNT_NAME))
                .count(column_name!(CHECKPOINT_COUNT_NAME))
        })?
        .project(
            Expression::struct_from([
                col!(VERSION),
                col!(COMMIT_INFO_COUNT_NAME),
                col!("txnId"),
                col!("operation"),
                col!("isBlindAppend"),
                col!("inCommitTimestamp"),
                col!(PROTOCOL_COUNT_NAME),
                col!(METADATA_COUNT_NAME),
                col!(CHECKPOINT_COUNT_NAME),
            ]),
            WinnerActionRow::schema_ref().clone(),
        )?
        .build()
}

/// Projects each action row to its version, its `commitInfo` fields and its markers. The
/// `commitInfo` fields are NULL on other rows, so `first_non_null` picks the `commitInfo` value.
fn winner_action_input_expr() -> Expression {
    Expression::struct_from([
        col!(VERSION),
        marker(col!(COMMIT_INFO_NAME).is_not_null()),
        col!(COMMIT_INFO_NAME, "txnId"),
        col!(COMMIT_INFO_NAME, "operation"),
        col!(COMMIT_INFO_NAME, "isBlindAppend"),
        col!(COMMIT_INFO_NAME, "inCommitTimestamp"),
        marker(col!(PROTOCOL_NAME).is_not_null()),
        marker(col!(METADATA_NAME).is_not_null()),
        marker(col!(CHECKPOINT_ACTION_NAME).is_not_null()),
    ])
}

/// Turns the rows of the facts plan into one fact set per winner. A winner without a row fails the
/// read, and so does a winner with more than one `commitInfo`.
fn group_by_winner(
    actions: Vec<WinnerActionRow>,
    winners: &[WinningCommit],
) -> KernelResult<Vec<WinnerFacts>> {
    let mut by_version: BTreeMap<Version, WinnerActionRow> = BTreeMap::new();
    for row in actions {
        by_version.insert(to_version(row.version)?, row);
    }

    let returned: Vec<Version> = by_version.keys().copied().collect();
    ensure_winner_versions(&returned, winners)?;
    ensure_single_commit_info(
        by_version
            .iter()
            .filter(|(_, row)| row.commit_info_count.unwrap_or(0) > 1)
            .map(|(version, _)| *version)
            .collect(),
    )?;

    winners
        .iter()
        .map(|winner| {
            let row = by_version.remove(&winner.version).ok_or_else(|| {
                KernelError::internal_error(format!(
                    "The winner at version {} has no facts row",
                    winner.version
                ))
            })?;
            Ok(WinnerFacts {
                version: winner.version,
                txn_id: row.txn_id,
                operation: row.operation,
                is_blind_append: row.is_blind_append,
                in_commit_timestamp: row.in_commit_timestamp,
                has_protocol: row.protocol_count.unwrap_or(0) > 0,
                has_metadata: row.metadata_count.unwrap_or(0) > 0,
                is_manifest_commit: row.checkpoint_count.unwrap_or(0) > 0,
            })
        })
        .collect()
}
