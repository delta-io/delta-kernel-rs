//! The winner rules of the default checks. Each rule compares one winner's facts with T's inputs.
//!
//! A rule that fails T is a conflict with that winner. The rules run in Rust over
//! [`WinnerFacts`], so they never see a NULL flag.

#[cfg(test)]
mod tests;

use delta_kernel::plans::{Operation, PlanBuilder, PlanExecutor};
use delta_kernel::transaction::WinnerFacts;
use delta_kernel::{KernelResult, Version};

use super::TxnInputs;
use super::relations::{adds_of, path_matches, path_values, versions};

/// The row-tracking domain. Winners and T may both write it without a conflict, as in Delta Spark.
pub(super) const ROW_TRACKING_DOMAIN: &str = "delta.rowTracking";

const ROW_TRACKING_BACKFILL_OPERATIONS: [&str; 2] =
    ["ROW TRACKING BACKFILL", "ROW TRACKING UNBACKFILL"];

/// A rule that fails T when a winner breaks it.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(strum::EnumIter))]
pub enum WinnerRule {
    /// The winner has a `protocol` action.
    ProtocolChanged,
    /// The winner has a `metaData` action. An identity-only winner does not conflict when T
    /// changes no metadata, unless the winner changes the partition columns.
    MetadataChanged,
    /// The winner writes a domain that T writes, other than `delta.rowTracking`.
    DomainConflict,
    /// The winner writes a `txn` for an app ID that T reads or writes.
    TxnConflict,
    /// The winner is a row-tracking backfill or unbackfill, and T rewrites a file or adds a file
    /// that the winner also adds.
    BackfillConflict,
}

impl WinnerRule {
    /// Every rule, in the order in which one winner's rules are reported.
    pub(super) const ALL: [Self; 5] = [
        Self::ProtocolChanged,
        Self::MetadataChanged,
        Self::DomainConflict,
        Self::TxnConflict,
        Self::BackfillConflict,
    ];
}

/// Returns the first winner that breaks a winner rule, with that rule.
///
/// `winners` must be in version order. The first winner in that order is reported first, and
/// within one winner the rules are reported in [`WinnerRule::ALL`] order. `add_overlaps` holds the
/// versions of the winners that add a file that T also adds, from [`add_overlap_versions`].
#[cfg_attr(not(test), allow(dead_code))]
pub(super) fn first_winner_rule<'a>(
    winners: &'a [WinnerFacts],
    txn: &TxnInputs,
    add_overlaps: &[Version],
) -> Option<(&'a WinnerFacts, WinnerRule)> {
    winners.iter().find_map(|winner| {
        WinnerRule::ALL
            .into_iter()
            .find(|rule| breaks(*rule, winner, txn, add_overlaps))
            .map(|rule| (winner, rule))
    })
}

/// Returns the versions of the winners that add a file that T also adds.
///
/// `winner_files` holds the file rows of the winners. The plan runs only when a winner is a
/// row-tracking backfill or unbackfill, T rewrites no file and T adds a file. When T rewrites a
/// file, every backfill winner conflicts, so the overlap is not needed. Returns no version
/// otherwise.
#[cfg_attr(not(test), allow(dead_code))]
pub(super) fn add_overlap_versions(
    executor: &dyn PlanExecutor,
    winner_files: PlanBuilder,
    winners: &[WinnerFacts],
    txn: &TxnInputs,
) -> KernelResult<Vec<Version>> {
    let has_backfill = winners.iter().any(is_backfill);
    if !has_backfill || txn.rewrites_files() || txn.added_paths().is_empty() {
        return Ok(Vec::new());
    }
    let txn_adds = path_values(txn.added_paths().iter().map(String::as_str))?;
    let plan = path_matches(adds_of(winner_files)?, txn_adds)?.build()?;
    versions(executor.execute_op(Operation::QueryPlan(plan))?)
}

/// Whether `winner` is a row-tracking backfill or unbackfill.
pub(super) fn is_backfill(winner: &WinnerFacts) -> bool {
    winner
        .operation
        .as_deref()
        .is_some_and(|operation| ROW_TRACKING_BACKFILL_OPERATIONS.contains(&operation))
}

/// Whether `winner` breaks `rule` for T.
fn breaks(
    rule: WinnerRule,
    winner: &WinnerFacts,
    txn: &TxnInputs,
    add_overlaps: &[Version],
) -> bool {
    match rule {
        WinnerRule::ProtocolChanged => winner.protocol.is_some(),
        WinnerRule::MetadataChanged => winner.metadata.as_ref().is_some_and(|metadata| {
            txn.changes_metadata() || !metadata.identity_only || metadata.partition_columns_changed
        }),
        WinnerRule::DomainConflict => winner.domains.iter().any(|change| {
            change.domain != ROW_TRACKING_DOMAIN && txn.written_domains().contains(&change.domain)
        }),
        WinnerRule::TxnConflict => winner.app_ids.iter().any(|app_id| {
            txn.reads().app_ids().contains(app_id) || txn.written_app_ids().contains(app_id)
        }),
        WinnerRule::BackfillConflict => {
            is_backfill(winner) && (txn.rewrites_files() || add_overlaps.contains(&winner.version))
        }
    }
}
