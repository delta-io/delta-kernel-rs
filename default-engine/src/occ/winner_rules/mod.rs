//! The winner rules of the default checks. Each rule compares one winner's facts with T's inputs.
//!
//! A rule that fails T is a conflict with that winner. The rules run in Rust over
//! [`WinnerFacts`], so they never see a NULL flag.

#[cfg(test)]
mod tests;

use delta_kernel::transaction::WinnerFacts;

use super::TxnInputs;

/// The row-tracking domain. Winners and T may both write it without a conflict, as in Delta Spark.
pub(super) const ROW_TRACKING_DOMAIN: &str = "delta.rowTracking";

/// A rule that fails T when a winner breaks it.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
}

impl WinnerRule {
    /// Every rule, in the order in which one winner's rules are reported.
    pub(super) const ALL: [Self; 4] = [
        Self::ProtocolChanged,
        Self::MetadataChanged,
        Self::DomainConflict,
        Self::TxnConflict,
    ];
}

/// Returns the first winner that breaks a winner rule, with that rule.
///
/// `winners` must be in version order. The first winner in that order is reported first, and
/// within one winner the rules are reported in [`WinnerRule::ALL`] order.
#[cfg_attr(not(test), allow(dead_code))]
pub(super) fn first_winner_rule<'a>(
    winners: &'a [WinnerFacts],
    txn: &TxnInputs,
) -> Option<(&'a WinnerFacts, WinnerRule)> {
    winners.iter().find_map(|winner| {
        WinnerRule::ALL
            .into_iter()
            .find(|rule| breaks(*rule, winner, txn))
            .map(|rule| (winner, rule))
    })
}

/// Whether `winner` breaks `rule` for T.
fn breaks(rule: WinnerRule, winner: &WinnerFacts, txn: &TxnInputs) -> bool {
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
    }
}
