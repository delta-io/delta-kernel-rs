//! The winner rules. Each rule compares the facts of one winner with the facts of T. No rule
//! compares the files that they change.
//!
//! The rules read the facts of each winner and of T. They run on the driver, because the plan IR
//! has no array operations for the domain and `txn` checks.

use strum::{EnumIter, IntoEnumIterator};

use super::Conflict;
use super::winner_facts::WinnerFacts;
use crate::row_tracking::ROW_TRACKING_DOMAIN_NAME;
use crate::transaction::conflict_view::TxnFacts;
use crate::{KernelError, KernelResult};

pub(super) const ROW_TRACKING_BACKFILL_OPERATION: &str = "ROW TRACKING BACKFILL";
pub(super) const ROW_TRACKING_UNBACKFILL_OPERATION: &str = "ROW TRACKING UNBACKFILL";
const ROW_TRACKING_BACKFILL_OPERATIONS: [&str; 2] = [
    ROW_TRACKING_BACKFILL_OPERATION,
    ROW_TRACKING_UNBACKFILL_OPERATION,
];

/// A rule that a winner commit breaks, so that Kernel fails T. The variant order is the order in
/// which Kernel checks one winner's rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq, EnumIter)]
#[non_exhaustive]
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
    /// The winner writes a `txn` for an app ID that T writes. A writer reads the version of each
    /// app ID that it writes, so these are the app IDs that T reads.
    TxnConflict,
    /// The winner is a row-tracking backfill or unbackfill, and T rewrites files.
    BackfillConflict,
}

/// Returns the earliest winner that breaks a winner rule, and the first rule that it breaks.
/// `winners` must be in ascending version order.
pub(crate) fn first_winner_conflict(winners: &[WinnerFacts], txn: &TxnFacts) -> Option<Conflict> {
    winners.iter().find_map(|winner| {
        let rule = WinnerRule::iter().find(|rule| breaks(*rule, winner, txn))?;
        Some(Conflict::from_winner_rule(winner, rule))
    })
}

fn breaks(rule: WinnerRule, winner: &WinnerFacts, txn: &TxnFacts) -> bool {
    match rule {
        WinnerRule::ProtocolChanged => winner.has_protocol,
        WinnerRule::MetadataChanged => {
            let identity_only = winner.identity_only_metadata_update() == Some(true);
            winner.has_metadata && (txn.changes_metadata() || !identity_only)
        }
        WinnerRule::DomainConflict => winner.domains.iter().any(|domain| {
            domain.domain != ROW_TRACKING_DOMAIN_NAME
                && txn
                    .domain_changes()
                    .iter()
                    .any(|change| change.domain() == domain.domain)
        }),
        WinnerRule::TxnConflict => winner
            .app_ids
            .iter()
            .any(|app_id| txn.app_ids().contains(app_id)),
        WinnerRule::BackfillConflict => {
            txn.rewrites_files()
                && winner
                    .operation
                    .as_deref()
                    .is_some_and(is_row_tracking_backfill_or_unbackfill)
        }
    }
}

/// Returns an error when a winner is a manifest commit.
///
/// Its file changes can live in a content tree that the plans don't read, and its `checkpoint`
/// array holds the table state, not changes.
pub(crate) fn ensure_no_manifest_commit(winners: &[WinnerFacts]) -> KernelResult<()> {
    if let Some(winner) = winners.iter().find(|winner| winner.is_manifest_commit) {
        return Err(KernelError::unsupported(format!(
            "Conflict detection does not support the manifest commit at version {}",
            winner.version
        )));
    }
    Ok(())
}

/// Returns an error when a winner removes the `delta.rowTracking` domain, or writes it without a
/// readable high-water mark. The next attempt needs the mark to continue T's row IDs. The error
/// lists every winner that writes `delta.rowTracking` without a readable mark.
pub(crate) fn ensure_row_tracking_marks(winners: &[WinnerFacts]) -> KernelResult<()> {
    if let Some(winner) = winners.iter().find(|winner| winner.removes_row_tracking()) {
        return Err(KernelError::unsupported(format!(
            "The winning commit at version {} removes the `delta.rowTracking` domain",
            winner.version
        )));
    }
    let mut versions = Vec::new();
    for winner in winners {
        if winner.writes_row_tracking() && winner.row_id_high_water_mark()?.is_none() {
            versions.push(winner.version);
        }
    }
    if !versions.is_empty() {
        return Err(KernelError::generic(format!(
            "Conflict detection could not read the rowIdHighWaterMark of the `delta.rowTracking` \
             domain in the winning commits at versions {versions:?}"
        )));
    }
    Ok(())
}

pub(super) fn is_row_tracking_backfill_or_unbackfill(operation: &str) -> bool {
    ROW_TRACKING_BACKFILL_OPERATIONS.contains(&operation)
}
