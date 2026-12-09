//! Checks that fail detection when Kernel can't decide a transaction or a winner.

use delta_kernel::table_properties::IsolationLevel;
use delta_kernel::transaction::WinnerFacts;
use delta_kernel::{KernelError, KernelResult};

use super::TxnInputs;
use super::winner_rules::ROW_TRACKING_DOMAIN;

/// Rejects a T on a SnapshotIsolation table, or a T that writes a manifest commit.
#[cfg_attr(not(test), allow(dead_code))]
pub(super) fn ensure_supported_txn(txn: &TxnInputs) -> KernelResult<()> {
    if txn.isolation_level() == IsolationLevel::SnapshotIsolation {
        return Err(KernelError::unsupported(
            "Conflict detection does not support the table isolation level SnapshotIsolation",
        ));
    }
    if txn.writes_manifest_commit() {
        return Err(KernelError::unsupported(
            "Conflict detection does not support a transaction that writes a manifest commit",
        ));
    }
    Ok(())
}

/// Rejects a winner that is a manifest commit.
///
/// The winner's `checkpoint` action holds the table state, not changes, so the file rows of the
/// winner don't describe its changes.
#[cfg_attr(not(test), allow(dead_code))]
pub(super) fn ensure_no_manifest_commit(winners: &[WinnerFacts]) -> KernelResult<()> {
    match winners.iter().find(|winner| winner.is_manifest_commit) {
        Some(winner) => Err(KernelError::unsupported(format!(
            "Conflict detection does not support the manifest commit at version {}",
            winner.version
        ))),
        None => Ok(()),
    }
}

/// Rejects a winner that removes the `delta.rowTracking` domain.
///
/// A rebased transaction takes its row IDs from the latest high-water mark. A reset mark could
/// assign IDs that already exist.
#[cfg_attr(not(test), allow(dead_code))]
pub(super) fn ensure_no_row_tracking_removal(winners: &[WinnerFacts]) -> KernelResult<()> {
    let removal = winners.iter().find(|winner| {
        winner
            .domains
            .iter()
            .any(|change| change.domain == ROW_TRACKING_DOMAIN && change.removed)
    });
    match removal {
        Some(winner) => Err(KernelError::unsupported(format!(
            "The winning commit at version {} removes the `delta.rowTracking` domain",
            winner.version
        ))),
        None => Ok(()),
    }
}
