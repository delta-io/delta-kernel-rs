use std::fmt;

use crate::transaction::UpdateTable;
use crate::utils::PhantomType;
use crate::winning_commits::WinningCommits;

/// A commit that lost a version conflict, with the winning commits from that version on.
/// `STATE` is the state type of the transaction that conflicted.
///
/// Read the winners with [`Self::winners`] and decide whether to start a next attempt.
/// Kernel checks only the table and the start version of the winners. The connector must check
/// their contents.
///
/// The first winner can be this transaction's own write. This happens when the committer, or the
/// storage client under it, resends a request whose first attempt landed. The shipped committers
/// can't tell a resent request apart.
///
/// To find out whether the transaction landed:
/// 1. Set `with_transaction_id(app_id, txn_version)` on the transaction before the first commit.
/// 2. After the conflict, read `snapshot.reader().get_app_id_version(app_id, engine)` on a fresh
///    snapshot. For a catalog-managed table, load that snapshot through the catalog (for example,
///    `snapshot_builder_from_load_table` in `delta-kernel-unity-catalog`), so that it holds the
///    ratified commits.
/// 3. If it returns `Some(txn_version)`, the transaction landed.
///
/// Check the result before you act on it (rebase or fail). The check holds only while no later
/// commit uses the same app ID. A `None` result can also mean that the transaction retention
/// expired.
pub struct ConflictView<STATE = UpdateTable> {
    winners: WinningCommits,
    _state: PhantomType<STATE>,
}

impl<STATE> ConflictView<STATE> {
    /// The winning commits, from the version that the transaction tried to commit through the
    /// latest version that the committer observed when the commit conflicted. The start version
    /// is the conflict version.
    pub fn winners(&self) -> &WinningCommits {
        &self.winners
    }
}

impl<STATE> fmt::Debug for ConflictView<STATE> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let winner_versions: Vec<_> = self
            .winners
            .commits()
            .iter()
            .map(|commit| commit.version())
            .collect();
        f.debug_struct("ConflictView")
            .field("winner_versions", &winner_versions)
            .finish_non_exhaustive()
    }
}

impl<STATE> ConflictView<STATE> {
    pub(crate) fn new(winners: WinningCommits) -> Self {
        Self {
            winners,
            _state: PhantomType::default(),
        }
    }
}
