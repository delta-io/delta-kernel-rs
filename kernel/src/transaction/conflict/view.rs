use std::fmt;

#[cfg(feature = "declarative-plans")]
use super::winner_facts::winner_facts_plan;
#[cfg(feature = "declarative-plans")]
use crate::Result;
#[cfg(feature = "declarative-plans")]
use crate::plans::PlanBuilder;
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
/// The `winner_*` plans read the winner files when they execute. A staged winner file can be gone
/// once the catalog publishes it. The plan then gives an I/O error, and the connector starts again
/// from a fresh snapshot. These plans need a `PlanExecutor` with
/// [`PlanExecutorCapabilities::Full`](crate::plans::PlanExecutorCapabilities::Full).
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

    /// Returns a plan with one [`WinnerFacts`](super::WinnerFacts) row for each winning commit.
    ///
    /// Execute the plan with a `PlanExecutor` that has the capability that [`ConflictView`]
    /// describes, for example `execute_plan_into::<Vec<WinnerFacts>>`. The rows describe each
    /// winner alone, in no defined order. They do not compare a winner with the state before it.
    ///
    /// Check `malformed` first. Do not trust the other fields of a malformed row. An executor may
    /// reject an action that does not match its schema, or return NULL in a required field.
    /// Decoding into `WinnerFacts` checks both, and it also rejects a protocol that Kernel rejects.
    /// A reader of the raw rows must validate them.
    #[cfg(feature = "declarative-plans")]
    pub fn winner_facts(&self) -> Result<PlanBuilder> {
        Ok(winner_facts_plan(&self.winners)?)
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
