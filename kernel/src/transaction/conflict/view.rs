use std::fmt;

#[cfg(feature = "declarative-plans")]
use super::winner_facts::winner_facts_plan;
#[cfg(feature = "declarative-plans")]
use crate::plans::PlanBuilder;
use crate::snapshot::Snapshot;
use crate::transaction::UpdateTable;
use crate::utils::PhantomType;
use crate::winning_commits::WinningCommits;
use crate::{Engine, KernelError, LogPath, Result, SnapshotRef};

/// A commit that lost a version conflict, with the winning commits from that version on.
/// `STATE` is the state type of the transaction that conflicted.
///
/// Read the winners with [`Self::winners`]. For an update-table conflict, [`Self::into_snapshot`]
/// builds the snapshot at the last winner.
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
/// 2. After the conflict, read `snapshot.reader().get_app_id_version(app_id, engine)` on the
///    snapshot from [`Self::into_snapshot`], or on a fresh snapshot. For a catalog-managed table,
///    load the fresh snapshot through the catalog (for example, `snapshot_builder_from_load_table`
///    in `delta-kernel-unity-catalog`), so that it holds the ratified commits.
/// 3. If it returns `Some(txn_version)`, the transaction landed.
///
/// Check the result before you act on it (rebase or fail). The check holds only while no later
/// commit uses the same app ID. A `None` result can also mean that the transaction retention
/// expired.
pub struct ConflictView<STATE = UpdateTable> {
    winners: WinningCommits,
    // The snapshot that the transaction read. `None` when the transaction creates the table.
    read_snapshot: Option<SnapshotRef>,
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

impl ConflictView<UpdateTable> {
    /// Returns the snapshot at the last winning commit.
    ///
    /// The call reads the winning commit files and builds the snapshot from the snapshot that the
    /// transaction read. Start the next attempt with `snapshot.update_table(..)`, then call
    /// `build` with the connector's committer. The next commit then targets the version after
    /// the last winner.
    ///
    /// The next transaction holds none of this transaction's changes. Stage them again on the
    /// next transaction, including `with_transaction_id`.
    ///
    /// The snapshot's `is_built_as_latest()` is `true` only when the read snapshot is
    /// catalog-managed or a winner is a staged commit.
    ///
    /// Run the conflict checks before the call.
    pub fn into_snapshot(self, engine: &dyn Engine) -> Result<SnapshotRef> {
        let Self {
            winners,
            read_snapshot,
            ..
        } = self;
        // An update-table conflict always has a read snapshot.
        let read_snapshot = read_snapshot.ok_or_else(|| {
            KernelError::internal_error(
                "A conflicted update-table transaction has no read snapshot",
            )
        })?;
        let log_tail: Vec<LogPath> = winners
            .commits()
            .iter()
            .map(|winner| winner.log_path().clone())
            .collect();
        // Staged winners and catalog-managed reads need a catalog bound. The build rejects a
        // target past the bound, so the bound is the last winner.
        let has_staged_winner = log_tail.iter().any(LogPath::is_staged_commit);
        let needs_catalog_bound =
            read_snapshot.table_configuration().is_catalog_managed() || has_staged_winner;
        let mut builder = Snapshot::builder_from(read_snapshot)
            .at_version(winners.end_version())
            .with_log_tail(log_tail);
        if needs_catalog_bound {
            builder = builder.with_max_catalog_version(winners.end_version());
        }
        let snapshot = builder.build(engine)?;
        // A path-based snapshot cannot hold a staged winner. The next attempt would publish past
        // the staged version.
        if has_staged_winner && !snapshot.table_configuration().is_catalog_managed() {
            return Err(KernelError::invalid_log_segment(
                "A staged winner needs a catalog-managed snapshot",
            )
            .into());
        }
        Ok(snapshot)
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
        let read_version = self
            .read_snapshot
            .as_ref()
            .map(|snapshot| snapshot.version());
        f.debug_struct("ConflictView")
            .field("winner_versions", &winner_versions)
            .field("read_version", &read_version)
            .finish_non_exhaustive()
    }
}

impl<STATE> ConflictView<STATE> {
    pub(crate) fn new(winners: WinningCommits, read_snapshot: Option<SnapshotRef>) -> Self {
        Self {
            winners,
            read_snapshot,
            _state: PhantomType::default(),
        }
    }
}
