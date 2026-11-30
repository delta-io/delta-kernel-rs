//! The result of a declarative commit that hits a version conflict.
//!
//! On a conflict, [`Transaction::resolve_conflict`] lists the winning commits and reads their
//! facts. If a winner carries the `txnId` of T, an earlier attempt of T landed. If the read of
//! the winner facts fails with an IO error, the commit returns `Retryable`. If it fails with
//! another error, Kernel looks for the landed attempt winner by winner, with a scan of only
//! `commitInfo.txnId`, so that a malformed winner doesn't hide it. Otherwise the result holds T
//! and the winners.

use std::cell::OnceCell;
use std::collections::BTreeMap;

use super::commit::CommitOutcome;
use super::rebase_state::build_latest_table;
use crate::committer::{WinningCommit, WinningCommits};
use crate::expressions::ColumnName;
use crate::metrics::CommitFailureReason;
use crate::plans::{PlanBuilder, RelationRef, ScopedPlanExecutor};
use crate::snapshot::SnapshotRef;
use crate::transaction::conflict_view::{TxnFacts, winner_commits_plan, winner_no_rows_copied};
use crate::transaction::occ::{WinnerFacts, read_winner_facts, read_winner_txn_id};
use crate::transaction::{
    CommitResult, ConflictedTransaction, Declarative, Transaction, UpdateTable,
};
use crate::{Engine, Error, KernelError, KernelResult, Result, Version};

/// The conflict state of a declarative transaction. It is kept in a [`ConflictedTransaction`].
#[derive(Debug)]
pub(crate) struct DeclarativeConflict {
    /// The winners, from the conflict version to the latest version that the committer reported.
    pub(crate) winners: WinningCommits,
    /// The table after the last winner, with its physical clustering columns. A rebase starts T on
    /// it. A failure that is not IO is kept here, so the conflict still reports the winners.
    pub(crate) latest: Result<(SnapshotRef, Option<Vec<ColumnName>>)>,
    /// The facts of each winner, in version order.
    pub(crate) winner_facts: Vec<WinnerFacts>,
    /// The facts of the winners, as a `Values` relation. Building it here makes a malformed winner
    /// fail the commit, not a later read.
    pub(crate) winner_commits: PlanBuilder,
    /// The facts of T, read from its state when the commit conflicts.
    pub(crate) txn_facts: TxnFacts,
    /// The file lookup of the failed attempt, which `txn_file_changes` reads.
    pub(crate) lookup: Option<RelationRef>,
    /// The `noRowsCopied` tag of each winner that sets it. A winner that is absent here has no tag.
    pub(crate) winner_no_rows_copied: BTreeMap<Version, bool>,
    /// The winner file changes. Retained on the first call.
    pub(crate) winner_file_changes_retained: OnceCell<RelationRef>,
    /// The relation of T's read files, retained by the first `txn_read_files` call.
    pub(crate) txn_read_files: OnceCell<RelationRef>,
}

impl Transaction<UpdateTable, Declarative> {
    /// Turns a version conflict of `commit_declarative` into a commit result.
    ///
    /// The committer must report `conflict_version` as the version that this transaction
    /// attempted. Any other version is an error.
    ///
    /// If a winner carries T's `txnId`, an earlier attempt of T landed. The result is `Committed`
    /// at that winner's version, with no post-commit snapshot. Otherwise the result is
    /// `Conflicted`, and it holds T and the winners.
    ///
    /// An IO error while listing the winners, reading their facts or building the table after them
    /// returns `Retryable`. The retry must stage the same file changes and reads, or the commit
    /// fails. The next attempt conflicts at the same version and runs the discovery again. Any
    /// other error from the winners is returned, and earlier attempts of T may have landed. A
    /// non-IO failure to build the table after the winners is kept in the conflict.
    pub(super) fn resolve_conflict(
        self,
        engine: &dyn Engine,
        executor: &dyn ScopedPlanExecutor,
        conflict_version: Version,
        outcome: &CommitOutcome,
        lookup: Option<&RelationRef>,
    ) -> Result<CommitResult<UpdateTable, Declarative>> {
        let attempted_version = self.state.get_commit_version();
        if conflict_version != attempted_version {
            return Err(KernelError::internal_error(format!(
                "The committer reported a conflict at version {conflict_version}, but the \
                 transaction attempted version {attempted_version}"
            ))
            .into());
        }

        let table_root = self.state.effective_table_config.table_root();
        let winners =
            match self
                .state
                .committer
                .get_winning_commits(engine, table_root, conflict_version)
            {
                Ok(winners) => winners,
                Err(error) if is_io_error(&error) => return Ok(retryable_after_io(self, error)),
                Err(error) => return Err(error.into()),
            };
        winners.validate_for_conflict(table_root, conflict_version)?;

        let winner_facts = match read_winner_facts(executor, &winners) {
            Ok(facts) => facts,
            Err(error) if is_io_error(&error) => return Ok(retryable_after_io(self, error)),
            Err(error) => {
                // A winner that fails the scan can't hide a landed attempt.
                return match find_landed_version_by_winner(executor, &winners, &self.state.txn_id) {
                    Ok(Some(landed_version)) => Ok(self.landed_attempt(landed_version, outcome)?),
                    Ok(None) => Err(error.into()),
                    Err(search_error) if is_io_error(&search_error) => {
                        Ok(retryable_after_io(self, search_error))
                    }
                    Err(search_error) => Err(search_error.into()),
                };
            }
        };
        let txn_id = self.state.txn_id.as_str();
        if let Some(landed) = winner_facts
            .iter()
            .find(|facts| facts.txn_id.as_deref() == Some(txn_id))
        {
            return Ok(self.landed_attempt(landed.version, outcome)?);
        }

        let read_snapshot = self.state.read_snapshot_opt.clone().ok_or_else(|| {
            KernelError::internal_error("A declarative update has no read snapshot")
        })?;
        let latest = match build_latest_table(engine, &read_snapshot, &winners) {
            Err(Error::Kernel(error)) if is_io_error(&error) => {
                return Ok(retryable_after_io(self, error));
            }
            latest => latest,
        };

        let winner_commits = winner_commits_plan(&winner_facts)?;
        let no_rows_copied = winner_no_rows_copied(&winner_facts)?;
        let txn_facts = TxnFacts::new(
            &self.state,
            &self.staged_data_changes,
            outcome.commit_info.tags.clone(),
        )?;
        record_failure_reason(CommitFailureReason::Conflict);
        Ok(CommitResult::Conflicted(self.into_declarative_conflicted(
            conflict_version,
            DeclarativeConflict {
                winners,
                latest,
                winner_facts,
                winner_commits,
                txn_facts,
                lookup: lookup.cloned(),
                winner_no_rows_copied: no_rows_copied,
                winner_file_changes_retained: OnceCell::new(),
                txn_read_files: OnceCell::new(),
            },
        )))
    }

    fn into_declarative_conflicted(
        self,
        conflict_version: Version,
        conflict: DeclarativeConflict,
    ) -> ConflictedTransaction<UpdateTable, Declarative> {
        ConflictedTransaction {
            transaction: self,
            conflict_version,
            conflict,
        }
    }

    /// Returns `Committed` at `landed_version`, the version that an earlier attempt of this
    /// transaction wrote, with the success metrics of this attempt's staging.
    fn landed_attempt(
        self,
        landed_version: Version,
        outcome: &CommitOutcome,
    ) -> KernelResult<CommitResult<UpdateTable, Declarative>> {
        self.state.record_commit_success_metrics(
            &outcome.file_stats,
            outcome.num_dv_updates,
            outcome.prepare_duration,
            outcome.committer_duration,
        );
        Ok(CommitResult::Committed(
            self.state.landed_commit(landed_version)?,
        ))
    }
}

/// Returns true for an IO error, which leaves the commit outcome unknown and so is retryable.
pub(super) fn is_io_error(error: &KernelError) -> bool {
    matches!(error.without_backtrace(), KernelError::IOError(_))
}

/// Records `reason` as the failure reason of the commit span.
pub(super) fn record_failure_reason(reason: CommitFailureReason) {
    tracing::Span::current().record("failure_reason", reason.as_ref());
}

/// Records the `RetryableIo` reason and returns `Retryable` for an IO error from a commit step.
/// The staging of the attempt is recorded, so a later retry checks it.
pub(super) fn retryable_after_io(
    transaction: Transaction<UpdateTable, Declarative>,
    error: KernelError,
) -> CommitResult<UpdateTable, Declarative> {
    record_failure_reason(CommitFailureReason::RetryableIo);
    CommitResult::Retryable(transaction.into_retryable_with_staging(error))
}

/// Looks for the winner whose `txnId` is `txn_id`, with one scan of only `commitInfo.txnId` for
/// each winner. Kernel writes `txnId` as a JSON string, so a winner whose scan fails with a
/// non-IO error is not an attempt of the transaction, and the search skips it. An IO error is
/// returned, and so is the error of a winner that holds `txn_id` and has more than one
/// `commitInfo` action.
fn find_landed_version_by_winner(
    executor: &dyn ScopedPlanExecutor,
    winners: &[WinningCommit],
    txn_id: &str,
) -> KernelResult<Option<Version>> {
    for winner in winners {
        let commit_infos = match read_winner_txn_id(executor, winner) {
            Ok(commit_infos) => commit_infos,
            Err(error) if is_io_error(&error) => return Err(error),
            Err(_) => continue,
        };
        if let Some(landed_version) = commit_infos.landed_version(txn_id)? {
            return Ok(Some(landed_version));
        }
    }
    Ok(None)
}
