//! The result of a declarative commit that hits a version conflict.
//!
//! On a conflict, [`Transaction::resolve_conflict`] lists the winning commits and reads their
//! facts. If a winner carries the `txnId` of T, an earlier attempt of T landed. Kernel looks for
//! that winner before it checks the other winners. If the scan of all winners fails, Kernel looks
//! for it winner by winner, with a scan of only `commitInfo.txnId`. Otherwise the result holds T
//! and the winners.

use std::cell::OnceCell;

use super::commit::CommitOutcome;
use crate::committer::{WinningCommit, WinningCommits};
use crate::metrics::CommitFailureReason;
use crate::plans::{RelationRef, ScopedPlanExecutor};
use crate::transaction::conflict_view::TxnFacts;
use crate::transaction::occ::{read_winner_commit_infos, read_winner_txn_id};
use crate::transaction::{
    CommitResult, ConflictedTransaction, Declarative, Transaction, UpdateTable,
};
use crate::{Engine, KernelError, KernelResult, Result, Version};

/// The conflict state of a declarative transaction. It is kept in a [`ConflictedTransaction`].
#[derive(Debug)]
pub(crate) struct DeclarativeConflict {
    /// The winners, from the conflict version to the latest version that the committer reported.
    pub(crate) winners: WinningCommits,
    /// The facts of T, read from its state when the commit conflicts.
    pub(crate) txn_facts: TxnFacts,
    /// The relation of T's read files, retained by the first `txn_read_files` call.
    pub(crate) txn_read_files: OnceCell<RelationRef>,
}

impl Transaction<UpdateTable, Declarative> {
    /// Turns a version conflict of `commit_declarative` into a commit result.
    ///
    /// The committer must report `conflict_version` as the version that this transaction
    /// attempted. Any other version is an error.
    pub(super) fn resolve_conflict(
        self,
        engine: &dyn Engine,
        executor: &dyn ScopedPlanExecutor,
        conflict_version: Version,
        outcome: &CommitOutcome,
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

        let commit_infos = match read_winner_commit_infos(executor, &winners) {
            Ok(commit_infos) => commit_infos,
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
        // A landed attempt returns `Committed` even when a later winner fails the checks.
        if let Some(landed_version) = commit_infos.landed_version(&self.state.txn_id)? {
            return Ok(self.landed_attempt(landed_version, outcome)?);
        }
        commit_infos.ensure_checkable(&winners)?;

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
                txn_facts,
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
