//! Engine-driven retries of a transaction whose commit hit a version conflict.
//!
//! Kernel runs no conflict check. The engine lists the winning commits, checks them against its
//! transaction, and decides whether to retry.

use super::{ConflictedTransaction, ExecutionMode};
use crate::committer::WinningCommits;
use crate::{Engine, KernelResult};

#[cfg(test)]
mod tests;

impl<STATE, MODE: ExecutionMode> ConflictedTransaction<STATE, MODE> {
    /// Lists the commits that won the conflict, from [`Self::conflict_version`] through the latest
    /// version that the committer observes.
    ///
    /// The transaction's committer lists the commits on each call. Kernel reads no commit actions.
    /// This method borrows the transaction, so the engine can call it again after an error. The
    /// engine can retry after [`KernelError::IOError`](crate::KernelError::IOError). Other errors,
    /// such as `KernelError::ObjectStore`, are returned unchanged. A committer without winner
    /// discovery returns [`KernelError::Unsupported`](crate::KernelError::Unsupported).
    pub fn get_winning_commits(&self, engine: &dyn Engine) -> KernelResult<WinningCommits> {
        let state = &self.transaction.state;
        let table_root = state.effective_table_config.table_root();
        let winners =
            state
                .committer
                .get_winning_commits(engine, table_root, self.conflict_version)?;
        winners.validate_for_conflict(table_root, self.conflict_version)?;
        Ok(winners)
    }
}
