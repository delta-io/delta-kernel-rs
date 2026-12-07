//! Engine-driven retries of a transaction whose commit hit a version conflict.
//!
//! Kernel runs no conflict check. The engine lists the winning commits, checks them against its
//! transaction, and decides whether to retry.

use std::slice;
use std::sync::LazyLock;

use delta_kernel_derive::internal_api;

use super::{ConflictedTransaction, ExecutionMode, Reads, UpdateTable};
use crate::actions::COMMIT_INFO_NAME;
use crate::committer::{WinningCommit, WinningCommits};
use crate::engine_data::{GetData, RowVisitor, TypedGetData as _};
use crate::path::ParsedLogPath;
use crate::schema::{ColumnName, ColumnNamesAndTypes, DataType, SchemaRef, lazy_schema_ref};
use crate::utils::require;
use crate::{Engine, KernelError, KernelResult, Result, SnapshotRef, Version};

pub(super) mod facts;
mod rebase;
#[cfg(test)]
mod tests;
#[cfg(feature = "declarative-plans")]
pub(super) mod view;

/// The `commitInfo.tags` key that marks a `metaData` action as identity-only.
#[cfg(any(test, feature = "internal-api"))]
pub(super) const IDENTITY_TAG: &str = "delta.identity.schemaUpdate";
/// The value of [`IDENTITY_TAG`] that marks an identity-only `metaData` action.
#[cfg(any(test, feature = "internal-api"))]
pub(super) const IDENTITY_TAG_VALUE: &str = "true";
/// The top-level action of a manifest commit.
#[cfg(any(test, feature = "internal-api"))]
pub(super) const CHECKPOINT_NAME: &str = "checkpoint";

impl<STATE, MODE: ExecutionMode> ConflictedTransaction<STATE, MODE> {
    /// Lists the commits that won the conflict, from [`Self::conflict_version`] through the latest
    /// version that the committer observes.
    ///
    /// The transaction's committer lists the commits on each call. Kernel reads only the first
    /// winner's `commitInfo.txnId`, to find an earlier attempt of this transaction.
    ///
    /// This method borrows the transaction, so the engine can call it again after an error. The
    /// committer's errors are returned unchanged. The engine can retry after
    /// [`KernelError::IOError`] or, with the `default-engine-base` feature,
    /// `KernelError::ObjectStore`. A committer without winner discovery returns
    /// [`KernelError::Unsupported`].
    ///
    /// # Errors
    ///
    /// If the first winner is an earlier attempt of this transaction:
    /// - [`KernelError::AlreadyCommitted`], if no change was staged after the first commit call.
    /// - [`KernelError::AmbiguousLandedAttempt`], if a change was staged after it.
    ///
    /// If the first winner holds this `txnId` and another `txnId`, the call returns
    /// [`KernelError::InvalidTransactionState`].
    pub fn get_winning_commits(&self, engine: &dyn Engine) -> Result<WinningCommits> {
        let table_root = self.transaction.effective_table_config.table_root();
        let winners = self.transaction.committer.get_winning_commits(
            engine,
            table_root,
            self.conflict_version,
        )?;
        winners.validate_table_and_start_version(table_root, self.conflict_version)?;
        let txn_id = self.transaction.commit_attempts.txn_id();
        if let Some(landed) = find_landed_winner(engine, &winners, txn_id)? {
            return Err(self
                .transaction
                .commit_attempts
                .landed_attempt_error(landed.version)
                .into());
        }
        Ok(winners)
    }

    /// Returns the version of the first winner if it is an earlier attempt of this transaction. See
    /// [`commit`](super::Transaction::commit).
    ///
    /// `winners` must start at the conflict version, as those of [`Self::get_winning_commits`] do.
    /// A read error is returned unchanged.
    pub(crate) fn find_landed_attempt(
        &self,
        engine: &dyn Engine,
        winners: &WinningCommits,
    ) -> KernelResult<Option<Version>> {
        let table_root = self.transaction.effective_table_config.table_root();
        winners.validate_table_and_start_version(table_root, self.conflict_version)?;
        let landed =
            find_landed_winner(engine, winners, self.transaction.commit_attempts.txn_id())?;
        Ok(landed.map(|winner| winner.version))
    }
}

impl<MODE: ExecutionMode> ConflictedTransaction<UpdateTable, MODE> {
    /// The snapshot that the transaction read. Its commit tries the version after it.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn read_snapshot(&self) -> KernelResult<&SnapshotRef> {
        self.transaction.read_snapshot()
    }

    /// The reads that the transaction declared with
    /// [`Transaction::set_reads`](super::Transaction::set_reads).
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn reads(&self) -> &Reads {
        &self.transaction.reads
    }
}

/// Returns the first winner if its `commitInfo.txnId` is `txn_id`.
///
/// Attempts that share a read snapshot target the same version, so only the first winner can be a
/// landed attempt. Kernel reads only `commitInfo.txnId` from the winner's JSON. A winner that holds
/// `txn_id` and another `txnId` is an error, because it may not be an attempt of the transaction.
pub(crate) fn find_landed_winner<'a>(
    engine: &dyn Engine,
    winners: &'a WinningCommits,
    txn_id: &str,
) -> KernelResult<Option<&'a WinningCommit>> {
    let Some(winner) = winners.commits().first() else {
        return Ok(None);
    };
    let winner_path: ParsedLogPath = winner.log_path.clone().into();
    let files = slice::from_ref(&winner_path.location);
    let mut txn_ids = TxnIdVisitor::default();
    for actions in engine
        .json_handler()
        .read_json_files(files, TXN_ID_SCHEMA.clone(), None)?
    {
        txn_ids.visit_rows_of(actions?.as_ref())?;
    }
    if !txn_ids.0.iter().any(|id| id == txn_id) {
        return Ok(None);
    }
    require!(
        txn_ids.0.iter().all(|id| id == txn_id),
        KernelError::invalid_transaction_state(format!(
            "The winning commit at version {} holds this txnId and another txnId",
            winner.version
        ))
    );
    Ok(Some(winner))
}

static TXN_ID_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    nullable COMMIT_INFO_NAME: {
        nullable "txnId": STRING,
    },
};

/// Collects the `commitInfo.txnId` values of the visited actions.
#[derive(Default)]
struct TxnIdVisitor(Vec<String>);

impl RowVisitor for TxnIdVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static NAMES_AND_TYPES: LazyLock<ColumnNamesAndTypes> =
            LazyLock::new(|| TXN_ID_SCHEMA.leaves(None));
        NAMES_AND_TYPES.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        for row in 0..row_count {
            self.0.extend(getters[0].get_opt(row, "commitInfo.txnId")?);
        }
        Ok(())
    }
}
