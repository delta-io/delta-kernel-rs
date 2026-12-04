//! The rebase of a conflicted transaction onto the table after the winning commits.

use crate::committer::WinningCommits;
use crate::snapshot::{Snapshot, SnapshotRef};
use crate::table_configuration::TableConfiguration;
use crate::transaction::builder::update_table::{update_table_span, write_table_config};
use crate::transaction::{
    CommitAttempts, ConflictedTransaction, Imperative, Reads, Transaction, UpdateTable,
};
use crate::utils::{PhantomType, current_time_ms};
use crate::{Engine, KernelError, Result};

impl ConflictedTransaction<UpdateTable, Imperative> {
    /// Returns a new transaction on the table after the last winner, with nothing staged.
    ///
    /// Call this when the engine's own conflict checks allow a retry. This call drops the
    /// transaction on any error, including the error for an earlier attempt that landed.
    /// `winners` must start at the conflict version, as those of [`Self::get_winning_commits`] do.
    /// The new transaction reads the snapshot at [`WinningCommits::end_version`], so its commit
    /// tries the next version. [`Transaction::read_snapshot`] returns that snapshot.
    ///
    /// The new transaction keeps the operation and its parameters, the engine info,
    /// `data_change`, the blind-append flag, the `txnId`, the committer, the dedup-validation
    /// setting, and the correlation and operation IDs. It takes a new commit timestamp. It keeps
    /// this transaction's schema change, with the refusal in `# Errors`. It keeps the
    /// column-default, CHECK-constraint, generated-column and row-tracking preservation
    /// acknowledgements only if the metadata and protocol at the last winner equal those of the
    /// read snapshot.
    ///
    /// Nothing that the engine staged on this transaction carries over. The engine stages again,
    /// on the new transaction, its file actions, `txn` application IDs, domain metadata additions
    /// and removals, the row-tracking high-water mark, operation metrics and commit info. The new
    /// transaction's [`commit`](Transaction::commit) runs all its pre-commit checks again, against
    /// the new snapshot.
    ///
    /// The reads reset: a blind append gets `ReadScope::Nothing`, and any other transaction gets
    /// `ReadScope::WholeTable`. The engine declares them again, from its scans of the rebased
    /// snapshot. Pass the same `winners` that conflict detection checked, so that no winner is
    /// missed.
    ///
    /// # Errors
    ///
    /// [`KernelError::Unsupported`] if this transaction changes the schema or the protocol, and the
    /// metadata or protocol at the last winner differ from those of the read snapshot. Kernel
    /// doesn't apply such a change onto a winner's change.
    /// If an earlier attempt of this transaction landed (see [`commit`](Transaction::commit)):
    /// - [`KernelError::AlreadyCommitted`], if no change was staged after the first commit call.
    /// - [`KernelError::AmbiguousLandedAttempt`], if a change was staged after it.
    ///
    /// After any other error, the engine can build a new transaction and stage its changes again,
    /// if `winners` came from [`Self::get_winning_commits`]: that call found no landed attempt.
    pub fn get_rebaseable(
        self,
        engine: &dyn Engine,
        winners: &WinningCommits,
    ) -> Result<Transaction<UpdateTable, Imperative>> {
        if let Some(version) = self.find_landed_attempt(engine, winners)? {
            return Err(self
                .transaction
                .commit_attempts
                .landed_attempt_error(version)
                .into());
        }
        rebase_state(engine, self.transaction, winners)
    }
}

/// Builds the state of a transaction on the table after `winners`, with the settings of `old`.
/// Nothing that `old` staged carries over. The engine stages those changes again.
fn rebase_state(
    engine: &dyn Engine,
    old: Transaction<UpdateTable, Imperative>,
    winners: &WinningCommits,
) -> Result<Transaction<UpdateTable, Imperative>> {
    let read_snapshot = old.read_snapshot_opt.as_ref().ok_or_else(|| {
        KernelError::internal_error("A rebase needs the read snapshot of the transaction")
    })?;
    let latest = build_latest_snapshot(engine, read_snapshot, winners)?;
    let latest_config = write_table_config(&latest)?;
    let physical_clustering_columns = latest.reader().get_physical_clustering_columns(engine)?;
    let read_config = read_snapshot.table_configuration();
    let same_rules = read_config.metadata() == latest_config.metadata()
        && read_config.protocol() == latest_config.protocol();
    let changes_table = old.should_emit_metadata || old.should_emit_protocol;
    if changes_table && !same_rules {
        return Err(KernelError::unsupported(
            "A rebase cannot apply a schema or protocol change after the winners changed the \
             metadata or the protocol",
        )
        .into());
    }
    // The winners kept the metadata and the protocol, so this transaction's own change applies to
    // the latest version as it is. Its schema operations only relax the schema, so the winners'
    // files stay valid.
    let effective_table_config = if changes_table {
        TableConfiguration::try_new_from(&old.effective_table_config, None, None, latest.version())?
    } else {
        latest_config
    };
    Ok(Transaction {
        span: update_table_span(&latest),
        operation_id: old.operation_id,
        correlation_id: old.correlation_id,
        read_snapshot_opt: Some(latest),
        effective_table_config,
        should_emit_protocol: old.should_emit_protocol,
        should_emit_metadata: old.should_emit_metadata,
        committer: old.committer,
        operation: old.operation,
        operation_parameters: old.operation_parameters,
        operation_metrics: None,
        engine_info: old.engine_info,
        engine_commit_info: None,
        staged_data_changes: Imperative::default(),
        skip_dedup_validation: old.skip_dedup_validation,
        set_transactions: Vec::new(),
        // The rebased commit is a new attempt, so it takes its own commit timestamp.
        commit_timestamp: current_time_ms()?,
        commit_attempts: CommitAttempts {
            txn_id: old.commit_attempts.txn_id,
            staging_generation: 0,
            first_attempt_generation: None,
        },
        user_domain_metadata_additions: Vec::new(),
        system_domain_metadata_additions: Vec::new(),
        provided_row_tracking_high_water_mark: None,
        user_domain_removals: Vec::new(),
        data_change: old.data_change,
        column_defaults_acknowledged: same_rules && old.column_defaults_acknowledged,
        #[cfg(feature = "check-constraints-in-dev")]
        check_constraints_acknowledged: same_rules && old.check_constraints_acknowledged,
        generated_columns_acknowledged: same_rules && old.generated_columns_acknowledged,
        row_tracking_preservation_acknowledged: same_rules
            && old.row_tracking_preservation_acknowledged,
        is_blind_append: old.is_blind_append,
        // The engine declares the reads of the rebased transaction again, as it stages its changes.
        reads: Reads::undeclared(old.is_blind_append),
        #[cfg(feature = "adaptive-metadata-in-dev")]
        manifest_write: None,
        physical_clustering_columns,
        _state: PhantomType::default(),
    })
}

/// Builds the snapshot at the last winner from `read_snapshot` and the winners' commit files.
fn build_latest_snapshot(
    engine: &dyn Engine,
    read_snapshot: &SnapshotRef,
    winners: &WinningCommits,
) -> Result<SnapshotRef> {
    let log_tail = winners
        .commits()
        .iter()
        .map(|winner| winner.log_path.clone())
        .collect();
    // The catalog bound is the last winner. The build rejects a target past it.
    Snapshot::builder_from(read_snapshot.clone())
        .at_version(winners.end_version())
        .with_max_catalog_version(winners.end_version())
        .with_log_tail(log_tail)
        .build(engine)
}
