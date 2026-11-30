//! The state of a declarative transaction on the latest snapshot of its table.
//!
//! A conflict gives the table after the last winner. The rebase builds a transaction on that
//! table from the settings of the conflicted one.

use crate::committer::WinningCommits;
use crate::expressions::ColumnName;
use crate::snapshot::{Snapshot, SnapshotRef};
use crate::table_features::Operation;
use crate::transaction::builder::update_table::{update_table_base, update_table_span};
use crate::transaction::{Declarative, TransactionState};
use crate::{Engine, KernelError, Result};

/// Builds the table after the last winner, and reads its physical clustering columns. The
/// columns are `None` when clustering is off.
pub(super) fn build_latest_table(
    engine: &dyn Engine,
    read_snapshot: &SnapshotRef,
    winners: &WinningCommits,
) -> Result<(SnapshotRef, Option<Vec<ColumnName>>)> {
    let log_tail = winners
        .commits()
        .iter()
        .map(|winner| winner.log_path.clone())
        .collect();
    // The end version bounds the snapshot, so the build never reads a commit after the winners.
    let snapshot = Snapshot::builder_from(read_snapshot.clone())
        .at_version(winners.end_version())
        .with_max_catalog_version(winners.end_version())
        .with_log_tail(log_tail)
        .build(engine)?;
    let clustering_columns = snapshot.reader().get_physical_clustering_columns(engine)?;
    Ok((snapshot, clustering_columns))
}

/// Builds the state of a transaction on `latest`, with the settings of `old`.
///
/// These settings of `old` carry over:
/// - The operation and its parameters, the engine info and `data_change`.
/// - The blind-append flag, the `txnId`, the commit timestamp and the committer.
/// - The correlation and operation IDs, the `without_dedup_validation` setting and the
///   row-tracking preservation acknowledgement.
///
/// The provided row-tracking high-water mark does not carry over. The column-default,
/// CHECK-constraint and generated-column acknowledgements carry over only when `latest` has the
/// same metadata and protocol as the read snapshot of `old`. A winner may have changed those
/// rules. The non-file changes of `old` are not carried.
///
/// The staging is returned with a retry fingerprint of `None`. The rebased transaction is a new
/// attempt. No attempt of `old` landed up to `latest`, so an attempt of the rebased transaction
/// can only land above it.
///
/// # Errors
///
/// - `KernelError::Unsupported` when `old` changes the schema, the table properties or the
///   protocol. Kernel cannot apply these builder-time changes to another snapshot.
/// - The errors of the write-support check and of the IcebergCompat checks on `latest`.
pub(crate) fn rebase_settings(
    old: TransactionState,
    mut staged: Declarative,
    latest: (SnapshotRef, Option<Vec<ColumnName>>),
) -> Result<(TransactionState, Declarative)> {
    if old.should_emit_metadata || old.should_emit_protocol {
        return Err(KernelError::unsupported(
            "A rebase cannot apply a schema, table property or protocol change to another \
             snapshot",
        )
        .into());
    }

    let (snapshot, clustering_columns) = latest;
    snapshot
        .table_configuration()
        .ensure_operation_supported(Operation::Write)?;
    let table_configuration = update_table_base(&snapshot)?;
    let span = update_table_span(&snapshot);
    let same_metadata_and_protocol = old.read_snapshot_opt.as_ref().is_some_and(|read| {
        let (read, latest) = (read.table_configuration(), snapshot.table_configuration());
        read.metadata() == latest.metadata() && read.protocol() == latest.protocol()
    });

    staged.retry_fingerprint = None;
    let state = TransactionState {
        span,
        operation_id: old.operation_id,
        correlation_id: old.correlation_id,
        read_snapshot_opt: Some(snapshot),
        effective_table_config: table_configuration,
        should_emit_protocol: false,
        should_emit_metadata: false,
        committer: old.committer,
        operation: old.operation,
        operation_parameters: old.operation_parameters,
        operation_metrics: None,
        engine_info: old.engine_info,
        // `commit_declarative` rejects a commit info, so T has none.
        engine_commit_info: None,
        skip_dedup_validation: old.skip_dedup_validation,
        set_transactions: Vec::new(),
        commit_timestamp: old.commit_timestamp,
        user_domain_metadata_additions: Vec::new(),
        // Only create-table transactions have system domain metadata.
        system_domain_metadata_additions: Vec::new(),
        provided_row_tracking_high_water_mark: None,
        user_domain_removals: Vec::new(),
        data_change: old.data_change,
        column_defaults_acknowledged: same_metadata_and_protocol
            && old.column_defaults_acknowledged,
        #[cfg(feature = "check-constraints-in-dev")]
        check_constraints_acknowledged: same_metadata_and_protocol
            && old.check_constraints_acknowledged,
        generated_columns_acknowledged: same_metadata_and_protocol
            && old.generated_columns_acknowledged,
        row_tracking_preservation_acknowledged: old.row_tracking_preservation_acknowledged,
        is_blind_append: old.is_blind_append,
        // `commit_declarative` rejects a manifest write, so T has none.
        #[cfg(feature = "adaptive-metadata-in-dev")]
        manifest_write: None,
        physical_clustering_columns: clustering_columns,
        #[cfg(feature = "declarative-plans")]
        txn_id: old.txn_id,
    };
    Ok((state, staged))
}
