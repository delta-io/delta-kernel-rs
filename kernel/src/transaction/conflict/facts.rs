//! The facts of a conflicted transaction T that conflict detection reads.

use std::sync::Arc;

use delta_kernel_derive::internal_api;

use crate::actions::Metadata;
use crate::engine_data::FilteredEngineData;
use crate::table_properties::{ISOLATION_LEVEL, IsolationLevel};
use crate::transaction::{
    CommitOperation, ConflictedTransaction, ExecutionMode, Imperative, UpdateTable,
    UpdateTableOperation,
};
use crate::{EngineData, KernelError, KernelResult, Version};

/// The facts that Kernel knows about a conflicted transaction T. Returned by `ConflictView::txn`.
///
/// The reads of T are not part of these facts. See `ConflictView::reads`.
#[internal_api]
#[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TxnFacts {
    pub(crate) read_version: Version,
    pub(crate) isolation_level: IsolationLevel,
    pub(crate) is_manifest_commit: bool,
    pub(crate) has_data_change: bool,
    pub(crate) operation: UpdateTableOperation,
    pub(crate) changes_metadata: bool,
    pub(crate) has_other_actions: bool,
    pub(crate) rewrites_files: bool,
    pub(crate) written_domains: Vec<String>,
    pub(crate) written_app_ids: Vec<String>,
}

#[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
impl TxnFacts {
    /// The version of the snapshot that T read.
    #[internal_api]
    pub(crate) fn read_version(&self) -> Version {
        self.read_version
    }

    /// The table's `delta.isolationLevel`. Serializable when the property is unset.
    #[internal_api]
    pub(crate) fn isolation_level(&self) -> IsolationLevel {
        self.isolation_level
    }

    /// Whether T writes a top-level `checkpoint` action.
    #[internal_api]
    pub(crate) fn is_manifest_commit(&self) -> bool {
        self.is_manifest_commit
    }

    /// Whether T stages a file action with `dataChange` true. False when T stages no file action.
    /// In Declarative mode, a staged relation counts as a file action, even when it is empty.
    /// `dataChange` must also be true.
    #[internal_api]
    pub(crate) fn has_data_change(&self) -> bool {
        self.has_data_change
    }

    /// The operation of T.
    #[internal_api]
    pub(crate) fn operation(&self) -> &UpdateTableOperation {
        &self.operation
    }

    /// Whether T writes a `metaData` action.
    #[internal_api]
    pub(crate) fn changes_metadata(&self) -> bool {
        self.changes_metadata
    }

    /// Whether T writes a `protocol`, `txn` or `checkpoint` action.
    #[internal_api]
    pub(crate) fn has_other_actions(&self) -> bool {
        self.has_other_actions
    }

    /// Whether T removes a file or updates a deletion vector. In Declarative mode, a staged remove
    /// or deletion-vector relation counts, even when it is empty.
    #[internal_api]
    pub(crate) fn rewrites_files(&self) -> bool {
        self.rewrites_files
    }

    /// The domains that T writes, including the domains of its removals. The list can name a
    /// domain that the table doesn't have. Such a removal only adds conflicts.
    #[internal_api]
    pub(crate) fn written_domains(&self) -> &[String] {
        &self.written_domains
    }

    /// The app IDs of the `txn` actions that T writes.
    #[internal_api]
    pub(crate) fn written_app_ids(&self) -> &[String] {
        &self.written_app_ids
    }
}

impl<MODE: ExecutionMode> ConflictedTransaction<UpdateTable, MODE> {
    /// Returns what Kernel knows about T, for conflict detection.
    ///
    /// # Errors
    ///
    /// Returns an error when `delta.isolationLevel` holds a value that matches no isolation level.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn txn_facts(&self) -> KernelResult<TxnFacts> {
        let state = &self.transaction;
        let staged = &self.transaction.staged_data_changes;
        let CommitOperation::UpdateTable(operation) = &state.operation else {
            return Err(KernelError::internal_error(
                "An update-table transaction has no update operation",
            ));
        };
        let read_version = state.read_snapshot()?.version();
        // Only batches with selected rows count, so an empty batch is not a file action.
        let has_removes = staged.has_selected_removes();
        let has_dv_updates = staged.has_dv_updates();
        let has_file_actions = staged.has_selected_adds() || has_removes || has_dv_updates;

        #[cfg(feature = "adaptive-metadata-in-dev")]
        let is_manifest_commit = state.manifest_write.is_some();
        #[cfg(not(feature = "adaptive-metadata-in-dev"))]
        let is_manifest_commit = false;

        let written_domains: Vec<String> = state
            .system_domain_metadata_additions
            .iter()
            .chain(&state.user_domain_metadata_additions)
            .map(|domain| domain.domain().to_string())
            .chain(state.user_domain_removals.iter().cloned())
            .collect();

        Ok(TxnFacts {
            read_version,
            isolation_level: table_isolation_level(state.effective_table_config.metadata())?,
            is_manifest_commit,
            has_data_change: state.data_change && has_file_actions,
            operation: operation.clone(),
            changes_metadata: state.should_emit_metadata,
            has_other_actions: state.should_emit_protocol
                || !state.set_transactions.is_empty()
                || is_manifest_commit,
            rewrites_files: has_removes || has_dv_updates,
            written_domains,
            written_app_ids: state
                .set_transactions
                .iter()
                .map(|txn| txn.app_id.clone())
                .collect(),
        })
    }
}

impl<STATE> ConflictedTransaction<STATE, Imperative> {
    /// Returns the remove batches that T stages. A row with a selected entry removes one file.
    ///
    /// Deletion-vector updates are not in these batches. See [`Self::staged_dv_update_files`].
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn staged_remove_files(&self) -> &[Arc<FilteredEngineData>] {
        &self.transaction.staged_data_changes.remove_files_metadata
    }

    /// Returns the add batches that T stages. Each row is one added file, with its top-level
    /// `path`. An add can reuse the path of an existing file, so these paths count as removed
    /// by conflict detection.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn staged_add_files(&self) -> &[Arc<dyn EngineData>] {
        &self.transaction.staged_data_changes.add_files_metadata
    }

    /// Returns the scan-file batches of the files whose deletion vectors T updates. A row with a
    /// selected entry updates the deletion vector of one file.
    ///
    /// Each such update commits a remove of the file's old entry, so these files count as removed.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn staged_dv_update_files(&self) -> &[Arc<FilteredEngineData>] {
        &self.transaction.staged_data_changes.dv_matched_files
    }
}

/// Returns the level of the table's `delta.isolationLevel`, or Serializable when it is unset.
///
/// Fails for a value that matches no level. The parsed `TableProperties` drops such a value, so
/// this reads the raw property.
fn table_isolation_level(metadata: &Metadata) -> KernelResult<IsolationLevel> {
    let Some(value) = metadata.configuration().get(ISOLATION_LEVEL) else {
        return Ok(IsolationLevel::default());
    };
    IsolationLevel::try_from(value.as_str()).map_err(|_| {
        KernelError::unsupported(format!("Unknown value '{value}' for delta.isolationLevel"))
    })
}
