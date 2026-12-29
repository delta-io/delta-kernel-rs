//! Builds the V2 hint from the same actions and file metadata used to write the checkpoint.

use std::sync::LazyLock;

use url::Url;

use super::WrittenCheckpointInfo;
use crate::actions::visitors::{
    DomainMetadataVisitor, SetTransactionVisitor, SidecarVisitor, visit_metadata_at,
    visit_protocol_at,
};
use crate::actions::{
    CheckpointMetadata, DOMAIN_METADATA_FIELD, METADATA_FIELD, Metadata, PROTOCOL_FIELD, Protocol,
    SET_TRANSACTION_FIELD, SetTransaction, Sidecar,
};
use crate::engine_data::{GetData, RowVisitor, TypedGetData as _};
use crate::last_checkpoint_hint::{
    HintAction, LAST_CHECKPOINT_NON_FILE_ACTIONS_THRESHOLD, LAST_CHECKPOINT_SIDECARS_THRESHOLD,
    LastCheckpointHint, LastCheckpointV2,
};
use crate::path::ParsedLogPath;
use crate::schema::{ColumnName, ColumnNamesAndTypes, DataType, ToSchema, schema};
use crate::{EngineData, KernelError, KernelResult};

pub(super) fn build(
    info: &WrittenCheckpointInfo,
    root: ParsedLogPath<Url>,
    sidecar_files: Option<Vec<Sidecar>>,
    non_file_actions: Option<Vec<HintAction>>,
) -> KernelResult<LastCheckpointHint> {
    let stats = &info.last_checkpoint_stats;
    let v2 = LastCheckpointV2 {
        path: root.filename,
        size_in_bytes: Some(info.file_meta.size_as_i64()?),
        modification_time: Some(info.file_meta.last_modified),
        sidecar_files,
        non_file_actions,
    };
    LastCheckpointHint::from_parts(
        root.version,
        stats.num_actions,
        None, /* parts */
        Some(stats.size_in_bytes),
        Some(stats.num_of_add_files),
        None, /* checkpoint_schema */
        None, /* checksum */
        None, /* tags */
        Some(v2),
    )
}

pub(super) fn sidecar_files(batch: Option<&dyn EngineData>) -> KernelResult<Option<Vec<Sidecar>>> {
    let Some(batch) = batch else {
        return Ok(Some(Vec::new()));
    };
    if batch.len() > LAST_CHECKPOINT_SIDECARS_THRESHOLD {
        return Ok(None);
    }
    let mut visitor = SidecarVisitor::default();
    visitor.visit_rows_of(batch)?;
    if visitor.sidecars.len() != batch.len() {
        return Err(KernelError::internal_error(
            "missing sidecar path in checkpoint root",
        ));
    }
    Ok(Some(visitor.sidecars))
}

pub(super) fn non_file_actions(
    batches: &[Box<dyn EngineData>],
    checkpoint_metadata: &CheckpointMetadata,
) -> KernelResult<Option<Vec<HintAction>>> {
    // Count the final checkpointMetadata row before materializing any of the buffered batches.
    let count = batches
        .iter()
        .fold(1usize, |n, batch| n.saturating_add(batch.len()));
    if count > LAST_CHECKPOINT_NON_FILE_ACTIONS_THRESHOLD {
        return Ok(None);
    }
    let mut visitor = NonFileActionVisitor {
        actions: Vec::with_capacity(count),
    };
    for batch in batches {
        visitor.visit_rows_of(batch.as_ref())?;
    }
    visitor
        .actions
        .push(HintAction::CheckpointMetadata(checkpoint_metadata.clone()));
    Ok(Some(visitor.actions))
}

/// Visit the reconciled rows in root order. The log visitors handle null metadata maps and
/// preserve optional fields without converting the whole sparse checkpoint schema to JSON.
struct NonFileActionVisitor {
    actions: Vec<HintAction>,
}

impl RowVisitor for NonFileActionVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static LEAVES: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| {
            schema! {
                (&PROTOCOL_FIELD),
                (&METADATA_FIELD),
                (&SET_TRANSACTION_FIELD),
                (&DOMAIN_METADATA_FIELD),
            }
            .leaves(None)
        });
        LEAVES.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        if getters.len() != self.selected_column_names_and_types().0.len() {
            return Err(KernelError::internal_error(
                "wrong number of non-file action getters",
            ));
        }
        let (protocol, rest) = getters.split_at(Protocol::leaf_columns().as_ref().0.len());
        let (metadata, rest) = rest.split_at(Metadata::leaf_columns().as_ref().0.len());
        let (txn, domain) = rest.split_at(SetTransaction::leaf_columns().as_ref().0.len());
        for row in 0..row_count {
            let action = if let Some(p) = visit_protocol_at(row, protocol)? {
                HintAction::Protocol(p)
            } else if let Some(m) = visit_metadata_at(row, metadata)? {
                HintAction::Metadata(m)
            } else if let Some(app_id) = txn[0].get_opt(row, "txn.appId")? {
                HintAction::Txn(SetTransactionVisitor::visit_txn(row, app_id, txn)?)
            } else if let Some(name) = domain[0].get_opt(row, "domainMetadata.domain")? {
                HintAction::DomainMetadata(DomainMetadataVisitor::visit_domain_metadata(
                    row, name, domain,
                )?)
            } else {
                return Err(KernelError::internal_error(
                    "unrecognized non-file checkpoint action",
                ));
            };
            self.actions.push(action);
        }
        Ok(())
    }
}
