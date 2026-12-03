//! Decodes checkpoint plan results through named payload collections.

use std::sync::LazyLock;

use super::super::LastCheckpointHintStats;
use crate::actions::{
    CheckpointMetadata, DomainMetadata, Metadata, Protocol, SetTransaction, Sidecar,
};
use crate::expressions::TryFromStructRows;
use crate::schema::{SchemaRef, ToSchema};

pub(super) static STATISTICS_SCHEMA: LazyLock<SchemaRef> =
    LazyLock::new(|| LastCheckpointHintStats::schema_ref().clone());

#[derive(delta_kernel_derive::ToSchema, delta_kernel_derive::TryFromStructData)]
pub(super) struct CheckpointRoot {
    pub(super) location: String,
    pub(super) size: i64,
    pub(super) last_modified: i64,
    pub(super) checkpoint_schema: String,
}

#[derive(delta_kernel_derive::ToSchema, delta_kernel_derive::TryFromStructData)]
pub(super) struct HintCounts {
    pub(super) num_non_file_actions: i64,
    pub(super) num_sidecars: i64,
}

#[derive(delta_kernel_derive::TryFromStructRows)]
pub(super) struct CheckpointHintActions {
    pub(super) protocol: Protocol,
    pub(super) meta_data: Metadata,
    pub(super) checkpoint_metadata: CheckpointMetadata,
    pub(super) txn: Vec<SetTransaction>,
    pub(super) domain_metadata: Vec<DomainMetadata>,
    pub(super) sidecar: Vec<Sidecar>,
    pub(super) hint_counts: HintCounts,
}

#[derive(delta_kernel_derive::TryFromStructRows)]
pub(super) struct CheckpointResult {
    pub(super) statistics: LastCheckpointHintStats,
    pub(super) root: CheckpointRoot,
    pub(super) protocol: Protocol,
    pub(super) meta_data: Metadata,
    pub(super) checkpoint_metadata: Option<CheckpointMetadata>,
    pub(super) txn: Vec<SetTransaction>,
    pub(super) domain_metadata: Vec<DomainMetadata>,
    pub(super) sidecar: Vec<Sidecar>,
}

pub(super) static ROOT_SCHEMA: LazyLock<SchemaRef> =
    LazyLock::new(|| CheckpointRoot::schema_ref().clone());
pub(super) static RESULT_SCHEMA: LazyLock<SchemaRef> =
    LazyLock::new(|| <CheckpointResult as TryFromStructRows>::Row::schema_ref().clone());
pub(super) static HINT_COUNTS_SCHEMA: LazyLock<SchemaRef> =
    LazyLock::new(|| HintCounts::schema_ref().clone());
pub(super) static HINT_RESULT_SCHEMA: LazyLock<SchemaRef> =
    LazyLock::new(|| <CheckpointHintActions as TryFromStructRows>::Row::schema_ref().clone());

#[cfg(test)]
mod tests;
