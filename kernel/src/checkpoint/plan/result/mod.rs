//! Decodes checkpoint plan results through named payload collections.

use std::sync::LazyLock;

use super::super::LastCheckpointHintStats;
use crate::actions::{Metadata, Protocol};
use crate::expressions::TryFromStructRows;
use crate::schema::{SchemaRef, ToSchema};

#[derive(delta_kernel_derive::ToSchema, delta_kernel_derive::TryFromStructData)]
pub(super) struct CheckpointRoot {
    pub(super) location: String,
    pub(super) size: i64,
    pub(super) last_modified: i64,
    pub(super) checkpoint_schema: String,
    pub(super) num_of_remove_files: i64,
}

#[derive(delta_kernel_derive::TryFromStructRows)]
pub(super) struct CheckpointResult {
    pub(super) statistics: LastCheckpointHintStats,
    pub(super) root: CheckpointRoot,
    pub(super) protocol: Protocol,
    pub(super) meta_data: Metadata,
}

pub(super) static STATISTICS_SCHEMA: LazyLock<SchemaRef> =
    LazyLock::new(|| LastCheckpointHintStats::schema_ref().clone());
pub(super) static ROOT_SCHEMA: LazyLock<SchemaRef> =
    LazyLock::new(|| CheckpointRoot::schema_ref().clone());
pub(super) static RESULT_SCHEMA: LazyLock<SchemaRef> =
    LazyLock::new(|| <CheckpointResult as TryFromStructRows>::Row::schema_ref().clone());

#[cfg(test)]
mod tests;
