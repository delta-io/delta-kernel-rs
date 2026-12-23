//! Layout and metadata for the checkpoint selected by a snapshot.

use std::collections::HashMap;
use std::sync::Arc;

use delta_kernel_derive::internal_api;

use super::SelectedCheckpointType;
use crate::actions::{CHECKPOINT_NUM_ADD_FILES_TAG, SIDECAR_NUM_ACTIONS_TAG};
use crate::last_checkpoint_hint::LastCheckpointHint;
use crate::schema::SchemaRef;
use crate::{FileMeta, Version};

/// Where a checkpoint stores its Add and Remove actions, independently of its naming scheme.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointKind {
    /// File actions are stored in the checkpoint parts themselves.
    Inline,
    /// File actions are stored in sidecars referenced by the checkpoint.
    Manifest,
}

/// Aggregate statistics for the base checkpoint selected by a snapshot.
///
/// [`crate::SnapshotReader::get_checkpoint_summary`] reads at most the selected root file.
/// Counts are optional. Every getter runs in constant time without I/O. These statistics
/// describe the base alone and cannot establish whether the tail permits sidecar reuse.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointSummary {
    pub(crate) version: Version,
    pub(crate) checkpoint_type: SelectedCheckpointType,
    pub(crate) num_sidecars: usize,
    pub(crate) num_add_files: Option<u64>,
    pub(crate) num_remove_files: Option<u64>,
    pub(crate) size_in_bytes: u64,
    pub(crate) sidecar_size_in_bytes: u64,
    pub(crate) oldest_sidecar_modification_time: Option<i64>,
}

/// Complete layout and portable metadata for the checkpoint selected by a snapshot.
///
/// [`crate::SnapshotReader::get_checkpoint_info`] and scan planning extend the cached
/// [`CheckpointSummary`] with the leaf schema. Layout discovery does not validate every
/// required checkpoint action.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointInfo {
    pub(crate) summary: Arc<CheckpointSummary>,
    pub(crate) leaf_checkpoint_schema: SchemaRef,
    pub(crate) sidecars: Arc<[FileMeta]>,
    pub(crate) last_checkpoint: Arc<LastCheckpointHint>,
}

/// Counts physical Adds and Removes in a manifest, including retained tombstones.
/// The hint's total action count also includes non-file actions and cannot substitute here.
pub(crate) fn sidecar_action_counts(tags: &HashMap<String, String>) -> Option<(i64, i64)> {
    let total = tags.get(SIDECAR_NUM_ACTIONS_TAG)?.parse::<i64>().ok()?;
    let adds = tags
        .get(CHECKPOINT_NUM_ADD_FILES_TAG)?
        .parse::<i64>()
        .ok()?;
    (0..=total).contains(&adds).then(|| (adds, total - adds))
}

impl CheckpointSummary {
    /// Returns the selected checkpoint version, which can precede the snapshot version.
    pub fn version(&self) -> Version {
        self.version
    }

    /// Returns the number of referenced sidecars, zero for inline checkpoints.
    pub fn num_sidecars(&self) -> usize {
        self.num_sidecars
    }

    /// Returns the total bytes in referenced sidecars, excluding the root.
    pub fn sidecar_size_in_bytes(&self) -> u64 {
        self.sidecar_size_in_bytes
    }

    /// Returns the oldest referenced sidecar's modification time in Unix milliseconds.
    pub fn oldest_sidecar_modification_time(&self) -> Option<i64> {
        self.oldest_sidecar_modification_time
    }

    /// Returns the reported Add count when available from the hint or checkpoint metadata.
    pub fn num_add_files(&self) -> Option<u64> {
        self.num_add_files
    }

    /// Returns physical Removes, including expired tombstones, when manifest counts agree.
    pub fn num_remove_files(&self) -> Option<u64> {
        self.num_remove_files
    }

    /// Returns mean file actions per sidecar when the manifest has consistent counts.
    pub fn average_file_actions_per_sidecar(&self) -> Option<f64> {
        let actions = self
            .num_add_files()?
            .checked_add(self.num_remove_files()?)?;
        (self.num_sidecars() > 0).then(|| actions as f64 / self.num_sidecars() as f64)
    }

    /// Returns whether the selected checkpoint follows the V1 or V2 specification.
    pub fn checkpoint_type(&self) -> SelectedCheckpointType {
        self.checkpoint_type
    }

    /// Returns where the checkpoint stores its file actions.
    pub fn kind(&self) -> CheckpointKind {
        if self.num_sidecars == 0 {
            CheckpointKind::Inline
        } else {
            CheckpointKind::Manifest
        }
    }

    /// Returns the total bytes in the checkpoint parts and all referenced sidecars.
    pub fn size_in_bytes(&self) -> u64 {
        self.size_in_bytes
    }
}

impl CheckpointInfo {
    /// Shares the same summary as [`crate::SnapshotReader::get_checkpoint_summary`].
    pub fn summary(&self) -> &Arc<CheckpointSummary> {
        &self.summary
    }

    /// See [`CheckpointSummary::version`].
    pub fn version(&self) -> Version {
        self.summary.version()
    }

    /// See [`CheckpointSummary::num_sidecars`].
    pub fn num_sidecars(&self) -> usize {
        self.summary.num_sidecars()
    }

    /// See [`CheckpointSummary::size_in_bytes`].
    pub fn size_in_bytes(&self) -> u64 {
        self.summary.size_in_bytes()
    }

    /// See [`CheckpointSummary::sidecar_size_in_bytes`].
    pub fn sidecar_size_in_bytes(&self) -> u64 {
        self.summary.sidecar_size_in_bytes()
    }

    /// See [`CheckpointSummary::oldest_sidecar_modification_time`].
    pub fn oldest_sidecar_modification_time(&self) -> Option<i64> {
        self.summary.oldest_sidecar_modification_time()
    }

    /// See [`CheckpointSummary::num_add_files`].
    pub fn num_add_files(&self) -> Option<u64> {
        self.summary.num_add_files()
    }

    /// See [`CheckpointSummary::num_remove_files`].
    pub fn num_remove_files(&self) -> Option<u64> {
        self.summary.num_remove_files()
    }

    /// See [`CheckpointSummary::average_file_actions_per_sidecar`].
    pub fn average_file_actions_per_sidecar(&self) -> Option<f64> {
        self.summary.average_file_actions_per_sidecar()
    }

    /// See [`CheckpointSummary::checkpoint_type`].
    pub fn checkpoint_type(&self) -> SelectedCheckpointType {
        self.summary.checkpoint_type()
    }

    /// See [`CheckpointSummary::kind`].
    pub fn kind(&self) -> CheckpointKind {
        self.summary.kind()
    }

    /// Returns the schema of the files containing file actions.
    ///
    /// This is the sidecar schema for a manifest and the root schema for an inline checkpoint.
    /// JSON leaves use the canonical action read schema.
    pub fn leaf_schema(&self) -> &SchemaRef {
        &self.leaf_checkpoint_schema
    }

    /// Returns the resolved sidecar count, or part count for an inline checkpoint.
    pub fn leaf_file_count(&self) -> usize {
        if self.sidecars.is_empty() {
            self.last_checkpoint().parts.unwrap_or(1)
        } else {
            self.sidecars.len()
        }
    }

    /// Returns the bounded portable hint produced by complete resolution.
    #[internal_api]
    pub(crate) fn last_checkpoint(&self) -> &LastCheckpointHint {
        &self.last_checkpoint
    }
}
