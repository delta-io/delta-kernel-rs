//! Layout and metadata for the checkpoint selected by a snapshot.

use std::sync::Arc;

use delta_kernel_derive::internal_api;

use super::SelectedCheckpointType;
use crate::actions::{CHECKPOINT_NUM_ADD_FILES_TAG, CheckpointMetadata, SIDECAR_NUM_ACTIONS_TAG};
use crate::last_checkpoint_hint::LastCheckpointHint;
use crate::schema::SchemaRef;
use crate::{FileMeta, KernelError, KernelResult, Version};

/// Where a checkpoint stores its Add and Remove actions, independently of its naming scheme.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointKind {
    /// File actions are stored in the checkpoint parts themselves.
    Inline,
    /// File actions are stored in sidecars referenced by the checkpoint.
    Manifest,
}

/// Statistics for the checkpoint a snapshot starts from.
///
/// [`crate::SnapshotReader::get_checkpoint_summary`] reads at most the selected root file.
/// These statistics exclude commits after the checkpoint, so they cannot establish whether
/// the sidecars still describe the current table state. Getters run in constant time without I/O.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointSummary {
    version: Version,
    checkpoint_type: SelectedCheckpointType,
    num_sidecars: usize,
    num_add_files: Option<u64>,
    num_remove_files: Option<u64>,
    size_in_bytes: u64,
    sidecar_size_in_bytes: u64,
    oldest_sidecar_modification_time: Option<i64>,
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

    /// Returns the number of Remove actions stored in sidecars, including any retained
    /// tombstones that have since expired. Returns `None` for inline checkpoints, missing or
    /// invalid count tags, or when the tagged Add count exceeds the sidecar action total
    /// or disagrees with [`Self::num_add_files`].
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

    pub(crate) fn try_new(
        checkpoint_type: SelectedCheckpointType,
        sidecars: &[FileMeta],
        size_in_bytes: u64,
        last_checkpoint: &LastCheckpointHint,
        metadata: Option<&CheckpointMetadata>,
    ) -> KernelResult<Self> {
        let num_remove_files = metadata
            .filter(|_| !sidecars.is_empty())
            .and_then(|m| sidecar_remove_count(m, last_checkpoint.num_of_add_files));
        let mut sidecar_size_in_bytes = 0_u64;
        let mut oldest = None;
        for file in sidecars {
            sidecar_size_in_bytes = sidecar_size_in_bytes
                .checked_add(file.size)
                .ok_or_else(|| KernelError::invalid_checkpoint("Sidecar sizes overflow"))?;
            oldest = Some(file.last_modified.min(oldest.unwrap_or(file.last_modified)));
        }
        Ok(Self {
            version: last_checkpoint.version,
            checkpoint_type,
            num_sidecars: sidecars.len(),
            num_add_files: last_checkpoint
                .num_of_add_files
                .and_then(|n| n.try_into().ok()),
            num_remove_files,
            size_in_bytes,
            sidecar_size_in_bytes,
            oldest_sidecar_modification_time: oldest,
        })
    }
}

// The hint's total includes non-file actions. Only subtract matching Add counts from the
// sidecar total, which includes retained Remove tombstones.
fn sidecar_remove_count(metadata: &CheckpointMetadata, selected_adds: Option<i64>) -> Option<u64> {
    let tags = metadata.tags.as_ref()?;
    let total = tags.get(SIDECAR_NUM_ACTIONS_TAG)?.parse::<i64>().ok()?;
    let adds = tags
        .get(CHECKPOINT_NUM_ADD_FILES_TAG)?
        .parse::<i64>()
        .ok()?;
    (Some(adds) == selected_adds && (0..=total).contains(&adds)).then(|| (total - adds) as u64)
}

impl CheckpointInfo {
    /// Returns the aggregate statistics for the selected checkpoint. On a snapshot, this
    /// shares the summary returned by [`crate::SnapshotReader::get_checkpoint_summary`].
    pub fn summary(&self) -> &CheckpointSummary {
        &self.summary
    }

    /// See [`CheckpointSummary::size_in_bytes`].
    pub fn size_in_bytes(&self) -> u64 {
        self.summary.size_in_bytes()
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

    /// Restores the Remove count already derived when Kernel emitted the scan plan report.
    /// The report carries the count because the portable hint can omit the original tags.
    pub(crate) fn try_from_report(
        checkpoint_type: SelectedCheckpointType,
        leaf_checkpoint_schema: SchemaRef,
        sidecars: Arc<[FileMeta]>,
        size_in_bytes: u64,
        last_checkpoint: Arc<LastCheckpointHint>,
        num_remove_files: Option<u64>,
    ) -> KernelResult<Self> {
        let mut summary = CheckpointSummary::try_new(
            checkpoint_type,
            &sidecars,
            size_in_bytes,
            &last_checkpoint,
            /* metadata */ None,
        )?;
        if !sidecars.is_empty() && summary.num_add_files.is_some() {
            summary.num_remove_files = num_remove_files;
        }
        Ok(Self {
            summary: Arc::new(summary),
            leaf_checkpoint_schema,
            sidecars,
            last_checkpoint,
        })
    }

    /// Returns the bounded portable hint produced by complete resolution.
    #[internal_api]
    pub(crate) fn last_checkpoint(&self) -> &LastCheckpointHint {
        &self.last_checkpoint
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[rstest::rstest]
    #[case::fractional(2, Some(3), Some(2.5))]
    #[case::missing_count(2, None, None)]
    #[case::no_sidecars(0, Some(3), None)]
    #[case::overflow(2, Some(u64::MAX), None)]
    fn average_requires_sidecars_and_valid_counts(
        #[case] num_sidecars: usize,
        #[case] num_remove_files: Option<u64>,
        #[case] expected: Option<f64>,
    ) {
        let summary = CheckpointSummary {
            version: 0,
            checkpoint_type: SelectedCheckpointType::V2,
            num_sidecars,
            num_add_files: Some(2),
            num_remove_files,
            size_in_bytes: 0,
            sidecar_size_in_bytes: 0,
            oldest_sidecar_modification_time: None,
        };
        assert_eq!(summary.average_file_actions_per_sidecar(), expected);
    }
}
