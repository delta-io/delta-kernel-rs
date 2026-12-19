//! Options and results for incremental checkpoint construction.

use std::num::NonZeroUsize;

use strum::{AsRefStr, Display, EnumString, IntoStaticStr};

use super::{DEFAULT_FILE_ACTIONS_PER_SIDECAR_HINT, SelectedCheckpointType};
use crate::metrics::{
    CheckpointOutputStats, CheckpointProcessingStats, CheckpointWriteMode, CheckpointWriteStats,
};
use crate::snapshot::{CheckpointWriteResult, SnapshotRef};

/// Sizing for newly written sidecars. Existing sidecars are never repartitioned on reuse.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct SidecarOptions {
    /// Target rows per new sidecar, rounded up to a batch boundary. `None` uses Kernel's default.
    pub file_actions_per_sidecar_hint: Option<NonZeroUsize>,
}

impl SidecarOptions {
    pub(crate) fn actions_per_sidecar(self) -> usize {
        self.file_actions_per_sidecar_hint
            .map_or(DEFAULT_FILE_ACTIONS_PER_SIDECAR_HINT, NonZeroUsize::get)
    }
}

/// Reason a request could not reuse the selected base. The snake_case names are metric labels.
#[derive(Clone, Copy, Debug, PartialEq, Eq, AsRefStr, Display, EnumString, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
#[non_exhaustive]
pub enum CheckpointIneligibility {
    /// The table lacks the `v2Checkpoint` feature, so Kernel wrote a full V1 checkpoint.
    V2Unsupported,
    /// The snapshot was not loaded as latest.
    HistoricalSnapshot,
    /// Row Tracking is not enabled or is suspended.
    RowTracking,
    /// Determining the output schema may require extra replay or sampling.
    SchemaSampling,
    /// A retention period is unknown or too short.
    CleanupRetention,
    /// No compatible earlier V2 sidecar root is available.
    IncompatibleBase,
    /// The tail contains a protocol action, even if it repeats the existing protocol.
    ProtocolChange,
    /// Base or intermediate metadata does not meet tracking and cleanup requirements.
    MetadataTransition,
    /// A tail action references a file introduced at or before the base.
    InheritedFile,
    /// A tail file version was absent, negative, or later than its containing commit.
    InvalidFileVersion,
    /// The original modification time of an inherited sidecar is outside the reuse window.
    SidecarAge,
    /// Aggregate counts or byte totals are missing or inconsistent.
    IncompleteSummary,
    /// The base lacks a matching sidecar schema.
    SchemaMismatch,
}

/// Result of a checkpoint attempt. Only completed writes have final content statistics.
#[derive(Debug)]
pub struct CheckpointResult {
    /// The same outcome as [`crate::Snapshot::checkpoint`].
    pub outcome: CheckpointWriteResult,
    /// Updated snapshot on success, or the original snapshot if already checkpointed.
    pub snapshot: SnapshotRef,
    /// Reuse decision and work performed during this call.
    pub report: CheckpointReport,
}

/// Separates incurred work from the contents of a completed checkpoint.
#[derive(Debug, Default)]
pub struct CheckpointReport {
    /// Resolved output format. Absent if the target already had a checkpoint.
    pub format: Option<SelectedCheckpointType>,
    /// Why the incremental attempt fell back to full construction.
    pub fallback: Option<CheckpointIneligibility>,
    /// Selected tail rows before base replay, when processed separately.
    pub selected_tail_actions: Option<u64>,
    /// Input and reconciliation work.
    pub processing: CheckpointProcessingStats,
    /// Newly written Parquet bytes and sidecars, excluding inherited sidecars.
    pub output: CheckpointOutputStats,
    /// Final counts and bytes, including inherited content. Positive reuse means incremental.
    pub completed: Option<CheckpointWriteStats>,
}

impl CheckpointReport {
    /// Returns the actual write path, or `None` if this call did not complete a new checkpoint.
    pub fn completed_mode(&self) -> Option<CheckpointWriteMode> {
        let stats = self.completed.as_ref()?;
        Some(if self.format? == SelectedCheckpointType::V1 {
            CheckpointWriteMode::V1
        } else if stats.num_reused_sidecars > 0 {
            CheckpointWriteMode::V2ReusingEligibleSidecars
        } else {
            CheckpointWriteMode::V2WithSidecars
        })
    }
}
