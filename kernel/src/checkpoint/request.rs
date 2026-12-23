//! Options and results for imperative checkpoint construction.

use strum::{AsRefStr, Display, EnumString, IntoStaticStr};

use super::SelectedCheckpointType;
use crate::metrics::{
    CheckpointOutputStats, CheckpointProcessingStats, CheckpointWriteMode, CheckpointWriteStats,
};
use crate::snapshot::SnapshotRef;

/// Construction strategy for [`crate::Snapshot::checkpoint`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum CheckpointMode {
    /// Reconcile all actions, including inherited sidecars.
    #[default]
    Full,
    /// Skip publication if reuse is ineligible. Tail sidecars may already have been written.
    IncrementalOnly,
    /// Try reuse, continuing with full construction when ineligible.
    PreferIncremental,
}

/// Publication outcome of a checkpoint attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointOutcome {
    /// A new checkpoint was published.
    Written,
    /// The target version already has a checkpoint.
    AlreadyExists,
    /// [`CheckpointMode::IncrementalOnly`] could not reuse the base.
    Skipped(CheckpointIneligibility),
}

/// Reason a request could not reuse the selected base. The snake_case names are metric labels.
#[derive(Clone, Copy, Debug, PartialEq, Eq, AsRefStr, Display, EnumString, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
#[non_exhaustive]
pub enum CheckpointIneligibility {
    /// The caller selected an inline checkpoint.
    SidecarsDisabled,
    /// The snapshot was not loaded as latest.
    HistoricalSnapshot,
    /// Row Tracking is not enabled or is suspended.
    RowTracking,
    /// The base lacks usable versioned collation fields. Full replay will sample an Add.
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
    /// A tail action lacks a usable defaultRowCommitVersion.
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
    /// Whether this call published a checkpoint.
    pub outcome: CheckpointOutcome,
    /// Updated snapshot on success, or the original snapshot if skipped or already checkpointed.
    pub snapshot: SnapshotRef,
    /// Reuse decision and work performed during this call.
    pub report: CheckpointReport,
}

/// Separates incurred work from the contents of a completed checkpoint.
#[derive(Debug, Default)]
pub struct CheckpointReport {
    /// Resolved output format. Absent if the target already had a checkpoint.
    pub format: Option<SelectedCheckpointType>,
    /// Whether the selected write path uses sidecars, even if the table has no file actions.
    pub(crate) uses_sidecars: bool,
    /// Why the incremental attempt fell back to full construction.
    pub fallback: Option<CheckpointIneligibility>,
    /// Selected tail rows before base replay, when processed separately.
    pub selected_tail_actions: Option<u64>,
    /// Input and reconciliation work.
    pub processing: CheckpointProcessingStats,
    /// Newly written bytes and sidecars, excluding inherited sidecars.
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
        } else if !self.uses_sidecars {
            CheckpointWriteMode::V2WithoutSidecars
        } else if stats.num_reused_sidecars > 0 {
            CheckpointWriteMode::V2ReusingEligibleSidecars
        } else {
            CheckpointWriteMode::V2WithSidecars
        })
    }
}
