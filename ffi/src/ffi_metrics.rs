//! FFI-safe representations of kernel [`MetricEvent`]s.
//!
//! [`MetricEvent`] is a `repr(C)` version of [`delta_kernel::metrics::MetricEvent`], to allow
//! engines to receive structured metrics across the FFI boundary. To enable metrics reporting call
//! [`crate::ffi_tracing::enable_metrics_reporting`].
//!
//! - Durations are reported as `u64`, either nanoseconds or milliseconds, indicated by an `ns` or
//!   `ms` suffix
//! - Operation ids are UUIDs in kernel (see [`MetricId`]). Here we report the raw 16 bytes of the
//!   UUID.

mod declarative_checkpoint_write;
pub use declarative_checkpoint_write::*;
mod scan_plan;
use delta_kernel::metrics as kernel;
pub use scan_plan::*;

use crate::{KernelStringSlice, OptionalValue, kernel_string_slice};

/// The 16 raw bytes of an operation's UUID, used to correlate events from the same operation.
#[repr(C)]
pub struct MetricId {
    pub bytes: [u8; 16],
}

impl From<kernel::MetricId> for MetricId {
    fn from(id: kernel::MetricId) -> Self {
        Self {
            bytes: id.as_bytes(),
        }
    }
}

/// Callback-scoped view of an event's metric context. Copy retained strings before returning.
/// Optional strings distinguish an absent value from a present empty string.
#[repr(C)]
pub struct MetricContext {
    /// Identifier of the Kernel operation that produced this event.
    pub operation_id: MetricId,
    /// Opaque identifier supplied by the caller, when set.
    pub correlation_id: OptionalValue<KernelStringSlice>,
    /// Delta table identifier from `Metadata.id`, when known.
    pub table_id: OptionalValue<KernelStringSlice>,
    /// Table-root URL, when known.
    pub table_path: OptionalValue<KernelStringSlice>,
}

impl From<&kernel::MetricContext> for MetricContext {
    fn from(ctx: &kernel::MetricContext) -> Self {
        Self {
            operation_id: ctx.operation_id.into(),
            correlation_id: optional_string_slice(ctx.correlation_id.as_deref()),
            table_id: optional_string_slice(ctx.table_id.as_deref()),
            table_path: optional_string_slice(ctx.table_path.as_deref()),
        }
    }
}

// we add cbindgen:prefix-with-name=true below otherwise we get name conflicts. For example
// CommitFailureReason::Error would become just `Error`, which conflicts with the type in
// error.rs. Not all variants cause conflicts, but since they refer to common kernel concepts we
// prefix all enums to avoid future issues.

/// Why a transaction commit did not succeed.
///
/// cbindgen:prefix-with-name=true
#[repr(C)]
pub enum CommitFailureReason {
    Conflict,
    RetryableIo,
    Error,
}

impl From<kernel::CommitFailureReason> for CommitFailureReason {
    fn from(r: kernel::CommitFailureReason) -> Self {
        match r {
            kernel::CommitFailureReason::Conflict => Self::Conflict,
            kernel::CommitFailureReason::RetryableIo => Self::RetryableIo,
            kernel::CommitFailureReason::Error => Self::Error,
        }
    }
}

/// The result of a successful [`delta_kernel::Snapshot::checkpoint`] call.
///
/// cbindgen:prefix-with-name=true
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub enum CheckpointWriteOutcome {
    /// The checkpoint was written and the API returned its updated snapshot.
    Written {
        /// Size and action counts from the successful write, including all-zero measurements.
        stats: CheckpointWriteStats,
    },
    /// The API returned that a checkpoint already exists at this version.
    AlreadyExists,
    /// An incremental-only request stopped without publishing a checkpoint.
    Skipped,
}

impl From<kernel::CheckpointWriteOutcome> for CheckpointWriteOutcome {
    fn from(outcome: kernel::CheckpointWriteOutcome) -> Self {
        match outcome {
            kernel::CheckpointWriteOutcome::Written { stats } => Self::Written {
                stats: stats.into(),
            },
            kernel::CheckpointWriteOutcome::AlreadyExists => Self::AlreadyExists,
            kernel::CheckpointWriteOutcome::Skipped(_) => Self::Skipped,
        }
    }
}

/// The checkpoint format and sidecar-writing path selected during the call.
///
/// cbindgen:prefix-with-name=true
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub enum CheckpointWriteMode {
    /// The call returned before selecting a checkpoint write mode.
    NotAttempted,
    /// V1 checkpoint without sidecars.
    V1,
    /// V2 checkpoint with file actions in the main checkpoint file.
    V2WithoutSidecars,
    /// V2 sidecar-writing path, which can produce zero sidecars if there are no file actions.
    V2WithSidecars,
}

impl From<kernel::CheckpointWriteMode> for CheckpointWriteMode {
    fn from(mode: kernel::CheckpointWriteMode) -> Self {
        match mode {
            kernel::CheckpointWriteMode::NotAttempted => Self::NotAttempted,
            kernel::CheckpointWriteMode::V1 => Self::V1,
            kernel::CheckpointWriteMode::V2WithoutSidecars => Self::V2WithoutSidecars,
            kernel::CheckpointWriteMode::V2WithSidecars => Self::V2WithSidecars,
            // The C API has no incremental entry point or reuse-specific metrics fields.
            kernel::CheckpointWriteMode::V2ReusingEligibleSidecars => Self::V2WithSidecars,
        }
    }
}

/// Outcome of a successful [`delta_kernel::Snapshot::write_checksum`] call.
///
/// cbindgen:prefix-with-name=true
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub enum ChecksumWriteOutcome {
    /// The CRC was written and the returned snapshot was constructed successfully.
    Written {
        /// Exact serialized UTF-8 byte count written by this call.
        bytes_written: u64,
    },
    /// The CRC already existed, including a concurrent writer winning the storage race.
    AlreadyExists,
}

impl From<kernel::ChecksumWriteOutcome> for ChecksumWriteOutcome {
    fn from(outcome: kernel::ChecksumWriteOutcome) -> Self {
        match outcome {
            kernel::ChecksumWriteOutcome::Written { bytes_written } => {
                Self::Written { bytes_written }
            }
            kernel::ChecksumWriteOutcome::AlreadyExists => Self::AlreadyExists,
        }
    }
}

/// CRC construction path selected during a [`delta_kernel::Snapshot::write_checksum`] call.
///
/// cbindgen:prefix-with-name=true
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub enum ChecksumWriteResolutionMode {
    /// Attempted construction from a checkpoint or version zero, replaying commits as needed.
    Full,
    /// Attempted to advance an older CRC by replaying newer commits.
    Incremental,
    /// Selected the in-memory CRC already at the snapshot version.
    Cached,
    /// Returned before selecting a CRC construction path.
    NotAttempted,
}

impl From<kernel::ChecksumWriteResolutionMode> for ChecksumWriteResolutionMode {
    fn from(mode: kernel::ChecksumWriteResolutionMode) -> Self {
        match mode {
            kernel::ChecksumWriteResolutionMode::Full => Self::Full,
            kernel::ChecksumWriteResolutionMode::Incremental => Self::Incremental,
            kernel::ChecksumWriteResolutionMode::Cached => Self::Cached,
            kernel::ChecksumWriteResolutionMode::NotAttempted => Self::NotAttempted,
        }
    }
}

/// Whether a table is path-based or catalog-managed.
///
/// cbindgen:prefix-with-name=true
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub enum TableType {
    PathBased,
    CatalogManaged,
}

impl From<kernel::TableType> for TableType {
    fn from(t: kernel::TableType) -> Self {
        match t {
            kernel::TableType::PathBased => Self::PathBased,
            kernel::TableType::CatalogManaged => Self::CatalogManaged,
        }
    }
}

/// How the snapshot was constructed.
///
/// cbindgen:prefix-with-name=true
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub enum SnapshotLoadType {
    Full = 0,
    Incremental = 1,
    /// Snapshot construction used complete caller-supplied state without engine log I/O.
    SnapshotHint = 2,
    Unknown = 3,
}

/// How the log segment and protocol/metadata state were loaded.
///
/// cbindgen:prefix-with-name=true
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub enum LogSegmentLoadType {
    Full,
    Incremental,
    Unknown,
}

impl From<kernel::LogSegmentLoadType> for LogSegmentLoadType {
    fn from(t: kernel::LogSegmentLoadType) -> Self {
        match t {
            kernel::LogSegmentLoadType::Full => Self::Full,
            kernel::LogSegmentLoadType::Incremental => Self::Incremental,
            _ => Self::Unknown,
        }
    }
}

impl From<kernel::SnapshotLoadType> for SnapshotLoadType {
    fn from(t: kernel::SnapshotLoadType) -> Self {
        match t {
            kernel::SnapshotLoadType::Full => Self::Full,
            kernel::SnapshotLoadType::Incremental => Self::Incremental,
            kernel::SnapshotLoadType::SnapshotHint => Self::SnapshotHint,
            _ => Self::Unknown,
        }
    }
}

/// A log segment was loaded.
#[repr(C)]
pub struct LogSegmentLoadSuccess {
    pub ctx: MetricContext,
    pub table_type: TableType,
    pub load_type: LogSegmentLoadType,
    pub duration_ns: u64,
    pub num_commit_files: u64,
    pub num_checkpoint_files: u64,
    pub num_compaction_files: u64,
    /// Whether the segment had a CRC file. When false, `crc_versions_behind` is 0 and meaningless.
    pub has_crc: bool,
    /// Versions the latest CRC file is behind the loaded version (0 when at the loaded version).
    /// Only meaningful when `has_crc` is true.
    pub crc_versions_behind: u64,
}

/// Listing the log segment failed.
#[repr(C)]
pub struct LogSegmentLoadFailure {
    pub ctx: MetricContext,
    pub table_type: TableType,
    pub load_type: LogSegmentLoadType,
    /// Elapsed wall-clock time before failure, in nanoseconds.
    pub duration_ns: u64,
}

/// How a snapshot load resolved Protocol and Metadata.
///
/// cbindgen:prefix-with-name=true
#[repr(C)]
pub enum ProtocolMetadataSource {
    CrcAtTarget,
    CrcAdvancedByReplay,
    CrcSeededPmOnlyReplay,
    FullReplay,
    Unknown,
}

impl From<kernel::ProtocolMetadataSource> for ProtocolMetadataSource {
    fn from(s: kernel::ProtocolMetadataSource) -> Self {
        match s {
            kernel::ProtocolMetadataSource::CrcAtTarget => Self::CrcAtTarget,
            kernel::ProtocolMetadataSource::CrcAdvancedByReplay => Self::CrcAdvancedByReplay,
            kernel::ProtocolMetadataSource::CrcSeededPmOnlyReplay => Self::CrcSeededPmOnlyReplay,
            kernel::ProtocolMetadataSource::FullReplay => Self::FullReplay,
            _ => Self::Unknown,
        }
    }
}

/// Protocol and metadata actions were read from the log.
#[repr(C)]
pub struct ProtocolMetadataLoadSuccess {
    pub ctx: MetricContext,
    pub table_type: TableType,
    pub load_type: LogSegmentLoadType,
    pub source: ProtocolMetadataSource,
    pub duration_ns: u64,
}

/// Reading protocol and metadata from the log failed.
#[repr(C)]
pub struct ProtocolMetadataLoadFailure {
    pub ctx: MetricContext,
    pub table_type: TableType,
    pub load_type: LogSegmentLoadType,
    /// Elapsed wall-clock time before failure, in nanoseconds.
    pub duration_ns: u64,
}

/// How the snapshot build used a conventional checkpoint hint.
///
/// cbindgen:prefix-with-name=true
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub enum CheckpointHintOutcome {
    NotEvaluated,
    UsedHint,
    UsedNewerCheckpoint,
    UsedDifferentCheckpoint,
    Recovered,
    RecoveryFailed,
    Unknown,
}

impl From<kernel::CheckpointHintOutcome> for CheckpointHintOutcome {
    fn from(outcome: kernel::CheckpointHintOutcome) -> Self {
        match outcome {
            kernel::CheckpointHintOutcome::NotEvaluated => Self::NotEvaluated,
            kernel::CheckpointHintOutcome::UsedHint => Self::UsedHint,
            kernel::CheckpointHintOutcome::UsedNewerCheckpoint => Self::UsedNewerCheckpoint,
            kernel::CheckpointHintOutcome::UsedDifferentCheckpoint => Self::UsedDifferentCheckpoint,
            kernel::CheckpointHintOutcome::Recovered => Self::Recovered,
            kernel::CheckpointHintOutcome::RecoveryFailed => Self::RecoveryFailed,
            _ => Self::Unknown,
        }
    }
}

/// A snapshot was built successfully.
#[repr(C)]
pub struct SnapshotBuildSuccess {
    pub ctx: MetricContext,
    pub table_type: TableType,
    pub load_type: SnapshotLoadType,
    pub version: u64,
    pub duration_ns: u64,
    /// Outcome of checkpoint hint discovery for this build.
    pub checkpoint_hint_outcome: CheckpointHintOutcome,
}

/// Building a snapshot failed.
#[repr(C)]
pub struct SnapshotBuildFailure {
    pub ctx: MetricContext,
    pub table_type: TableType,
    pub load_type: SnapshotLoadType,
    /// Elapsed wall-clock time before failure, in nanoseconds.
    pub duration_ns: u64,
    /// Outcome of checkpoint hint discovery for this build.
    pub checkpoint_hint_outcome: CheckpointHintOutcome,
}

/// A transaction was committed successfully. `operation` is a slice into engine-supplied data
/// that is only valid for the callback; an empty slice means the operation was unset.
#[repr(C)]
pub struct TransactionCommitSuccess {
    pub ctx: MetricContext,
    pub table_type: TableType,
    pub commit_version: u64,
    pub num_add_files: u64,
    pub num_remove_files: u64,
    pub num_dv_updates: u64,
    pub add_files_bytes: u64,
    pub remove_files_bytes: u64,
    pub is_blind_append: bool,
    pub data_change: bool,
    pub operation: KernelStringSlice,
    pub prepare_duration_ns: u64,
    pub committer_duration_ns: u64,
    pub total_duration_ns: u64,
}

/// A transaction commit did not succeed; `reason` distinguishes conflict, retryable IO, and
/// terminal errors.
#[repr(C)]
pub struct TransactionCommitFailure {
    pub ctx: MetricContext,
    pub table_type: TableType,
    pub reason: CommitFailureReason,
}

/// A [`delta_kernel::Snapshot::checkpoint`] call returned successfully.
///
/// Written checkpoints report completed processing and output. An early AlreadyExists reports zero
/// processing and output values; later AlreadyExists returns retain the work performed.
#[repr(C)]
pub struct CheckpointWriteSuccess {
    pub ctx: MetricContext,
    /// Snapshot version being checkpointed.
    pub version: u64,
    /// Whether the call wrote a checkpoint or found one already present.
    pub outcome: CheckpointWriteOutcome,
    /// Selected checkpoint write mode.
    pub mode: CheckpointWriteMode,
    /// API entry through checkpoint data completion, or an earlier return, in nanoseconds.
    /// Excludes `_last_checkpoint` publication and returned snapshot construction.
    pub duration_ns: u64,
    /// Work performed while producing checkpoint batches, including on an AlreadyExists return.
    pub processing_stats: CheckpointProcessingStats,
    /// Output work performed, including on an AlreadyExists return after writing starts.
    pub output_stats: CheckpointOutputStats,
}

/// A [`delta_kernel::Snapshot::checkpoint`] call returned an error, including after data writes.
///
/// Processing and output metrics retain work performed before the error. Preflight failures report
/// zero values. Hint publication or snapshot construction failures retain completed measurements.
#[repr(C)]
pub struct CheckpointWriteFailure {
    pub ctx: MetricContext,
    /// Snapshot version being checkpointed.
    pub version: u64,
    /// Selected write mode, preserved when the call fails.
    pub mode: CheckpointWriteMode,
    /// API entry through checkpoint data completion, or an earlier error, in nanoseconds.
    /// Excludes `_last_checkpoint` publication and returned snapshot construction.
    pub duration_ns: u64,
    /// Work performed before the error.
    pub processing_stats: CheckpointProcessingStats,
    /// Output work performed before the error, including successful writes before verification
    /// fails.
    pub output_stats: CheckpointOutputStats,
}

/// Checkpoint processing times and input action counts. Timings measure elapsed time, including
/// waits, and exclude pulls from preceding stages. They cover only the instrumented pipeline.
/// Action counts include discarded actions and partial work on errors. See
/// [`delta_kernel::metrics::CheckpointProcessingStats`] for the timing and counting boundaries.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[repr(C)]
pub struct CheckpointProcessingStats {
    /// Time setting up and consuming original commit input, in nanoseconds.
    /// Includes reads, decoding, waits, and final or failing iterator calls.
    pub log_tail_input_duration_ns: u64,
    /// Time setting up and consuming the previous checkpoint and its sidecars, in nanoseconds.
    /// Includes schema/footer reads, sidecar-reference extraction, decoding, waits, and final
    /// or failing iterator calls, including for JSON main checkpoints.
    pub checkpoint_input_duration_ns: u64,
    /// Time checking reuse eligibility, reconciling actions and building selection vectors,
    /// in nanoseconds.
    pub reconciliation_duration_ns: u64,
    /// Time evaluating statistics and partition-value transforms for checkpoint output,
    /// in nanoseconds. Reuses or converts existing statistics.
    pub stats_transform_duration_ns: u64,
    /// Time applying selection vectors to transformed batches, in nanoseconds.
    /// With sidecars, also includes projecting and filtering file and non-file actions into
    /// separate batches, and buffering non-file batches for the main checkpoint.
    pub output_preparation_duration_ns: u64,
    /// Input Delta log actions from original commit files after the previous checkpoint,
    /// or from version zero when there is no previous checkpoint.
    pub num_actions_from_log_tail: u64,
    /// Input Delta log action rows received from the previous checkpoint and its sidecars.
    /// Includes rows reread on fallback. Zero when there is no previous checkpoint.
    pub num_actions_from_checkpoint: u64,
}

impl From<kernel::CheckpointProcessingStats> for CheckpointProcessingStats {
    fn from(stats: kernel::CheckpointProcessingStats) -> Self {
        Self {
            log_tail_input_duration_ns: duration_ns(stats.log_tail_input_duration),
            checkpoint_input_duration_ns: duration_ns(stats.checkpoint_input_duration),
            reconciliation_duration_ns: duration_ns(stats.reconciliation_duration),
            stats_transform_duration_ns: duration_ns(stats.stats_transform_duration),
            output_preparation_duration_ns: duration_ns(stats.output_preparation_duration),
            num_actions_from_log_tail: stats.num_actions_from_log_tail,
            num_actions_from_checkpoint: stats.num_actions_from_checkpoint,
        }
    }
}

/// Output work retained on failures and AlreadyExists returns. Byte and sidecar counts include
/// successful Parquet calls even if verification fails; they exclude bytes from failing calls.
/// See [`delta_kernel::metrics::CheckpointOutputStats`] for the accounting boundaries.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[repr(C)]
pub struct CheckpointOutputStats {
    /// Parquet writer time excluding input iterator pulls, in nanoseconds. Includes failing calls.
    pub parquet_write_duration_ns: u64,
    /// Time querying metadata and verifying written file sizes, in nanoseconds. Includes failures.
    pub verification_duration_ns: u64,
    /// Sizes returned by successful writes of the main checkpoint and new sidecars.
    pub bytes_written: u64,
    /// Sidecars whose Parquet writes returned successfully.
    pub num_sidecars_written: u64,
}

impl From<kernel::CheckpointOutputStats> for CheckpointOutputStats {
    fn from(stats: kernel::CheckpointOutputStats) -> Self {
        Self {
            parquet_write_duration_ns: duration_ns(stats.parquet_write_duration),
            verification_duration_ns: duration_ns(stats.verification_duration),
            bytes_written: stats.bytes_written,
            num_sidecars_written: stats.num_sidecars_written,
        }
    }
}

/// Contents of a completed checkpoint, including referenced sidecars.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[repr(C)]
pub struct CheckpointWriteStats {
    /// Main checkpoint size plus every referenced sidecar's size, excluding `_last_checkpoint`.
    pub size_in_bytes: u64,
    /// Active Add actions across the completed checkpoint.
    pub num_add_files: u64,
    /// Retained Remove actions across the completed checkpoint.
    pub num_remove_files: u64,
    /// Action rows across the main checkpoint and referenced sidecars, including sidecar
    /// references.
    pub num_actions: u64,
    /// Total sidecars referenced by the completed checkpoint.
    pub num_sidecars: u64,
}

impl From<kernel::CheckpointWriteStats> for CheckpointWriteStats {
    fn from(stats: kernel::CheckpointWriteStats) -> Self {
        Self {
            size_in_bytes: stats.size_in_bytes,
            num_add_files: stats.num_add_files,
            num_remove_files: stats.num_remove_files,
            num_actions: stats.num_actions,
            num_sidecars: stats.num_sidecars,
        }
    }
}

/// Identity of a failed domain metadata or set-transaction load.
#[repr(C)]
pub struct ReadFailure {
    pub ctx: MetricContext,
}

/// A domain metadata load completed.
#[repr(C)]
pub struct DomainMetadataLoadSuccess {
    pub ctx: MetricContext,
    pub from_cache: bool,
    pub num_domains_returned: u64,
    pub duration_ns: u64,
}

/// A `SetTransaction` (app id) load completed.
#[repr(C)]
pub struct SetTransactionLoadSuccess {
    pub ctx: MetricContext,
    pub from_cache: bool,
    pub found: bool,
    pub duration_ns: u64,
}

/// A CRC file was read and parsed successfully.
#[repr(C)]
pub struct CrcReadSuccess {
    pub ctx: MetricContext,
    pub bytes_read: u64,
    pub duration_ns: u64,
}

/// Why a CRC file could not be read or parsed.
///
/// cbindgen:prefix-with-name=true
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub enum CrcReadFailureReason {
    /// The read failed with FileNotFoundError.
    NotFound,
    /// The file was empty.
    Empty,
    /// The CRC contents could not be parsed or validated.
    Parsing,
    /// The read failed for another reason.
    Error,
    /// The read was cancelled.
    Cancelled,
}

impl From<kernel::CrcReadFailureReason> for CrcReadFailureReason {
    fn from(reason: kernel::CrcReadFailureReason) -> Self {
        match reason {
            kernel::CrcReadFailureReason::NotFound => Self::NotFound,
            kernel::CrcReadFailureReason::Empty => Self::Empty,
            kernel::CrcReadFailureReason::Parsing => Self::Parsing,
            kernel::CrcReadFailureReason::Cancelled => Self::Cancelled,
            _ => Self::Error,
        }
    }
}

/// A CRC file read or parse failed. Non-cancellation failures allow log replay.
#[repr(C)]
pub struct CrcReadFailure {
    pub ctx: MetricContext,
    /// Why the CRC could not be used.
    pub reason: CrcReadFailureReason,
}

/// A [`delta_kernel::Snapshot::write_checksum`] call succeeded.
#[repr(C)]
pub struct ChecksumWriteSuccess {
    pub ctx: MetricContext,
    /// Whether this call wrote a new CRC or the CRC already existed.
    pub outcome: ChecksumWriteOutcome,
    /// CRC construction path selected during this call.
    pub resolution_mode: ChecksumWriteResolutionMode,
    /// Wall-clock time from API entry to return.
    pub duration_ns: u64,
}

/// A [`delta_kernel::Snapshot::write_checksum`] call failed.
///
/// Storage may already contain the CRC if constructing the returned snapshot failed.
#[repr(C)]
pub struct ChecksumWriteFailure {
    pub ctx: MetricContext,
    /// CRC construction path selected before the error.
    pub resolution_mode: ChecksumWriteResolutionMode,
    /// Wall-clock time from API entry to return.
    pub duration_ns: u64,
}

/// Result of reading and validating a `_last_checkpoint` hint.
///
/// See [`kernel::LastCheckpointReadOutcome`] for return and fallback semantics.
///
/// cbindgen:prefix-with-name=true
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub enum LastCheckpointReadOutcome {
    /// The hint was parsed and retained.
    Success,
    /// Storage reported that the hint file was absent.
    ///
    /// When the file iterator reports the missing hint, Kernel lists the log to find checkpoints
    /// and commits. If the storage call itself returns the error, it propagates instead.
    NotFound,
    /// The hint was empty, malformed, or discarded by hint validation.
    Invalid,
    /// The attempt returned another error, including cancellation.
    Error,
    /// The outcome was not recorded or its metric label was unrecognized.
    Unknown,
}

impl From<kernel::LastCheckpointReadOutcome> for LastCheckpointReadOutcome {
    fn from(outcome: kernel::LastCheckpointReadOutcome) -> Self {
        match outcome {
            kernel::LastCheckpointReadOutcome::Success => Self::Success,
            kernel::LastCheckpointReadOutcome::NotFound => Self::NotFound,
            kernel::LastCheckpointReadOutcome::Invalid => Self::Invalid,
            kernel::LastCheckpointReadOutcome::Error => Self::Error,
            kernel::LastCheckpointReadOutcome::Unknown => Self::Unknown,
        }
    }
}

/// A `_last_checkpoint` read attempt completed.
#[repr(C)]
pub struct LastCheckpointReadCompleted {
    pub ctx: MetricContext,
    /// Result of reading and validating the hint.
    pub outcome: LastCheckpointReadOutcome,
    /// Wall-clock time from entry through return, including parsing and validation, in
    /// nanoseconds.
    pub duration_ns: u64,
}

/// Final result of one `Snapshot::publish` call.
///
/// cbindgen:prefix-with-name=true
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub enum PublishOutcome {
    /// Publication or the returned snapshot's commit-reference update succeeded.
    Success,
    /// The original snapshot was returned without submitting commits or changing references.
    NoOp,
    /// The API returned an error; publication may have partially or fully succeeded.
    Fail,
}

impl From<kernel::PublishOutcome> for PublishOutcome {
    fn from(outcome: kernel::PublishOutcome) -> Self {
        match outcome {
            kernel::PublishOutcome::Success => Self::Success,
            kernel::PublishOutcome::NoOp => Self::NoOp,
            kernel::PublishOutcome::Fail => Self::Fail,
        }
    }
}

/// Result of an entered publish phase, independently of the final API result.
///
/// cbindgen:prefix-with-name=true
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub enum PublishPhaseOutcome {
    /// This phase returned successfully, even if a later phase failed.
    Success,
    /// This phase returned an error.
    Fail,
}

impl From<kernel::PublishPhaseOutcome> for PublishPhaseOutcome {
    fn from(outcome: kernel::PublishPhaseOutcome) -> Self {
        match outcome {
            kernel::PublishPhaseOutcome::Success => Self::Success,
            kernel::PublishPhaseOutcome::Fail => Self::Fail,
        }
    }
}

/// Timing and result of an entered publish phase, retained through later failures.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub struct PublishPhaseMetrics {
    /// Wall-clock time in nanoseconds, saturated at `u64::MAX`.
    pub duration_ns: u64,
    /// This phase's result, independently of the final API result.
    pub outcome: PublishPhaseOutcome,
}

impl From<kernel::PublishPhaseMetrics> for PublishPhaseMetrics {
    fn from(phase: kernel::PublishPhaseMetrics) -> Self {
        Self {
            duration_ns: duration_ns(phase.duration),
            outcome: phase.outcome.into(),
        }
    }
}

/// One `Snapshot::publish` call completed, including errors and no-ops.
/// See [`kernel::PublishCompleted`] for count and timing contracts.
#[repr(C)]
pub struct PublishCompleted {
    /// Borrowed context, valid only during the metrics callback.
    pub ctx: MetricContext,
    /// Table type from the input snapshot's configuration.
    pub table_type: TableType,
    /// Final API result.
    pub outcome: PublishOutcome,
    /// Nanoseconds from first entry into the publish span until the span closes.
    pub duration_ns: u64,
    /// Time inside the committer, absent if it was skipped.
    pub committer_phase_metrics: OptionalValue<PublishPhaseMetrics>,
    /// Reference update and returned snapshot construction, absent if skipped.
    pub snapshot_reference_update_phase_metrics: OptionalValue<PublishPhaseMetrics>,
    /// Requested batch size, including resubmissions; zero when the committer was skipped.
    pub num_commits_submitted: u64,
    /// Actual reference-update HEAD attempts, including failures and excluding metadata reuse.
    pub num_metadata_lookups: u64,
}

/// A `JsonHandler::read_json_files` call completed.
#[repr(C)]
pub struct JsonReadCompleted {
    pub ctx: MetricContext,
    pub num_files: u64,
    pub bytes_read: u64,
}

/// A `ParquetHandler::read_parquet_files` call completed.
#[repr(C)]
pub struct ParquetReadCompleted {
    pub ctx: MetricContext,
    pub num_files: u64,
    pub bytes_read: u64,
}

/// A JSON handler write returned success or an error.
#[repr(C)]
pub struct JsonWriteCompleted {
    pub ctx: MetricContext,
    pub duration_ns: u64,
    /// File size on success, including Some(0) for an empty file. None means the write failed.
    pub bytes_written: OptionalValue<u64>,
}

/// A Parquet handler write returned success or an error.
#[repr(C)]
pub struct ParquetWriteCompleted {
    pub ctx: MetricContext,
    pub duration_ns: u64,
    /// File size on success, including Some(0) for an empty file. None means the write failed.
    pub bytes_written: OptionalValue<u64>,
}

/// A scan metadata operation completed. See [`delta_kernel::metrics::ScanMetadataCompleted`] for
/// field semantics.
#[repr(C)]
pub struct ScanMetadataCompleted {
    pub ctx: MetricContext,
    pub table_type: TableType,
    pub duration_ns: u64,
    pub num_add_files_seen: u64,
    pub num_add_files_seen_from_delta_files: u64,
    pub num_selected_add_files: u64,
    pub selected_add_files_bytes: u64,
    pub num_remove_files_seen_from_delta_files: u64,
    pub num_non_file_actions: u64,
    pub num_predicate_filtered: u64,
    pub peak_hash_set_size: u64,
    pub dedup_visitor_time_ns: u64,
    pub action_transform_time_ns: u64,
    pub predicate_eval_time_ns: u64,
}

/// A storage list operation completed.
#[repr(C)]
pub struct StorageListCompleted {
    pub ctx: MetricContext,
    pub duration_ns: u64,
    pub num_files: u64,
}

/// A storage read operation completed.
#[repr(C)]
pub struct StorageReadCompleted {
    pub ctx: MetricContext,
    pub duration_ns: u64,
    pub num_files: u64,
    pub bytes_read: u64,
}

/// A storage copy or rename operation completed.
#[repr(C)]
pub struct StorageCopyCompleted {
    pub ctx: MetricContext,
    pub duration_ns: u64,
}

/// A storage metadata lookup completed. `success` records whether the handler returned `Ok`.
#[repr(C)]
pub struct StorageHeadCompleted {
    pub ctx: MetricContext,
    pub duration_ns: u64,
    pub success: bool,
}

/// A storage put completed. `success` records whether the handler returned `Ok`.
#[repr(C)]
pub struct StoragePutCompleted {
    pub ctx: MetricContext,
    pub duration_ns: u64,
    pub success: bool,
    /// Bytes submitted to the handler, including on failure.
    pub payload_bytes: u64,
}

/// A storage delete completed. `success` records whether the handler returned `Ok`.
#[repr(C)]
pub struct StorageDeleteCompleted {
    pub ctx: MetricContext,
    pub duration_ns: u64,
    pub success: bool,
}

/// C version of [`delta_kernel::metrics::MetricEvent`]. Passed by value to a callback registered
/// via [`crate::ffi_tracing::enable_metrics_reporting`].
///
/// cbindgen:prefix-with-name=true
#[repr(C)]
pub enum MetricEvent {
    LogSegmentLoadSuccess(LogSegmentLoadSuccess),
    LogSegmentLoadFailure(LogSegmentLoadFailure),
    ProtocolMetadataLoadSuccess(ProtocolMetadataLoadSuccess),
    ProtocolMetadataLoadFailure(ProtocolMetadataLoadFailure),
    SnapshotBuildSuccess(SnapshotBuildSuccess),
    SnapshotBuildFailure(SnapshotBuildFailure),
    TransactionCommitSuccess(TransactionCommitSuccess),
    TransactionCommitFailure(TransactionCommitFailure),
    DomainMetadataLoadSuccess(DomainMetadataLoadSuccess),
    DomainMetadataLoadFailure(ReadFailure),
    SetTransactionLoadSuccess(SetTransactionLoadSuccess),
    SetTransactionLoadFailure(ReadFailure),
    CrcReadSuccess(CrcReadSuccess),
    CrcReadFailure(CrcReadFailure),
    JsonReadCompleted(JsonReadCompleted),
    ParquetReadCompleted(ParquetReadCompleted),
    ScanMetadataCompleted(ScanMetadataCompleted),
    StorageListCompleted(StorageListCompleted),
    StorageReadCompleted(StorageReadCompleted),
    StorageCopyCompleted(StorageCopyCompleted),
    CheckpointWriteSuccess(CheckpointWriteSuccess),
    CheckpointWriteFailure(CheckpointWriteFailure),
    ChecksumWriteSuccess(ChecksumWriteSuccess),
    ChecksumWriteFailure(ChecksumWriteFailure),
    LastCheckpointReadCompleted(LastCheckpointReadCompleted),
    /// Scan-plan report with callback-scoped borrowed fields.
    ScanPlanGenerationCompleted(ScanPlanReport),
    /// Terminal report with callback-scoped borrowed fields for every outcome.
    DeclarativeCheckpointWriteCompleted(DeclarativeCheckpointWriteReport),
    /// Completion of a publish API invocation, including no-ops and errors.
    PublishCompleted(PublishCompleted),
    /// A storage metadata lookup returned success or an error.
    StorageHeadCompleted(StorageHeadCompleted),
    /// A storage write returned success or an error.
    StoragePutCompleted(StoragePutCompleted),
    /// A storage deletion returned success or an error.
    StorageDeleteCompleted(StorageDeleteCompleted),
    JsonWriteCompleted(JsonWriteCompleted),
    ParquetWriteCompleted(ParquetWriteCompleted),
}

fn duration_ns(duration: std::time::Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

/// Borrow an optional string for the lifetime of its source kernel event.
fn optional_string_slice(value: Option<&str>) -> OptionalValue<KernelStringSlice> {
    value.map(|value| kernel_string_slice!(value)).into()
}

impl MetricEvent {
    /// Build an FFI event from a kernel event. Note that this event is only valid as long as the
    /// passed argument is still alive, since we might make `KernelStringSlices` out of some
    /// fields.
    /// Compound completion reports need temporary backing storage via `with_ffi_event`.
    pub(crate) fn from_kernel(event: &kernel::MetricEvent) -> Option<Self> {
        use kernel::MetricEvent as K;
        Some(match event {
            K::ScanPlanGenerationCompleted(_) | K::DeclarativeCheckpointWriteCompleted(_) => {
                return None;
            }
            K::LogSegmentLoadSuccess(kernel::LogSegmentLoadSuccess {
                ctx,
                table_type,
                load_type,
                num_commit_files,
                num_checkpoint_files,
                num_compaction_files,
                crc_versions_behind,
                duration,
            }) => Self::LogSegmentLoadSuccess(LogSegmentLoadSuccess {
                ctx: ctx.into(),
                table_type: (*table_type).into(),
                load_type: (*load_type).into(),
                duration_ns: duration_ns(*duration),
                num_commit_files: *num_commit_files,
                num_checkpoint_files: *num_checkpoint_files,
                num_compaction_files: *num_compaction_files,
                // C has no Option: `has_crc` gates `crc_versions_behind` (0 when absent).
                has_crc: crc_versions_behind.is_some(),
                crc_versions_behind: crc_versions_behind.unwrap_or(0),
            }),
            K::LogSegmentLoadFailure(kernel::LogSegmentLoadFailure {
                ctx,
                table_type,
                load_type,
                duration,
            }) => Self::LogSegmentLoadFailure(LogSegmentLoadFailure {
                ctx: ctx.into(),
                table_type: (*table_type).into(),
                load_type: (*load_type).into(),
                duration_ns: duration_ns(*duration),
            }),
            K::ProtocolMetadataLoadSuccess(kernel::ProtocolMetadataLoadSuccess {
                ctx,
                table_type,
                load_type,
                source,
                duration,
            }) => Self::ProtocolMetadataLoadSuccess(ProtocolMetadataLoadSuccess {
                ctx: ctx.into(),
                table_type: (*table_type).into(),
                load_type: (*load_type).into(),
                source: (*source).into(),
                duration_ns: duration_ns(*duration),
            }),
            K::ProtocolMetadataLoadFailure(kernel::ProtocolMetadataLoadFailure {
                ctx,
                table_type,
                load_type,
                duration,
            }) => Self::ProtocolMetadataLoadFailure(ProtocolMetadataLoadFailure {
                ctx: ctx.into(),
                table_type: (*table_type).into(),
                load_type: (*load_type).into(),
                duration_ns: duration_ns(*duration),
            }),
            K::SnapshotBuildSuccess(kernel::SnapshotBuildSuccess {
                ctx,
                table_type,
                load_type,
                version,
                duration,
                checkpoint_hint_outcome,
            }) => Self::SnapshotBuildSuccess(SnapshotBuildSuccess {
                ctx: ctx.into(),
                table_type: (*table_type).into(),
                load_type: (*load_type).into(),
                version: *version,
                duration_ns: duration_ns(*duration),
                checkpoint_hint_outcome: (*checkpoint_hint_outcome).into(),
            }),
            K::SnapshotBuildFailure(kernel::SnapshotBuildFailure {
                ctx,
                table_type,
                load_type,
                duration,
                checkpoint_hint_outcome,
            }) => Self::SnapshotBuildFailure(SnapshotBuildFailure {
                ctx: ctx.into(),
                table_type: (*table_type).into(),
                load_type: (*load_type).into(),
                duration_ns: duration_ns(*duration),
                checkpoint_hint_outcome: (*checkpoint_hint_outcome).into(),
            }),
            K::TransactionCommitSuccess(kernel::TransactionCommitSuccess {
                ctx,
                table_type,
                commit_version,
                num_add_files,
                num_remove_files,
                num_dv_updates,
                add_files_bytes,
                remove_files_bytes,
                is_blind_append,
                data_change,
                operation,
                prepare_duration,
                committer_duration,
                total_duration,
            }) => {
                let operation = match operation.as_ref() {
                    Some(o) => kernel_string_slice!(o),
                    None => KernelStringSlice::empty(),
                };
                Self::TransactionCommitSuccess(TransactionCommitSuccess {
                    ctx: ctx.into(),
                    table_type: (*table_type).into(),
                    commit_version: *commit_version,
                    num_add_files: *num_add_files,
                    num_remove_files: *num_remove_files,
                    num_dv_updates: *num_dv_updates,
                    add_files_bytes: *add_files_bytes,
                    remove_files_bytes: *remove_files_bytes,
                    is_blind_append: *is_blind_append,
                    data_change: *data_change,
                    operation,
                    prepare_duration_ns: duration_ns(*prepare_duration),
                    committer_duration_ns: duration_ns(*committer_duration),
                    total_duration_ns: duration_ns(*total_duration),
                })
            }
            K::TransactionCommitFailure(kernel::TransactionCommitFailure {
                ctx,
                table_type,
                reason,
            }) => Self::TransactionCommitFailure(TransactionCommitFailure {
                ctx: ctx.into(),
                table_type: (*table_type).into(),
                reason: (*reason).into(),
            }),
            K::DomainMetadataLoadSuccess(kernel::DomainMetadataLoadSuccess {
                ctx,
                from_cache,
                num_domains_returned,
                duration,
            }) => Self::DomainMetadataLoadSuccess(DomainMetadataLoadSuccess {
                ctx: ctx.into(),
                from_cache: *from_cache,
                num_domains_returned: *num_domains_returned,
                duration_ns: duration_ns(*duration),
            }),
            K::DomainMetadataLoadFailure { ctx } => {
                Self::DomainMetadataLoadFailure(ReadFailure { ctx: ctx.into() })
            }
            K::SetTransactionLoadSuccess(kernel::SetTransactionLoadSuccess {
                ctx,
                from_cache,
                found,
                duration,
            }) => Self::SetTransactionLoadSuccess(SetTransactionLoadSuccess {
                ctx: ctx.into(),
                from_cache: *from_cache,
                found: *found,
                duration_ns: duration_ns(*duration),
            }),
            K::SetTransactionLoadFailure { ctx } => {
                Self::SetTransactionLoadFailure(ReadFailure { ctx: ctx.into() })
            }
            K::CrcReadSuccess(kernel::CrcReadSuccess {
                ctx,
                bytes_read,
                duration,
            }) => Self::CrcReadSuccess(CrcReadSuccess {
                ctx: ctx.into(),
                bytes_read: *bytes_read,
                duration_ns: duration_ns(*duration),
            }),
            K::CrcReadFailure(kernel::CrcReadFailure { ctx, reason }) => {
                Self::CrcReadFailure(CrcReadFailure {
                    ctx: ctx.into(),
                    reason: (*reason).into(),
                })
            }
            K::LastCheckpointReadCompleted(kernel::LastCheckpointReadCompleted {
                ctx,
                outcome,
                duration,
            }) => Self::LastCheckpointReadCompleted(LastCheckpointReadCompleted {
                ctx: ctx.into(),
                outcome: (*outcome).into(),
                duration_ns: duration_ns(*duration),
            }),
            K::PublishCompleted(kernel::PublishCompleted {
                ctx,
                table_type,
                outcome,
                duration,
                committer_phase_metrics,
                snapshot_reference_update_phase_metrics,
                num_commits_submitted,
                num_metadata_lookups,
            }) => Self::PublishCompleted(PublishCompleted {
                ctx: ctx.into(),
                table_type: (*table_type).into(),
                outcome: (*outcome).into(),
                duration_ns: duration_ns(*duration),
                committer_phase_metrics: committer_phase_metrics.map(Into::into).into(),
                snapshot_reference_update_phase_metrics: snapshot_reference_update_phase_metrics
                    .map(Into::into)
                    .into(),
                num_commits_submitted: *num_commits_submitted,
                num_metadata_lookups: *num_metadata_lookups,
            }),
            K::ChecksumWriteSuccess(kernel::ChecksumWriteSuccess {
                ctx,
                outcome,
                resolution_mode,
                duration,
            }) => Self::ChecksumWriteSuccess(ChecksumWriteSuccess {
                ctx: ctx.into(),
                outcome: (*outcome).into(),
                resolution_mode: (*resolution_mode).into(),
                duration_ns: duration_ns(*duration),
            }),
            K::ChecksumWriteFailure(kernel::ChecksumWriteFailure {
                ctx,
                resolution_mode,
                duration,
            }) => Self::ChecksumWriteFailure(ChecksumWriteFailure {
                ctx: ctx.into(),
                resolution_mode: (*resolution_mode).into(),
                duration_ns: duration_ns(*duration),
            }),
            K::JsonWriteCompleted(kernel::JsonWriteCompleted {
                ctx,
                duration,
                bytes_written,
            }) => Self::JsonWriteCompleted(JsonWriteCompleted {
                ctx: ctx.into(),
                duration_ns: duration_ns(*duration),
                bytes_written: (*bytes_written).into(),
            }),
            K::ParquetWriteCompleted(kernel::ParquetWriteCompleted {
                ctx,
                duration,
                bytes_written,
            }) => Self::ParquetWriteCompleted(ParquetWriteCompleted {
                ctx: ctx.into(),
                duration_ns: duration_ns(*duration),
                bytes_written: (*bytes_written).into(),
            }),
            K::JsonReadCompleted(kernel::JsonReadCompleted {
                ctx,
                num_files,
                bytes_read,
            }) => Self::JsonReadCompleted(JsonReadCompleted {
                ctx: ctx.into(),
                num_files: *num_files,
                bytes_read: *bytes_read,
            }),
            K::ParquetReadCompleted(kernel::ParquetReadCompleted {
                ctx,
                num_files,
                bytes_read,
            }) => Self::ParquetReadCompleted(ParquetReadCompleted {
                ctx: ctx.into(),
                num_files: *num_files,
                bytes_read: *bytes_read,
            }),
            K::ScanMetadataCompleted(kernel::ScanMetadataCompleted {
                ctx,
                table_type,
                duration,
                num_add_files_seen,
                num_add_files_seen_from_delta_files,
                num_selected_add_files,
                selected_add_files_bytes,
                num_remove_files_seen_from_delta_files,
                num_non_file_actions,
                num_predicate_filtered,
                peak_hash_set_size,
                dedup_visitor_time,
                action_transform_time,
                predicate_eval_time,
            }) => Self::ScanMetadataCompleted(ScanMetadataCompleted {
                ctx: ctx.into(),
                table_type: (*table_type).into(),
                duration_ns: duration_ns(*duration),
                num_add_files_seen: *num_add_files_seen,
                num_add_files_seen_from_delta_files: *num_add_files_seen_from_delta_files,
                num_selected_add_files: *num_selected_add_files,
                selected_add_files_bytes: *selected_add_files_bytes,
                num_remove_files_seen_from_delta_files: *num_remove_files_seen_from_delta_files,
                num_non_file_actions: *num_non_file_actions,
                num_predicate_filtered: *num_predicate_filtered,
                peak_hash_set_size: *peak_hash_set_size as u64, // note usize -> u64 cast
                dedup_visitor_time_ns: duration_ns(*dedup_visitor_time),
                action_transform_time_ns: duration_ns(*action_transform_time),
                predicate_eval_time_ns: duration_ns(*predicate_eval_time),
            }),
            K::StorageListCompleted(kernel::StorageListCompleted {
                ctx,
                duration,
                num_files,
            }) => Self::StorageListCompleted(StorageListCompleted {
                ctx: ctx.into(),
                duration_ns: duration_ns(*duration),
                num_files: *num_files,
            }),
            K::StorageReadCompleted(kernel::StorageReadCompleted {
                ctx,
                duration,
                num_files,
                bytes_read,
            }) => Self::StorageReadCompleted(StorageReadCompleted {
                ctx: ctx.into(),
                duration_ns: duration_ns(*duration),
                num_files: *num_files,
                bytes_read: *bytes_read,
            }),
            K::StorageCopyCompleted(kernel::StorageCopyCompleted { ctx, duration }) => {
                Self::StorageCopyCompleted(StorageCopyCompleted {
                    ctx: ctx.into(),
                    duration_ns: duration_ns(*duration),
                })
            }
            K::StorageHeadCompleted(kernel::StorageHeadCompleted {
                ctx,
                duration,
                success,
            }) => Self::StorageHeadCompleted(StorageHeadCompleted {
                ctx: ctx.into(),
                duration_ns: duration_ns(*duration),
                success: *success,
            }),
            K::StoragePutCompleted(kernel::StoragePutCompleted {
                ctx,
                duration,
                success,
                payload_bytes,
            }) => Self::StoragePutCompleted(StoragePutCompleted {
                ctx: ctx.into(),
                duration_ns: duration_ns(*duration),
                success: *success,
                payload_bytes: *payload_bytes,
            }),
            K::StorageDeleteCompleted(kernel::StorageDeleteCompleted {
                ctx,
                duration,
                success,
            }) => Self::StorageDeleteCompleted(StorageDeleteCompleted {
                ctx: ctx.into(),
                duration_ns: duration_ns(*duration),
                success: *success,
            }),
            K::CheckpointWriteSuccess(kernel::CheckpointWriteSuccess {
                ctx,
                version,
                outcome,
                mode,
                duration,
                processing_stats,
                output_stats,
                // The C checkpoint API only supports full writes. Keep its event layout stable
                // when another workspace crate enables incremental checkpointing.
                ..
            }) => Self::CheckpointWriteSuccess(CheckpointWriteSuccess {
                ctx: ctx.into(),
                version: *version,
                outcome: (*outcome).into(),
                mode: (*mode).into(),
                duration_ns: duration_ns(*duration),
                processing_stats: (*processing_stats).into(),
                output_stats: (*output_stats).into(),
            }),
            K::CheckpointWriteFailure(kernel::CheckpointWriteFailure {
                ctx,
                version,
                mode,
                duration,
                processing_stats,
                output_stats,
            }) => Self::CheckpointWriteFailure(CheckpointWriteFailure {
                ctx: ctx.into(),
                version: *version,
                mode: (*mode).into(),
                duration_ns: duration_ns(*duration),
                processing_stats: (*processing_stats).into(),
                output_stats: (*output_stats).into(),
            }),
        })
    }
}

/// Invoke `f` with the FFI [`MetricEvent`] built from `event`.
///
/// If a report's checkpoint conversion fails, log a warning without invoking `f`.
pub(crate) fn with_ffi_event(event: &kernel::MetricEvent, f: impl FnOnce(MetricEvent)) {
    match event {
        kernel::MetricEvent::ScanPlanGenerationCompleted(report) => {
            scan_plan::with_event(report, f)
        }
        kernel::MetricEvent::DeclarativeCheckpointWriteCompleted(report) => {
            declarative_checkpoint_write::with_event(report, f)
        }
        _ => {
            if let Some(event) = MetricEvent::from_kernel(event) {
                f(event);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::mem::discriminant;
    use std::time::Duration;

    use rstest::rstest;

    use super::*;
    use crate::TryFromStringSlice;

    #[rstest]
    #[case(kernel::CrcReadFailureReason::NotFound, CrcReadFailureReason::NotFound)]
    #[case(kernel::CrcReadFailureReason::Empty, CrcReadFailureReason::Empty)]
    #[case(kernel::CrcReadFailureReason::Parsing, CrcReadFailureReason::Parsing)]
    #[case(kernel::CrcReadFailureReason::Error, CrcReadFailureReason::Error)]
    #[case(
        kernel::CrcReadFailureReason::Cancelled,
        CrcReadFailureReason::Cancelled
    )]
    fn crc_read_failure_conversion_preserves_reason(
        #[case] reason: kernel::CrcReadFailureReason,
        #[case] expected: CrcReadFailureReason,
        #[values(
            (None, None, None),
            (Some(""), Some(""), Some("")),
            (Some("request"), Some("table-id"), Some("memory:///table/"))
        )]
        context: (Option<&str>, Option<&str>, Option<&str>),
    ) {
        // GIVEN: a CRC failure with absent, empty, or distinct context strings.
        let ctx = kernel::MetricContext {
            correlation_id: context.0.map(Into::into),
            table_id: context.1.map(Into::into),
            table_path: context.2.map(Into::into),
            ..kernel::MetricContext::new(kernel::MetricId::new())
        };
        let event = kernel::MetricEvent::CrcReadFailure(kernel::CrcReadFailure {
            ctx: ctx.clone(),
            reason,
        });
        // WHEN: the failure is delivered through the FFI callback.
        with_ffi_event(&event, |event| {
            let MetricEvent::CrcReadFailure(event) = event else {
                panic!("expected CrcReadFailure");
            };
            // THEN: the reason, operation ID, and optional strings retain their values and
            // presence.
            assert_eq!(event.reason, expected);
            assert_eq!(event.ctx.operation_id.bytes, ctx.operation_id.as_bytes());
            for (slice, expected) in [
                (&event.ctx.correlation_id, ctx.correlation_id.as_deref()),
                (&event.ctx.table_id, ctx.table_id.as_deref()),
                (&event.ctx.table_path, ctx.table_path.as_deref()),
            ] {
                let slice: Option<&KernelStringSlice> = slice.into();
                // SAFETY: each slice borrows the live source event for this callback.
                let actual: Option<&str> = slice
                    .map(|slice| unsafe { TryFromStringSlice::try_from_slice(slice).unwrap() });
                assert_eq!(actual, expected);
            }
        });
    }

    #[rstest]
    #[case(
        kernel::LastCheckpointReadOutcome::Success,
        LastCheckpointReadOutcome::Success
    )]
    #[case(
        kernel::LastCheckpointReadOutcome::NotFound,
        LastCheckpointReadOutcome::NotFound
    )]
    #[case(
        kernel::LastCheckpointReadOutcome::Invalid,
        LastCheckpointReadOutcome::Invalid
    )]
    #[case(
        kernel::LastCheckpointReadOutcome::Error,
        LastCheckpointReadOutcome::Error
    )]
    #[case(
        kernel::LastCheckpointReadOutcome::Unknown,
        LastCheckpointReadOutcome::Unknown
    )]
    fn last_checkpoint_read_conversion_preserves_outcome_and_duration(
        #[case] outcome: kernel::LastCheckpointReadOutcome,
        #[case] expected: LastCheckpointReadOutcome,
    ) {
        let operation_id = kernel::MetricId::new();
        let event =
            kernel::MetricEvent::LastCheckpointReadCompleted(kernel::LastCheckpointReadCompleted {
                ctx: kernel::MetricContext {
                    correlation_id: Some("lookup".into()),
                    ..kernel::MetricContext::new(operation_id)
                },

                outcome,
                duration: Duration::from_nanos(17),
            });
        with_ffi_event(&event, |event| {
            let MetricEvent::LastCheckpointReadCompleted(event) = event else {
                panic!("expected LastCheckpointReadCompleted");
            };
            assert_eq!(event.outcome, expected);
            assert_eq!(event.duration_ns, 17);
            assert_eq!(event.ctx.operation_id.bytes, operation_id.as_bytes());
            let correlation = Option::from(&event.ctx.correlation_id)
                .map(|slice| unsafe { String::try_from_slice(slice).unwrap() });
            assert_eq!(correlation.as_deref(), Some("lookup"));
        });
    }

    #[rstest]
    #[case::success(
        kernel::PublishOutcome::Success,
        PublishOutcome::Success,
        Some(kernel::PublishPhaseOutcome::Success),
        Some(kernel::PublishPhaseOutcome::Success)
    )]
    #[case::no_op(kernel::PublishOutcome::NoOp, PublishOutcome::NoOp, None, None)]
    #[case::committer_failure(
        kernel::PublishOutcome::Fail,
        PublishOutcome::Fail,
        Some(kernel::PublishPhaseOutcome::Fail),
        None
    )]
    #[case::reference_update_failure(
        kernel::PublishOutcome::Fail,
        PublishOutcome::Fail,
        Some(kernel::PublishPhaseOutcome::Success),
        Some(kernel::PublishPhaseOutcome::Fail)
    )]
    fn publish_conversion_preserves_phases_counts_and_context(
        #[case] outcome: kernel::PublishOutcome,
        #[case] expected: PublishOutcome,
        #[case] committer: Option<kernel::PublishPhaseOutcome>,
        #[case] update: Option<kernel::PublishPhaseOutcome>,
    ) {
        // GIVEN: completed publish work with optional phases, including partial failure.
        let ctx = kernel::MetricContext {
            correlation_id: Some("request".into()),
            table_id: Some("table".into()),
            table_path: Some("memory:///table/".into()),
            ..kernel::MetricContext::new(kernel::MetricId::new())
        };
        let phase = |outcome| kernel::PublishPhaseMetrics {
            duration: Duration::from_nanos(17),
            outcome,
        };
        let event = kernel::MetricEvent::PublishCompleted(kernel::PublishCompleted {
            ctx: ctx.clone(),
            table_type: kernel::TableType::CatalogManaged,
            outcome,
            duration: Duration::from_nanos(23),
            committer_phase_metrics: committer.map(phase),
            snapshot_reference_update_phase_metrics: update.map(phase),
            num_commits_submitted: u64::from(committer.is_some()) * 2,
            num_metadata_lookups: u64::from(update.is_some()),
        });

        // WHEN: convert during the callback, while the source context is alive.
        with_ffi_event(&event, |event| {
            let MetricEvent::PublishCompleted(report) = event else {
                panic!("expected PublishCompleted");
            };

            // THEN: retain phase presence, exact timings, both outcomes, and borrowed context.
            assert_eq!(report.outcome, expected);
            assert_eq!(report.table_type, TableType::CatalogManaged);
            assert_eq!(report.duration_ns, 23);
            for (actual, expected) in [
                (&report.committer_phase_metrics, committer),
                (&report.snapshot_reference_update_phase_metrics, update),
            ] {
                let actual: Option<&PublishPhaseMetrics> = actual.into();
                assert_eq!(actual.map(|p| p.duration_ns), expected.map(|_| 17));
                assert_eq!(actual.map(|p| p.outcome), expected.map(Into::into));
            }
            assert_eq!(
                report.num_commits_submitted,
                u64::from(committer.is_some()) * 2
            );
            assert_eq!(report.num_metadata_lookups, u64::from(update.is_some()));
            assert_eq!(report.ctx.operation_id.bytes, ctx.operation_id.as_bytes());
            for (actual, expected) in [
                (&report.ctx.correlation_id, "request"),
                (&report.ctx.table_id, "table"),
                (&report.ctx.table_path, "memory:///table/"),
            ] {
                let actual: Option<&KernelStringSlice> = actual.into();
                // SAFETY: the source event and its context remain alive through this callback.
                let actual: &str =
                    unsafe { TryFromStringSlice::try_from_slice(actual.unwrap()).unwrap() };
                assert_eq!(actual, expected);
            }
        });
    }

    #[test]
    fn publish_phase_duration_saturates_at_u64_max() {
        let phase = PublishPhaseMetrics::from(kernel::PublishPhaseMetrics {
            duration: Duration::MAX,
            outcome: kernel::PublishPhaseOutcome::Success,
        });
        assert_eq!(phase.duration_ns, u64::MAX);
    }

    #[rstest]
    #[case::crc_success("crc", false)]
    #[case::crc_failure("crc", true)]
    #[case::domain_success("domain", false)]
    #[case::domain_failure("domain", true)]
    #[case::set_transaction_success("set_transaction", false)]
    #[case::set_transaction_failure("set_transaction", true)]
    fn read_metric_conversion_preserves_context(
        #[case] kind: &str,
        #[case] failed: bool,
        #[values(Some("request"), None)] request: Option<&str>,
    ) {
        use kernel::MetricEvent as K;

        let operation_id = kernel::MetricId::new();
        let correlation_id = request.map(Into::into);
        let event = match (kind, failed) {
            ("crc", false) => K::CrcReadSuccess(kernel::CrcReadSuccess {
                ctx: kernel::MetricContext {
                    correlation_id,
                    ..kernel::MetricContext::new(operation_id)
                },
                bytes_read: 42,
                duration: Duration::ZERO,
            }),
            ("crc", true) => K::CrcReadFailure(kernel::CrcReadFailure {
                ctx: kernel::MetricContext {
                    correlation_id,
                    ..kernel::MetricContext::new(operation_id)
                },
                reason: kernel::CrcReadFailureReason::Parsing,
            }),
            ("domain", false) => K::DomainMetadataLoadSuccess(kernel::DomainMetadataLoadSuccess {
                ctx: kernel::MetricContext {
                    correlation_id,
                    ..kernel::MetricContext::new(operation_id)
                },
                from_cache: false,
                num_domains_returned: 0,
                duration: Duration::ZERO,
            }),
            ("domain", true) => K::DomainMetadataLoadFailure {
                ctx: kernel::MetricContext {
                    correlation_id,
                    ..kernel::MetricContext::new(operation_id)
                },
            },
            ("set_transaction", false) => {
                K::SetTransactionLoadSuccess(kernel::SetTransactionLoadSuccess {
                    ctx: kernel::MetricContext {
                        correlation_id,
                        ..kernel::MetricContext::new(operation_id)
                    },
                    from_cache: false,
                    found: true,
                    duration: Duration::ZERO,
                })
            }
            ("set_transaction", true) => K::SetTransactionLoadFailure {
                ctx: kernel::MetricContext {
                    correlation_id,
                    ..kernel::MetricContext::new(operation_id)
                },
            },
            _ => panic!("unknown read kind"),
        };
        with_ffi_event(&event, |event| {
            let (id, correlation) = match (kind, failed, event) {
                ("crc", false, MetricEvent::CrcReadSuccess(read)) => {
                    (read.ctx.operation_id, read.ctx.correlation_id)
                }
                ("domain", false, MetricEvent::DomainMetadataLoadSuccess(read)) => {
                    (read.ctx.operation_id, read.ctx.correlation_id)
                }
                ("crc", true, MetricEvent::CrcReadFailure(read)) => {
                    (read.ctx.operation_id, read.ctx.correlation_id)
                }
                ("domain", true, MetricEvent::DomainMetadataLoadFailure(read)) => {
                    (read.ctx.operation_id, read.ctx.correlation_id)
                }
                ("set_transaction", false, MetricEvent::SetTransactionLoadSuccess(read)) => {
                    (read.ctx.operation_id, read.ctx.correlation_id)
                }
                ("set_transaction", true, MetricEvent::SetTransactionLoadFailure(read)) => {
                    (read.ctx.operation_id, read.ctx.correlation_id)
                }
                _ => panic!("unexpected read metric"),
            };
            let correlation = Option::from(&correlation)
                .map(|slice| unsafe { String::try_from_slice(slice).unwrap() });
            assert_eq!(id.bytes, operation_id.as_bytes());
            assert_eq!(correlation.as_deref(), request);
        });
    }

    #[rstest]
    #[case::v1(kernel::CheckpointWriteMode::V1, CheckpointWriteMode::V1)]
    #[case::v2_without_sidecars(
        kernel::CheckpointWriteMode::V2WithoutSidecars,
        CheckpointWriteMode::V2WithoutSidecars
    )]
    #[case::v2_with_sidecars(
        kernel::CheckpointWriteMode::V2WithSidecars,
        CheckpointWriteMode::V2WithSidecars
    )]
    #[case::v2_reusing_eligible(
        kernel::CheckpointWriteMode::V2ReusingEligibleSidecars,
        CheckpointWriteMode::V2WithSidecars
    )]
    fn from_kernel_checkpoint_written_preserves_stats(
        #[case] mode: kernel::CheckpointWriteMode,
        #[case] expected_mode: CheckpointWriteMode,
        #[values(false, true)] zero_stats: bool,
    ) {
        let operation_id = kernel::MetricId::new();
        let (processing_stats, expected_processing) = checkpoint_processing_stats();
        let output_stats = kernel::CheckpointOutputStats {
            parquet_write_duration: Duration::from_nanos(7),
            verification_duration: Duration::from_nanos(8),
            bytes_written: 9,
            num_sidecars_written: 10,
        };
        let (bytes, adds, removes, actions, sidecars) = if zero_stats {
            (0, 0, 0, 0, 0)
        } else {
            let sidecars = u64::from(matches!(
                mode,
                kernel::CheckpointWriteMode::V2WithSidecars
                    | kernel::CheckpointWriteMode::V2ReusingEligibleSidecars
            )) * 2;
            (101, 3, 5, 11 + sidecars, sidecars)
        };
        let reused_sidecars =
            if matches!(mode, kernel::CheckpointWriteMode::V2ReusingEligibleSidecars) {
                sidecars / 2
            } else {
                0
            };
        let event = kernel::MetricEvent::CheckpointWriteSuccess(kernel::CheckpointWriteSuccess {
            outcome: kernel::CheckpointWriteOutcome::Written {
                stats: kernel::CheckpointWriteStats {
                    size_in_bytes: bytes,
                    num_add_files: adds,
                    num_remove_files: removes,
                    num_actions: actions,
                    num_sidecars: sidecars,
                    num_reused_sidecars: reused_sidecars,
                },
            },
            mode,
            duration: Duration::from_nanos(123),
            processing_stats,
            output_stats,
            ..kernel::CheckpointWriteSuccess::new(operation_id, 42)
        });

        with_ffi_event(&event, |ffi| {
            let MetricEvent::CheckpointWriteSuccess(e) = ffi else {
                panic!("expected CheckpointWriteSuccess");
            };
            assert_eq!(e.mode, expected_mode);
            assert_eq!(e.ctx.operation_id.bytes, operation_id.as_bytes());
            assert_eq!(e.version, 42);
            assert_eq!(e.processing_stats, expected_processing);
            assert_eq!(
                e.output_stats,
                CheckpointOutputStats {
                    parquet_write_duration_ns: 7,
                    verification_duration_ns: 8,
                    bytes_written: 9,
                    num_sidecars_written: 10,
                }
            );
            assert_eq!(e.duration_ns, 123);
            assert_eq!(
                e.outcome,
                CheckpointWriteOutcome::Written {
                    stats: CheckpointWriteStats {
                        size_in_bytes: bytes,
                        num_add_files: adds,
                        num_remove_files: removes,
                        num_actions: actions,
                        num_sidecars: sidecars,
                    },
                }
            );
        });
    }

    #[rstest]
    #[case::not_attempted(
        kernel::CheckpointWriteMode::NotAttempted,
        CheckpointWriteMode::NotAttempted
    )]
    #[case::with_sidecars(
        kernel::CheckpointWriteMode::V2WithSidecars,
        CheckpointWriteMode::V2WithSidecars
    )]
    #[case::v2_reusing_eligible(
        kernel::CheckpointWriteMode::V2ReusingEligibleSidecars,
        CheckpointWriteMode::V2WithSidecars
    )]
    fn from_kernel_checkpoint_nonwritten_preserves_mode_and_duration(
        #[case] mode: kernel::CheckpointWriteMode,
        #[case] expected_mode: CheckpointWriteMode,
        #[values(false, true)] failed: bool,
        #[values(
            (Duration::ZERO, 0),
            (Duration::from_nanos(456), 456),
            (Duration::from_nanos(u64::MAX), u64::MAX),
            (Duration::from_nanos(u64::MAX) + Duration::from_nanos(1), u64::MAX)
        )]
        durations: (Duration, u64),
    ) {
        let operation_id = kernel::MetricId::new();
        let (processing_stats, expected_processing) = checkpoint_processing_stats();
        let (duration, duration_ns) = durations;
        let output_stats = kernel::CheckpointOutputStats {
            parquet_write_duration: duration,
            verification_duration: duration.saturating_add(Duration::from_nanos(1)),
            bytes_written: 9,
            num_sidecars_written: 10,
        };
        let event = if failed {
            kernel::MetricEvent::CheckpointWriteFailure(kernel::CheckpointWriteFailure {
                ctx: kernel::MetricContext::new(operation_id),
                version: 42,
                mode,
                duration,
                processing_stats,
                output_stats,
            })
        } else {
            kernel::MetricEvent::CheckpointWriteSuccess(kernel::CheckpointWriteSuccess {
                outcome: kernel::CheckpointWriteOutcome::AlreadyExists,
                mode,
                duration,
                processing_stats,
                output_stats,
                ..kernel::CheckpointWriteSuccess::new(operation_id, 42)
            })
        };

        with_ffi_event(&event, |ffi| {
            let (mode, duration, id, version, processing_stats, output_stats) = match ffi {
                MetricEvent::CheckpointWriteFailure(e) if failed => (
                    e.mode,
                    e.duration_ns,
                    e.ctx.operation_id,
                    e.version,
                    e.processing_stats,
                    e.output_stats,
                ),
                MetricEvent::CheckpointWriteSuccess(e) if !failed => {
                    assert_eq!(e.outcome, CheckpointWriteOutcome::AlreadyExists);
                    (
                        e.mode,
                        e.duration_ns,
                        e.ctx.operation_id,
                        e.version,
                        e.processing_stats,
                        e.output_stats,
                    )
                }
                _ => panic!("expected checkpoint success or failure matching the kernel event"),
            };
            assert_eq!(mode, expected_mode);
            assert_eq!(duration, duration_ns);
            assert_eq!(id.bytes, operation_id.as_bytes());
            assert_eq!(version, 42);
            assert_eq!(processing_stats, expected_processing);
            assert_eq!(
                output_stats,
                CheckpointOutputStats {
                    parquet_write_duration_ns: duration_ns,
                    verification_duration_ns: duration_ns.saturating_add(1),
                    bytes_written: 9,
                    num_sidecars_written: 10,
                }
            );
        });
    }

    fn checkpoint_processing_stats()
    -> (kernel::CheckpointProcessingStats, CheckpointProcessingStats) {
        (
            kernel::CheckpointProcessingStats {
                log_tail_input_duration: Duration::from_nanos(1),
                checkpoint_input_duration: Duration::from_nanos(7),
                reconciliation_duration: Duration::from_nanos(2),
                stats_transform_duration: Duration::from_nanos(3),
                output_preparation_duration: Duration::from_nanos(4),
                num_actions_from_log_tail: 5,
                num_actions_from_checkpoint: 6,
            },
            CheckpointProcessingStats {
                log_tail_input_duration_ns: 1,
                checkpoint_input_duration_ns: 7,
                reconciliation_duration_ns: 2,
                stats_transform_duration_ns: 3,
                output_preparation_duration_ns: 4,
                num_actions_from_log_tail: 5,
                num_actions_from_checkpoint: 6,
            },
        )
    }

    #[test]
    fn from_kernel_transaction_commit_success_carries_operation_and_id() {
        let id = kernel::MetricId::new();
        let event =
            kernel::MetricEvent::TransactionCommitSuccess(kernel::TransactionCommitSuccess {
                ctx: kernel::MetricContext {
                    correlation_id: Some("req-7".into()),
                    ..kernel::MetricContext::new(id)
                },
                table_type: kernel::TableType::CatalogManaged,
                commit_version: 7,
                num_add_files: 2,
                num_remove_files: 1,
                num_dv_updates: 4,
                add_files_bytes: 100,
                remove_files_bytes: 50,
                is_blind_append: true,
                data_change: false,
                operation: Some("WRITE".to_string()),
                prepare_duration: Duration::from_nanos(10),
                committer_duration: Duration::from_nanos(20),
                total_duration: Duration::from_nanos(30),
            });
        with_ffi_event(&event, |ffi| {
            let MetricEvent::TransactionCommitSuccess(e) = ffi else {
                panic!("expected TransactionCommitSuccess");
            };
            assert_eq!(e.ctx.operation_id.bytes, id.as_bytes());
            assert!(matches!(e.table_type, TableType::CatalogManaged));
            assert_eq!(e.commit_version, 7);
            assert_eq!(e.num_dv_updates, 4);
            assert_eq!(e.add_files_bytes, 100);
            assert!(e.is_blind_append);
            assert_eq!(e.prepare_duration_ns, 10);
            assert_eq!(e.total_duration_ns, 30);
            let op: &str = unsafe { TryFromStringSlice::try_from_slice(&e.operation).unwrap() };
            assert_eq!(op, "WRITE");
            let cid = Option::from(&e.ctx.correlation_id)
                .map(|slice| unsafe { String::try_from_slice(slice).unwrap() });
            assert_eq!(cid.as_deref(), Some("req-7"));
        });
    }

    #[test]
    fn from_kernel_transaction_commit_success_unset_operation_is_empty_slice() {
        let event =
            kernel::MetricEvent::TransactionCommitSuccess(kernel::TransactionCommitSuccess {
                ctx: kernel::MetricContext {
                    correlation_id: None,
                    ..kernel::MetricContext::new(kernel::MetricId::new())
                },
                table_type: kernel::TableType::PathBased,
                commit_version: 1,
                num_add_files: 0,
                num_remove_files: 0,
                num_dv_updates: 0,
                add_files_bytes: 0,
                remove_files_bytes: 0,
                is_blind_append: false,
                data_change: true,
                operation: None,
                prepare_duration: Duration::from_nanos(0),
                committer_duration: Duration::from_nanos(0),
                total_duration: Duration::from_nanos(0),
            });
        with_ffi_event(&event, |ffi| {
            let MetricEvent::TransactionCommitSuccess(e) = ffi else {
                panic!("expected TransactionCommitSuccess");
            };
            assert!(matches!(e.table_type, TableType::PathBased));
            let op: &str = unsafe { TryFromStringSlice::try_from_slice(&e.operation).unwrap() };
            assert_eq!(op, "");
            assert!(matches!(e.ctx.correlation_id, OptionalValue::None));
        });
    }

    #[test]
    fn from_kernel_maps_failure_reason() {
        let id = kernel::MetricId::new();
        let failure =
            kernel::MetricEvent::TransactionCommitFailure(kernel::TransactionCommitFailure {
                ctx: kernel::MetricContext {
                    correlation_id: Some("req-fail".into()),
                    ..kernel::MetricContext::new(id)
                },
                table_type: kernel::TableType::CatalogManaged,
                reason: kernel::CommitFailureReason::Conflict,
            });
        with_ffi_event(&failure, |ffi| {
            let MetricEvent::TransactionCommitFailure(e) = ffi else {
                panic!("expected TransactionCommitFailure");
            };
            assert!(matches!(e.reason, CommitFailureReason::Conflict));
            assert!(matches!(e.table_type, TableType::CatalogManaged));
            assert_eq!(e.ctx.operation_id.bytes, id.as_bytes());
            let cid = Option::from(&e.ctx.correlation_id)
                .map(|slice| unsafe { String::try_from_slice(slice).unwrap() });
            assert_eq!(cid.as_deref(), Some("req-fail"));
        });
    }

    #[rstest]
    #[case::written(
        kernel::ChecksumWriteOutcome::Written { bytes_written: u64::MAX },
        ChecksumWriteOutcome::Written { bytes_written: u64::MAX }
    )]
    #[case::written_zero(
        kernel::ChecksumWriteOutcome::Written { bytes_written: 0 },
        ChecksumWriteOutcome::Written { bytes_written: 0 }
    )]
    #[case::already_exists(
        kernel::ChecksumWriteOutcome::AlreadyExists,
        ChecksumWriteOutcome::AlreadyExists
    )]
    fn from_kernel_checksum_write_success_preserves_payload_mode_and_duration(
        #[case] outcome: kernel::ChecksumWriteOutcome,
        #[case] expected_outcome: ChecksumWriteOutcome,
        #[values(
            (kernel::ChecksumWriteResolutionMode::Full, ChecksumWriteResolutionMode::Full),
            (
                kernel::ChecksumWriteResolutionMode::Incremental,
                ChecksumWriteResolutionMode::Incremental
            ),
            (kernel::ChecksumWriteResolutionMode::Cached, ChecksumWriteResolutionMode::Cached),
            (
                kernel::ChecksumWriteResolutionMode::NotAttempted,
                ChecksumWriteResolutionMode::NotAttempted
            )
        )]
        modes: (
            kernel::ChecksumWriteResolutionMode,
            ChecksumWriteResolutionMode,
        ),
        #[values(
            (Duration::ZERO, 0),
            (Duration::from_nanos(123_456_789), 123_456_789),
            (Duration::from_nanos(u64::MAX), u64::MAX)
        )]
        durations: (Duration, u64),
    ) {
        let (mode, expected_mode) = modes;
        let (duration, expected_duration_ns) = durations;
        let event = kernel::MetricEvent::ChecksumWriteSuccess(kernel::ChecksumWriteSuccess {
            ctx: kernel::MetricContext::new(delta_kernel::metrics::MetricId::new()),
            outcome,
            resolution_mode: mode,
            duration,
        });
        with_ffi_event(&event, |ffi| {
            let MetricEvent::ChecksumWriteSuccess(event) = ffi else {
                panic!("expected ChecksumWriteSuccess");
            };
            assert_eq!(event.outcome, expected_outcome);
            assert_eq!(event.resolution_mode, expected_mode);
            assert_eq!(event.duration_ns, expected_duration_ns);
        });
    }

    #[rstest]
    fn from_kernel_checksum_write_failure_preserves_mode_and_duration(
        #[values(
            (kernel::ChecksumWriteResolutionMode::Full, ChecksumWriteResolutionMode::Full),
            (
                kernel::ChecksumWriteResolutionMode::Incremental,
                ChecksumWriteResolutionMode::Incremental
            ),
            (kernel::ChecksumWriteResolutionMode::Cached, ChecksumWriteResolutionMode::Cached),
            (
                kernel::ChecksumWriteResolutionMode::NotAttempted,
                ChecksumWriteResolutionMode::NotAttempted
            )
        )]
        modes: (
            kernel::ChecksumWriteResolutionMode,
            ChecksumWriteResolutionMode,
        ),
        #[values(
            (Duration::ZERO, 0),
            (Duration::from_nanos(123_456_789), 123_456_789),
            (Duration::from_nanos(u64::MAX), u64::MAX)
        )]
        durations: (Duration, u64),
    ) {
        let (mode, expected_mode) = modes;
        let (duration, expected_duration_ns) = durations;
        let event = kernel::MetricEvent::ChecksumWriteFailure(kernel::ChecksumWriteFailure {
            ctx: kernel::MetricContext::new(delta_kernel::metrics::MetricId::new()),
            resolution_mode: mode,
            duration,
        });
        with_ffi_event(&event, |ffi| {
            let MetricEvent::ChecksumWriteFailure(event) = ffi else {
                panic!("expected ChecksumWriteFailure");
            };
            assert_eq!(event.resolution_mode, expected_mode);
            assert_eq!(event.duration_ns, expected_duration_ns);
        });
    }

    #[rstest]
    #[case::nonempty(Some(42))]
    #[case::empty(Some(0))]
    #[case::failure(None)]
    fn from_kernel_file_writes_preserve_size_and_outcome(#[case] bytes_written: Option<u64>) {
        // GIVEN: A successful or failed write with a measured duration.
        let id = kernel::MetricId::new();
        let duration = Duration::from_nanos(17);

        // WHEN: The FFI maps each file format to its own event.
        let json = kernel::MetricEvent::JsonWriteCompleted(kernel::JsonWriteCompleted {
            ctx: kernel::MetricContext::new(id),
            duration,
            bytes_written,
        });
        let parquet = kernel::MetricEvent::ParquetWriteCompleted(kernel::ParquetWriteCompleted {
            ctx: kernel::MetricContext::new(id),
            duration,
            bytes_written,
        });

        // THEN: Both payloads retain the operation ID, duration and success of an empty write.
        with_ffi_event(&json, |ffi| {
            let MetricEvent::JsonWriteCompleted(e) = ffi else {
                panic!("expected JsonWriteCompleted");
            };
            assert_eq!(e.ctx.operation_id.bytes, id.as_bytes());
            assert_eq!(e.duration_ns, 17);
            assert_eq!(e.bytes_written, OptionalValue::from(bytes_written));
        });
        with_ffi_event(&parquet, |ffi| {
            let MetricEvent::ParquetWriteCompleted(e) = ffi else {
                panic!("expected ParquetWriteCompleted");
            };
            assert_eq!(e.ctx.operation_id.bytes, id.as_bytes());
            assert_eq!(e.duration_ns, 17);
            assert_eq!(e.bytes_written, OptionalValue::from(bytes_written));
        });
    }

    #[rstest]
    fn from_kernel_storage_preserves_outcomes(#[values(false, true)] success: bool) {
        let id = kernel::MetricId::new();
        let duration = Duration::from_nanos(17);
        let head = kernel::MetricEvent::StorageHeadCompleted(kernel::StorageHeadCompleted {
            ctx: kernel::MetricContext::new(id),
            duration,
            success,
        });
        with_ffi_event(&head, |ffi| {
            let MetricEvent::StorageHeadCompleted(e) = ffi else {
                panic!("expected StorageHeadCompleted");
            };
            assert_eq!(e.ctx.operation_id.bytes, id.as_bytes());
            assert_eq!(e.duration_ns, 17);
            assert_eq!(e.success, success);
        });

        let delete = kernel::MetricEvent::StorageDeleteCompleted(kernel::StorageDeleteCompleted {
            ctx: kernel::MetricContext::new(id),
            duration,
            success,
        });
        with_ffi_event(&delete, |ffi| {
            let MetricEvent::StorageDeleteCompleted(e) = ffi else {
                panic!("expected StorageDeleteCompleted");
            };
            assert_eq!(e.ctx.operation_id.bytes, id.as_bytes());
            assert_eq!(e.duration_ns, 17);
            assert_eq!(e.success, success);
        });

        let event = kernel::MetricEvent::StoragePutCompleted(kernel::StoragePutCompleted {
            ctx: kernel::MetricContext::new(id),
            duration,
            success,
            payload_bytes: 42,
        });
        with_ffi_event(&event, |ffi| {
            let MetricEvent::StoragePutCompleted(e) = ffi else {
                panic!("expected StoragePutCompleted");
            };
            assert_eq!(e.ctx.operation_id.bytes, id.as_bytes());
            assert_eq!(e.duration_ns, 17);
            assert_eq!(e.success, success);
            assert_eq!(e.payload_bytes, 42);
        });
    }

    #[test]
    fn from_kernel_scan_metadata_completed_maps_all_fields() {
        let id = kernel::MetricId::new();
        let event = kernel::MetricEvent::ScanMetadataCompleted(kernel::ScanMetadataCompleted {
            ctx: kernel::MetricContext {
                correlation_id: Some("scan-req".into()),
                ..kernel::MetricContext::new(id)
            },
            table_type: kernel::TableType::CatalogManaged,
            duration: Duration::from_nanos(13),
            num_add_files_seen: 17,
            num_add_files_seen_from_delta_files: 18,
            num_selected_add_files: 19,
            selected_add_files_bytes: 23,
            num_remove_files_seen_from_delta_files: 29,
            num_non_file_actions: 31,
            num_predicate_filtered: 37,
            peak_hash_set_size: 41,
            dedup_visitor_time: Duration::from_nanos(43),
            action_transform_time: Duration::from_nanos(47),
            predicate_eval_time: Duration::from_nanos(53),
        });
        with_ffi_event(&event, |ffi| {
            let MetricEvent::ScanMetadataCompleted(e) = ffi else {
                panic!("expected ScanMetadataCompleted");
            };
            assert_eq!(e.ctx.operation_id.bytes, id.as_bytes());
            assert!(matches!(e.table_type, TableType::CatalogManaged));
            let cid = Option::from(&e.ctx.correlation_id)
                .map(|slice| unsafe { String::try_from_slice(slice).unwrap() });
            assert_eq!(cid.as_deref(), Some("scan-req"));
            assert_eq!(e.duration_ns, 13);
            assert_eq!(e.num_add_files_seen, 17);
            assert_eq!(e.num_add_files_seen_from_delta_files, 18);
            assert_eq!(e.num_selected_add_files, 19);
            assert_eq!(e.selected_add_files_bytes, 23);
            assert_eq!(e.num_remove_files_seen_from_delta_files, 29);
            assert_eq!(e.num_non_file_actions, 31);
            assert_eq!(e.num_predicate_filtered, 37);
            assert_eq!(e.peak_hash_set_size, 41);
            assert_eq!(e.dedup_visitor_time_ns, 43);
            assert_eq!(e.action_transform_time_ns, 47);
            assert_eq!(e.predicate_eval_time_ns, 53);
        });
    }

    #[test]
    fn from_kernel_protocol_metadata_load_success_maps_source() {
        let id = kernel::MetricId::new();
        let event =
            kernel::MetricEvent::ProtocolMetadataLoadSuccess(kernel::ProtocolMetadataLoadSuccess {
                ctx: kernel::MetricContext {
                    correlation_id: Some("pm-req".into()),
                    ..kernel::MetricContext::new(id)
                },
                table_type: kernel::TableType::CatalogManaged,
                load_type: kernel::LogSegmentLoadType::Incremental,
                source: kernel::ProtocolMetadataSource::CrcAdvancedByReplay,
                duration: Duration::from_nanos(53),
            });
        with_ffi_event(&event, |ffi| {
            let MetricEvent::ProtocolMetadataLoadSuccess(e) = ffi else {
                panic!("expected ProtocolMetadataLoadSuccess");
            };
            assert_eq!(e.ctx.operation_id.bytes, id.as_bytes());
            assert_eq!(e.table_type, TableType::CatalogManaged);
            assert_eq!(e.load_type, LogSegmentLoadType::Incremental);
            let cid = Option::from(&e.ctx.correlation_id)
                .map(|slice| unsafe { String::try_from_slice(slice).unwrap() });
            assert_eq!(cid.as_deref(), Some("pm-req"));
            assert_eq!(
                discriminant(&e.source),
                discriminant(&ProtocolMetadataSource::CrcAdvancedByReplay)
            );
            assert_eq!(e.duration_ns, 53);
        });
    }

    #[test]
    fn from_kernel_log_segment_load_success_carries_correlation_id_and_table_type() {
        let id = kernel::MetricId::new();
        let event = kernel::MetricEvent::LogSegmentLoadSuccess(kernel::LogSegmentLoadSuccess {
            ctx: kernel::MetricContext {
                correlation_id: Some("req-42".into()),
                ..kernel::MetricContext::new(id)
            },
            table_type: kernel::TableType::CatalogManaged,
            load_type: kernel::LogSegmentLoadType::Full,
            num_commit_files: 3,
            num_checkpoint_files: 1,
            num_compaction_files: 2,
            crc_versions_behind: Some(5),
            duration: Duration::from_nanos(61),
        });
        with_ffi_event(&event, |ffi| {
            let MetricEvent::LogSegmentLoadSuccess(e) = ffi else {
                panic!("expected LogSegmentLoadSuccess");
            };
            assert_eq!(e.ctx.operation_id.bytes, id.as_bytes());
            assert_eq!(e.table_type, TableType::CatalogManaged);
            assert_eq!(e.duration_ns, 61);
            assert_eq!(e.load_type, LogSegmentLoadType::Full);
            assert_eq!(e.num_commit_files, 3);
            assert_eq!(e.num_checkpoint_files, 1);
            assert_eq!(e.num_compaction_files, 2);
            assert!(e.has_crc);
            assert_eq!(e.crc_versions_behind, 5);
            let cid = Option::from(&e.ctx.correlation_id)
                .map(|slice| unsafe { String::try_from_slice(slice).unwrap() });
            assert_eq!(cid.as_deref(), Some("req-42"));
        });
    }

    /// The C success event preserves the snapshot load type, version, and recovery outcome.
    #[test]
    fn from_kernel_snapshot_hint_load_type_maps_to_appended_ffi_variant() {
        let event = kernel::MetricEvent::SnapshotBuildSuccess(kernel::SnapshotBuildSuccess {
            ctx: kernel::MetricContext {
                correlation_id: None,
                ..kernel::MetricContext::new(kernel::MetricId::new())
            },
            checkpoint_hint_outcome: kernel::CheckpointHintOutcome::Recovered,
            table_type: kernel::TableType::PathBased,
            load_type: kernel::SnapshotLoadType::SnapshotHint,
            version: 7,
            duration: Duration::from_nanos(11),
        });
        with_ffi_event(&event, |ffi| {
            let MetricEvent::SnapshotBuildSuccess(e) = ffi else {
                panic!("expected SnapshotBuildSuccess");
            };
            assert_eq!(e.load_type, SnapshotLoadType::SnapshotHint);
            assert_eq!(e.version, 7);
            assert_eq!(e.checkpoint_hint_outcome, CheckpointHintOutcome::Recovered);
        });
    }

    /// C failure events preserve elapsed time and report failed recovery on the snapshot build.
    #[rstest]
    fn from_kernel_snapshot_lifecycle_failures_preserve_duration(
        #[values(0u64, 53, u64::MAX)] duration_ns: u64,
    ) {
        let id = kernel::MetricId::new();
        let duration = Duration::from_nanos(duration_ns);
        let snapshot = kernel::MetricEvent::SnapshotBuildFailure(kernel::SnapshotBuildFailure {
            ctx: kernel::MetricContext {
                correlation_id: None,
                ..kernel::MetricContext::new(id)
            },
            checkpoint_hint_outcome: kernel::CheckpointHintOutcome::RecoveryFailed,
            table_type: kernel::TableType::PathBased,
            load_type: kernel::SnapshotLoadType::SnapshotHint,
            duration,
        });
        with_ffi_event(&snapshot, |ffi| {
            assert!(matches!(
                ffi,
                MetricEvent::SnapshotBuildFailure(e)
                    if e.load_type == SnapshotLoadType::SnapshotHint
                        && e.checkpoint_hint_outcome == CheckpointHintOutcome::RecoveryFailed
                        && e.duration_ns == duration_ns
            ));
        });

        let log_segment =
            kernel::MetricEvent::LogSegmentLoadFailure(kernel::LogSegmentLoadFailure {
                ctx: kernel::MetricContext {
                    correlation_id: None,
                    ..kernel::MetricContext::new(id)
                },
                table_type: kernel::TableType::PathBased,
                load_type: kernel::LogSegmentLoadType::Full,
                duration,
            });
        with_ffi_event(&log_segment, |ffi| {
            assert!(matches!(
                ffi,
                MetricEvent::LogSegmentLoadFailure(e) if e.duration_ns == duration_ns
            ));
        });

        let protocol_metadata =
            kernel::MetricEvent::ProtocolMetadataLoadFailure(kernel::ProtocolMetadataLoadFailure {
                ctx: kernel::MetricContext {
                    correlation_id: None,
                    ..kernel::MetricContext::new(id)
                },
                table_type: kernel::TableType::PathBased,
                load_type: kernel::LogSegmentLoadType::Full,
                duration,
            });
        with_ffi_event(&protocol_metadata, |ffi| {
            assert!(matches!(
                ffi,
                MetricEvent::ProtocolMetadataLoadFailure(e) if e.duration_ns == duration_ns
            ));
        });
    }

    #[rstest]
    #[case::full(kernel::SnapshotLoadType::Full, SnapshotLoadType::Full)]
    #[case::incremental(kernel::SnapshotLoadType::Incremental, SnapshotLoadType::Incremental)]
    #[case::snapshot_hint(kernel::SnapshotLoadType::SnapshotHint, SnapshotLoadType::SnapshotHint)]
    #[case::unknown(kernel::SnapshotLoadType::Unknown, SnapshotLoadType::Unknown)]
    fn kernel_snapshot_load_type_maps_to_ffi_variant(
        #[case] source: kernel::SnapshotLoadType,
        #[case] expected: SnapshotLoadType,
    ) {
        assert_eq!(SnapshotLoadType::from(source), expected);
    }

    #[test]
    fn snapshot_load_type_discriminants_are_stable() {
        assert_eq!(SnapshotLoadType::Full as i32, 0);
        assert_eq!(SnapshotLoadType::Incremental as i32, 1);
        assert_eq!(SnapshotLoadType::SnapshotHint as i32, 2);
        assert_eq!(SnapshotLoadType::Unknown as i32, 3);
    }

    #[test]
    fn from_kernel_log_segment_load_success_unset_correlation_id_is_none() {
        let event = kernel::MetricEvent::LogSegmentLoadSuccess(kernel::LogSegmentLoadSuccess {
            ctx: kernel::MetricContext {
                correlation_id: None,
                ..kernel::MetricContext::new(kernel::MetricId::new())
            },
            table_type: kernel::TableType::PathBased,
            load_type: kernel::LogSegmentLoadType::Full,
            num_commit_files: 0,
            num_checkpoint_files: 0,
            num_compaction_files: 0,
            crc_versions_behind: None,
            duration: Duration::from_nanos(0),
        });
        with_ffi_event(&event, |ffi| {
            let MetricEvent::LogSegmentLoadSuccess(e) = ffi else {
                panic!("expected LogSegmentLoadSuccess");
            };
            assert_eq!(e.table_type, TableType::PathBased);
            assert!(!e.has_crc);
            assert!(matches!(e.ctx.correlation_id, OptionalValue::None));
        });
    }

    #[test]
    fn from_kernel_set_transaction_load_success_distinguishes_bools() {
        // from_cache and found are adjacent bools that are trivial to swap; assert distinct values.
        let event =
            kernel::MetricEvent::SetTransactionLoadSuccess(kernel::SetTransactionLoadSuccess {
                ctx: kernel::MetricContext::new(delta_kernel::metrics::MetricId::new()),
                from_cache: true,
                found: false,
                duration: Duration::from_nanos(53),
            });
        with_ffi_event(&event, |ffi| {
            let MetricEvent::SetTransactionLoadSuccess(e) = ffi else {
                panic!("expected SetTransactionLoadSuccess");
            };
            assert!(e.from_cache);
            assert!(!e.found);
            assert_eq!(e.duration_ns, 53);
        });
    }
}
