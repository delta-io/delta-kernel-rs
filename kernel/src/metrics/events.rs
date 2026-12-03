//! Metric event types emitted during Delta Kernel operations.
//!
//! Each [`MetricEvent`] carries shared context and a [`KernelEvent`] payload. Each payload owns
//! its event-specific fields, `Display` impl, span name, and the small set of methods the
//! `tracing` layer in [`crate::metrics::reporter`]
//! calls to construct and finalize the event. Per-event code is colocated in a single block
//! per type below.
//!
//! Enums carried in event payloads derive strum helpers (`Display`, `AsRefStr`, `IntoStaticStr`)
//! with stable serialized names. Fieldless labels also derive `EnumString`. `IntoStaticStr`
//! lets connectors convert a value to its `&'static str` metric-label string via `.into()`
//! instead of maintaining their own variant-to-string `match`.
//!
//! Event construction is infallible: a malformed span field warns and falls back to a
//! default rather than failing the operation being observed.

use std::fmt;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use delta_kernel_derive::internal_api;
use serde::Serialize;
use strum::{AsRefStr, Display as StrumDisplay, EnumString, IntoStaticStr};
use tracing::field::{Field, Visit};
use tracing::span::Attributes;
use tracing::warn;
use uuid::Uuid;

use super::{ScanPlanReport, serialization};
use crate::log_segment::LogSegment;

// ====================================================================
// MetricId
// ====================================================================

/// Unique identifier for a metrics operation.
///
/// Each operation (Snapshot, Transaction, Scan) gets a unique `MetricId` that correlates all
/// events emitted from that operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(transparent)]
pub struct MetricId(#[serde(serialize_with = "serialization::serialize_display")] pub(crate) Uuid);

impl MetricId {
    /// Generate a new unique `MetricId`.
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }

    /// The nil id (all-zero UUID): the decode seed when a span omits `operation_id`, and the
    /// sentinel for a malformed one.
    pub(crate) fn nil() -> Self {
        Self(Uuid::nil())
    }

    /// Return the 16 raw bytes of the underlying UUID. Useful for FFI consumers that want to
    /// carry the id without allocating or parsing its string form.
    pub fn as_bytes(&self) -> [u8; 16] {
        *self.0.as_bytes()
    }
}

impl fmt::Display for MetricId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

// ====================================================================
// MetricEvent
// ====================================================================

/// Context attached to a metric event, owned independently of the emitting thread.
///
/// The operation ID identifies a Kernel operation. A caller-supplied correlation ID joins it to
/// the caller's request; handler operations without caller context leave it unset. Table identity
/// is optional when the operation does not know the table or fails before reading its metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MetricContext {
    /// Identifier of the Kernel operation that produced this event.
    pub operation_id: MetricId,
    /// Opaque identifier supplied by the caller.
    pub correlation_id: Option<Arc<str>>,
    /// Delta table identifier from `Metadata.id`, when known.
    pub table_id: Option<Arc<str>>,
    /// Table-root URL, when known.
    pub table_path: Option<Arc<str>>,
}

const TABLE_ID_FIELD: &str = "table_id";
const TABLE_PATH_FIELD: &str = "table_path";

impl MetricContext {
    /// Create a context for an operation, without caller or table identifiers.
    pub fn new(operation_id: MetricId) -> Self {
        Self {
            operation_id,
            correlation_id: None,
            table_id: None,
            table_path: None,
        }
    }

    fn record_str(&mut self, name: &str, value: &str) -> bool {
        let field = match name {
            TABLE_ID_FIELD => &mut self.table_id,
            TABLE_PATH_FIELD => &mut self.table_path,
            _ => return false,
        };
        *field = (!value.is_empty()).then(|| value.into());
        true
    }

    pub(crate) fn from_attrs(attrs: &Attributes<'_>) -> Self {
        let mut visitor = MetricContextVisitor {
            ctx: Self::new(MetricId::nil()),
            // Lifecycle spans use empty-string sentinels; scan plans record optional fields.
            empty_means_absent: attrs.metadata().name() != ScanPlanReport::SPAN_NAME,
        };
        attrs.record(&mut visitor);
        visitor.ctx
    }
}

struct MetricContextVisitor {
    ctx: MetricContext,
    empty_means_absent: bool,
}

impl Visit for MetricContextVisitor {
    fn record_str(&mut self, field: &Field, value: &str) {
        let destination = match field.name() {
            CORRELATION_ID_FIELD => &mut self.ctx.correlation_id,
            TABLE_ID_FIELD => &mut self.ctx.table_id,
            TABLE_PATH_FIELD => &mut self.ctx.table_path,
            _ => return,
        };
        *destination = (!self.empty_means_absent || !value.is_empty()).then(|| value.into());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "operation_id" {
            let value = format!("{value:?}");
            self.ctx.operation_id = Uuid::from_str(&value)
                .map(MetricId)
                .unwrap_or_else(|error| {
                    warn!("Invalid uuid '{value}' on metric span: {error}. Using nil.");
                    MetricId::nil()
                });
        }
    }
}

/// Metric events emitted during Delta Kernel operations.
///
/// # Serialization
///
/// Serde flattens the context and payload into one object. `event_type` identifies the
/// [`KernelEvent`] variant in `snake_case`; label fields use their metric-label strings.
/// Operation IDs are UUID strings. Absent context fields serialize as `null`, while present
/// empty strings remain empty strings. Durations serialize as integer nanoseconds in fields
/// ending in `_ns`, saturating at [`u64::MAX`]. Structs within a payload remain nested, and
/// outcomes with variant-specific data use a nested `type` tag.
///
/// [`Display`](fmt::Display) writes this representation as compact JSON. To write directly to
/// a sink without allocating a JSON string, use [`serde_json::to_writer`] with a borrowed event.
#[derive(Debug, Clone, Serialize)]
pub struct MetricEvent {
    /// Context shared by every event kind and outcome.
    #[serde(flatten)]
    pub ctx: MetricContext,
    /// Measurements and outcome of the operation.
    #[serde(flatten)]
    pub event: KernelEvent,
}

/// Measurements and outcome emitted by a Kernel operation.
///
/// Serializes as an object with a `snake_case` `event_type` tag and the payload's fields.
/// Its [`Display`](fmt::Display) implementation formats only the payload as text; use
/// [`MetricEvent`] to include context in serialized or displayed output.
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "event_type", rename_all = "snake_case")]
pub enum KernelEvent {
    LogSegmentLoadSuccess(LogSegmentLoadSuccess),
    LogSegmentLoadFailure(LogSegmentLoadFailure),
    ProtocolMetadataLoadSuccess(ProtocolMetadataLoadSuccess),
    ProtocolMetadataLoadFailure(ProtocolMetadataLoadFailure),
    SnapshotBuildSuccess(SnapshotBuildSuccess),
    SnapshotBuildFailure(SnapshotBuildFailure),
    TransactionCommitSuccess(TransactionCommitSuccess),
    TransactionCommitFailure(TransactionCommitFailure),
    DomainMetadataLoadSuccess(DomainMetadataLoadSuccess),
    DomainMetadataLoadFailure,
    SetTransactionLoadSuccess(SetTransactionLoadSuccess),
    SetTransactionLoadFailure,
    CrcReadSuccess(CrcReadSuccess),
    CrcReadFailure(CrcReadFailure),
    LastCheckpointReadCompleted(LastCheckpointReadCompleted),
    CheckpointWriteSuccess(CheckpointWriteSuccess),
    CheckpointWriteFailure(CheckpointWriteFailure),
    ChecksumWriteSuccess(ChecksumWriteSuccess),
    ChecksumWriteFailure(ChecksumWriteFailure),
    JsonReadCompleted(JsonReadCompleted),
    ParquetReadCompleted(ParquetReadCompleted),
    ScanMetadataCompleted(ScanMetadataCompleted),
    ScanPlanGenerationCompleted(ScanPlanReport),
    StorageListCompleted(StorageListCompleted),
    StorageReadCompleted(StorageReadCompleted),
    StorageCopyCompleted(StorageCopyCompleted),
}

impl MetricEvent {
    /// The Delta metadata ID, when available at emission.
    pub fn table_id(&self) -> Option<&str> {
        self.context().table_id.as_deref()
    }

    /// The table root, excluding log-file and partition paths.
    pub fn table_path(&self) -> Option<&str> {
        self.context().table_path.as_deref()
    }

    /// Return the context carried by this event, including failure outcomes.
    pub fn context(&self) -> &MetricContext {
        &self.ctx
    }

    pub(crate) fn record_str(&mut self, name: &str, value: &str) -> Result<(), &'static str> {
        if self.ctx.record_str(name, value) {
            Ok(())
        } else {
            self.event.record_str(name, value)
        }
    }

    /// Marks a lifecycle event as failed, retaining its context.
    pub(crate) fn into_failure(self) -> Self {
        Self {
            ctx: self.ctx,
            event: self.event.into_failure(),
        }
    }
}

impl KernelEvent {
    /// Set the wall-clock duration on lifecycle events.
    pub(crate) fn set_duration_if_applicable(&mut self, d: Duration) {
        match self {
            // Lifecycle events receive elapsed time from the tracing layer.
            Self::SnapshotBuildSuccess(e) => e.set_duration(d),
            Self::SnapshotBuildFailure(e) => e.duration = d,
            Self::TransactionCommitSuccess(e) => e.set_duration(d),
            Self::DomainMetadataLoadSuccess(e) => e.set_duration(d),
            Self::SetTransactionLoadSuccess(e) => e.set_duration(d),
            Self::CrcReadSuccess(e) => e.set_duration(d),
            Self::LastCheckpointReadCompleted(e) => e.duration = d,
            Self::CheckpointWriteSuccess(e) => e.duration = d,
            Self::CheckpointWriteFailure(e) => e.duration = d,
            Self::ChecksumWriteSuccess(e) => e.duration = d,
            Self::ChecksumWriteFailure(e) => e.duration = d,

            // Emit-based events already carry their duration, so the span-close hook must not
            // overwrite it.
            Self::LogSegmentLoadSuccess(_)
            | Self::LogSegmentLoadFailure(_)
            | Self::ProtocolMetadataLoadSuccess(_)
            | Self::ProtocolMetadataLoadFailure(_)
            | Self::ScanMetadataCompleted(_)
            | Self::ScanPlanGenerationCompleted(_)
            | Self::StorageListCompleted(_)
            | Self::StorageReadCompleted(_)
            | Self::StorageCopyCompleted(_) => {}

            // These failure events carry no duration.
            Self::TransactionCommitFailure(_)
            | Self::DomainMetadataLoadFailure
            | Self::SetTransactionLoadFailure
            | Self::CrcReadFailure(_) => {}

            // Read events have no duration field.
            Self::JsonReadCompleted(_) | Self::ParquetReadCompleted(_) => {}
        }
    }

    pub(crate) fn record_u64(&mut self, name: &str, value: u64) -> Result<(), &'static str> {
        match self {
            // Variants with u64 fields set during span lifetime.
            Self::SnapshotBuildSuccess(e) => e.record_u64(name, value),
            Self::TransactionCommitSuccess(e) => e.record_u64(name, value),
            Self::DomainMetadataLoadSuccess(e) => e.record_u64(name, value),
            Self::CrcReadSuccess(e) => e.record_u64(name, value),
            Self::CheckpointWriteSuccess(e) => e.record_u64(name, value),
            Self::ChecksumWriteSuccess(e) => e.record_u64(name, value),

            Self::LogSegmentLoadSuccess(_) => Err(LogSegmentLoadSuccess::SPAN_NAME),
            Self::ProtocolMetadataLoadSuccess(_) => Err(ProtocolMetadataLoadSuccess::SPAN_NAME),
            Self::SetTransactionLoadSuccess(_) => Err(SetTransactionLoadSuccess::SPAN_NAME),
            Self::LastCheckpointReadCompleted(_) => Err(LastCheckpointReadCompleted::SPAN_NAME),
            Self::ScanPlanGenerationCompleted(_) => Err(ScanPlanReport::SPAN_NAME),
            Self::ScanMetadataCompleted(_) => Err(ScanMetadataCompleted::SPAN_NAME),
            Self::JsonReadCompleted(_) => Err(JsonReadCompleted::SPAN_NAME),
            Self::ParquetReadCompleted(_) => Err(ParquetReadCompleted::SPAN_NAME),
            Self::StorageListCompleted(_)
            | Self::StorageReadCompleted(_)
            | Self::StorageCopyCompleted(_) => Err(STORAGE_SPAN),

            // Failure events do not record numeric fields.
            Self::LogSegmentLoadFailure(_) => Err(LogSegmentLoadSuccess::SPAN_NAME),
            Self::ProtocolMetadataLoadFailure(_) => Err(ProtocolMetadataLoadSuccess::SPAN_NAME),
            Self::SnapshotBuildFailure(_) => Err(SnapshotBuildSuccess::SPAN_NAME),
            Self::TransactionCommitFailure(_) => Err(TransactionCommitSuccess::SPAN_NAME),
            Self::DomainMetadataLoadFailure => Err(DomainMetadataLoadSuccess::SPAN_NAME),
            Self::SetTransactionLoadFailure => Err(SetTransactionLoadSuccess::SPAN_NAME),
            Self::CrcReadFailure(_) => Err(CrcReadSuccess::SPAN_NAME),
            Self::CheckpointWriteFailure(_) => Err(CheckpointWriteSuccess::SPAN_NAME),
            Self::ChecksumWriteFailure(_) => Err(ChecksumWriteSuccess::SPAN_NAME),
        }
    }

    pub(crate) fn record_bool(&mut self, name: &str, value: bool) -> Result<(), &'static str> {
        match self {
            // Variants with bool fields set during span lifetime.
            Self::TransactionCommitSuccess(e) => e.record_bool(name, value),
            Self::DomainMetadataLoadSuccess(e) => e.record_bool(name, value),
            Self::SetTransactionLoadSuccess(e) => e.record_bool(name, value),

            // No bool fields set during span lifetime — a runtime record() on these is a bug.
            Self::LogSegmentLoadSuccess(_) => Err(LogSegmentLoadSuccess::SPAN_NAME),
            Self::ProtocolMetadataLoadSuccess(_) => Err(ProtocolMetadataLoadSuccess::SPAN_NAME),
            Self::SnapshotBuildSuccess(_) => Err(SnapshotBuildSuccess::SPAN_NAME),
            Self::CrcReadSuccess(_) => Err(CrcReadSuccess::SPAN_NAME),
            Self::LastCheckpointReadCompleted(_) => Err(LastCheckpointReadCompleted::SPAN_NAME),
            Self::CheckpointWriteSuccess(_) => Err(CheckpointWriteSuccess::SPAN_NAME),
            Self::ChecksumWriteSuccess(_) => Err(ChecksumWriteSuccess::SPAN_NAME),
            Self::ScanPlanGenerationCompleted(_) => Err(ScanPlanReport::SPAN_NAME),
            Self::ScanMetadataCompleted(_) => Err(ScanMetadataCompleted::SPAN_NAME),
            Self::JsonReadCompleted(_) => Err(JsonReadCompleted::SPAN_NAME),
            Self::ParquetReadCompleted(_) => Err(ParquetReadCompleted::SPAN_NAME),
            Self::StorageListCompleted(_)
            | Self::StorageReadCompleted(_)
            | Self::StorageCopyCompleted(_) => Err(STORAGE_SPAN),

            // Failure events do not record bool fields.
            Self::LogSegmentLoadFailure(_) => Err(LogSegmentLoadSuccess::SPAN_NAME),
            Self::ProtocolMetadataLoadFailure(_) => Err(ProtocolMetadataLoadSuccess::SPAN_NAME),
            Self::SnapshotBuildFailure(_) => Err(SnapshotBuildSuccess::SPAN_NAME),
            Self::TransactionCommitFailure(_) => Err(TransactionCommitSuccess::SPAN_NAME),
            Self::DomainMetadataLoadFailure => Err(DomainMetadataLoadSuccess::SPAN_NAME),
            Self::SetTransactionLoadFailure => Err(SetTransactionLoadSuccess::SPAN_NAME),
            Self::CrcReadFailure(_) => Err(CrcReadSuccess::SPAN_NAME),
            Self::CheckpointWriteFailure(_) => Err(CheckpointWriteSuccess::SPAN_NAME),
            Self::ChecksumWriteFailure(_) => Err(ChecksumWriteSuccess::SPAN_NAME),
        }
    }

    pub(crate) fn record_str(&mut self, name: &str, value: &str) -> Result<(), &'static str> {
        if let Self::LastCheckpointReadCompleted(e) = self {
            return e.record_str(name, value);
        }
        if name == "failure_reason" {
            if matches!(self, Self::CrcReadSuccess(_) | Self::CrcReadFailure(_)) {
                let reason = value.parse::<CrcReadFailureReason>();
                *self = Self::CrcReadFailure(CrcReadFailure {
                    reason: reason.unwrap_or(CrcReadFailureReason::Error),
                });
                return reason.map(|_| ()).map_err(|_| CrcReadSuccess::SPAN_NAME);
            }
            if let Self::TransactionCommitSuccess(e) = self {
                let table_type = e.table_type;

                *self = Self::TransactionCommitFailure(TransactionCommitFailure {
                    table_type,
                    reason: value.parse().unwrap_or_else(|e| {
                        warn!("Invalid failure_reason '{value}' on span: {e}. Using Error.");
                        CommitFailureReason::Error
                    }),
                });
            }
            return Ok(());
        }
        match self {
            Self::TransactionCommitSuccess(e) => e.record_str(name, value),
            Self::CheckpointWriteSuccess(e) => e.record_str(name, value),
            Self::ChecksumWriteSuccess(e) => e.record_str(name, value),
            _ => Ok(()),
        }
    }

    /// Marks a lifecycle event as failed when its span errors.
    pub(crate) fn into_failure(self) -> Self {
        match self {
            Self::LogSegmentLoadSuccess(e) => Self::LogSegmentLoadFailure(LogSegmentLoadFailure {
                table_type: e.table_type,
                load_type: e.load_type,
                duration: e.duration,
            }),
            Self::ProtocolMetadataLoadSuccess(e) => {
                Self::ProtocolMetadataLoadFailure(ProtocolMetadataLoadFailure {
                    table_type: e.table_type,
                    load_type: e.load_type,
                    duration: e.duration,
                })
            }
            Self::SnapshotBuildSuccess(e) => Self::SnapshotBuildFailure(SnapshotBuildFailure {
                table_type: e.table_type,
                load_type: e.load_type,
                duration: e.duration,
            }),
            Self::TransactionCommitSuccess(e) => {
                Self::TransactionCommitFailure(TransactionCommitFailure {
                    table_type: e.table_type,
                    reason: CommitFailureReason::Error,
                })
            }
            Self::DomainMetadataLoadSuccess(_) => Self::DomainMetadataLoadFailure,
            Self::SetTransactionLoadSuccess(_) => Self::SetTransactionLoadFailure,
            Self::CrcReadSuccess(_) => Self::CrcReadFailure(CrcReadFailure {
                reason: CrcReadFailureReason::Error,
            }),
            Self::LastCheckpointReadCompleted(mut e) => {
                if e.outcome == LastCheckpointReadOutcome::Unknown {
                    e.outcome = LastCheckpointReadOutcome::Error;
                }
                Self::LastCheckpointReadCompleted(e)
            }
            Self::CheckpointWriteSuccess(e) => {
                Self::CheckpointWriteFailure(CheckpointWriteFailure {
                    version: e.version,
                    mode: e.mode,
                    duration: e.duration,
                    processing_stats: e.processing_stats,
                    output_stats: e.output_stats,
                })
            }
            Self::ChecksumWriteSuccess(e) => Self::ChecksumWriteFailure(ChecksumWriteFailure {
                resolution_mode: e.resolution_mode,
                duration: e.duration,
            }),
            // Events with no failure form pass through unchanged.
            // Note: here we list explicitly so adding a lifecycle event without a failure mapping
            //       fails to compile.
            e @ (Self::LogSegmentLoadFailure(_)
            | Self::ProtocolMetadataLoadFailure(_)
            | Self::SnapshotBuildFailure(_)
            | Self::TransactionCommitFailure(_)
            | Self::DomainMetadataLoadFailure
            | Self::SetTransactionLoadFailure
            | Self::CrcReadFailure(_)
            | Self::CheckpointWriteFailure(_)
            | Self::ChecksumWriteFailure(_)
            | Self::JsonReadCompleted(_)
            | Self::ParquetReadCompleted(_)
            | Self::ScanMetadataCompleted(_)
            | Self::ScanPlanGenerationCompleted(_)
            | Self::StorageListCompleted(_)
            | Self::StorageReadCompleted(_)
            | Self::StorageCopyCompleted(_)) => e,
        }
    }
}

impl fmt::Display for MetricEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&serde_json::to_string(self).map_err(|_| fmt::Error)?)
    }
}

impl fmt::Display for KernelEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LogSegmentLoadSuccess(e) => e.fmt(f),
            Self::LogSegmentLoadFailure(e) => e.fmt(f),
            Self::ProtocolMetadataLoadSuccess(e) => e.fmt(f),
            Self::ProtocolMetadataLoadFailure(e) => e.fmt(f),
            Self::SnapshotBuildSuccess(e) => e.fmt(f),
            Self::SnapshotBuildFailure(e) => e.fmt(f),
            Self::TransactionCommitSuccess(e) => e.fmt(f),
            Self::TransactionCommitFailure(e) => e.fmt(f),
            Self::DomainMetadataLoadSuccess(e) => e.fmt(f),
            Self::DomainMetadataLoadFailure => f.write_str("DomainMetadataLoadFailure"),
            Self::SetTransactionLoadSuccess(e) => e.fmt(f),
            Self::SetTransactionLoadFailure => f.write_str("SetTransactionLoadFailure"),
            Self::CrcReadSuccess(e) => e.fmt(f),
            Self::CrcReadFailure(e) => e.fmt(f),
            Self::LastCheckpointReadCompleted(e) => e.fmt(f),
            Self::CheckpointWriteSuccess(e) => e.fmt(f),
            Self::CheckpointWriteFailure(e) => e.fmt(f),
            Self::ChecksumWriteSuccess(e) => e.fmt(f),
            Self::ChecksumWriteFailure(e) => e.fmt(f),
            Self::JsonReadCompleted(e) => e.fmt(f),
            Self::ParquetReadCompleted(e) => e.fmt(f),
            Self::ScanMetadataCompleted(e) => e.fmt(f),
            Self::ScanPlanGenerationCompleted(e) => write!(f, "ScanPlanGenerationCompleted({e})"),
            Self::StorageListCompleted(e) => e.fmt(f),
            Self::StorageReadCompleted(e) => e.fmt(f),
            Self::StorageCopyCompleted(e) => e.fmt(f),
        }
    }
}

/// Result of a successful [`crate::Snapshot::checkpoint`] call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, StrumDisplay, AsRefStr, IntoStaticStr, Serialize)]
#[strum(serialize_all = "snake_case")]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CheckpointWriteOutcome {
    /// The checkpoint was written and the API returned its updated snapshot.
    Written {
        /// Size and action counts from the completed checkpoint write.
        stats: CheckpointWriteStats,
    },
    /// The API returned [`crate::snapshot::CheckpointWriteResult::AlreadyExists`].
    AlreadyExists,
}

/// Checkpoint format and sidecar-writing mode selected during a checkpoint call.
///
/// The mode is retained if preparation or writing fails. It describes the selected work;
/// [`CheckpointOutputStats::num_sidecars_written`] reports how many sidecar writes succeeded.
#[derive(Debug, Clone, Copy, PartialEq, Eq, EnumString, StrumDisplay, AsRefStr, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub enum CheckpointWriteMode {
    /// The call returned before selecting a mode, such as when a checkpoint already exists
    /// or the requested format fails preflight validation.
    NotAttempted,
    /// A V1 checkpoint without sidecars.
    V1,
    /// A V2 checkpoint with file actions in the main checkpoint file.
    V2WithoutSidecars,
    /// A V2 checkpoint using the sidecar-writing path, which may produce zero sidecars.
    V2WithSidecars,
}

/// A [`crate::Snapshot::checkpoint`] call wrote a checkpoint or reported that one already exists.
///
/// [`CheckpointWriteOutcome::Written`] reports completed processing and output. An early
/// [`CheckpointWriteOutcome::AlreadyExists`] reports zero processing and output values;
/// an `AlreadyExists` return after processing starts retains the work performed.
#[derive(Debug, Clone, Serialize)]
pub struct CheckpointWriteSuccess {
    /// Snapshot version being checkpointed.
    pub version: u64,
    /// Whether the call wrote checkpoint data or reported that a checkpoint already exists.
    pub outcome: CheckpointWriteOutcome,
    /// Selected write mode, or [`CheckpointWriteMode::NotAttempted`] for an early return.
    #[serde(serialize_with = "serialization::serialize_display")]
    pub mode: CheckpointWriteMode,
    /// Elapsed time from API entry through checkpoint data writes and size verification.
    ///
    /// Hint publication and returned snapshot construction are excluded. Calls that return
    /// before checkpoint data completion report elapsed time through that return.
    #[serde(
        rename = "duration_ns",
        serialize_with = "serialization::serialize_duration_ns"
    )]
    pub duration: Duration,
    /// Work performed while producing checkpoint batches, including on an AlreadyExists return.
    pub processing_stats: CheckpointProcessingStats,
    /// Output work performed, including on an AlreadyExists return after writing starts.
    pub output_stats: CheckpointOutputStats,
}

/// A [`crate::Snapshot::checkpoint`] call returned an error.
///
/// Processing and output metrics retain work performed before the error and are zero for
/// preflight failures. If hint publication or returned snapshot construction fails after checkpoint
/// data completion, the failure event retains the completed processing and output metrics.
#[derive(Debug, Clone, Serialize)]
pub struct CheckpointWriteFailure {
    /// Snapshot version being checkpointed.
    pub version: u64,
    /// Selected write mode, preserved through the failure.
    #[serde(serialize_with = "serialization::serialize_display")]
    pub mode: CheckpointWriteMode,
    /// Elapsed time through checkpoint data completion or an earlier error.
    ///
    /// Uses the same timing boundary as [`CheckpointWriteSuccess::duration`].
    #[serde(
        rename = "duration_ns",
        serialize_with = "serialization::serialize_duration_ns"
    )]
    pub duration: Duration,
    /// Work performed before the error.
    pub processing_stats: CheckpointProcessingStats,
    /// Output work performed before the error, including successful writes before verification
    /// fails.
    pub output_stats: CheckpointOutputStats,
}

/// Processing times and input action counts for one [`crate::Snapshot::checkpoint`] attempt.
///
/// Timers follow batch processing order: input, reconciliation, statistics transforms, then output
/// preparation. Each measures elapsed time, including engine work and waits, but excludes pulls
/// from earlier stages. Background prefetch may overlap these stages.
///
/// These timings exclude Parquet encoding, output writes, and `_last_checkpoint` publication.
/// Their sum does not represent the total checkpoint duration. Unreached stages report zero;
/// failures retain measurements accumulated before the error.
///
/// Action counts are taken before reconciliation and include discarded actions. If processing
/// fails, counts include the entire received batch. Counts exclude actions generated for the new
/// checkpoint, such as checkpoint metadata and sidecar references.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct CheckpointProcessingStats {
    /// Time setting up and consuming input from original commit files.
    /// Includes reads, decoding, waits, and final or failing iterator calls.
    #[serde(
        rename = "log_tail_input_duration_ns",
        serialize_with = "serialization::serialize_duration_ns"
    )]
    pub log_tail_input_duration: Duration,

    /// Time setting up and consuming the previous checkpoint and its sidecars.
    /// Includes schema/footer reads, sidecar-reference extraction, decoding, waits, and final
    /// or failing iterator calls. Includes JSON main checkpoints as well as Parquet input.
    #[serde(
        rename = "checkpoint_input_duration_ns",
        serialize_with = "serialization::serialize_duration_ns"
    )]
    pub checkpoint_input_duration: Duration,

    /// Time reconciling input actions and building selection vectors.
    #[serde(
        rename = "reconciliation_duration_ns",
        serialize_with = "serialization::serialize_duration_ns"
    )]
    pub reconciliation_duration: Duration,

    /// Time evaluating statistics and partition-value transforms for checkpoint output.
    /// Reuses or converts existing statistics.
    #[serde(
        rename = "stats_transform_duration_ns",
        serialize_with = "serialization::serialize_duration_ns"
    )]
    pub stats_transform_duration: Duration,

    /// Time applying selection vectors to transformed batches.
    ///
    /// With sidecars, also includes projecting and filtering file and non-file actions into
    /// separate batches, and buffering non-file batches for the main checkpoint.
    #[serde(
        rename = "output_preparation_duration_ns",
        serialize_with = "serialization::serialize_duration_ns"
    )]
    pub output_preparation_duration: Duration,

    /// Input Delta log actions from original commit files after the previous checkpoint,
    /// or from version zero when there is no previous checkpoint.
    pub num_actions_from_log_tail: u64,

    /// Input Delta log actions from the previous checkpoint and its sidecars.
    /// Zero when there is no previous checkpoint.
    pub num_actions_from_checkpoint: u64,
}

/// Output work performed by one checkpoint attempt, retained on failures and AlreadyExists returns.
///
/// Timings measure elapsed time, including waits. They exclude `_last_checkpoint` publication.
/// Byte and sidecar counts include only successful Parquet write calls, even if size verification
/// subsequently fails. Bytes uploaded by a failing call are not available from the engine API.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct CheckpointOutputStats {
    /// Parquet writer time, excluding pulls from its input iterator. Includes failing write calls.
    #[serde(
        rename = "parquet_write_duration_ns",
        serialize_with = "serialization::serialize_duration_ns"
    )]
    pub parquet_write_duration: Duration,
    /// Time querying storage metadata and verifying written file sizes, including failures.
    #[serde(
        rename = "verification_duration_ns",
        serialize_with = "serialization::serialize_duration_ns"
    )]
    pub verification_duration: Duration,
    /// Sum of sizes returned by successful Parquet writes of the main checkpoint and new sidecars.
    pub bytes_written: u64,
    /// Sidecars whose Parquet write calls returned successfully.
    pub num_sidecars_written: u64,
}

/// Contents of a completed checkpoint, including referenced sidecars and excluding
/// `_last_checkpoint`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct CheckpointWriteStats {
    /// Main checkpoint size plus every referenced sidecar's size.
    pub size_in_bytes: u64,
    /// Active Add actions across the completed checkpoint.
    pub num_add_files: u64,
    /// Retained Remove actions across the completed checkpoint.
    pub num_remove_files: u64,
    /// Action rows across the main checkpoint and referenced sidecars, including metadata and
    /// sidecar references. This is not the sum of Add and Remove counts.
    pub num_actions: u64,
    /// Total sidecars referenced by the completed checkpoint.
    pub num_sidecars: u64,
}

impl CheckpointWriteSuccess {
    pub(crate) const SPAN_NAME: &'static str = "snap.checkpoint";

    pub(crate) fn from_attrs(attrs: &Attributes<'_>) -> Self {
        let mut event = Self {
            version: 0,
            outcome: CheckpointWriteOutcome::Written {
                stats: CheckpointWriteStats::default(),
            },
            mode: CheckpointWriteMode::NotAttempted,
            duration: Duration::ZERO,
            processing_stats: CheckpointProcessingStats::default(),
            output_stats: CheckpointOutputStats::default(),
        };
        attrs.record(&mut event);
        event
    }

    fn record_u64(&mut self, name: &str, value: u64) -> Result<(), &'static str> {
        match name {
            "version" => self.version = value,
            "duration_ns" => self.duration = Duration::from_nanos(value),
            "log_tail_input_duration_ns" => {
                self.processing_stats.log_tail_input_duration = Duration::from_nanos(value)
            }
            "checkpoint_input_duration_ns" => {
                self.processing_stats.checkpoint_input_duration = Duration::from_nanos(value)
            }
            "reconciliation_duration_ns" => {
                self.processing_stats.reconciliation_duration = Duration::from_nanos(value)
            }
            "stats_transform_duration_ns" => {
                self.processing_stats.stats_transform_duration = Duration::from_nanos(value)
            }
            "output_preparation_duration_ns" => {
                self.processing_stats.output_preparation_duration = Duration::from_nanos(value)
            }
            "num_actions_from_log_tail" => self.processing_stats.num_actions_from_log_tail = value,
            "num_actions_from_checkpoint" => {
                self.processing_stats.num_actions_from_checkpoint = value
            }
            "parquet_write_duration_ns" => {
                self.output_stats.parquet_write_duration = Duration::from_nanos(value)
            }
            "verification_duration_ns" => {
                self.output_stats.verification_duration = Duration::from_nanos(value)
            }
            "bytes_written" => self.output_stats.bytes_written = value,
            "num_sidecars_written" => self.output_stats.num_sidecars_written = value,
            _ => return self.record_write_stats(name, value),
        }
        Ok(())
    }

    fn record_write_stats(&mut self, name: &str, value: u64) -> Result<(), &'static str> {
        let mut stats = match self.outcome {
            CheckpointWriteOutcome::Written { stats } => stats,
            _ => CheckpointWriteStats::default(),
        };
        match name {
            "size_in_bytes" => stats.size_in_bytes = value,
            "num_add_files" => stats.num_add_files = value,
            "num_remove_files" => stats.num_remove_files = value,
            "num_actions" => stats.num_actions = value,
            "num_sidecars" => stats.num_sidecars = value,
            _ => return Err(Self::SPAN_NAME),
        }
        self.outcome = CheckpointWriteOutcome::Written { stats };
        Ok(())
    }

    fn record_str(&mut self, name: &str, value: &str) -> Result<(), &'static str> {
        match name {
            "outcome" if value == CheckpointWriteOutcome::AlreadyExists.as_ref() => {
                self.outcome = CheckpointWriteOutcome::AlreadyExists;
            }
            "mode" => self.mode = value.parse().map_err(|_| Self::SPAN_NAME)?,
            _ => return Err(Self::SPAN_NAME),
        }
        Ok(())
    }
}

impl Visit for CheckpointWriteSuccess {
    fn record_u64(&mut self, field: &Field, value: u64) {
        if field.name() == "version" {
            self.version = value;
        }
    }

    fn record_debug(&mut self, _field: &Field, _value: &dyn fmt::Debug) {}
}

impl fmt::Display for CheckpointWriteSuccess {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "CheckpointWriteSuccess(version={}, outcome={}, mode={}, \
             duration={:?}, processing_stats={:?}, output_stats={:?}",
            self.version,
            self.outcome,
            self.mode,
            self.duration,
            self.processing_stats,
            self.output_stats,
        )?;
        if let CheckpointWriteOutcome::Written { stats } = self.outcome {
            write!(f, ", stats={stats:?}")?;
        }
        f.write_str(")")
    }
}

impl fmt::Display for CheckpointWriteFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "CheckpointWriteFailure(version={}, mode={}, \
             duration={:?}, processing_stats={:?}, output_stats={:?})",
            self.version, self.mode, self.duration, self.processing_stats, self.output_stats,
        )
    }
}

// ====================================================================
// LogSegmentLoad
// ====================================================================
//
// Canonical example for the per-event block pattern. Other events below follow the same
// shape; detailed `///` docs on `from_attrs` and `record_*` live here only.

pub(crate) const LOG_SEGMENT_LOADED_SPAN: &str = "segment.for_snapshot";

/// How the snapshot was constructed.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Default,
    EnumString,
    StrumDisplay,
    AsRefStr,
    IntoStaticStr,
)]
#[strum(serialize_all = "snake_case")]
#[non_exhaustive]
pub enum SnapshotLoadType {
    /// The segment was listed from its base (a checkpoint, else version 0) up to the target. A
    /// fresh snapshot build (`LogSegment::for_snapshot`) reads this way.
    Full,
    /// The build started from an existing snapshot. It may return that snapshot unchanged, replay
    /// newer commits, or rebuild from a newly discovered checkpoint.
    Incremental,
    /// The snapshot was constructed from complete caller-supplied state without asking the engine
    /// to list or read Delta log files.
    SnapshotHint,
    /// Decode fell back here because the span's `load_type` field was unset or unrecognized.
    /// Kernel never emits this deliberately.
    #[default]
    Unknown,
}

impl SnapshotLoadType {
    fn parse_or_unknown(s: &str) -> Self {
        parse_load_type_or_unknown(s)
    }
}

/// How the log segment and protocol/metadata state were loaded.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Default, EnumString, StrumDisplay, AsRefStr, IntoStaticStr,
)]
#[strum(serialize_all = "snake_case")]
#[non_exhaustive]
pub enum LogSegmentLoadType {
    /// The segment was listed from its base through the target version.
    Full,
    /// The segment load started from an existing snapshot. It may reuse that segment, extend it,
    /// or replace it after discovering a newer checkpoint.
    Incremental,
    /// Decode fell back here because the span field was unset or unrecognized.
    #[default]
    Unknown,
}

impl LogSegmentLoadType {
    fn parse_or_unknown(s: &str) -> Self {
        parse_load_type_or_unknown(s)
    }
}

fn parse_load_type_or_unknown<T>(s: &str) -> T
where
    T: Default + FromStr,
    T::Err: fmt::Display,
{
    if s.is_empty() {
        return T::default();
    }
    s.parse().unwrap_or_else(|error| {
        warn!("Invalid load_type '{s}': {error}. Using Unknown.");
        T::default()
    })
}

/// A log segment was listed and assembled for a snapshot.
///
/// All fields are set at emit time (creation attrs).
#[derive(Debug, Clone, Serialize)]
pub struct LogSegmentLoadSuccess {
    #[serde(serialize_with = "serialization::serialize_display")]
    pub table_type: TableType,
    #[serde(serialize_with = "serialization::serialize_display")]
    pub load_type: LogSegmentLoadType,
    pub num_commit_files: u64,
    pub num_checkpoint_files: u64,
    pub num_compaction_files: u64,
    /// How many versions behind the segment's end version the latest on-disk CRC file is, or
    /// `None` if there is no CRC file.
    pub crc_versions_behind: Option<u64>,
    #[serde(
        rename = "duration_ns",
        serialize_with = "serialization::serialize_duration_ns"
    )]
    pub duration: Duration,
}

impl LogSegmentLoadSuccess {
    pub(crate) const SPAN_NAME: &'static str = LOG_SEGMENT_LOADED_SPAN;

    /// Span field for CRC staleness. `None` (no CRC file) encodes as `-1`.
    const CRC_VERSIONS_BEHIND_FIELD: &'static str = "crc_versions_behind";

    fn encode_crc_versions_behind(v: Option<u64>) -> i64 {
        v.map_or(-1, |n| n as i64)
    }

    fn decode_crc_versions_behind(v: i64) -> Option<u64> {
        u64::try_from(v).ok()
    }

    /// The default seed [`Self::from_attrs`] populates from span fields.
    fn empty() -> Self {
        Self {
            table_type: TableType::from_catalog_managed(false),
            load_type: LogSegmentLoadType::default(),
            num_commit_files: 0,
            num_checkpoint_files: 0,
            num_compaction_files: 0,
            crc_versions_behind: None,
            duration: Duration::ZERO,
        }
    }

    pub(crate) fn from_attrs(attrs: &Attributes<'_>) -> Self {
        let mut event = Self::empty();
        attrs.record(&mut event);
        event
    }
}

impl Visit for LogSegmentLoadSuccess {
    fn record_bool(&mut self, field: &Field, value: bool) {
        if field.name() == IS_CATALOG_MANAGED_FIELD {
            self.table_type = TableType::from_catalog_managed(value);
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "load_type" {
            self.load_type = LogSegmentLoadType::parse_or_unknown(value);
        }
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        match field.name() {
            "duration_ns" => self.duration = Duration::from_nanos(value),
            "num_commit_files" => self.num_commit_files = value,
            "num_checkpoint_files" => self.num_checkpoint_files = value,
            "num_compaction_files" => self.num_compaction_files = value,
            _ => {}
        }
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        if field.name() == Self::CRC_VERSIONS_BEHIND_FIELD {
            self.crc_versions_behind = Self::decode_crc_versions_behind(value);
        }
    }

    fn record_debug(&mut self, _field: &Field, _value: &dyn fmt::Debug) {}
}

impl fmt::Display for LogSegmentLoadSuccess {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            table_type,
            load_type,
            duration,
            num_commit_files,
            num_checkpoint_files,
            num_compaction_files,
            crc_versions_behind,
        } = self;
        write!(
            f,
            "LogSegmentLoadSuccess(table_type={table_type}, \
             load_type={load_type}, \
             duration={duration:?}, commits={num_commit_files}, \
             checkpoints={num_checkpoint_files}, compactions={num_compaction_files}, \
             crc_versions_behind={crc_versions_behind:?})"
        )
    }
}

/// Listing the log segment for a snapshot failed.
#[derive(Debug, Clone, Serialize)]
pub struct LogSegmentLoadFailure {
    #[serde(serialize_with = "serialization::serialize_display")]
    pub table_type: TableType,
    #[serde(serialize_with = "serialization::serialize_display")]
    pub load_type: LogSegmentLoadType,
    /// Elapsed wall-clock time before the operation failed.
    #[serde(
        rename = "duration_ns",
        serialize_with = "serialization::serialize_duration_ns"
    )]
    pub duration: Duration,
}

impl fmt::Display for LogSegmentLoadFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "LogSegmentLoadFailure(table_type={}, \
             load_type={}, duration={:?})",
            self.table_type, self.load_type, self.duration
        )
    }
}

// ====================================================================
// ProtocolMetadataLoad
// ====================================================================

pub(crate) const PROTOCOL_METADATA_LOADED_SPAN: &str = "segment.read_metadata";

/// How a snapshot load resolved Protocol and Metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq, EnumString, StrumDisplay, AsRefStr, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
#[non_exhaustive]
pub enum ProtocolMetadataSource {
    /// A CRC already sat at the target version; used as-is with zero replay.
    CrcAtTarget,
    /// A stale CRC was advanced to the target version by reverse replay.
    CrcAdvancedByReplay,
    /// A stale CRC seeded a pruned P&M replay of the commits above it (falling back to the
    /// CRC's own P&M when the pruned replay found no newer Protocol or Metadata).
    CrcSeededPmOnlyReplay,
    /// No CRC baseline; P&M came from log replay (full history on a fresh load, or the new
    /// commits on an incremental load).
    FullReplay,
    /// Decode fell back here because the span's `pm_source` field was unset or unrecognized.
    /// Kernel never emits this deliberately.
    Unknown,
}

impl ProtocolMetadataSource {
    fn parse_or_unknown(s: &str) -> Self {
        if s.is_empty() {
            return Self::Unknown;
        }
        Self::from_str(s).unwrap_or_else(|e| {
            warn!("Invalid pm_source '{s}': {e}. Using Unknown.");
            Self::Unknown
        })
    }
}

/// Protocol and metadata actions were resolved for a snapshot.
///
/// All fields are set at emit time (creation attrs).
#[derive(Debug, Clone, Serialize)]
pub struct ProtocolMetadataLoadSuccess {
    #[serde(serialize_with = "serialization::serialize_display")]
    pub table_type: TableType,
    #[serde(serialize_with = "serialization::serialize_display")]
    pub load_type: LogSegmentLoadType,
    #[serde(serialize_with = "serialization::serialize_display")]
    pub source: ProtocolMetadataSource,
    #[serde(
        rename = "duration_ns",
        serialize_with = "serialization::serialize_duration_ns"
    )]
    pub duration: Duration,
}

impl ProtocolMetadataLoadSuccess {
    pub(crate) const SPAN_NAME: &'static str = PROTOCOL_METADATA_LOADED_SPAN;

    /// The all-unset seed that [`Self::from_attrs`] fills in as span fields arrive. Each field
    /// here is the value used when its span field is absent.
    fn empty() -> Self {
        Self {
            table_type: TableType::from_catalog_managed(false),
            load_type: LogSegmentLoadType::default(),
            source: ProtocolMetadataSource::Unknown,
            duration: Duration::ZERO,
        }
    }

    pub(crate) fn from_attrs(attrs: &Attributes<'_>) -> Self {
        let mut event = Self::empty();
        attrs.record(&mut event);
        event
    }
}

impl Visit for ProtocolMetadataLoadSuccess {
    fn record_bool(&mut self, field: &Field, value: bool) {
        if field.name() == IS_CATALOG_MANAGED_FIELD {
            self.table_type = TableType::from_catalog_managed(value);
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        match field.name() {
            "load_type" => self.load_type = LogSegmentLoadType::parse_or_unknown(value),
            "pm_source" => self.source = ProtocolMetadataSource::parse_or_unknown(value),
            _ => {}
        }
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        if field.name() == "duration_ns" {
            self.duration = Duration::from_nanos(value);
        }
    }

    fn record_debug(&mut self, _field: &Field, _value: &dyn fmt::Debug) {}
}

impl fmt::Display for ProtocolMetadataLoadSuccess {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            table_type,
            load_type,
            source,
            duration,
        } = self;
        write!(
            f,
            "ProtocolMetadataLoadSuccess(table_type={table_type}, \
             load_type={load_type}, source={source}, \
             duration={duration:?})"
        )
    }
}

/// Reading protocol and metadata from the log failed.
#[derive(Debug, Clone, Serialize)]
pub struct ProtocolMetadataLoadFailure {
    #[serde(serialize_with = "serialization::serialize_display")]
    pub table_type: TableType,
    #[serde(serialize_with = "serialization::serialize_display")]
    pub load_type: LogSegmentLoadType,
    /// Elapsed wall-clock time before the operation failed.
    #[serde(
        rename = "duration_ns",
        serialize_with = "serialization::serialize_duration_ns"
    )]
    pub duration: Duration,
}

impl fmt::Display for ProtocolMetadataLoadFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ProtocolMetadataLoadFailure(table_type={}, \
             load_type={}, duration={:?})",
            self.table_type, self.load_type, self.duration
        )
    }
}

// ====================================================================
// SnapshotBuild
// ====================================================================

pub(crate) const SNAPSHOT_COMPLETED_SPAN: &str = "snap.build";

/// A snapshot was built successfully.
#[derive(Debug, Clone, Serialize)]
pub struct SnapshotBuildSuccess {
    #[serde(serialize_with = "serialization::serialize_display")]
    pub table_type: TableType,
    #[serde(serialize_with = "serialization::serialize_display")]
    pub load_type: SnapshotLoadType,

    // === Set during span lifetime ===
    pub version: u64,

    // === Set on span close ===
    #[serde(
        rename = "duration_ns",
        serialize_with = "serialization::serialize_duration_ns"
    )]
    pub duration: Duration,
}

impl SnapshotBuildSuccess {
    pub(crate) const SPAN_NAME: &'static str = SNAPSHOT_COMPLETED_SPAN;

    pub(crate) fn from_attrs(attrs: &Attributes<'_>) -> Self {
        Self {
            table_type: TableType::from_catalog_managed(read_is_catalog_managed(attrs)),
            load_type: load_type_from_attrs(attrs),
            version: 0,
            duration: Duration::default(),
        }
    }

    pub(crate) fn record_u64(&mut self, name: &str, value: u64) -> Result<(), &'static str> {
        match name {
            "version" => self.version = value,
            _ => return Err(Self::SPAN_NAME),
        }
        Ok(())
    }

    pub(crate) fn set_duration(&mut self, d: Duration) {
        self.duration = d;
    }
}

impl fmt::Display for SnapshotBuildSuccess {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            table_type,
            load_type,
            version,
            duration,
        } = self;
        write!(
            f,
            "SnapshotBuildSuccess(table_type={table_type}, \
             load_type={load_type}, version={version}, \
             duration={duration:?})"
        )
    }
}

// ====================================================================
// SnapshotBuildFailure
// ====================================================================

/// Building a snapshot failed.
#[derive(Debug, Clone, Serialize)]
pub struct SnapshotBuildFailure {
    #[serde(serialize_with = "serialization::serialize_display")]
    pub table_type: TableType,
    #[serde(serialize_with = "serialization::serialize_display")]
    pub load_type: SnapshotLoadType,
    /// Elapsed wall-clock time before the operation failed.
    #[serde(
        rename = "duration_ns",
        serialize_with = "serialization::serialize_duration_ns"
    )]
    pub duration: Duration,
}

impl fmt::Display for SnapshotBuildFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "SnapshotBuildFailure(table_type={}, \
             load_type={}, duration={:?})",
            self.table_type, self.load_type, self.duration
        )
    }
}

// ====================================================================
// TransactionCommit
// ====================================================================

pub(crate) const TRANSACTION_COMMIT_SPAN: &str = "txn.commit";

/// A transaction was committed successfully.
#[derive(Debug, Clone, Serialize)]
pub struct TransactionCommitSuccess {
    #[serde(serialize_with = "serialization::serialize_display")]
    pub table_type: TableType,
    pub commit_version: u64,

    // === Set during span lifetime ===
    pub num_add_files: u64,
    pub num_remove_files: u64,
    pub num_dv_updates: u64,
    pub add_files_bytes: u64,
    pub remove_files_bytes: u64,
    pub is_blind_append: bool,
    pub data_change: bool,
    pub operation: Option<String>,
    /// Time assembling and validating the commit, before the committer call.
    #[serde(
        rename = "prepare_duration_ns",
        serialize_with = "serialization::serialize_duration_ns"
    )]
    pub prepare_duration: Duration,
    /// Time in the committer's `commit()` call.
    #[serde(
        rename = "committer_duration_ns",
        serialize_with = "serialization::serialize_duration_ns"
    )]
    pub committer_duration: Duration,

    // === Set on span close ===
    #[serde(
        rename = "total_duration_ns",
        serialize_with = "serialization::serialize_duration_ns"
    )]
    pub total_duration: Duration,
}

impl TransactionCommitSuccess {
    pub(crate) const SPAN_NAME: &'static str = TRANSACTION_COMMIT_SPAN;

    pub(crate) fn from_attrs(attrs: &Attributes<'_>) -> Self {
        let mut v = TransactionCommitAttrs::default();
        attrs.record(&mut v);
        Self {
            table_type: TableType::from_catalog_managed(read_is_catalog_managed(attrs)),
            commit_version: v.commit_version,
            num_add_files: 0,
            num_remove_files: 0,
            num_dv_updates: 0,
            add_files_bytes: 0,
            remove_files_bytes: 0,
            is_blind_append: false,
            data_change: false,
            operation: None,
            prepare_duration: Duration::default(),
            committer_duration: Duration::default(),
            total_duration: Duration::default(),
        }
    }

    pub(crate) fn record_u64(&mut self, name: &str, value: u64) -> Result<(), &'static str> {
        match name {
            "num_add_files" => self.num_add_files = value,
            "num_remove_files" => self.num_remove_files = value,
            "num_dv_updates" => self.num_dv_updates = value,
            "add_files_bytes" => self.add_files_bytes = value,
            "remove_files_bytes" => self.remove_files_bytes = value,
            "prepare_duration_ns" => self.prepare_duration = Duration::from_nanos(value),
            "committer_duration_ns" => self.committer_duration = Duration::from_nanos(value),
            _ => return Err(Self::SPAN_NAME),
        }
        Ok(())
    }

    pub(crate) fn record_bool(&mut self, name: &str, value: bool) -> Result<(), &'static str> {
        match name {
            "is_blind_append" => self.is_blind_append = value,
            "data_change" => self.data_change = value,
            _ => return Err(Self::SPAN_NAME),
        }
        Ok(())
    }

    pub(crate) fn record_str(&mut self, name: &str, value: &str) -> Result<(), &'static str> {
        match name {
            "operation" => self.operation = Some(value.to_string()),
            _ => return Err(Self::SPAN_NAME),
        }
        Ok(())
    }

    pub(crate) fn set_duration(&mut self, d: Duration) {
        self.total_duration = d;
    }
}

impl fmt::Display for TransactionCommitSuccess {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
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
        } = self;
        write!(
            f,
            "TransactionCommitSuccess(table_type={table_type}, \
             version={commit_version}, \
             total_duration={total_duration:?}, prepare={prepare_duration:?}, committer={committer_duration:?}, \
             add_files={num_add_files}, remove_files={num_remove_files}, dv_updates={num_dv_updates}, \
             add_bytes={add_files_bytes}, remove_bytes={remove_files_bytes}, \
             is_blind_append={is_blind_append}, data_change={data_change}, operation={operation:?})"
        )
    }
}

/// Why a transaction commit did not succeed.
///
/// Serializes to its `snake_case` name for the `failure_reason` span field (e.g.
/// `RetryableIo` -> `"retryable_io"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, EnumString, StrumDisplay, AsRefStr, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub enum CommitFailureReason {
    /// The commit conflicted with a concurrently committed version.
    Conflict,
    /// A retryable IO error occurred during the commit.
    RetryableIo,
    /// A terminal (non-retryable) error occurred.
    Error,
}

/// A transaction commit did not succeed; `reason` distinguishes conflict, retryable IO, and
/// terminal errors.
#[derive(Debug, Clone, Serialize)]
pub struct TransactionCommitFailure {
    #[serde(serialize_with = "serialization::serialize_display")]
    pub table_type: TableType,
    #[serde(serialize_with = "serialization::serialize_display")]
    pub reason: CommitFailureReason,
}

impl fmt::Display for TransactionCommitFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { table_type, reason } = self;
        write!(
            f,
            "TransactionCommitFailure(table_type={table_type}, \
             reason={reason})"
        )
    }
}

#[derive(Default)]
struct TransactionCommitAttrs {
    commit_version: u64,
}

impl Visit for TransactionCommitAttrs {
    fn record_u64(&mut self, field: &Field, value: u64) {
        if field.name() == "commit_version" {
            self.commit_version = value;
        }
    }

    fn record_debug(&mut self, _field: &Field, _value: &dyn fmt::Debug) {}
}

// ====================================================================
// DomainMetadataLoad
// ====================================================================

pub(crate) const DOMAIN_METADATA_LOADED_SPAN: &str = "snap.get_domain_metadata";

/// Emitted once per domain metadata load, whether served from the CRC cache (`from_cache`) or
/// from a log replay. Covers connector-issued loads of user domains and kernel-internal loads of
/// system (`delta.*`) domains such as clustering or row tracking.
#[derive(Debug, Clone, Serialize)]
pub struct DomainMetadataLoadSuccess {
    // === Set during span lifetime ===
    pub from_cache: bool,
    pub num_domains_returned: u64,

    // === Set on span close ===
    #[serde(
        rename = "duration_ns",
        serialize_with = "serialization::serialize_duration_ns"
    )]
    pub duration: Duration,
}

impl DomainMetadataLoadSuccess {
    pub(crate) const SPAN_NAME: &'static str = DOMAIN_METADATA_LOADED_SPAN;

    pub(crate) fn from_attrs(_attrs: &Attributes<'_>) -> Self {
        Self {
            from_cache: false,
            num_domains_returned: 0,
            duration: Duration::default(),
        }
    }

    pub(crate) fn record_u64(&mut self, name: &str, value: u64) -> Result<(), &'static str> {
        match name {
            "num_domains_returned" => self.num_domains_returned = value,
            _ => return Err(Self::SPAN_NAME),
        }
        Ok(())
    }

    pub(crate) fn record_bool(&mut self, name: &str, value: bool) -> Result<(), &'static str> {
        match name {
            "from_cache" => self.from_cache = value,
            _ => return Err(Self::SPAN_NAME),
        }
        Ok(())
    }

    pub(crate) fn set_duration(&mut self, d: Duration) {
        self.duration = d;
    }
}

impl fmt::Display for DomainMetadataLoadSuccess {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            from_cache,
            num_domains_returned,
            duration,
        } = self;
        write!(
            f,
            "DomainMetadataLoadSuccess(duration={duration:?}, from_cache={from_cache}, \
             num_domains_returned={num_domains_returned})"
        )
    }
}

// ====================================================================
// SetTransactionLoad
// ====================================================================

pub(crate) const SET_TRANSACTION_LOADED_SPAN: &str = "snap.get_app_id_version";

/// Emitted once per `SetTransaction` (app id) load, whether served from the CRC cache
/// (`from_cache`) or from a log replay. `found` is true when the app id has a committed
/// transaction version, false when none exists or the existing one is expired.
#[derive(Debug, Clone, Serialize)]
pub struct SetTransactionLoadSuccess {
    // === Set during span lifetime ===
    pub from_cache: bool,
    pub found: bool,

    // === Set on span close ===
    #[serde(
        rename = "duration_ns",
        serialize_with = "serialization::serialize_duration_ns"
    )]
    pub duration: Duration,
}

impl SetTransactionLoadSuccess {
    pub(crate) const SPAN_NAME: &'static str = SET_TRANSACTION_LOADED_SPAN;

    pub(crate) fn from_attrs(_attrs: &Attributes<'_>) -> Self {
        Self {
            from_cache: false,
            found: false,
            duration: Duration::default(),
        }
    }

    pub(crate) fn record_bool(&mut self, name: &str, value: bool) -> Result<(), &'static str> {
        match name {
            "from_cache" => self.from_cache = value,
            "found" => self.found = value,
            _ => return Err(Self::SPAN_NAME),
        }
        Ok(())
    }

    pub(crate) fn set_duration(&mut self, d: Duration) {
        self.duration = d;
    }
}

impl fmt::Display for SetTransactionLoadSuccess {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            from_cache,
            found,
            duration,
        } = self;
        write!(
            f,
            "SetTransactionLoadSuccess(duration={duration:?}, from_cache={from_cache}, found={found})"
        )
    }
}

// ====================================================================
// CrcRead
// ====================================================================

pub(crate) const CRC_READ_COMPLETED_SPAN: &str = "crc_read_completed";

/// A CRC file was read and parsed successfully. `bytes_read` is the raw byte count from storage.
#[derive(Debug, Clone, Serialize)]
pub struct CrcReadSuccess {
    // === Set during span lifetime ===
    pub bytes_read: u64,

    // === Set on span close ===
    #[serde(
        rename = "duration_ns",
        serialize_with = "serialization::serialize_duration_ns"
    )]
    pub duration: Duration,
}

impl CrcReadSuccess {
    pub(crate) const SPAN_NAME: &'static str = CRC_READ_COMPLETED_SPAN;

    pub(crate) fn from_attrs(_attrs: &Attributes<'_>) -> Self {
        Self {
            bytes_read: 0,
            duration: Duration::default(),
        }
    }

    pub(crate) fn record_u64(&mut self, name: &str, value: u64) -> Result<(), &'static str> {
        match name {
            "bytes_read" => self.bytes_read = value,
            _ => return Err(Self::SPAN_NAME),
        }
        Ok(())
    }

    pub(crate) fn set_duration(&mut self, d: Duration) {
        self.duration = d;
    }
}

impl fmt::Display for CrcReadSuccess {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            duration,
            bytes_read,
        } = self;
        write!(
            f,
            "CrcReadSuccess(duration={duration:?}, bytes={bytes_read})"
        )
    }
}

/// Why an attempted CRC read could not provide a usable checksum.
#[derive(Debug, Clone, Copy, PartialEq, Eq, EnumString, StrumDisplay, AsRefStr, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
#[non_exhaustive]
pub enum CrcReadFailureReason {
    /// Storage reported that the requested CRC file was absent.
    NotFound,
    /// Storage returned no data or a zero-byte file.
    Empty,
    /// The file could not be decoded or failed CRC validation.
    Parsing,
    /// The read failed for another reason.
    Error,
    /// The read was cancelled; cancellation propagates instead of falling back.
    Cancelled,
}

/// An attempted CRC read failed. Non-cancellation failures allow the caller to replay the log.
///
/// An absent CRC in a log listing does not cause a read attempt or emit this event.
#[derive(Debug, Clone, Serialize)]
pub struct CrcReadFailure {
    /// The reason the CRC could not be used.
    #[serde(serialize_with = "serialization::serialize_display")]
    pub reason: CrcReadFailureReason,
}

impl fmt::Display for CrcReadFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { reason } = self;
        write!(f, "CrcReadFailure(reason={reason})")
    }
}

// ====================================================================
// LastCheckpointRead
// ====================================================================

pub(crate) const LAST_CHECKPOINT_READ_SPAN: &str = "last_checkpoint.read";

/// Result of an attempt to read and validate a `_last_checkpoint` hint.
///
/// This describes the hint read, not whether the enclosing snapshot operation succeeded.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Default, EnumString, StrumDisplay, AsRefStr, IntoStaticStr,
)]
#[strum(serialize_all = "snake_case")]
pub enum LastCheckpointReadOutcome {
    /// The hint was parsed and retained. It may still name a checkpoint the caller cannot use.
    Success,
    /// Storage reported that the hint file was absent.
    ///
    /// An iterator-level file-not-found returns no hint; a top-level storage error propagates.
    NotFound,
    /// The hint was empty, malformed, or discarded by hint validation.
    Invalid,
    /// The attempt returned another error, including cancellation.
    Error,
    /// The outcome was not recorded or its metric label was unrecognized.
    #[default]
    Unknown,
}

/// A `_last_checkpoint` read attempt completed, including attempts returning no hint or an error.
///
/// Reporters can count attempts and record latency using [`Self::outcome`] as a label. Missing
/// and invalid hints normally allow the caller to fall back to listing the log.
#[derive(Debug, Clone, Serialize)]
pub struct LastCheckpointReadCompleted {
    /// Result of reading and validating the hint.
    #[serde(serialize_with = "serialization::serialize_display")]
    pub outcome: LastCheckpointReadOutcome,
    /// Wall-clock time from entry through return, including storage access, parsing, and
    /// validation.
    #[serde(
        rename = "duration_ns",
        serialize_with = "serialization::serialize_duration_ns"
    )]
    pub duration: Duration,
}

impl LastCheckpointReadCompleted {
    pub(crate) const SPAN_NAME: &'static str = LAST_CHECKPOINT_READ_SPAN;

    pub(crate) fn from_attrs(_attrs: &Attributes<'_>) -> Self {
        Self {
            outcome: LastCheckpointReadOutcome::Unknown,
            duration: Duration::ZERO,
        }
    }

    fn record_str(&mut self, name: &str, value: &str) -> Result<(), &'static str> {
        if name != "outcome" {
            return Err(Self::SPAN_NAME);
        }
        match value.parse() {
            Ok(outcome) => {
                self.outcome = outcome;
                Ok(())
            }
            Err(_) => {
                self.outcome = LastCheckpointReadOutcome::Unknown;
                Err(Self::SPAN_NAME)
            }
        }
    }
}

impl fmt::Display for LastCheckpointReadCompleted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { outcome, duration } = self;
        write!(
            f,
            "LastCheckpointReadCompleted(outcome={outcome}, duration={duration:?})"
        )
    }
}

// ====================================================================
// ChecksumWrite
// ====================================================================

pub(crate) const CHECKSUM_WRITE_SPAN: &str = "snap.write_checksum";

/// Outcome of a successful [`crate::Snapshot::write_checksum`] call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, AsRefStr, StrumDisplay, Serialize)]
#[strum(serialize_all = "snake_case")]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ChecksumWriteOutcome {
    /// The CRC was written and the updated snapshot was constructed successfully.
    Written {
        /// Exact serialized UTF-8 byte count written by this call.
        bytes_written: u64,
    },
    /// The CRC already existed, including a concurrent writer winning the storage race.
    AlreadyExists,
}

/// CRC construction path selected during [`crate::Snapshot::write_checksum`].
///
/// Reusing a CRC already at the snapshot version is [`Self::Cached`], regardless of how it was
/// constructed. The selected mode is retained on failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, AsRefStr, StrumDisplay, EnumString)]
#[strum(serialize_all = "snake_case")]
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

/// A [`crate::Snapshot::write_checksum`] call succeeded, writing a CRC or finding one already
/// present.
#[derive(Debug, Clone, Serialize)]
pub struct ChecksumWriteSuccess {
    /// Final result returned by the API.
    pub outcome: ChecksumWriteOutcome,
    /// CRC construction path selected during this call.
    #[serde(serialize_with = "serialization::serialize_display")]
    pub resolution_mode: ChecksumWriteResolutionMode,
    /// Wall-clock time from API entry to return.
    #[serde(
        rename = "duration_ns",
        serialize_with = "serialization::serialize_duration_ns"
    )]
    pub duration: Duration,
}

impl ChecksumWriteSuccess {
    pub(crate) const SPAN_NAME: &'static str = CHECKSUM_WRITE_SPAN;

    pub(crate) fn from_attrs(_attrs: &Attributes<'_>) -> Self {
        Self {
            outcome: ChecksumWriteOutcome::Written { bytes_written: 0 },
            resolution_mode: ChecksumWriteResolutionMode::NotAttempted,
            duration: Duration::default(),
        }
    }

    fn record_u64(&mut self, name: &str, value: u64) -> Result<(), &'static str> {
        match name {
            "bytes_written" => {
                self.outcome = ChecksumWriteOutcome::Written {
                    bytes_written: value,
                }
            }
            _ => return Err(Self::SPAN_NAME),
        }
        Ok(())
    }

    fn record_str(&mut self, name: &str, value: &str) -> Result<(), &'static str> {
        match name {
            "outcome" if value == ChecksumWriteOutcome::AlreadyExists.as_ref() => {
                self.outcome = ChecksumWriteOutcome::AlreadyExists;
            }
            "resolution_mode" => {
                self.resolution_mode = value.parse().map_err(|_| Self::SPAN_NAME)?;
            }
            _ => return Err(Self::SPAN_NAME),
        }
        Ok(())
    }
}

impl fmt::Display for ChecksumWriteSuccess {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            outcome,
            resolution_mode,
            duration,
        } = self;
        write!(
            f,
            "ChecksumWriteSuccess(outcome={outcome}, resolution_mode={resolution_mode}, \
             duration={duration:?}"
        )?;
        if let ChecksumWriteOutcome::Written { bytes_written } = outcome {
            write!(f, ", bytes_written={bytes_written}")?;
        }
        f.write_str(")")
    }
}

/// A [`crate::Snapshot::write_checksum`] call failed.
///
/// The CRC may have been written before construction of the returned snapshot failed.
#[derive(Debug, Clone, Serialize)]
pub struct ChecksumWriteFailure {
    /// CRC construction path selected before the error.
    #[serde(serialize_with = "serialization::serialize_display")]
    pub resolution_mode: ChecksumWriteResolutionMode,
    /// Wall-clock time from API entry to return.
    #[serde(
        rename = "duration_ns",
        serialize_with = "serialization::serialize_duration_ns"
    )]
    pub duration: Duration,
}

impl fmt::Display for ChecksumWriteFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            resolution_mode,
            duration,
        } = self;
        write!(
            f,
            "ChecksumWriteFailure(resolution_mode={resolution_mode}, duration={duration:?})"
        )
    }
}

// ====================================================================
// JsonReadCompleted
// ====================================================================

/// Emitted once per `JsonHandler::read_json_files` call when the returned iterator is fully
/// consumed or dropped. `bytes_read` is the sum of on-disk `FileMeta::size`, not the
/// deserialized payload size.
#[derive(Debug, Clone, Serialize)]
pub struct JsonReadCompleted {
    // === Set on span creation ===
    pub num_files: u64,
    pub bytes_read: u64,
}

impl JsonReadCompleted {
    pub(crate) const SPAN_NAME: &'static str = "json_read_completed";

    pub(crate) fn from_attrs(attrs: &Attributes<'_>) -> Self {
        let mut v = FileReadAttrs::default();
        attrs.record(&mut v);
        Self {
            num_files: v.num_files,
            bytes_read: v.bytes_read,
        }
    }
}

impl fmt::Display for JsonReadCompleted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            num_files,
            bytes_read,
        } = self;
        write!(
            f,
            "JsonReadCompleted(files={num_files}, bytes={bytes_read})"
        )
    }
}

// ====================================================================
// ParquetReadCompleted
// ====================================================================

/// Emitted once per `ParquetHandler::read_parquet_files` call when the returned iterator is
/// fully consumed or dropped. `bytes_read` is the sum of on-disk `FileMeta::size`, not the
/// deserialized payload size.
#[derive(Debug, Clone, Serialize)]
pub struct ParquetReadCompleted {
    // === Set on span creation ===
    pub num_files: u64,
    pub bytes_read: u64,
}

impl ParquetReadCompleted {
    pub(crate) const SPAN_NAME: &'static str = "parquet_read_completed";

    pub(crate) fn from_attrs(attrs: &Attributes<'_>) -> Self {
        let mut v = FileReadAttrs::default();
        attrs.record(&mut v);
        Self {
            num_files: v.num_files,
            bytes_read: v.bytes_read,
        }
    }
}

impl fmt::Display for ParquetReadCompleted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            num_files,
            bytes_read,
        } = self;
        write!(
            f,
            "ParquetReadCompleted(files={num_files}, bytes={bytes_read})"
        )
    }
}

/// Shared attribute decoder for `JsonReadCompleted` and `ParquetReadCompleted`.
#[derive(Default)]
struct FileReadAttrs {
    num_files: u64,
    bytes_read: u64,
}

impl Visit for FileReadAttrs {
    fn record_u64(&mut self, field: &Field, value: u64) {
        match field.name() {
            "num_files" => self.num_files = value,
            "bytes_read" => self.bytes_read = value,
            _ => {}
        }
    }
    fn record_debug(&mut self, _field: &Field, _value: &dyn fmt::Debug) {}
}

// ====================================================================
// ScanMetadataCompleted
// ====================================================================

/// Identifies which scan execution path produced a scan metadata metrics event.
///
/// Serializes to the explicit `serialize` name on each variant for the `scan_type` span field
/// (e.g. `SequentialPhase` -> `"sequential"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, EnumString, StrumDisplay, AsRefStr, IntoStaticStr)]
pub enum ScanType {
    /// Sequential phase of [`crate::scan::Scan::parallel_scan_metadata`].
    #[strum(serialize = "sequential")]
    SequentialPhase,
    /// Parallel phase of [`crate::scan::Scan::parallel_scan_metadata`].
    #[strum(serialize = "parallel")]
    ParallelPhase,
    /// Scan metadata from [`crate::scan::Scan::scan_metadata`].
    #[strum(serialize = "full")]
    Full,
}

impl ScanType {
    fn parse_lenient(s: &str) -> Self {
        Self::from_str(s).unwrap_or_else(|e| {
            warn!("Invalid scan_type '{s}' on span: {e}. Using Full.");
            Self::Full
        })
    }
}

// ====================================================================
// SnapshotLoadMetricContext and shared span fields
// ====================================================================

/// The `is_catalog_managed` bool span field carried by every event that records it. It is the
/// confirmed protocol value, except on snapshot-load events, which use the requested mode because
/// the on-disk protocol is not known that early (see `SnapshotBuilder::build`).
pub(crate) const IS_CATALOG_MANAGED_FIELD: &str = "is_catalog_managed";

/// Whether a table is path-based or catalog-managed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub enum TableType {
    /// Loaded without catalog involvement; commits live directly in the Delta log.
    #[default]
    PathBased,
    /// Backed by a managing catalog.
    CatalogManaged,
}

impl TableType {
    #[internal_api]
    pub(crate) fn from_catalog_managed(is_catalog_managed: bool) -> Self {
        if is_catalog_managed {
            Self::CatalogManaged
        } else {
            Self::PathBased
        }
    }

    pub(crate) fn is_catalog_managed(self) -> bool {
        self == Self::CatalogManaged
    }
}

impl fmt::Display for TableType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::PathBased => "path_based",
            Self::CatalogManaged => "catalog_managed",
        })
    }
}

/// Operation-scoped values threaded through the snapshot-load chain to label its metric events.
#[derive(Debug, Clone)]
pub struct SnapshotLoadMetricContext {
    pub(crate) operation_id: MetricId,
    pub(crate) correlation_id: Option<Arc<str>>,
    pub(crate) is_catalog_managed: bool,
    pub(crate) load_type: SnapshotLoadType,
}

#[cfg(test)]
impl SnapshotLoadMetricContext {
    /// A context seeded with a nil `operation_id` for tests that exercise the load chain without
    /// asserting on the id.
    pub(crate) fn for_test() -> Self {
        Self {
            operation_id: MetricId::nil(),
            correlation_id: None,
            is_catalog_managed: false,
            load_type: SnapshotLoadType::default(),
        }
    }
}

pub(crate) fn read_is_catalog_managed(attrs: &Attributes<'_>) -> bool {
    #[derive(Default)]
    struct V(bool);
    impl Visit for V {
        fn record_bool(&mut self, field: &Field, value: bool) {
            if field.name() == IS_CATALOG_MANAGED_FIELD {
                self.0 = value;
            }
        }
        fn record_debug(&mut self, _field: &Field, _value: &dyn fmt::Debug) {}
    }
    let mut v = V::default();
    attrs.record(&mut v);
    v.0
}

/// The `correlation_id` string span field carried by every event that records it. Empty means the
/// caller did not supply one.
pub(crate) const CORRELATION_ID_FIELD: &str = "correlation_id";

pub(crate) fn load_type_from_attrs(attrs: &Attributes<'_>) -> SnapshotLoadType {
    #[derive(Default)]
    struct V(SnapshotLoadType);
    impl Visit for V {
        fn record_str(&mut self, field: &Field, value: &str) {
            if field.name() == "load_type" {
                self.0 = SnapshotLoadType::parse_or_unknown(value);
            }
        }
        fn record_debug(&mut self, _field: &Field, _value: &dyn fmt::Debug) {}
    }
    let mut v = V::default();
    attrs.record(&mut v);
    v.0
}

/// A `scan_metadata` scan emits one event with [`ScanType::Full`] after iterator exhaustion.
/// Calling [`SequentialScanMetadata::finish`](crate::scan::SequentialScanMetadata::finish) emits
/// a [`ScanType::SequentialPhase`] event. If it returns parallel work, the caller emits a
/// [`ScanType::ParallelPhase`] event by calling
/// [`ParallelState::log_metrics`](crate::scan::ParallelState::log_metrics) after all workers
/// complete. The two phase events share an `operation_id`. Action counts and timings are
/// phase-local, while `peak_hash_set_size` is the whole-scan high-water mark.
#[derive(Debug, Clone, Serialize)]
pub struct ScanMetadataCompleted {
    /// Whether the scanned table is path-based or catalog-managed.
    #[serde(serialize_with = "serialization::serialize_display")]
    pub table_type: TableType,
    /// Which scan execution path produced this event.
    #[serde(serialize_with = "serialization::serialize_display")]
    pub scan_type: ScanType,
    /// Wall-clock time from scan start to iterator exhaustion.
    #[serde(
        rename = "duration_ns",
        serialize_with = "serialization::serialize_duration_ns"
    )]
    pub duration: Duration,
    /// Add actions in replay input before predicate filtering and deduplication. Includes
    /// checkpoint and delta files.
    pub num_add_files_seen: u64,
    /// Add actions in delta-file replay input before predicate filtering and deduplication.
    pub num_add_files_seen_from_delta_files: u64,
    /// Add files that survived log replay (the files the connector reads).
    pub num_selected_add_files: u64,
    /// Size in bytes of the files that survived log replay (files to read).
    pub selected_add_files_bytes: u64,
    /// Remove actions in delta-file replay input before deduplication.
    pub num_remove_files_seen_from_delta_files: u64,
    /// Non-file actions seen (protocol, metadata, etc.).
    pub num_non_file_actions: u64,
    /// Files filtered by predicates (data skipping + partition pruning).
    pub num_predicate_filtered: u64,
    /// Peak size of the deduplication hash set.
    pub peak_hash_set_size: usize,
    /// Time spent in the deduplication visitor.
    #[serde(
        rename = "dedup_visitor_time_ns",
        serialize_with = "serialization::serialize_duration_ns"
    )]
    pub dedup_visitor_time: Duration,
    /// Total time spent transforming log actions into scan rows, including retry attempts.
    ///
    /// This includes extracting Add fields, parsing JSON statistics into typed columns, and
    /// converting partition-value strings to their schema types. Concurrent transforms contribute
    /// separately, so their total can exceed the wall-clock `duration`.
    #[serde(
        rename = "action_transform_time_ns",
        serialize_with = "serialization::serialize_duration_ns"
    )]
    pub action_transform_time: Duration,
    /// Time spent evaluating predicates.
    #[serde(
        rename = "predicate_eval_time_ns",
        serialize_with = "serialization::serialize_duration_ns"
    )]
    pub predicate_eval_time: Duration,
}

impl ScanMetadataCompleted {
    pub(crate) const SPAN_NAME: &'static str = "scan.metadata_completed";

    pub(crate) fn from_attrs(attrs: &Attributes<'_>) -> Self {
        let mut v = ScanMetadataCompletedAttrs::default();
        attrs.record(&mut v);
        Self {
            table_type: TableType::from_catalog_managed(v.is_catalog_managed),
            scan_type: ScanType::parse_lenient(&v.scan_type),
            duration: Duration::from_nanos(v.duration_ns),
            num_add_files_seen: v.num_add_files_seen,
            num_add_files_seen_from_delta_files: v.num_add_files_seen_from_delta_files,
            num_selected_add_files: v.num_selected_add_files,
            selected_add_files_bytes: v.selected_add_files_bytes,
            num_remove_files_seen_from_delta_files: v.num_remove_files_seen_from_delta_files,
            num_non_file_actions: v.num_non_file_actions,
            num_predicate_filtered: v.num_predicate_filtered,
            peak_hash_set_size: v.peak_hash_set_size as usize,
            dedup_visitor_time: Duration::from_nanos(v.dedup_visitor_time_ns),
            action_transform_time: Duration::from_nanos(v.action_transform_time_ns),
            predicate_eval_time: Duration::from_nanos(v.predicate_eval_time_ns),
        }
    }
}

impl fmt::Display for ScanMetadataCompleted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            table_type,
            scan_type,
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
        } = self;
        write!(
            f,
            "ScanMetadataCompleted(table_type={table_type}, \
             scan_type={scan_type}, duration={duration:?}, \
             add_files_seen={num_add_files_seen}, \
             add_files_seen_from_delta_files={num_add_files_seen_from_delta_files}, \
             selected_add_files={num_selected_add_files}, \
             selected_add_files_bytes={selected_add_files_bytes}, \
             remove_files_seen_from_delta_files={num_remove_files_seen_from_delta_files}, \
             non_file_actions={num_non_file_actions}, \
             predicate_filtered={num_predicate_filtered}, peak_hash_set_size={peak_hash_set_size}, \
             dedup_visitor_time={dedup_visitor_time:?}, \
             action_transform_time={action_transform_time:?}, \
             predicate_eval_time={predicate_eval_time:?})"
        )
    }
}

#[derive(Default)]
struct ScanMetadataCompletedAttrs {
    is_catalog_managed: bool,
    scan_type: String,
    duration_ns: u64,
    num_add_files_seen: u64,
    num_add_files_seen_from_delta_files: u64,
    num_selected_add_files: u64,
    selected_add_files_bytes: u64,
    num_remove_files_seen_from_delta_files: u64,
    num_non_file_actions: u64,
    num_predicate_filtered: u64,
    peak_hash_set_size: u64,
    dedup_visitor_time_ns: u64,
    action_transform_time_ns: u64,
    predicate_eval_time_ns: u64,
}

impl Visit for ScanMetadataCompletedAttrs {
    fn record_bool(&mut self, field: &Field, value: bool) {
        if field.name() == IS_CATALOG_MANAGED_FIELD {
            self.is_catalog_managed = value;
        }
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        match field.name() {
            "duration_ns" => self.duration_ns = value,
            "num_add_files_seen" => self.num_add_files_seen = value,
            "num_add_files_seen_from_delta_files" => {
                self.num_add_files_seen_from_delta_files = value
            }
            "num_selected_add_files" => self.num_selected_add_files = value,
            "selected_add_files_bytes" => self.selected_add_files_bytes = value,
            "num_remove_files_seen_from_delta_files" => {
                self.num_remove_files_seen_from_delta_files = value
            }
            "num_non_file_actions" => self.num_non_file_actions = value,
            "num_predicate_filtered" => self.num_predicate_filtered = value,
            "peak_hash_set_size" => self.peak_hash_set_size = value,
            "dedup_visitor_time_ns" => self.dedup_visitor_time_ns = value,
            "action_transform_time_ns" => self.action_transform_time_ns = value,
            "predicate_eval_time_ns" => self.predicate_eval_time_ns = value,
            _ => {}
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "scan_type" {
            self.scan_type = format!("{value:?}");
        }
    }
}

// ====================================================================
// Storage events (List / Read / Copy)
// ====================================================================
//
// All three storage events share the `STORAGE_SPAN` span name and distinguish themselves via
// a `name=` field carrying one of `<event>::NAME`. The shared [`storage_metric_from_attrs`]
// helper inspects the `name` value and constructs the matching variant.

pub(crate) const STORAGE_SPAN: &str = "storage";

/// Build the appropriate storage `KernelEvent` from the span attributes. Returns `None` if the
/// `name` field is missing or unknown.
pub(crate) fn storage_metric_from_attrs(attrs: &Attributes<'_>) -> Option<KernelEvent> {
    let mut v = StorageAttrs::default();
    attrs.record(&mut v);
    let duration = Duration::from_nanos(v.duration_ns);
    match v.kind {
        StorageKind::List => Some(KernelEvent::StorageListCompleted(StorageListCompleted {
            duration,
            num_files: v.num_files,
        })),
        StorageKind::Read => Some(KernelEvent::StorageReadCompleted(StorageReadCompleted {
            duration,
            num_files: v.num_files,
            bytes_read: v.bytes_read,
        })),
        StorageKind::Copy => Some(KernelEvent::StorageCopyCompleted(StorageCopyCompleted {
            duration,
        })),
        StorageKind::Unknown => None,
    }
}

#[derive(Default)]
enum StorageKind {
    #[default]
    Unknown,
    List,
    Read,
    Copy,
}

#[derive(Default)]
struct StorageAttrs {
    kind: StorageKind,
    num_files: u64,
    bytes_read: u64,
    duration_ns: u64,
}

impl Visit for StorageAttrs {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "name" {
            self.kind = match value {
                StorageListCompleted::NAME => StorageKind::List,
                StorageReadCompleted::NAME => StorageKind::Read,
                StorageCopyCompleted::NAME => StorageKind::Copy,
                _ => {
                    warn!("Storage span with unknown name: {value}");
                    StorageKind::Unknown
                }
            };
        }
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        match field.name() {
            "num_files" => self.num_files = value,
            "bytes_read" => self.bytes_read = value,
            "duration_ns" => self.duration_ns = value,
            _ => {}
        }
    }

    fn record_debug(&mut self, _field: &Field, _value: &dyn fmt::Debug) {}
}

// ============================
// StorageListCompleted
// ============================

/// A storage list operation completed.
#[derive(Debug, Clone, Serialize)]
pub struct StorageListCompleted {
    // === Set on span creation ===
    #[serde(
        rename = "duration_ns",
        serialize_with = "serialization::serialize_duration_ns"
    )]
    pub duration: Duration,
    pub num_files: u64,
}

impl StorageListCompleted {
    pub(crate) const NAME: &'static str = "list_completed";
}

impl fmt::Display for StorageListCompleted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            duration,
            num_files,
        } = self;
        write!(
            f,
            "StorageListCompleted(duration={duration:?}, files={num_files})"
        )
    }
}

// ============================
// StorageReadCompleted
// ============================

/// A storage read operation completed.
#[derive(Debug, Clone, Serialize)]
pub struct StorageReadCompleted {
    // === Set on span creation ===
    #[serde(
        rename = "duration_ns",
        serialize_with = "serialization::serialize_duration_ns"
    )]
    pub duration: Duration,
    pub num_files: u64,
    pub bytes_read: u64,
}

impl StorageReadCompleted {
    pub(crate) const NAME: &'static str = "read_completed";
}

impl fmt::Display for StorageReadCompleted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            duration,
            num_files,
            bytes_read,
        } = self;
        write!(
            f,
            "StorageReadCompleted(duration={duration:?}, files={num_files}, bytes={bytes_read})"
        )
    }
}

// ============================
// StorageCopyCompleted
// ============================

/// A storage copy or rename operation completed.
#[derive(Debug, Clone, Serialize)]
pub struct StorageCopyCompleted {
    // === Set on span creation ===
    #[serde(
        rename = "duration_ns",
        serialize_with = "serialization::serialize_duration_ns"
    )]
    pub duration: Duration,
}

impl StorageCopyCompleted {
    pub(crate) const NAME: &'static str = "copy_completed";
}

impl fmt::Display for StorageCopyCompleted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { duration } = self;
        write!(f, "StorageCopyCompleted(duration={duration:?})")
    }
}

// ====================================================================
// emit_* helpers
// ====================================================================
//
// Fire a tracing span carrying a pre-built event payload. Used by the scan metadata emission
// site (which constructs the event up front) and by connector-side `JsonHandler` /
// `ParquetHandler` implementations that want to report read metrics.

/// Emit a [`KernelEvent::JsonReadCompleted`] via a tracing span.
///
/// Call once per [`crate::JsonHandler::read_json_files`] invocation, at iterator exhaustion or
/// drop. Create `operation_id` when the read begins and retain it with the iterator.
pub fn emit_json_read_completed(operation_id: MetricId, num_files: u64, bytes_read: u64) {
    let _span = tracing::span!(
        tracing::Level::INFO,
        JsonReadCompleted::SPAN_NAME,
        report = tracing::field::Empty,
        operation_id = %operation_id,
        num_files,
        bytes_read,
    );
}

/// Emit a [`KernelEvent::ParquetReadCompleted`] via a tracing span.
///
/// Call once per [`crate::ParquetHandler::read_parquet_files`] invocation, at iterator exhaustion
/// or drop. Create `operation_id` when the read begins and retain it with the iterator.
pub fn emit_parquet_read_completed(operation_id: MetricId, num_files: u64, bytes_read: u64) {
    let _span = tracing::span!(
        tracing::Level::INFO,
        ParquetReadCompleted::SPAN_NAME,
        report = tracing::field::Empty,
        operation_id = %operation_id,
        num_files,
        bytes_read,
    );
}

/// Emit a [`KernelEvent::ScanMetadataCompleted`] via a tracing span. Call when the scan metadata
/// iterator is exhausted or dropped.
pub(crate) fn emit_scan_metadata_completed(ctx: &MetricContext, e: &ScanMetadataCompleted) {
    let _span = tracing::span!(
        tracing::Level::INFO,
        ScanMetadataCompleted::SPAN_NAME,
        report = tracing::field::Empty,
        operation_id = %ctx.operation_id,
        is_catalog_managed = e.table_type.is_catalog_managed(),
        correlation_id = ctx.correlation_id.as_deref().unwrap_or(""),
        table_id = ctx.table_id.as_deref().unwrap_or(""),
        table_path = ctx.table_path.as_deref().unwrap_or(""),
        scan_type = %e.scan_type,
        duration_ns = e.duration.as_nanos() as u64,
        num_add_files_seen = e.num_add_files_seen,
        num_add_files_seen_from_delta_files = e.num_add_files_seen_from_delta_files,
        num_selected_add_files = e.num_selected_add_files,
        selected_add_files_bytes = e.selected_add_files_bytes,
        num_remove_files_seen_from_delta_files = e.num_remove_files_seen_from_delta_files,
        num_non_file_actions = e.num_non_file_actions,
        num_predicate_filtered = e.num_predicate_filtered,
        peak_hash_set_size = e.peak_hash_set_size as u64,
        dedup_visitor_time_ns = e.dedup_visitor_time.as_nanos() as u64,
        action_transform_time_ns = e.action_transform_time.as_nanos() as u64,
        predicate_eval_time_ns = e.predicate_eval_time.as_nanos() as u64,
    );
}

/// Emit a [`KernelEvent::LogSegmentLoadSuccess`] for `segment`, reporting its file counts and CRC
/// staleness. Call once per log-segment load, on success; callers time the load and pass
/// `duration`.
pub(crate) fn emit_log_segment_load(
    ctx: &SnapshotLoadMetricContext,
    segment: &LogSegment,
    duration: Duration,
) {
    tracing::span!(
        tracing::Level::INFO,
        LogSegmentLoadSuccess::SPAN_NAME,
        report = tracing::field::Empty,
        operation_id = %ctx.operation_id,
        is_catalog_managed = ctx.is_catalog_managed,
        correlation_id = ctx.correlation_id.as_deref().unwrap_or(""),
        load_type = ctx.load_type.as_ref(),
        num_commit_files = segment.listed.ascending_commit_files.len() as u64,
        num_checkpoint_files = segment.listed.checkpoint_parts.len() as u64,
        num_compaction_files = segment.listed.ascending_compaction_files.len() as u64,
        crc_versions_behind =
            LogSegmentLoadSuccess::encode_crc_versions_behind(segment.crc_versions_behind()),
        duration_ns = duration.as_nanos() as u64,
    );
}

/// Emit a [`KernelEvent::LogSegmentLoadFailure`]. Call once per log-segment load, on failure.
///
/// Pass the elapsed time of the failed operation; it is preserved when the helper span closes.
pub(crate) fn emit_log_segment_load_failure(ctx: &SnapshotLoadMetricContext, duration: Duration) {
    let span = tracing::span!(
        tracing::Level::INFO,
        LogSegmentLoadSuccess::SPAN_NAME,
        report = tracing::field::Empty,
        operation_id = %ctx.operation_id,
        is_catalog_managed = ctx.is_catalog_managed,
        correlation_id = ctx.correlation_id.as_deref().unwrap_or(""),
        load_type = ctx.load_type.as_ref(),
        duration_ns = duration.as_nanos() as u64,
    );
    let _enter = span.enter();
    tracing::info!(error = tracing::field::debug("log segment load failed"));
}

/// Emit a [`KernelEvent::ProtocolMetadataLoadSuccess`]. Call once per snapshot load on the P&M
/// resolution path, on success.
pub(crate) fn emit_protocol_metadata_load(
    ctx: &SnapshotLoadMetricContext,
    source: ProtocolMetadataSource,
    duration: Duration,
) {
    let _span = tracing::span!(
        tracing::Level::INFO,
        ProtocolMetadataLoadSuccess::SPAN_NAME,
        report = tracing::field::Empty,
        operation_id = %ctx.operation_id,
        is_catalog_managed = ctx.is_catalog_managed,
        correlation_id = ctx.correlation_id.as_deref().unwrap_or(""),
        load_type = ctx.load_type.as_ref(),
        pm_source = source.as_ref(),
        duration_ns = duration.as_nanos() as u64,
    );
}

/// Emit a [`KernelEvent::ProtocolMetadataLoadFailure`]. Call once per snapshot load on the P&M
/// resolution path, on failure.
///
/// Pass the elapsed time of the failed operation; it is preserved when the helper span closes.
pub(crate) fn emit_protocol_metadata_load_failure(
    ctx: &SnapshotLoadMetricContext,
    duration: Duration,
) {
    let span = tracing::span!(
        tracing::Level::INFO,
        ProtocolMetadataLoadSuccess::SPAN_NAME,
        report = tracing::field::Empty,
        operation_id = %ctx.operation_id,
        is_catalog_managed = ctx.is_catalog_managed,
        correlation_id = ctx.correlation_id.as_deref().unwrap_or(""),
        load_type = ctx.load_type.as_ref(),
        duration_ns = duration.as_nanos() as u64,
    );
    let _enter = span.enter();
    tracing::info!(error = tracing::field::debug("protocol/metadata load failed"));
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use serde_json::json;

    use super::*;

    fn commit_success(operation_id: MetricId) -> MetricEvent {
        MetricEvent {
            ctx: MetricContext::new(operation_id),
            event: KernelEvent::TransactionCommitSuccess(TransactionCommitSuccess {
                table_type: TableType::PathBased,
                commit_version: 1,
                num_add_files: 0,
                num_remove_files: 0,
                num_dv_updates: 0,
                add_files_bytes: 0,
                remove_files_bytes: 0,
                is_blind_append: false,
                data_change: false,
                operation: None,
                prepare_duration: Duration::default(),
                committer_duration: Duration::default(),
                total_duration: Duration::default(),
            }),
        }
    }

    #[rstest]
    #[case::conflict("conflict", CommitFailureReason::Conflict)]
    #[case::retryable_io("retryable_io", CommitFailureReason::RetryableIo)]
    #[case::error("error", CommitFailureReason::Error)]
    #[case::unknown_defaults_to_error("totally_unknown", CommitFailureReason::Error)]
    fn record_str_failure_reason_flips_to_expected_reason(
        #[case] value: &str,
        #[case] expected: CommitFailureReason,
    ) {
        let id = MetricId::new();
        let mut event = commit_success(id);
        event.record_str("failure_reason", value).unwrap();
        let MetricEvent {
            ctx: failure_ctx,
            event: KernelEvent::TransactionCommitFailure(failure),
        } = event
        else {
            panic!("expected TransactionCommitFailure");
        };
        assert_eq!(failure_ctx.operation_id, id);
        assert_eq!(failure.reason, expected);
    }

    #[rstest]
    #[case("success", LastCheckpointReadOutcome::Success)]
    #[case("not_found", LastCheckpointReadOutcome::NotFound)]
    #[case("invalid", LastCheckpointReadOutcome::Invalid)]
    #[case("error", LastCheckpointReadOutcome::Error)]
    #[case("unknown", LastCheckpointReadOutcome::Unknown)]
    fn last_checkpoint_outcome_has_stable_label(
        #[case] label: &str,
        #[case] outcome: LastCheckpointReadOutcome,
        #[values(None, Some("snapshot-request"))] correlation_id: Option<&str>,
    ) {
        let static_label: &'static str = outcome.into();
        assert_eq!(static_label, label);
        assert_eq!(label.parse::<LastCheckpointReadOutcome>().unwrap(), outcome);
        let operation_id = MetricId::new();
        let mut event = MetricEvent {
            ctx: MetricContext {
                correlation_id: correlation_id.map(Arc::from),
                ..MetricContext::new(operation_id)
            },
            event: KernelEvent::LastCheckpointReadCompleted(LastCheckpointReadCompleted {
                outcome,
                duration: Duration::ZERO,
            }),
        };
        event
            .event
            .set_duration_if_applicable(Duration::from_nanos(17));
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&event.to_string()).unwrap(),
            json!({
                "operation_id": operation_id.to_string(),
                "correlation_id": correlation_id,
                "table_id": null,
                "table_path": null,
                "event_type": "last_checkpoint_read_completed",
                "outcome": label,
                "duration_ns": 17,
            })
        );
        assert_eq!(
            event.event.record_u64("outcome", 1),
            Err(LastCheckpointReadCompleted::SPAN_NAME)
        );
        assert_eq!(
            event.event.record_bool("outcome", false),
            Err(LastCheckpointReadCompleted::SPAN_NAME)
        );
        assert_eq!(
            event.record_str("failure_reason", "error"),
            Err(LastCheckpointReadCompleted::SPAN_NAME)
        );
    }

    #[rstest]
    fn read_event_serialization_includes_context(
        #[values(None, Some(""), Some("read\"request\n"))] correlation_id: Option<&str>,
    ) {
        // GIVEN: read events with optional caller context and an integer above f64's exact range.
        let operation_id = MetricId::new();
        let bytes_read = 9_007_199_254_740_993_u64;
        let crc = MetricEvent {
            ctx: MetricContext {
                correlation_id: correlation_id.map(Arc::from),
                ..MetricContext::new(operation_id)
            },
            event: KernelEvent::CrcReadSuccess(CrcReadSuccess {
                bytes_read,
                duration: Duration::ZERO,
            }),
        };
        let domain = MetricEvent {
            ctx: MetricContext {
                correlation_id: correlation_id.map(Arc::from),
                ..MetricContext::new(operation_id)
            },
            event: KernelEvent::DomainMetadataLoadSuccess(DomainMetadataLoadSuccess {
                from_cache: false,
                num_domains_returned: 1,
                duration: Duration::ZERO,
            }),
        };
        // WHEN: successful reads and failures are serialized and displayed.
        for (mut expected, event) in [
            (
                json!({"event_type": "crc_read_success", "bytes_read": bytes_read, "duration_ns": 0}),
                crc.clone(),
            ),
            (
                json!({"event_type": "crc_read_failure", "reason": "error"}),
                crc.into_failure(),
            ),
            (
                json!({
                    "event_type": "domain_metadata_load_success",
                    "from_cache": false,
                    "num_domains_returned": 1,
                    "duration_ns": 0,
                }),
                domain.clone(),
            ),
            (
                json!({"event_type": "domain_metadata_load_failure"}),
                domain.into_failure(),
            ),
        ] {
            expected["operation_id"] = json!(operation_id.to_string());
            expected["correlation_id"] = json!(correlation_id);
            expected["table_id"] = json!(null);
            expected["table_path"] = json!(null);

            // THEN: both forms flatten context and preserve nulls, empty strings, and integers.
            assert_eq!(serde_json::to_value(&event).unwrap(), expected);
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&event.to_string()).unwrap(),
                expected,
            );
        }
    }

    #[test]
    fn record_str_operation_sets_field_without_flipping() {
        let mut event = commit_success(MetricId::new());
        event.record_str("operation", "WRITE").unwrap();
        let MetricEvent {
            event: KernelEvent::TransactionCommitSuccess(success),
            ..
        } = event
        else {
            panic!("expected TransactionCommitSuccess");
        };
        assert_eq!(success.operation.as_deref(), Some("WRITE"));
    }

    #[test]
    fn record_u64_num_dv_updates_sets_field() {
        let mut event = commit_success(MetricId::new());
        event.event.record_u64("num_dv_updates", 7).unwrap();
        let MetricEvent {
            event: KernelEvent::TransactionCommitSuccess(success),
            ..
        } = event
        else {
            panic!("expected TransactionCommitSuccess");
        };
        assert_eq!(success.num_dv_updates, 7);
    }

    #[rstest]
    #[case::conflict(CommitFailureReason::Conflict, "conflict")]
    #[case::retryable_io(CommitFailureReason::RetryableIo, "retryable_io")]
    #[case::error(CommitFailureReason::Error, "error")]
    fn commit_failure_reason_serializes_to_wire_name_and_parses_back(
        #[case] reason: CommitFailureReason,
        #[case] wire: &str,
    ) {
        let serialized: &'static str = reason.into();
        assert_eq!(serialized, wire);
        assert_eq!(CommitFailureReason::from_str(wire).unwrap(), reason);
    }

    #[rstest]
    #[case::written_zero(
        CheckpointWriteOutcome::Written { stats: CheckpointWriteStats::default() },
        "written"
    )]
    #[case::written_nonzero(
        CheckpointWriteOutcome::Written {
            stats: CheckpointWriteStats {
                size_in_bytes: 50,
                num_add_files: 1,
                num_remove_files: 2,
                num_actions: 7,
                num_sidecars: 1,
            }
        },
        "written"
    )]
    #[case::already_exists(CheckpointWriteOutcome::AlreadyExists, "already_exists")]
    fn checkpoint_write_outcome_serializes_to_wire_name(
        #[case] outcome: CheckpointWriteOutcome,
        #[case] wire: &str,
    ) {
        let serialized: &'static str = outcome.into();
        assert_eq!(serialized, wire);
        assert_eq!(outcome.as_ref(), wire);
        assert_eq!(outcome.to_string(), wire);
        assert_eq!(serde_json::to_value(outcome).unwrap()["type"], wire);
    }

    #[rstest]
    #[case::not_attempted(CheckpointWriteMode::NotAttempted, "not_attempted")]
    #[case::v1(CheckpointWriteMode::V1, "v1")]
    #[case::v2_without_sidecars(CheckpointWriteMode::V2WithoutSidecars, "v2_without_sidecars")]
    #[case::v2_with_sidecars(CheckpointWriteMode::V2WithSidecars, "v2_with_sidecars")]
    fn checkpoint_write_mode_serializes_to_wire_name_and_parses_back(
        #[case] mode: CheckpointWriteMode,
        #[case] wire: &str,
    ) {
        let serialized: &'static str = mode.into();
        assert_eq!(serialized, wire);
        assert_eq!(mode.as_ref(), wire);
        assert_eq!(mode.to_string(), wire);
        assert_eq!(CheckpointWriteMode::from_str(wire).unwrap(), mode);
    }

    #[rstest]
    #[case::sequential(ScanType::SequentialPhase, "sequential")]
    #[case::parallel(ScanType::ParallelPhase, "parallel")]
    #[case::full(ScanType::Full, "full")]
    fn scan_type_serializes_to_wire_name_and_parses_back(
        #[case] scan_type: ScanType,
        #[case] wire: &str,
    ) {
        let serialized: &'static str = scan_type.into();
        assert_eq!(serialized, wire);
        assert_eq!(ScanType::from_str(wire).unwrap(), scan_type);
    }

    #[rstest]
    #[case::known("parallel", ScanType::ParallelPhase)]
    #[case::unknown_defaults_to_full("totally_unknown", ScanType::Full)]
    fn scan_type_parse_lenient_maps_unknown_to_full(
        #[case] value: &str,
        #[case] expected: ScanType,
    ) {
        assert_eq!(ScanType::parse_lenient(value), expected);
    }

    #[rstest]
    #[case::full(SnapshotLoadType::Full, "full")]
    #[case::incremental(SnapshotLoadType::Incremental, "incremental")]
    #[case::snapshot_hint(SnapshotLoadType::SnapshotHint, "snapshot_hint")]
    #[case::unknown(SnapshotLoadType::Unknown, "unknown")]
    fn snapshot_load_type_serializes_to_wire_name_and_parses_back(
        #[case] load_type: SnapshotLoadType,
        #[case] wire: &str,
    ) {
        let serialized: &'static str = load_type.into();
        assert_eq!(serialized, wire);
        assert_eq!(SnapshotLoadType::from_str(wire).unwrap(), load_type);
    }

    #[rstest]
    #[case::known("incremental", SnapshotLoadType::Incremental)]
    #[case::empty_maps_to_unknown("", SnapshotLoadType::Unknown)]
    #[case::unrecognized_maps_to_unknown("totally_unknown", SnapshotLoadType::Unknown)]
    fn snapshot_load_type_parse_or_unknown(
        #[case] value: &str,
        #[case] expected: SnapshotLoadType,
    ) {
        assert_eq!(SnapshotLoadType::parse_or_unknown(value), expected);
    }

    #[rstest]
    #[case::full(LogSegmentLoadType::Full, "full")]
    #[case::incremental(LogSegmentLoadType::Incremental, "incremental")]
    #[case::unknown(LogSegmentLoadType::Unknown, "unknown")]
    fn log_segment_load_type_serializes_to_wire_name_and_parses_back(
        #[case] load_type: LogSegmentLoadType,
        #[case] wire: &str,
    ) {
        let serialized: &'static str = load_type.into();
        assert_eq!(serialized, wire);
        assert_eq!(LogSegmentLoadType::from_str(wire).unwrap(), load_type);
    }

    #[rstest]
    #[case::known("incremental", LogSegmentLoadType::Incremental)]
    #[case::empty_maps_to_unknown("", LogSegmentLoadType::Unknown)]
    #[case::unrecognized_maps_to_unknown("totally_unknown", LogSegmentLoadType::Unknown)]
    fn log_segment_load_type_parse_or_unknown(
        #[case] value: &str,
        #[case] expected: LogSegmentLoadType,
    ) {
        assert_eq!(LogSegmentLoadType::parse_or_unknown(value), expected);
    }

    #[rstest]
    #[case::none(None)]
    #[case::zero(Some(0))]
    #[case::some(Some(7))]
    fn crc_versions_behind_sentinel_round_trips(#[case] v: Option<u64>) {
        let encoded = LogSegmentLoadSuccess::encode_crc_versions_behind(v);
        assert_eq!(
            LogSegmentLoadSuccess::decode_crc_versions_behind(encoded),
            v
        );
    }

    #[rstest]
    #[case::crc_at_target(ProtocolMetadataSource::CrcAtTarget, "crc_at_target")]
    #[case::crc_advanced(ProtocolMetadataSource::CrcAdvancedByReplay, "crc_advanced_by_replay")]
    #[case::crc_seeded(
        ProtocolMetadataSource::CrcSeededPmOnlyReplay,
        "crc_seeded_pm_only_replay"
    )]
    #[case::full_replay(ProtocolMetadataSource::FullReplay, "full_replay")]
    #[case::unknown(ProtocolMetadataSource::Unknown, "unknown")]
    fn protocol_metadata_source_serializes_to_wire_name_and_parses_back(
        #[case] source: ProtocolMetadataSource,
        #[case] wire: &str,
    ) {
        let serialized: &'static str = source.into();
        assert_eq!(serialized, wire);
        assert_eq!(ProtocolMetadataSource::from_str(wire).unwrap(), source);
    }

    #[rstest]
    #[case::known("crc_at_target", ProtocolMetadataSource::CrcAtTarget)]
    #[case::empty_maps_to_unknown("", ProtocolMetadataSource::Unknown)]
    #[case::unrecognized_maps_to_unknown("totally_unknown", ProtocolMetadataSource::Unknown)]
    fn protocol_metadata_source_parse_or_unknown(
        #[case] value: &str,
        #[case] expected: ProtocolMetadataSource,
    ) {
        assert_eq!(ProtocolMetadataSource::parse_or_unknown(value), expected);
    }

    #[rstest]
    #[case::zero(Duration::ZERO, 0)]
    #[case::sub_microsecond(Duration::from_nanos(73), 73)]
    #[case::typical(Duration::from_micros(18_742), 18_742_000)]
    #[case::overflow(Duration::MAX, u64::MAX)]
    fn snapshot_load_serialization_includes_context_and_duration(
        #[case] duration: Duration,
        #[case] duration_ns: u64,
        #[values(None, Some("snapshot-request"))] correlation_id: Option<&str>,
    ) {
        // GIVEN: snapshot events with table identity and durations through the overflow boundary.
        let operation_id = MetricId::new();
        let ctx = MetricContext {
            operation_id,
            correlation_id: correlation_id.map(Arc::from),
            table_id: Some("cbd9e21b-d314-4bed-86d7-f8df171ab1a1".into()),
            table_path: Some("s3://example-bucket/tables/orders/".into()),
        };
        let table_type = TableType::CatalogManaged;
        let events = [
            (
                "log_segment_load_failure",
                KernelEvent::LogSegmentLoadFailure(LogSegmentLoadFailure {
                    table_type,
                    load_type: LogSegmentLoadType::Incremental,
                    duration,
                }),
            ),
            (
                "protocol_metadata_load_failure",
                KernelEvent::ProtocolMetadataLoadFailure(ProtocolMetadataLoadFailure {
                    table_type,
                    load_type: LogSegmentLoadType::Incremental,
                    duration,
                }),
            ),
            (
                "snapshot_build_failure",
                KernelEvent::SnapshotBuildFailure(SnapshotBuildFailure {
                    table_type,
                    load_type: SnapshotLoadType::Incremental,
                    duration,
                }),
            ),
            (
                "snapshot_build_success",
                KernelEvent::SnapshotBuildSuccess(SnapshotBuildSuccess {
                    table_type,
                    load_type: SnapshotLoadType::Incremental,
                    version: 284_713,
                    duration,
                }),
            ),
        ];
        // WHEN: each event is serialized or displayed.
        for (event_type, event) in events {
            let event = MetricEvent {
                ctx: ctx.clone(),
                event,
            };
            let mut expected = json!({
                "operation_id": operation_id.to_string(),
                "correlation_id": correlation_id,
                "table_id": "cbd9e21b-d314-4bed-86d7-f8df171ab1a1",
                "table_path": "s3://example-bucket/tables/orders/",
                "event_type": event_type,
                "table_type": "catalog_managed",
                "load_type": "incremental",
                "duration_ns": duration_ns,
            });
            if event_type == "snapshot_build_success" {
                expected["version"] = json!(284_713);
            }

            // THEN: context and measurements share one object with explicit nanosecond units.
            assert_eq!(serde_json::to_value(&event).unwrap(), expected);
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&event.to_string()).unwrap(),
                expected,
            );
        }
    }

    #[test]
    fn into_failure_maps_commit_success_to_error_reason() {
        let id = MetricId::new();
        let failure = commit_success(id).into_failure();
        let MetricEvent {
            ctx: failure_ctx,
            event: KernelEvent::TransactionCommitFailure(failure),
        } = failure
        else {
            panic!("expected TransactionCommitFailure");
        };
        assert_eq!(failure_ctx.operation_id, id);
        assert_eq!(failure.reason, CommitFailureReason::Error);
    }

    #[test]
    fn record_str_failure_reason_flip_preserves_correlation_id() {
        let mut success = commit_success(MetricId::new());
        success.ctx.correlation_id = Some("commit-req-1".into());
        let mut event = success;
        event.record_str("failure_reason", "conflict").unwrap();
        let MetricEvent {
            ctx: failure_ctx,
            event: KernelEvent::TransactionCommitFailure(_),
        } = event
        else {
            panic!("expected TransactionCommitFailure");
        };
        assert_eq!(failure_ctx.correlation_id.as_deref(), Some("commit-req-1"));
    }

    #[rstest]
    fn into_failure_preserves_context(#[values(false, true)] with_table: bool) {
        // GIVEN: a commit with caller context and optional table identifiers.
        let mut success = commit_success(MetricId::new());
        success.ctx.correlation_id = Some("commit-req-2".into());
        success.ctx.table_id = with_table.then(|| "table-test".into());
        success.ctx.table_path = with_table.then(|| "memory:///table/".into());
        let ctx = success.ctx.clone();

        // WHEN: the successful commit is converted to a failure.
        let MetricEvent {
            ctx: failure_ctx,
            event: KernelEvent::TransactionCommitFailure(_),
        } = success.into_failure()
        else {
            panic!("expected TransactionCommitFailure");
        };
        assert_eq!(failure_ctx.correlation_id.as_deref(), Some("commit-req-2"));
        assert_eq!(failure_ctx, ctx);
        // GIVEN: operation identity on lifecycle, lookup, and handler events.
        let mut commit = commit_success(ctx.operation_id);
        commit.ctx = ctx.clone();
        let events = [
            commit.event,
            KernelEvent::SnapshotBuildSuccess(SnapshotBuildSuccess {
                table_type: TableType::PathBased,
                load_type: SnapshotLoadType::Full,
                version: 3,
                duration: Duration::ZERO,
            }),
            KernelEvent::LastCheckpointReadCompleted(LastCheckpointReadCompleted {
                outcome: LastCheckpointReadOutcome::Success,
                duration: Duration::ZERO,
            }),
            KernelEvent::JsonReadCompleted(JsonReadCompleted {
                num_files: 2,
                bytes_read: 37,
            }),
            KernelEvent::ParquetReadCompleted(ParquetReadCompleted {
                num_files: 2,
                bytes_read: 37,
            }),
            KernelEvent::StorageListCompleted(StorageListCompleted {
                duration: Duration::ZERO,
                num_files: 2,
            }),
            KernelEvent::StorageReadCompleted(StorageReadCompleted {
                duration: Duration::ZERO,
                num_files: 2,
                bytes_read: 37,
            }),
            KernelEvent::StorageCopyCompleted(StorageCopyCompleted {
                duration: Duration::ZERO,
            }),
            KernelEvent::LogSegmentLoadSuccess(LogSegmentLoadSuccess {
                ..LogSegmentLoadSuccess::empty()
            }),
            KernelEvent::ProtocolMetadataLoadSuccess(ProtocolMetadataLoadSuccess {
                ..ProtocolMetadataLoadSuccess::empty()
            }),
            KernelEvent::CheckpointWriteSuccess(CheckpointWriteSuccess {
                version: 3,
                outcome: CheckpointWriteOutcome::AlreadyExists,
                mode: CheckpointWriteMode::NotAttempted,
                duration: Duration::from_millis(4),
                processing_stats: CheckpointProcessingStats::default(),
                output_stats: CheckpointOutputStats::default(),
            }),
            KernelEvent::DomainMetadataLoadSuccess(DomainMetadataLoadSuccess {
                from_cache: false,
                num_domains_returned: 0,
                duration: Duration::ZERO,
            }),
            KernelEvent::SetTransactionLoadSuccess(SetTransactionLoadSuccess {
                from_cache: false,
                found: false,
                duration: Duration::ZERO,
            }),
            KernelEvent::CrcReadSuccess(CrcReadSuccess {
                bytes_read: 0,
                duration: Duration::ZERO,
            }),
            KernelEvent::ChecksumWriteSuccess(ChecksumWriteSuccess {
                outcome: ChecksumWriteOutcome::AlreadyExists,
                resolution_mode: ChecksumWriteResolutionMode::Cached,
                duration: Duration::ZERO,
            }),
        ];
        // WHEN: table identity is updated and cleared, then the event reports failure.
        for event in events {
            let mut event = MetricEvent {
                ctx: ctx.clone(),
                event,
            };
            assert_eq!(event.context(), &ctx);
            for field in [TABLE_ID_FIELD, TABLE_PATH_FIELD] {
                event.record_str(field, "updated").unwrap();
                assert_eq!(event.context().operation_id, ctx.operation_id);
                assert_eq!(event.context().correlation_id, ctx.correlation_id);
                event.record_str(field, "").unwrap();
                if field == TABLE_ID_FIELD {
                    assert_eq!(event.table_id(), None);
                } else {
                    assert_eq!(event.table_path(), None);
                }
            }
            event.ctx = ctx.clone();
            let mut failure = event.into_failure();
            assert_eq!(failure.context(), &ctx);
            failure.record_str(TABLE_ID_FIELD, "late-failure").unwrap();
            assert_eq!(failure.table_id(), Some("late-failure"));
            failure
                .record_str(TABLE_PATH_FIELD, "memory:///late/")
                .unwrap();
            assert_eq!(failure.table_path(), Some("memory:///late/"));
            failure.ctx = ctx.clone();
            // THEN: request and operation identity survive late updates and repeated failure.
            assert_eq!(failure.clone().into_failure().context(), &ctx);
            if let MetricEvent {
                event: KernelEvent::CrcReadFailure(_),
                ..
            } = failure
            {
                // WHEN: the CRC failure is reclassified.
                failure.record_str("failure_reason", "not_found").unwrap();

                // THEN: changing its reason also retains the context.
                assert_eq!(failure.context(), &ctx);
            }
        }

        // GIVEN: a snapshot build with request context and incremental-load measurements.
        let snapshot = MetricEvent {
            ctx: MetricContext {
                correlation_id: Some("snap-req-3".into()),
                ..MetricContext::new(MetricId::new())
            },
            event: KernelEvent::SnapshotBuildSuccess(SnapshotBuildSuccess {
                table_type: TableType::PathBased,
                load_type: SnapshotLoadType::Incremental,
                version: 0,
                duration: Duration::from_nanos(37),
            }),
        };

        // WHEN: the snapshot success is converted to a failure.
        let MetricEvent {
            ctx: failure_ctx,
            event: KernelEvent::SnapshotBuildFailure(failure),
        } = snapshot.into_failure()
        else {
            panic!("expected SnapshotBuildFailure");
        };

        // THEN: the failure retains the request and completed measurements.
        assert_eq!(failure_ctx.correlation_id.as_deref(), Some("snap-req-3"));
        assert_eq!(failure.load_type, SnapshotLoadType::Incremental);
        assert_eq!(failure.duration, Duration::from_nanos(37));
    }

    #[rstest]
    #[case(ChecksumWriteOutcome::Written { bytes_written: 0 }, "written")]
    #[case(ChecksumWriteOutcome::Written { bytes_written: 100 }, "written")]
    #[case(ChecksumWriteOutcome::AlreadyExists, "already_exists")]
    fn crc_write_outcome_has_stable_label(
        #[case] outcome: ChecksumWriteOutcome,
        #[case] label: &str,
    ) {
        assert_eq!(outcome.as_ref(), label);
        assert_eq!(outcome.to_string(), label);
        let json = serde_json::to_value(outcome).unwrap();
        assert_eq!(json["type"], label);
        if let ChecksumWriteOutcome::Written { bytes_written } = outcome {
            assert_eq!(json["bytes_written"], bytes_written);
        }
    }

    #[rstest]
    #[case(ChecksumWriteResolutionMode::Full, "full")]
    #[case(ChecksumWriteResolutionMode::Incremental, "incremental")]
    #[case(ChecksumWriteResolutionMode::Cached, "cached")]
    #[case(ChecksumWriteResolutionMode::NotAttempted, "not_attempted")]
    fn crc_write_resolution_mode_has_stable_label(
        #[case] mode: ChecksumWriteResolutionMode,
        #[case] label: &str,
    ) {
        assert_eq!(mode.as_ref(), label);
        assert_eq!(mode.to_string(), label);
        assert_eq!(label.parse::<ChecksumWriteResolutionMode>().unwrap(), mode);
    }

    #[rstest]
    fn crc_write_failure_preserves_mode_and_duration_but_discards_written_payload(
        #[values(
            ChecksumWriteResolutionMode::Full,
            ChecksumWriteResolutionMode::Incremental,
            ChecksumWriteResolutionMode::Cached,
            ChecksumWriteResolutionMode::NotAttempted
        )]
        mode: ChecksumWriteResolutionMode,
    ) {
        let duration = Duration::from_millis(42);
        let event = MetricEvent {
            ctx: MetricContext::new(MetricId::new()),
            event: KernelEvent::ChecksumWriteSuccess(ChecksumWriteSuccess {
                outcome: ChecksumWriteOutcome::Written { bytes_written: 100 },
                resolution_mode: mode,
                duration,
            }),
        };
        let MetricEvent {
            event: KernelEvent::ChecksumWriteFailure(event),
            ..
        } = event.into_failure()
        else {
            panic!("expected ChecksumWriteFailure");
        };
        assert_eq!(event.resolution_mode, mode);
        assert_eq!(event.duration, duration);
    }
}
