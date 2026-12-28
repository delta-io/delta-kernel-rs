//! Metric event types emitted during Delta Kernel operations.
//!
//! Each [`MetricEvent`] variant wraps a per-event struct that owns its fields, `Display` impl,
//! span name, and the small set of methods the `tracing` layer in [`crate::metrics::reporter`]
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
use strum::{AsRefStr, Display as StrumDisplay, EnumString, IntoStaticStr};
use tracing::field::{Field, Visit};
use tracing::span::Attributes;
use tracing::warn;
use uuid::Uuid;

use super::{DeclarativeCheckpointWriteReport, ScanPlanReport};
use crate::checkpoint::CheckpointIneligibility;
use crate::log_segment::LogSegment;

// ====================================================================
// MetricId
// ====================================================================

/// Unique identifier for a metrics operation.
///
/// Each operation (Snapshot, Transaction, Scan) gets a unique `MetricId` that correlates all
/// events emitted from that operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MetricId(pub(crate) Uuid);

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

    /// Extract the `operation_id` field from span attributes. Returns a nil id if the field is
    /// absent, or warns and returns nil if the value is present but malformed.
    pub(crate) fn from_attrs(attrs: &Attributes<'_>) -> Self {
        #[derive(Default)]
        struct V(Uuid);
        impl Visit for V {
            fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
                if field.name() == "operation_id" {
                    let s = format!("{value:?}");
                    match Uuid::from_str(&s) {
                        Ok(u) => self.0 = u,
                        Err(e) => warn!("Invalid uuid '{s}' on span: {e}. Using default."),
                    }
                }
            }
        }
        let mut v = V::default();
        attrs.record(&mut v);
        Self(v.0)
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
#[derive(Debug, Clone, PartialEq, Eq)]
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

    /// Asserts that the context contains the snapshot's table metadata ID and root URL.
    #[cfg(any(test, feature = "test-utils"))]
    #[track_caller]
    pub fn assert_table_identity(&self, snapshot: &crate::Snapshot) {
        assert_eq!(
            self.table_id.as_deref(),
            Some(snapshot.table_configuration().metadata().id())
        );
        assert_eq!(
            self.table_path.as_deref(),
            Some(snapshot.table_root().as_str())
        );
    }

    pub(crate) fn from_attrs(attrs: &Attributes<'_>) -> Self {
        Self {
            correlation_id: correlation_id_from_attrs(attrs),
            ..Self::new(MetricId::from_attrs(attrs))
        }
    }
}

/// Metric events emitted during Delta Kernel operations.
#[derive(Debug, Clone)]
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
    DomainMetadataLoadFailure {
        /// Context of the failed read.
        ctx: MetricContext,
    },
    SetTransactionLoadSuccess(SetTransactionLoadSuccess),
    SetTransactionLoadFailure {
        /// Context of the failed lookup.
        ctx: MetricContext,
    },
    CrcReadSuccess(CrcReadSuccess),
    CrcReadFailure(CrcReadFailure),
    LastCheckpointReadCompleted(LastCheckpointReadCompleted),
    CheckpointWriteSuccess(CheckpointWriteSuccess),
    CheckpointWriteFailure(CheckpointWriteFailure),
    ChecksumWriteSuccess(ChecksumWriteSuccess),
    ChecksumWriteFailure(ChecksumWriteFailure),
    JsonWriteCompleted(JsonWriteCompleted),
    ParquetWriteCompleted(ParquetWriteCompleted),
    JsonReadCompleted(JsonReadCompleted),
    ParquetReadCompleted(ParquetReadCompleted),
    ScanMetadataCompleted(ScanMetadataCompleted),
    ScanPlanGenerationCompleted(ScanPlanReport),
    StorageListCompleted(StorageListCompleted),
    StorageReadCompleted(StorageReadCompleted),
    StorageHeadCompleted(StorageHeadCompleted),
    StoragePutCompleted(StoragePutCompleted),
    StorageDeleteCompleted(StorageDeleteCompleted),
    StorageCopyCompleted(StorageCopyCompleted),
    /// A declarative checkpoint attempt completed, including partial state on failure.
    DeclarativeCheckpointWriteCompleted(DeclarativeCheckpointWriteReport),
    PublishCompleted(PublishCompleted),
}

impl MetricEvent {
    /// Return the context carried by this event, including failure outcomes.
    pub fn context(&self) -> &MetricContext {
        match self {
            Self::LogSegmentLoadSuccess(event) => &event.ctx,
            Self::LogSegmentLoadFailure(event) => &event.ctx,
            Self::ProtocolMetadataLoadSuccess(event) => &event.ctx,
            Self::ProtocolMetadataLoadFailure(event) => &event.ctx,
            Self::SnapshotBuildSuccess(event) => &event.ctx,
            Self::SnapshotBuildFailure(event) => &event.ctx,
            Self::TransactionCommitSuccess(event) => &event.ctx,
            Self::TransactionCommitFailure(event) => &event.ctx,
            Self::DomainMetadataLoadSuccess(event) => &event.ctx,
            Self::SetTransactionLoadSuccess(event) => &event.ctx,
            Self::CrcReadSuccess(event) => &event.ctx,
            Self::CrcReadFailure(event) => &event.ctx,
            Self::LastCheckpointReadCompleted(event) => &event.ctx,
            Self::CheckpointWriteSuccess(event) => &event.ctx,
            Self::CheckpointWriteFailure(event) => &event.ctx,
            Self::ChecksumWriteSuccess(event) => &event.ctx,
            Self::ChecksumWriteFailure(event) => &event.ctx,
            Self::JsonWriteCompleted(event) => &event.ctx,
            Self::ParquetWriteCompleted(event) => &event.ctx,
            Self::JsonReadCompleted(event) => &event.ctx,
            Self::ParquetReadCompleted(event) => &event.ctx,
            Self::ScanMetadataCompleted(event) => &event.ctx,
            Self::ScanPlanGenerationCompleted(event) => &event.ctx,
            Self::DeclarativeCheckpointWriteCompleted(event) => &event.ctx,
            Self::StorageListCompleted(event) => &event.ctx,
            Self::StorageReadCompleted(event) => &event.ctx,
            Self::StorageHeadCompleted(event) => &event.ctx,
            Self::StoragePutCompleted(event) => &event.ctx,
            Self::StorageDeleteCompleted(event) => &event.ctx,
            Self::StorageCopyCompleted(event) => &event.ctx,
            Self::PublishCompleted(event) => &event.ctx,
            Self::DomainMetadataLoadFailure { ctx } | Self::SetTransactionLoadFailure { ctx } => {
                ctx
            }
        }
    }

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
            Self::PublishCompleted(e) => e.duration = d,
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
            | Self::DeclarativeCheckpointWriteCompleted(_)
            | Self::JsonWriteCompleted(_)
            | Self::ParquetWriteCompleted(_)
            | Self::StorageListCompleted(_)
            | Self::StorageReadCompleted(_)
            | Self::StorageHeadCompleted(_)
            | Self::StoragePutCompleted(_)
            | Self::StorageDeleteCompleted(_)
            | Self::StorageCopyCompleted(_) => {}

            // These failure events carry no duration.
            Self::TransactionCommitFailure(_)
            | Self::DomainMetadataLoadFailure { .. }
            | Self::SetTransactionLoadFailure { .. }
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
            Self::PublishCompleted(e) => e.record_u64(name, value),

            Self::LogSegmentLoadSuccess(_) => Err(LogSegmentLoadSuccess::SPAN_NAME),
            Self::ProtocolMetadataLoadSuccess(_) => Err(ProtocolMetadataLoadSuccess::SPAN_NAME),
            Self::SetTransactionLoadSuccess(_) => Err(SetTransactionLoadSuccess::SPAN_NAME),
            Self::LastCheckpointReadCompleted(_) => Err(LastCheckpointReadCompleted::SPAN_NAME),
            Self::ScanPlanGenerationCompleted(_) => Err(ScanPlanReport::SPAN_NAME),
            Self::DeclarativeCheckpointWriteCompleted(_) => {
                Err(DeclarativeCheckpointWriteReport::SPAN_NAME)
            }
            Self::ScanMetadataCompleted(_) => Err(ScanMetadataCompleted::SPAN_NAME),
            Self::JsonWriteCompleted(_) => Err(JsonWriteCompleted::SPAN_NAME),
            Self::ParquetWriteCompleted(_) => Err(ParquetWriteCompleted::SPAN_NAME),
            Self::JsonReadCompleted(_) => Err(JsonReadCompleted::SPAN_NAME),
            Self::ParquetReadCompleted(_) => Err(ParquetReadCompleted::SPAN_NAME),
            Self::StorageListCompleted(_)
            | Self::StorageReadCompleted(_)
            | Self::StorageHeadCompleted(_)
            | Self::StoragePutCompleted(_)
            | Self::StorageDeleteCompleted(_)
            | Self::StorageCopyCompleted(_) => Err(STORAGE_SPAN),

            // Failure events do not record numeric fields.
            Self::LogSegmentLoadFailure(_) => Err(LogSegmentLoadSuccess::SPAN_NAME),
            Self::ProtocolMetadataLoadFailure(_) => Err(ProtocolMetadataLoadSuccess::SPAN_NAME),
            Self::SnapshotBuildFailure(_) => Err(SnapshotBuildSuccess::SPAN_NAME),
            Self::TransactionCommitFailure(_) => Err(TransactionCommitSuccess::SPAN_NAME),
            Self::DomainMetadataLoadFailure { .. } => Err(DomainMetadataLoadSuccess::SPAN_NAME),
            Self::SetTransactionLoadFailure { .. } => Err(SetTransactionLoadSuccess::SPAN_NAME),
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
            Self::PublishCompleted(_) => Err(PublishCompleted::SPAN_NAME),
            Self::LastCheckpointReadCompleted(_) => Err(LastCheckpointReadCompleted::SPAN_NAME),
            Self::CheckpointWriteSuccess(_) => Err(CheckpointWriteSuccess::SPAN_NAME),
            Self::ChecksumWriteSuccess(_) => Err(ChecksumWriteSuccess::SPAN_NAME),
            Self::ScanPlanGenerationCompleted(_) => Err(ScanPlanReport::SPAN_NAME),
            Self::DeclarativeCheckpointWriteCompleted(_) => {
                Err(DeclarativeCheckpointWriteReport::SPAN_NAME)
            }
            Self::ScanMetadataCompleted(_) => Err(ScanMetadataCompleted::SPAN_NAME),
            Self::JsonWriteCompleted(_) => Err(JsonWriteCompleted::SPAN_NAME),
            Self::ParquetWriteCompleted(_) => Err(ParquetWriteCompleted::SPAN_NAME),
            Self::JsonReadCompleted(_) => Err(JsonReadCompleted::SPAN_NAME),
            Self::ParquetReadCompleted(_) => Err(ParquetReadCompleted::SPAN_NAME),
            Self::StorageListCompleted(_)
            | Self::StorageReadCompleted(_)
            | Self::StorageHeadCompleted(_)
            | Self::StoragePutCompleted(_)
            | Self::StorageDeleteCompleted(_)
            | Self::StorageCopyCompleted(_) => Err(STORAGE_SPAN),

            // Failure events do not record bool fields.
            Self::LogSegmentLoadFailure(_) => Err(LogSegmentLoadSuccess::SPAN_NAME),
            Self::ProtocolMetadataLoadFailure(_) => Err(ProtocolMetadataLoadSuccess::SPAN_NAME),
            Self::SnapshotBuildFailure(_) => Err(SnapshotBuildSuccess::SPAN_NAME),
            Self::TransactionCommitFailure(_) => Err(TransactionCommitSuccess::SPAN_NAME),
            Self::DomainMetadataLoadFailure { .. } => Err(DomainMetadataLoadSuccess::SPAN_NAME),
            Self::SetTransactionLoadFailure { .. } => Err(SetTransactionLoadSuccess::SPAN_NAME),
            Self::CrcReadFailure(_) => Err(CrcReadSuccess::SPAN_NAME),
            Self::CheckpointWriteFailure(_) => Err(CheckpointWriteSuccess::SPAN_NAME),
            Self::ChecksumWriteFailure(_) => Err(ChecksumWriteSuccess::SPAN_NAME),
        }
    }

    pub(crate) fn record_str(&mut self, name: &str, value: &str) -> Result<(), &'static str> {
        if let Self::LastCheckpointReadCompleted(e) = self {
            return e.record_str(name, value);
        }
        if let Self::SnapshotBuildSuccess(event) = self
            && name == "checkpoint_hint_outcome"
        {
            event.checkpoint_hint_outcome =
                value.parse().map_err(|_| SnapshotBuildSuccess::SPAN_NAME)?;
            return Ok(());
        }
        if let Self::PublishCompleted(e) = self {
            return e.record_str(name, value);
        }
        if name == "failure_reason" {
            let crc_ids = match self {
                Self::CrcReadSuccess(e) => Some(e.ctx.clone()),
                Self::CrcReadFailure(e) => Some(e.ctx.clone()),
                _ => None,
            };
            if let Some(ctx) = crc_ids {
                let reason = value.parse::<CrcReadFailureReason>();
                *self = Self::CrcReadFailure(CrcReadFailure {
                    ctx,
                    reason: reason.unwrap_or(CrcReadFailureReason::Error),
                });
                return reason.map(|_| ()).map_err(|_| CrcReadSuccess::SPAN_NAME);
            }
            if let Self::TransactionCommitSuccess(e) = self {
                let ctx = e.ctx.clone();
                let table_type = e.table_type;

                *self = Self::TransactionCommitFailure(TransactionCommitFailure {
                    ctx,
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
                ctx: e.ctx,
                table_type: e.table_type,
                load_type: e.load_type,
                duration: e.duration,
            }),
            Self::ProtocolMetadataLoadSuccess(e) => {
                Self::ProtocolMetadataLoadFailure(ProtocolMetadataLoadFailure {
                    ctx: e.ctx,
                    table_type: e.table_type,
                    load_type: e.load_type,
                    duration: e.duration,
                })
            }
            Self::SnapshotBuildSuccess(e) => Self::SnapshotBuildFailure(SnapshotBuildFailure {
                ctx: e.ctx,
                table_type: e.table_type,
                load_type: e.load_type,
                checkpoint_hint_outcome: match e.checkpoint_hint_outcome {
                    CheckpointHintOutcome::Recovered => CheckpointHintOutcome::RecoveryFailed,
                    outcome => outcome,
                },
                duration: e.duration,
            }),
            Self::TransactionCommitSuccess(e) => {
                Self::TransactionCommitFailure(TransactionCommitFailure {
                    ctx: e.ctx,
                    table_type: e.table_type,
                    reason: CommitFailureReason::Error,
                })
            }
            Self::DomainMetadataLoadSuccess(e) => Self::DomainMetadataLoadFailure { ctx: e.ctx },
            Self::SetTransactionLoadSuccess(e) => Self::SetTransactionLoadFailure { ctx: e.ctx },
            Self::CrcReadSuccess(e) => Self::CrcReadFailure(CrcReadFailure {
                ctx: e.ctx,
                reason: CrcReadFailureReason::Error,
            }),
            Self::LastCheckpointReadCompleted(mut e) => {
                if e.outcome == LastCheckpointReadOutcome::Unknown {
                    e.outcome = LastCheckpointReadOutcome::Error;
                }
                Self::LastCheckpointReadCompleted(e)
            }
            Self::PublishCompleted(mut e) => {
                e.outcome = PublishOutcome::Fail;
                Self::PublishCompleted(e)
            }
            Self::CheckpointWriteSuccess(e) => {
                Self::CheckpointWriteFailure(CheckpointWriteFailure {
                    ctx: e.ctx,
                    version: e.version,
                    mode: e.mode,
                    duration: e.duration,
                    processing_stats: e.processing_stats,
                    output_stats: e.output_stats,
                })
            }
            Self::ChecksumWriteSuccess(e) => Self::ChecksumWriteFailure(ChecksumWriteFailure {
                ctx: e.ctx,
                resolution_mode: e.resolution_mode,
                duration: e.duration,
            }),
            // These events pass through unchanged.
            // Note: here we list explicitly so adding a lifecycle event without a failure mapping
            //       fails to compile.
            e @ (Self::LogSegmentLoadFailure(_)
            | Self::ProtocolMetadataLoadFailure(_)
            | Self::SnapshotBuildFailure(_)
            | Self::TransactionCommitFailure(_)
            | Self::DomainMetadataLoadFailure { .. }
            | Self::SetTransactionLoadFailure { .. }
            | Self::CrcReadFailure(_)
            | Self::CheckpointWriteFailure(_)
            | Self::ChecksumWriteFailure(_)
            | Self::JsonReadCompleted(_)
            | Self::ParquetReadCompleted(_)
            | Self::ScanMetadataCompleted(_)
            | Self::ScanPlanGenerationCompleted(_)
            | Self::DeclarativeCheckpointWriteCompleted(_)
            | Self::JsonWriteCompleted(_)
            | Self::ParquetWriteCompleted(_)
            | Self::StorageListCompleted(_)
            | Self::StorageReadCompleted(_)
            | Self::StorageHeadCompleted(_)
            | Self::StoragePutCompleted(_)
            | Self::StorageDeleteCompleted(_)
            | Self::StorageCopyCompleted(_)) => e,
        }
    }
}

impl fmt::Display for MetricEvent {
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
            Self::DomainMetadataLoadFailure { ctx } => {
                write!(
                    f,
                    "DomainMetadataLoadFailure(operation_id={}, correlation_id={:?})",
                    ctx.operation_id, ctx.correlation_id
                )
            }
            Self::SetTransactionLoadSuccess(e) => e.fmt(f),
            Self::SetTransactionLoadFailure { .. } => f.write_str("SetTransactionLoadFailure"),
            Self::CrcReadSuccess(e) => e.fmt(f),
            Self::CrcReadFailure(e) => e.fmt(f),
            Self::LastCheckpointReadCompleted(e) => e.fmt(f),
            Self::CheckpointWriteSuccess(e) => e.fmt(f),
            Self::CheckpointWriteFailure(e) => e.fmt(f),
            Self::ChecksumWriteSuccess(e) => e.fmt(f),
            Self::ChecksumWriteFailure(e) => e.fmt(f),
            Self::JsonWriteCompleted(e) => e.fmt(f),
            Self::ParquetWriteCompleted(e) => e.fmt(f),
            Self::JsonReadCompleted(e) => e.fmt(f),
            Self::ParquetReadCompleted(e) => e.fmt(f),
            Self::ScanMetadataCompleted(e) => e.fmt(f),
            Self::ScanPlanGenerationCompleted(e) => write!(f, "ScanPlanGenerationCompleted({e})"),
            Self::DeclarativeCheckpointWriteCompleted(e) => e.fmt(f),
            Self::StorageListCompleted(e) => e.fmt(f),
            Self::StorageReadCompleted(e) => e.fmt(f),
            Self::StorageHeadCompleted(e) => e.fmt(f),
            Self::StoragePutCompleted(e) => e.fmt(f),
            Self::StorageDeleteCompleted(e) => e.fmt(f),
            Self::StorageCopyCompleted(e) => e.fmt(f),
            Self::PublishCompleted(e) => e.fmt(f),
        }
    }
}

/// Result of a successful [`crate::Snapshot::checkpoint`] call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, StrumDisplay, AsRefStr, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub enum CheckpointWriteOutcome {
    /// The checkpoint was written and the API returned its updated snapshot.
    Written {
        /// Size and action counts from the completed checkpoint write.
        stats: CheckpointWriteStats,
    },
    /// The API returned [`crate::checkpoint::CheckpointOutcome::AlreadyExists`].
    AlreadyExists,
    /// An incremental-only request stopped without publishing a checkpoint.
    Skipped(CheckpointIneligibility),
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
    /// A V2 checkpoint attempted all-or-nothing reuse of eligible inherited sidecars.
    V2ReusingEligibleSidecars,
}

/// A checkpoint call wrote a checkpoint, found one already present or skipped publication.
///
/// [`CheckpointWriteOutcome::Written`] reports completed processing and output. An early
/// [`CheckpointWriteOutcome::AlreadyExists`] reports zero processing and output values;
/// an `AlreadyExists` return after processing starts retains the work performed.
#[derive(Debug, Clone)]
pub struct CheckpointWriteSuccess {
    pub ctx: MetricContext,
    /// Snapshot version being checkpointed.
    pub version: u64,
    /// Whether the call wrote checkpoint data or reported that a checkpoint already exists.
    pub outcome: CheckpointWriteOutcome,
    /// Selected write mode, or [`CheckpointWriteMode::NotAttempted`] for an early return.
    pub mode: CheckpointWriteMode,
    /// First reason an incremental attempt fell back to a completed full write.
    /// Absent for direct full writes, successful reuse, and already checkpointed versions.
    pub fallback: Option<CheckpointIneligibility>,
    /// Elapsed time from API entry through checkpoint data writes and size verification.
    ///
    /// Hint publication and returned snapshot construction are excluded. Calls that return
    /// before checkpoint data completion report elapsed time through that return.
    pub duration: Duration,
    /// Work performed while producing checkpoint batches, including on an AlreadyExists return.
    pub processing_stats: CheckpointProcessingStats,
    /// Output work performed, including on an AlreadyExists return after writing starts.
    pub output_stats: CheckpointOutputStats,
}

/// A checkpoint call returned an error.
///
/// Processing and output metrics retain work performed before the error and are zero for
/// preflight failures. If hint publication or returned snapshot construction fails after checkpoint
/// data completion, the failure event retains the completed processing and output metrics.
#[derive(Debug, Clone)]
pub struct CheckpointWriteFailure {
    pub ctx: MetricContext,
    /// Snapshot version being checkpointed.
    pub version: u64,
    /// Selected write mode, preserved through the failure.
    pub mode: CheckpointWriteMode,
    /// Elapsed time through checkpoint data completion or an earlier error.
    ///
    /// Uses the same timing boundary as [`CheckpointWriteSuccess::duration`].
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
/// Rows reread after a reuse attempt falls back are counted again; these are processing-work
/// counts, rather than counts of distinct actions in the completed checkpoint.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CheckpointProcessingStats {
    /// Time setting up and consuming input from original commit files.
    /// Includes reads, decoding, waits, and final or failing iterator calls.
    pub log_tail_input_duration: Duration,

    /// Time setting up and consuming the previous checkpoint and its sidecars.
    /// Includes schema/footer reads, sidecar-reference extraction, decoding, waits, and final
    /// or failing iterator calls. Includes JSON main checkpoints as well as Parquet input.
    pub checkpoint_input_duration: Duration,

    /// Time checking sidecar-reuse eligibility, reconciling actions, and building selection
    /// vectors.
    pub reconciliation_duration: Duration,

    /// Time evaluating statistics and partition-value transforms for checkpoint output.
    /// Reuses or converts existing statistics.
    pub stats_transform_duration: Duration,

    /// Time applying selection vectors to transformed batches.
    ///
    /// With sidecars, also includes projecting and filtering file and non-file actions into
    /// separate batches, and buffering non-file batches for the main checkpoint.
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
/// Byte and sidecar counts include only successful root and sidecar writes, even if size
/// verification subsequently fails. Bytes uploaded by a failing call are not available from the
/// engine API.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CheckpointOutputStats {
    /// Parquet writer time, excluding pulls from its input iterator. Includes failing write calls.
    pub parquet_write_duration: Duration,
    /// Time querying storage metadata and verifying written file sizes, including failures.
    pub verification_duration: Duration,
    /// Sum of sizes returned by successful writes of the main checkpoint and new sidecars.
    pub bytes_written: u64,
    /// Sidecars whose Parquet write calls returned successfully.
    pub num_sidecars_written: u64,
}

/// Contents of a completed checkpoint, including referenced sidecars and excluding
/// `_last_checkpoint`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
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
    /// Inherited sidecar files referenced without being rewritten. Zero on full fallback.
    pub num_reused_sidecars: u64,
}

impl CheckpointWriteSuccess {
    pub(crate) const SPAN_NAME: &'static str = "snap.checkpoint";

    /// Initializes a checkpoint event before the writer records its outcome and work.
    #[internal_api]
    pub(crate) fn new(operation_id: MetricId, version: u64) -> Self {
        Self {
            ctx: MetricContext::new(operation_id),
            version,
            outcome: CheckpointWriteOutcome::Written {
                stats: CheckpointWriteStats::default(),
            },
            mode: CheckpointWriteMode::NotAttempted,
            fallback: None,
            duration: Duration::ZERO,
            processing_stats: CheckpointProcessingStats::default(),
            output_stats: CheckpointOutputStats::default(),
        }
    }

    pub(crate) fn from_attrs(attrs: &Attributes<'_>) -> Self {
        let mut event = Self::new(MetricId::nil(), 0);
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
            "num_reused_sidecars" => stats.num_reused_sidecars = value,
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
            "skipped" => {
                self.outcome =
                    CheckpointWriteOutcome::Skipped(value.parse().map_err(|_| Self::SPAN_NAME)?);
            }
            "mode" => self.mode = value.parse().map_err(|_| Self::SPAN_NAME)?,
            "fallback" => self.fallback = Some(value.parse().map_err(|_| Self::SPAN_NAME)?),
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

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if let Some(id) = record_operation_id(field, value, Self::SPAN_NAME) {
            self.ctx.operation_id = id;
        }
    }
}

impl fmt::Display for CheckpointWriteSuccess {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "CheckpointWriteSuccess(id={}, version={}, outcome={}, mode={}, \
             duration={:?}, processing_stats={:?}, output_stats={:?}",
            self.ctx.operation_id,
            self.version,
            self.outcome,
            self.mode,
            self.duration,
            self.processing_stats,
            self.output_stats,
        )?;
        if let Some(reason) = self.fallback {
            write!(f, ", fallback={reason}")?;
        }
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
            "CheckpointWriteFailure(id={}, version={}, mode={}, \
             duration={:?}, processing_stats={:?}, output_stats={:?})",
            self.ctx.operation_id,
            self.version,
            self.mode,
            self.duration,
            self.processing_stats,
            self.output_stats,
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
#[derive(Debug, Clone)]
pub struct LogSegmentLoadSuccess {
    pub ctx: MetricContext,
    pub table_type: TableType,
    pub load_type: LogSegmentLoadType,
    pub num_commit_files: u64,
    pub num_checkpoint_files: u64,
    pub num_compaction_files: u64,
    /// How many versions behind the segment's end version the latest on-disk CRC file is, or
    /// `None` if there is no CRC file.
    pub crc_versions_behind: Option<u64>,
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
            ctx: MetricContext {
                correlation_id: None,
                ..MetricContext::new(MetricId::nil())
            },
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
        match field.name() {
            CORRELATION_ID_FIELD if !value.is_empty() => {
                self.ctx.correlation_id = Some(value.into())
            }
            "load_type" => self.load_type = LogSegmentLoadType::parse_or_unknown(value),
            _ => {}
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

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if let Some(id) = record_operation_id(field, value, Self::SPAN_NAME) {
            self.ctx.operation_id = id;
        }
    }
}

impl fmt::Display for LogSegmentLoadSuccess {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            ctx:
                MetricContext {
                    operation_id,
                    correlation_id,
                    ..
                },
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
            "LogSegmentLoadSuccess(id={operation_id}, table_type={table_type}, \
             correlation_id={correlation_id:?}, load_type={load_type}, \
             duration={duration:?}, commits={num_commit_files}, \
             checkpoints={num_checkpoint_files}, compactions={num_compaction_files}, \
             crc_versions_behind={crc_versions_behind:?})"
        )
    }
}

/// Listing the log segment for a snapshot failed.
#[derive(Debug, Clone)]
pub struct LogSegmentLoadFailure {
    pub ctx: MetricContext,
    pub table_type: TableType,
    pub load_type: LogSegmentLoadType,
    /// Elapsed wall-clock time before the operation failed.
    pub duration: Duration,
}

impl fmt::Display for LogSegmentLoadFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "LogSegmentLoadFailure(id={}, table_type={}, correlation_id={:?}, \
             load_type={}, duration={:?})",
            self.ctx.operation_id,
            self.table_type,
            self.ctx.correlation_id,
            self.load_type,
            self.duration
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
#[derive(Debug, Clone)]
pub struct ProtocolMetadataLoadSuccess {
    pub ctx: MetricContext,
    pub table_type: TableType,
    pub load_type: LogSegmentLoadType,
    pub source: ProtocolMetadataSource,
    pub duration: Duration,
}

impl ProtocolMetadataLoadSuccess {
    pub(crate) const SPAN_NAME: &'static str = PROTOCOL_METADATA_LOADED_SPAN;

    /// The all-unset seed that [`Self::from_attrs`] fills in as span fields arrive. Each field
    /// here is the value used when its span field is absent.
    fn empty() -> Self {
        Self {
            ctx: MetricContext {
                correlation_id: None,
                ..MetricContext::new(MetricId::nil())
            },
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
            CORRELATION_ID_FIELD if !value.is_empty() => {
                self.ctx.correlation_id = Some(value.into())
            }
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

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if let Some(id) = record_operation_id(field, value, Self::SPAN_NAME) {
            self.ctx.operation_id = id;
        }
    }
}

impl fmt::Display for ProtocolMetadataLoadSuccess {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            ctx:
                MetricContext {
                    operation_id,
                    correlation_id,
                    ..
                },
            table_type,
            load_type,
            source,
            duration,
        } = self;
        write!(
            f,
            "ProtocolMetadataLoadSuccess(id={operation_id}, table_type={table_type}, \
             correlation_id={correlation_id:?}, load_type={load_type}, source={source}, \
             duration={duration:?})"
        )
    }
}

/// Reading protocol and metadata from the log failed.
#[derive(Debug, Clone)]
pub struct ProtocolMetadataLoadFailure {
    pub ctx: MetricContext,
    pub table_type: TableType,
    pub load_type: LogSegmentLoadType,
    /// Elapsed wall-clock time before the operation failed.
    pub duration: Duration,
}

impl fmt::Display for ProtocolMetadataLoadFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ProtocolMetadataLoadFailure(id={}, table_type={}, correlation_id={:?}, \
             load_type={}, duration={:?})",
            self.ctx.operation_id,
            self.table_type,
            self.ctx.correlation_id,
            self.load_type,
            self.duration
        )
    }
}

// ====================================================================
// SnapshotBuild
// ====================================================================

pub(crate) const SNAPSHOT_COMPLETED_SPAN: &str = "snap.build";

/// How a snapshot build used a conventional `_last_checkpoint` hint.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, EnumString, StrumDisplay, AsRefStr)]
#[strum(serialize_all = "snake_case")]
#[non_exhaustive]
pub enum CheckpointHintOutcome {
    /// No conventional hint was evaluated to a selection or recovery decision.
    #[default]
    NotEvaluated,
    /// The selected complete checkpoint matches the hint's version and identity.
    UsedHint,
    /// Listing selected a complete checkpoint newer than the hint.
    UsedNewerCheckpoint,
    /// Listing selected another complete checkpoint at the hinted version.
    UsedDifferentCheckpoint,
    /// The initial listing found no complete checkpoint and the snapshot build recovered.
    Recovered,
    /// The initial listing found no complete checkpoint and the snapshot build failed.
    RecoveryFailed,
}

/// A snapshot was built successfully.
#[derive(Debug, Clone)]
pub struct SnapshotBuildSuccess {
    pub ctx: MetricContext,
    pub table_type: TableType,
    pub load_type: SnapshotLoadType,

    // === Set during span lifetime ===
    /// Discovery outcome for the conventional checkpoint hint, finalized when this build ends.
    pub checkpoint_hint_outcome: CheckpointHintOutcome,
    pub version: u64,

    // === Set on span close ===
    pub duration: Duration,
}

impl SnapshotBuildSuccess {
    pub(crate) const SPAN_NAME: &'static str = SNAPSHOT_COMPLETED_SPAN;

    pub(crate) fn from_attrs(attrs: &Attributes<'_>) -> Self {
        Self {
            ctx: MetricContext::from_attrs(attrs),
            table_type: TableType::from_catalog_managed(read_is_catalog_managed(attrs)),
            load_type: load_type_from_attrs(attrs),
            checkpoint_hint_outcome: CheckpointHintOutcome::default(),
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
            ctx:
                MetricContext {
                    operation_id,
                    correlation_id,
                    ..
                },
            table_type,
            load_type,
            version,
            checkpoint_hint_outcome,
            duration,
        } = self;
        write!(
            f,
            "SnapshotBuildSuccess(id={operation_id}, table_type={table_type}, \
             correlation_id={correlation_id:?}, load_type={load_type}, version={version}, checkpoint_hint_outcome={checkpoint_hint_outcome}, \
             duration={duration:?})"
        )
    }
}

// ====================================================================
// SnapshotBuildFailure
// ====================================================================

/// Building a snapshot failed.
#[derive(Debug, Clone)]
pub struct SnapshotBuildFailure {
    pub ctx: MetricContext,
    pub table_type: TableType,
    pub load_type: SnapshotLoadType,
    /// Discovery outcome for the conventional checkpoint hint, finalized when this build ends.
    pub checkpoint_hint_outcome: CheckpointHintOutcome,
    /// Elapsed wall-clock time before the operation failed.
    pub duration: Duration,
}

impl fmt::Display for SnapshotBuildFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "SnapshotBuildFailure(id={}, table_type={}, correlation_id={:?}, \
             load_type={}, checkpoint_hint_outcome={}, duration={:?})",
            self.ctx.operation_id,
            self.table_type,
            self.ctx.correlation_id,
            self.load_type,
            self.checkpoint_hint_outcome,
            self.duration
        )
    }
}

// ====================================================================
// TransactionCommit
// ====================================================================

pub(crate) const TRANSACTION_COMMIT_SPAN: &str = "txn.commit";

/// A transaction was committed successfully.
#[derive(Debug, Clone)]
pub struct TransactionCommitSuccess {
    pub ctx: MetricContext,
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
    pub prepare_duration: Duration,
    /// Time in the committer's `commit()` call.
    pub committer_duration: Duration,

    // === Set on span close ===
    pub total_duration: Duration,
}

impl TransactionCommitSuccess {
    pub(crate) const SPAN_NAME: &'static str = TRANSACTION_COMMIT_SPAN;

    pub(crate) fn from_attrs(attrs: &Attributes<'_>) -> Self {
        let mut v = TransactionCommitAttrs::default();
        attrs.record(&mut v);
        Self {
            ctx: MetricContext::from_attrs(attrs),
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
            ctx:
                MetricContext {
                    operation_id,
                    correlation_id,
                    ..
                },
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
            "TransactionCommitSuccess(id={operation_id}, table_type={table_type}, \
             correlation_id={correlation_id:?}, version={commit_version}, \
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
#[derive(Debug, Clone)]
pub struct TransactionCommitFailure {
    pub ctx: MetricContext,
    pub table_type: TableType,
    pub reason: CommitFailureReason,
}

impl fmt::Display for TransactionCommitFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            ctx:
                MetricContext {
                    operation_id,
                    correlation_id,
                    ..
                },
            table_type,
            reason,
        } = self;
        write!(
            f,
            "TransactionCommitFailure(id={operation_id}, table_type={table_type}, \
             correlation_id={correlation_id:?}, reason={reason})"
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
#[derive(Debug, Clone)]
pub struct DomainMetadataLoadSuccess {
    pub ctx: MetricContext,
    // === Set during span lifetime ===
    pub from_cache: bool,
    pub num_domains_returned: u64,

    // === Set on span close ===
    pub duration: Duration,
}

impl DomainMetadataLoadSuccess {
    pub(crate) const SPAN_NAME: &'static str = DOMAIN_METADATA_LOADED_SPAN;

    pub(crate) fn from_attrs(attrs: &Attributes<'_>) -> Self {
        Self {
            ctx: MetricContext::from_attrs(attrs),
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
            ctx:
                MetricContext {
                    operation_id,
                    correlation_id,
                    ..
                },
            from_cache,
            num_domains_returned,
            duration,
        } = self;
        write!(
            f,
            "DomainMetadataLoadSuccess(operation_id={operation_id}, \
             correlation_id={correlation_id:?}, duration={duration:?}, from_cache={from_cache}, \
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
#[derive(Debug, Clone)]
pub struct SetTransactionLoadSuccess {
    pub ctx: MetricContext,
    // === Set during span lifetime ===
    pub from_cache: bool,
    pub found: bool,

    // === Set on span close ===
    pub duration: Duration,
}

impl SetTransactionLoadSuccess {
    pub(crate) const SPAN_NAME: &'static str = SET_TRANSACTION_LOADED_SPAN;

    pub(crate) fn from_attrs(attrs: &Attributes<'_>) -> Self {
        Self {
            ctx: MetricContext::from_attrs(attrs),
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
            ctx: MetricContext { .. },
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
#[derive(Debug, Clone)]
pub struct CrcReadSuccess {
    pub ctx: MetricContext,
    // === Set during span lifetime ===
    pub bytes_read: u64,

    // === Set on span close ===
    pub duration: Duration,
}

impl CrcReadSuccess {
    pub(crate) const SPAN_NAME: &'static str = CRC_READ_COMPLETED_SPAN;

    pub(crate) fn from_attrs(attrs: &Attributes<'_>) -> Self {
        Self {
            ctx: MetricContext::from_attrs(attrs),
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
            ctx:
                MetricContext {
                    operation_id,
                    correlation_id,
                    ..
                },
            duration,
            bytes_read,
        } = self;
        write!(
            f,
            "CrcReadSuccess(operation_id={operation_id}, correlation_id={correlation_id:?}, \
             duration={duration:?}, bytes={bytes_read})"
        )
    }
}

/// Why an attempted CRC read could not provide a usable checksum.
#[derive(Debug, Clone, Copy, PartialEq, Eq, EnumString, StrumDisplay, AsRefStr, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
#[non_exhaustive]
pub enum CrcReadFailureReason {
    /// The read failed with [`crate::KernelError::FileNotFound`].
    NotFound,
    /// The file was empty.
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
#[derive(Debug, Clone)]
pub struct CrcReadFailure {
    pub ctx: MetricContext,
    /// The reason the CRC could not be used.
    pub reason: CrcReadFailureReason,
}

impl fmt::Display for CrcReadFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            ctx:
                MetricContext {
                    operation_id,
                    correlation_id,
                    ..
                },
            reason,
        } = self;
        write!(
            f,
            "CrcReadFailure(operation_id={operation_id}, correlation_id={correlation_id:?}, \
             reason={reason})"
        )
    }
}

// ====================================================================
// Publish
// ====================================================================

/// Final result of one [`crate::Snapshot::publish`] call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, EnumString, StrumDisplay, AsRefStr, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub enum PublishOutcome {
    /// Publication or the returned snapshot's commit-reference update succeeded.
    Success,
    /// The original snapshot was returned without submitting commits or changing references.
    NoOp,
    /// The API returned an error. Publication may have partially or fully succeeded.
    Fail,
}

/// Result of an entered phase of [`crate::Snapshot::publish`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, EnumString, StrumDisplay, AsRefStr, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub enum PublishPhaseOutcome {
    /// The phase returned successfully, even if a later phase failed.
    Success,
    /// The phase returned an error.
    Fail,
}

/// Elapsed time and result of one entered publish phase, retained if a later phase fails.
///
/// The committer phase publishes catalog commits to the Delta log. The reference-update phase
/// replaces staged commit paths with published paths in the returned snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PublishPhaseMetrics {
    /// Wall-clock time spent in this phase, including engine work and waits.
    pub duration: Duration,
    /// Result of this phase independently of the final API outcome.
    pub outcome: PublishPhaseOutcome,
}

/// One [`crate::Snapshot::publish`] call completed, including errors and no-ops.
///
/// Counts retain attempted work on failure and exclude storage requests internal to the committer.
/// Skipped phases are absent; an entered phase can have zero duration. Phase durations need not
/// sum to the total because validation and preparation are included only in the total.
#[derive(Debug, Clone)]
pub struct PublishCompleted {
    /// Each call gets a fresh operation ID. `ctx.correlation_id` is unset because
    /// [`Snapshot::publish`](crate::Snapshot::publish) takes no caller request ID.
    pub ctx: MetricContext,
    /// Table type from the input snapshot's configuration.
    pub table_type: TableType,
    /// Final API result, independent of completed phase results.
    pub outcome: PublishOutcome,
    /// Wall-clock time from first entry into the publish span until the span closes.
    pub duration: Duration,
    /// Time inside `Committer::publish`, including retries internal to the committer.
    pub committer_phase_metrics: Option<PublishPhaseMetrics>,
    /// Time replacing staged commit references and constructing the returned snapshot.
    /// An entered phase that finds nothing to change still reports success.
    pub snapshot_reference_update_phase_metrics: Option<PublishPhaseMetrics>,
    /// Commits passed to `Committer::publish`, or zero when it was skipped. Includes
    /// resubmissions; this is not the number of files newly copied or successfully published.
    pub num_commits_submitted: u64,
    /// Number of [`StorageHandler::head`](crate::StorageHandler::head) calls made while replacing
    /// staged commit references, including calls that fail.
    pub num_metadata_lookups: u64,
}

impl PublishCompleted {
    pub(crate) const SPAN_NAME: &'static str = "snap.publish";

    pub(crate) fn from_attrs(attrs: &Attributes<'_>) -> Self {
        let mut event = Self {
            ctx: MetricContext::from_attrs(attrs),
            table_type: TableType::from_catalog_managed(read_is_catalog_managed(attrs)),
            outcome: PublishOutcome::Fail,
            duration: Duration::ZERO,
            committer_phase_metrics: None,
            snapshot_reference_update_phase_metrics: None,
            num_commits_submitted: 0,
            num_metadata_lookups: 0,
        };
        attrs.record(&mut event);
        event
    }

    fn record_u64(&mut self, name: &str, value: u64) -> Result<(), &'static str> {
        let phase = match name {
            "num_commits_submitted" => {
                self.num_commits_submitted = value;
                return Ok(());
            }
            "num_metadata_lookups" => {
                self.num_metadata_lookups = value;
                return Ok(());
            }
            "committer_duration_ns" => &mut self.committer_phase_metrics,
            "snapshot_reference_update_duration_ns" => {
                &mut self.snapshot_reference_update_phase_metrics
            }
            _ => return Err(Self::SPAN_NAME),
        };
        phase
            .get_or_insert(PublishPhaseMetrics {
                duration: Duration::ZERO,
                outcome: PublishPhaseOutcome::Fail,
            })
            .duration = Duration::from_nanos(value);
        Ok(())
    }

    fn record_str(&mut self, name: &str, value: &str) -> Result<(), &'static str> {
        let phase = match name {
            "outcome" => {
                let outcome = value.parse();
                self.outcome = outcome.unwrap_or(PublishOutcome::Fail);
                return outcome.map(|_| ()).map_err(|_| Self::SPAN_NAME);
            }
            "table_id" => {
                self.ctx.table_id = Some(value.into());
                return Ok(());
            }
            "table_path" => {
                self.ctx.table_path = Some(value.into());
                return Ok(());
            }
            "correlation_id" => {
                self.ctx.correlation_id = (!value.is_empty()).then(|| value.into());
                return Ok(());
            }
            "committer_outcome" => &mut self.committer_phase_metrics,
            "snapshot_reference_update_outcome" => {
                &mut self.snapshot_reference_update_phase_metrics
            }
            _ => return Err(Self::SPAN_NAME),
        };
        let outcome = value.parse();
        phase
            .get_or_insert(PublishPhaseMetrics {
                duration: Duration::ZERO,
                outcome: PublishPhaseOutcome::Fail,
            })
            .outcome = outcome.unwrap_or(PublishPhaseOutcome::Fail);
        outcome.map(|_| ()).map_err(|_| Self::SPAN_NAME)
    }
}

impl Visit for PublishCompleted {
    fn record_u64(&mut self, field: &Field, value: u64) {
        if self.record_u64(field.name(), value).is_err() {
            warn!(
                "Invalid field '{}' on {} span",
                field.name(),
                Self::SPAN_NAME
            );
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        if self.record_str(field.name(), value).is_err() {
            warn!(
                "Invalid field '{}' on {} span",
                field.name(),
                Self::SPAN_NAME
            );
        }
    }

    fn record_debug(&mut self, _field: &Field, _value: &dyn fmt::Debug) {}
}

impl fmt::Display for PublishCompleted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "PublishCompleted(ctx={:?}, table_type={}, outcome={}, duration={:?}, \
            committer_phase_metrics={:?}, snapshot_reference_update_phase_metrics={:?}, \
            num_commits_submitted={}, num_metadata_lookups={})",
            self.ctx,
            self.table_type,
            self.outcome,
            self.duration,
            self.committer_phase_metrics,
            self.snapshot_reference_update_phase_metrics,
            self.num_commits_submitted,
            self.num_metadata_lookups
        )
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
#[derive(Debug, Clone)]
pub struct LastCheckpointReadCompleted {
    pub ctx: MetricContext,
    /// Result of reading and validating the hint.
    pub outcome: LastCheckpointReadOutcome,
    /// Wall-clock time from entry through return, including storage access, parsing, and
    /// validation.
    pub duration: Duration,
}

impl LastCheckpointReadCompleted {
    pub(crate) const SPAN_NAME: &'static str = LAST_CHECKPOINT_READ_SPAN;

    pub(crate) fn from_attrs(attrs: &Attributes<'_>) -> Self {
        Self {
            ctx: MetricContext::from_attrs(attrs),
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
        let Self {
            ctx:
                MetricContext {
                    operation_id,
                    correlation_id,
                    ..
                },
            outcome,
            duration,
        } = self;
        write!(
            f,
            "LastCheckpointReadCompleted(operation_id={operation_id}, \
             correlation_id={correlation_id:?}, outcome={outcome}, duration={duration:?})"
        )
    }
}

// ====================================================================
// ChecksumWrite
// ====================================================================

pub(crate) const CHECKSUM_WRITE_SPAN: &str = "snap.write_checksum";

/// Outcome of a successful [`crate::Snapshot::write_checksum`] call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, AsRefStr, StrumDisplay)]
#[strum(serialize_all = "snake_case")]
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
#[derive(Debug, Clone)]
pub struct ChecksumWriteSuccess {
    pub ctx: MetricContext,
    /// Final result returned by the API.
    pub outcome: ChecksumWriteOutcome,
    /// CRC construction path selected during this call.
    pub resolution_mode: ChecksumWriteResolutionMode,
    /// Wall-clock time from API entry to return.
    pub duration: Duration,
}

impl ChecksumWriteSuccess {
    pub(crate) const SPAN_NAME: &'static str = CHECKSUM_WRITE_SPAN;

    pub(crate) fn from_attrs(attrs: &Attributes<'_>) -> Self {
        Self {
            ctx: MetricContext::from_attrs(attrs),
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
            ctx: MetricContext { .. },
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
#[derive(Debug, Clone)]
pub struct ChecksumWriteFailure {
    pub ctx: MetricContext,
    /// CRC construction path selected before the error.
    pub resolution_mode: ChecksumWriteResolutionMode,
    /// Wall-clock time from API entry to return.
    pub duration: Duration,
}

impl fmt::Display for ChecksumWriteFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            ctx: MetricContext { .. },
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
#[derive(Debug, Clone)]
pub struct JsonReadCompleted {
    pub ctx: MetricContext,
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
            ctx: MetricContext::from_attrs(attrs),
            num_files: v.num_files,
            bytes_read: v.bytes_read,
        }
    }
}

impl fmt::Display for JsonReadCompleted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            ctx: MetricContext { .. },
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
#[derive(Debug, Clone)]
pub struct ParquetReadCompleted {
    pub ctx: MetricContext,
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
            ctx: MetricContext::from_attrs(attrs),
            num_files: v.num_files,
            bytes_read: v.bytes_read,
        }
    }
}

impl fmt::Display for ParquetReadCompleted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            ctx: MetricContext { .. },
            num_files,
            bytes_read,
        } = self;
        write!(
            f,
            "ParquetReadCompleted(files={num_files}, bytes={bytes_read})"
        )
    }
}

/// One JSON handler write, including serialization and storage access.
#[derive(Debug, Clone)]
pub struct JsonWriteCompleted {
    pub ctx: MetricContext,
    /// Elapsed time until the handler returned, including errors.
    pub duration: Duration,
    /// File size on success, including `Some(0)` for an empty file. `None` means the handler
    /// returned `Err`.
    pub bytes_written: Option<u64>,
}

impl JsonWriteCompleted {
    pub(super) const SPAN_NAME: &'static str = "json_write_completed";

    pub(super) fn from_attrs(attrs: &Attributes<'_>) -> Self {
        let mut write = FileWriteAttrs::default();
        attrs.record(&mut write);
        Self {
            ctx: MetricContext::from_attrs(attrs),
            duration: Duration::from_nanos(write.duration_ns),
            bytes_written: write.bytes_written,
        }
    }
}

impl fmt::Display for JsonWriteCompleted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "JsonWriteCompleted(duration={:?}, bytes_written={:?})",
            self.duration, self.bytes_written
        )
    }
}

/// One Parquet handler write, including serialization and storage access.
#[derive(Debug, Clone)]
pub struct ParquetWriteCompleted {
    pub ctx: MetricContext,
    /// Elapsed time until the handler returned, including errors.
    pub duration: Duration,
    /// File size on success, including `Some(0)` for an empty file. `None` means the handler
    /// returned `Err`.
    pub bytes_written: Option<u64>,
}

impl ParquetWriteCompleted {
    pub(super) const SPAN_NAME: &'static str = "parquet_write_completed";

    pub(super) fn from_attrs(attrs: &Attributes<'_>) -> Self {
        let mut write = FileWriteAttrs::default();
        attrs.record(&mut write);
        Self {
            ctx: MetricContext::from_attrs(attrs),
            duration: Duration::from_nanos(write.duration_ns),
            bytes_written: write.bytes_written,
        }
    }
}

impl fmt::Display for ParquetWriteCompleted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ParquetWriteCompleted(duration={:?}, bytes_written={:?})",
            self.duration, self.bytes_written
        )
    }
}

pub(super) fn emit_json_write_completed(
    operation_id: MetricId,
    elapsed: Duration,
    bytes_written: Option<u64>,
) {
    let _span = tracing::span!(
        tracing::Level::INFO,
        JsonWriteCompleted::SPAN_NAME,
        report = tracing::field::Empty,
        operation_id = %operation_id,
        duration_ns = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX),
        bytes_written,
    );
}

pub(super) fn emit_parquet_write_completed(
    operation_id: MetricId,
    elapsed: Duration,
    bytes_written: Option<u64>,
) {
    let _span = tracing::span!(
        tracing::Level::INFO,
        ParquetWriteCompleted::SPAN_NAME,
        report = tracing::field::Empty,
        operation_id = %operation_id,
        duration_ns = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX),
        bytes_written,
    );
}

#[derive(Default)]
struct FileWriteAttrs {
    duration_ns: u64,
    bytes_written: Option<u64>,
}

impl Visit for FileWriteAttrs {
    fn record_u64(&mut self, field: &Field, value: u64) {
        match field.name() {
            "duration_ns" => self.duration_ns = value,
            "bytes_written" => self.bytes_written = Some(value),
            _ => {}
        }
    }

    fn record_debug(&mut self, _: &Field, _: &dyn fmt::Debug) {}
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
    /// Build span that emits the final hint outcome together with snapshot success or failure.
    pub(crate) build_span: tracing::Span,
    pub(crate) operation_id: MetricId,
    pub(crate) correlation_id: Option<Arc<str>>,
    pub(crate) is_catalog_managed: bool,
    pub(crate) load_type: SnapshotLoadType,
}

impl SnapshotLoadMetricContext {
    /// Record the selection on the build span so a later replay failure is included in its outcome.
    pub(crate) fn record_checkpoint_hint_outcome(&self, outcome: CheckpointHintOutcome) {
        self.build_span
            .record("checkpoint_hint_outcome", outcome.as_ref());
    }
}

#[cfg(test)]
impl SnapshotLoadMetricContext {
    /// A context seeded with a nil `operation_id` for tests that exercise the load chain without
    /// asserting on the id.
    pub(crate) fn for_test() -> Self {
        Self {
            build_span: tracing::Span::none(),
            operation_id: MetricId::nil(),
            correlation_id: None,
            is_catalog_managed: false,
            load_type: SnapshotLoadType::default(),
        }
    }
}

/// Decode the `operation_id` debug-string span field into a [`MetricId`]. Returns `None` when the
/// field is not `operation_id`; returns the nil id (with a warning) when the value is malformed.
/// Shared by the self-visiting event decoders.
pub(crate) fn record_operation_id(
    field: &Field,
    value: &dyn fmt::Debug,
    span_name: &str,
) -> Option<MetricId> {
    (field.name() == "operation_id").then(|| {
        let s = format!("{value:?}");
        Uuid::from_str(&s).map(MetricId).unwrap_or_else(|e| {
            warn!("Invalid uuid '{s}' on {span_name}: {e}. Using nil.");
            MetricId::nil()
        })
    })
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

/// Extract the optional caller-supplied correlation id from span attributes; empty or absent
/// yields `None`.
pub(crate) fn correlation_id_from_attrs(attrs: &Attributes<'_>) -> Option<Arc<str>> {
    #[derive(Default)]
    struct CorrelationIdVisitor(Option<Arc<str>>);
    impl Visit for CorrelationIdVisitor {
        fn record_str(&mut self, field: &Field, value: &str) {
            if field.name() == CORRELATION_ID_FIELD && !value.is_empty() {
                self.0 = Some(value.into());
            }
        }
        fn record_debug(&mut self, _field: &Field, _value: &dyn fmt::Debug) {}
    }
    let mut v = CorrelationIdVisitor::default();
    attrs.record(&mut v);
    v.0
}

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

/// Reports log replay work when the [`crate::scan::Scan::scan_metadata`] iterator is exhausted.
#[derive(Debug, Clone)]
pub struct ScanMetadataCompleted {
    pub ctx: MetricContext,
    /// Whether the scanned table is path-based or catalog-managed.
    pub table_type: TableType,
    /// Wall-clock time from scan start until the iterator is exhausted.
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
    pub dedup_visitor_time: Duration,
    /// Total time spent transforming log actions into scan rows, including retry attempts.
    ///
    /// This includes extracting Add fields, parsing JSON statistics into typed columns, and
    /// converting partition-value strings to their schema types.
    pub action_transform_time: Duration,
    /// Time spent evaluating predicates.
    pub predicate_eval_time: Duration,
}

impl ScanMetadataCompleted {
    pub(crate) const SPAN_NAME: &'static str = "scan.metadata_completed";

    pub(crate) fn from_attrs(attrs: &Attributes<'_>) -> Self {
        let mut v = ScanMetadataCompletedAttrs::default();
        attrs.record(&mut v);
        Self {
            ctx: MetricContext {
                correlation_id: v.correlation_id,
                ..MetricContext::new(MetricId(v.operation_id))
            },
            table_type: TableType::from_catalog_managed(v.is_catalog_managed),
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
            ctx:
                MetricContext {
                    operation_id,
                    correlation_id,
                    ..
                },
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
        } = self;
        write!(
            f,
            "ScanMetadataCompleted(id={operation_id}, table_type={table_type}, \
             correlation_id={correlation_id:?}, duration={duration:?}, \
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
    operation_id: Uuid,
    is_catalog_managed: bool,
    correlation_id: Option<Arc<str>>,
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

    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == CORRELATION_ID_FIELD && !value.is_empty() {
            self.correlation_id = Some(value.into());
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
        if let Some(id) = record_operation_id(field, value, ScanMetadataCompleted::SPAN_NAME) {
            self.operation_id = id.0;
        }
    }
}

// ====================================================================
// Storage events
// ====================================================================
//
// All storage events share the `STORAGE_SPAN` span name and distinguish themselves via
// a `name=` field carrying one of `<event>::NAME`. The shared [`storage_metric_from_attrs`]
// helper inspects the `name` value and constructs the matching variant.

pub(crate) const STORAGE_SPAN: &str = "storage";

/// Each operation determines its storage span name and the fields it can report.
pub(super) enum StorageOp {
    List { num_files: u64 },
    Read { num_files: u64, bytes_read: u64 },
    Copy,
    Head { success: bool },
    Put { success: bool, payload_bytes: u64 },
    Delete { success: bool },
}

pub(super) fn emit_storage_span(operation_id: MetricId, elapsed: Duration, op: StorageOp) {
    let (name, num_files, bytes_read, success, payload_bytes) = match op {
        StorageOp::List { num_files } => (
            StorageListCompleted::NAME,
            Some(num_files),
            Some(0),
            None,
            None,
        ),
        StorageOp::Read {
            num_files,
            bytes_read,
        } => (
            StorageReadCompleted::NAME,
            Some(num_files),
            Some(bytes_read),
            None,
            None,
        ),
        StorageOp::Copy => (StorageCopyCompleted::NAME, Some(0), Some(0), None, None),
        StorageOp::Head { success } => {
            (StorageHeadCompleted::NAME, None, None, Some(success), None)
        }
        StorageOp::Put {
            success,
            payload_bytes,
        } => (
            StoragePutCompleted::NAME,
            None,
            None,
            Some(success),
            Some(payload_bytes),
        ),
        StorageOp::Delete { success } => (
            StorageDeleteCompleted::NAME,
            None,
            None,
            Some(success),
            None,
        ),
    };
    let duration_ns = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
    let _span = tracing::span!(
        tracing::Level::INFO,
        STORAGE_SPAN,
        operation_id = %operation_id,
        report = tracing::field::Empty,
        name,
        num_files,
        bytes_read,
        success,
        payload_bytes,
        duration_ns,
    );
}

/// Build the appropriate storage `MetricEvent` from the span attributes. Returns `None` if the
/// operation is unknown or a required outcome or payload size is missing.
pub(crate) fn storage_metric_from_attrs(attrs: &Attributes<'_>) -> Option<MetricEvent> {
    let mut v = StorageAttrs::default();
    attrs.record(&mut v);
    let duration = Duration::from_nanos(v.duration_ns);
    let ctx = MetricContext::from_attrs(attrs);
    match v.kind {
        StorageKind::List => Some(MetricEvent::StorageListCompleted(StorageListCompleted {
            ctx,
            duration,
            num_files: v.num_files,
        })),
        StorageKind::Read => Some(MetricEvent::StorageReadCompleted(StorageReadCompleted {
            ctx,
            duration,
            num_files: v.num_files,
            bytes_read: v.bytes_read,
        })),
        StorageKind::Copy => Some(MetricEvent::StorageCopyCompleted(StorageCopyCompleted {
            ctx,
            duration,
        })),
        StorageKind::Head => Some(MetricEvent::StorageHeadCompleted(StorageHeadCompleted {
            ctx,
            duration,
            success: v.success?,
        })),
        StorageKind::Put => Some(MetricEvent::StoragePutCompleted(StoragePutCompleted {
            ctx,
            duration,
            success: v.success?,
            payload_bytes: v.payload_bytes?,
        })),
        StorageKind::Delete => Some(MetricEvent::StorageDeleteCompleted(
            StorageDeleteCompleted {
                ctx,
                duration,
                success: v.success?,
            },
        )),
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
    Head,
    Put,
    Delete,
}

#[derive(Default)]
struct StorageAttrs {
    success: Option<bool>,
    payload_bytes: Option<u64>,
    kind: StorageKind,
    num_files: u64,
    bytes_read: u64,
    duration_ns: u64,
}

impl Visit for StorageAttrs {
    fn record_bool(&mut self, field: &Field, value: bool) {
        if field.name() == "success" {
            self.success = Some(value);
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "name" {
            self.kind = match value {
                StorageListCompleted::NAME => StorageKind::List,
                StorageReadCompleted::NAME => StorageKind::Read,
                StorageHeadCompleted::NAME => StorageKind::Head,
                StoragePutCompleted::NAME => StorageKind::Put,
                StorageDeleteCompleted::NAME => StorageKind::Delete,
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
            "payload_bytes" => self.payload_bytes = Some(value),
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
#[derive(Debug, Clone)]
pub struct StorageListCompleted {
    pub ctx: MetricContext,
    // === Set on span creation ===
    pub duration: Duration,
    pub num_files: u64,
}

impl StorageListCompleted {
    pub(crate) const NAME: &'static str = "list_completed";
}

impl fmt::Display for StorageListCompleted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            ctx: MetricContext { .. },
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
#[derive(Debug, Clone)]
pub struct StorageReadCompleted {
    pub ctx: MetricContext,
    // === Set on span creation ===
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
            ctx: MetricContext { .. },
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

/// A storage copy or rename returned. This event records duration even on failure.
/// Only head, put, and delete events distinguish success from failure.
#[derive(Debug, Clone)]
pub struct StorageCopyCompleted {
    pub ctx: MetricContext,
    // === Set on span creation ===
    pub duration: Duration,
}

impl StorageCopyCompleted {
    pub(crate) const NAME: &'static str = "copy_completed";
}

impl fmt::Display for StorageCopyCompleted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            ctx: MetricContext { .. },
            duration,
        } = self;
        write!(f, "StorageCopyCompleted(duration={duration:?})")
    }
}

/// A storage metadata lookup completed. `success` records whether the handler returned `Ok`.
#[derive(Debug, Clone)]
pub struct StorageHeadCompleted {
    pub ctx: MetricContext,
    pub duration: Duration,
    pub success: bool,
}

impl StorageHeadCompleted {
    pub(crate) const NAME: &'static str = "head_completed";
}

impl fmt::Display for StorageHeadCompleted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            ctx: MetricContext { .. },
            duration,
            success,
        } = self;
        write!(
            f,
            "StorageHeadCompleted(duration={duration:?}, success={success})"
        )
    }
}

/// A storage put completed. `success` records whether the handler returned `Ok`.
#[derive(Debug, Clone)]
pub struct StoragePutCompleted {
    pub ctx: MetricContext,
    pub duration: Duration,
    pub success: bool,
    /// Bytes submitted to the handler, including on failure.
    pub payload_bytes: u64,
}

impl StoragePutCompleted {
    pub(crate) const NAME: &'static str = "put_completed";
}

impl fmt::Display for StoragePutCompleted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            ctx: MetricContext { .. },
            duration,
            success,
            payload_bytes,
        } = self;
        write!(
            f,
            "StoragePutCompleted(duration={duration:?}, success={success}, \
             payload_bytes={payload_bytes})"
        )
    }
}

/// A storage delete completed. `success` records whether the handler returned `Ok`.
#[derive(Debug, Clone)]
pub struct StorageDeleteCompleted {
    pub ctx: MetricContext,
    pub duration: Duration,
    pub success: bool,
}

impl StorageDeleteCompleted {
    pub(crate) const NAME: &'static str = "delete_completed";
}

impl fmt::Display for StorageDeleteCompleted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            ctx: MetricContext { .. },
            duration,
            success,
        } = self;
        write!(
            f,
            "StorageDeleteCompleted(duration={duration:?}, success={success})"
        )
    }
}

// ====================================================================
// emit_* helpers
// ====================================================================
//
// Fire a tracing span carrying a pre-built event payload. Used by the scan metadata emission
// site (which constructs the event up front) and by connector-side `JsonHandler` /
// `ParquetHandler` implementations that want to report read metrics.

/// Emit a [`MetricEvent::JsonReadCompleted`] via a tracing span.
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

/// Emit a [`MetricEvent::ParquetReadCompleted`] via a tracing span.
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

/// Emit a [`MetricEvent::ScanMetadataCompleted`] via a tracing span. Call when the scan metadata
/// iterator is exhausted or dropped.
pub(crate) fn emit_scan_metadata_completed(e: &ScanMetadataCompleted) {
    let _span = tracing::span!(
        tracing::Level::INFO,
        ScanMetadataCompleted::SPAN_NAME,
        report = tracing::field::Empty,
        operation_id = %e.ctx.operation_id,
        is_catalog_managed = e.table_type.is_catalog_managed(),
        correlation_id = e.ctx.correlation_id.as_deref().unwrap_or(""),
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

/// Emit a [`MetricEvent::LogSegmentLoadSuccess`] for `segment`, reporting its file counts and CRC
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

/// Emit a [`MetricEvent::LogSegmentLoadFailure`]. Call once per log-segment load, on failure.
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

/// Emit a [`MetricEvent::ProtocolMetadataLoadSuccess`]. Call once per snapshot load on the P&M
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

/// Emit a [`MetricEvent::ProtocolMetadataLoadFailure`]. Call once per snapshot load on the P&M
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

    use super::*;

    fn commit_success(operation_id: MetricId) -> TransactionCommitSuccess {
        TransactionCommitSuccess {
            ctx: MetricContext {
                correlation_id: None,
                ..MetricContext::new(operation_id)
            },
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
        let mut event = MetricEvent::TransactionCommitSuccess(commit_success(id));
        event.record_str("failure_reason", value).unwrap();
        let MetricEvent::TransactionCommitFailure(failure) = event else {
            panic!("expected TransactionCommitFailure");
        };
        assert_eq!(failure.ctx.operation_id, id);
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
        let mut event = MetricEvent::LastCheckpointReadCompleted(LastCheckpointReadCompleted {
            ctx: MetricContext {
                correlation_id: correlation_id.map(Arc::from),
                ..MetricContext::new(operation_id)
            },
            outcome,
            duration: Duration::ZERO,
        });
        event.set_duration_if_applicable(Duration::from_nanos(17));
        assert_eq!(
            event.to_string(),
            format!(
                "LastCheckpointReadCompleted(operation_id={operation_id}, \
                 correlation_id={correlation_id:?}, outcome={label}, duration=17ns)"
            )
        );
        assert_eq!(
            event.record_u64("outcome", 1),
            Err(LastCheckpointReadCompleted::SPAN_NAME)
        );
        assert_eq!(
            event.record_bool("outcome", false),
            Err(LastCheckpointReadCompleted::SPAN_NAME)
        );
        assert_eq!(
            event.record_str("failure_reason", "error"),
            Err(LastCheckpointReadCompleted::SPAN_NAME)
        );
    }

    #[test]
    fn file_write_events_keep_the_handler_duration_and_size() {
        // GIVEN: a completed write to an empty file.
        let ctx = MetricContext::new(MetricId::new());
        let duration = Duration::from_nanos(17);
        for (mut event, span, name) in [
            (
                MetricEvent::JsonWriteCompleted(JsonWriteCompleted {
                    ctx: ctx.clone(),
                    duration,
                    bytes_written: Some(0),
                }),
                JsonWriteCompleted::SPAN_NAME,
                "JsonWriteCompleted",
            ),
            (
                MetricEvent::ParquetWriteCompleted(ParquetWriteCompleted {
                    ctx: ctx.clone(),
                    duration,
                    bytes_written: Some(0),
                }),
                ParquetWriteCompleted::SPAN_NAME,
                "ParquetWriteCompleted",
            ),
        ] {
            // WHEN: the reporter closes the span after the handler returned.
            event.set_duration_if_applicable(Duration::from_secs(1));

            // THEN: the completed event rejects updates and keeps the measured values.
            assert_eq!(event.record_u64("bytes_written", 42), Err(span));
            assert_eq!(event.record_bool("success", false), Err(span));
            assert_eq!(event.context(), &ctx);
            assert_eq!(
                event.to_string(),
                format!("{name}(duration=17ns, bytes_written=Some(0))")
            );
        }
    }

    #[rstest]
    fn read_event_display_includes_ids(
        #[values(None, Some("read-request"))] correlation_id: Option<&str>,
    ) {
        let operation_id = MetricId::new();
        let crc = MetricEvent::CrcReadSuccess(CrcReadSuccess {
            ctx: MetricContext {
                correlation_id: correlation_id.map(Arc::from),
                ..MetricContext::new(operation_id)
            },
            bytes_read: 12,
            duration: Duration::ZERO,
        });
        let domain = MetricEvent::DomainMetadataLoadSuccess(DomainMetadataLoadSuccess {
            ctx: MetricContext {
                correlation_id: correlation_id.map(Arc::from),
                ..MetricContext::new(operation_id)
            },
            from_cache: false,
            num_domains_returned: 1,
            duration: Duration::ZERO,
        });
        for (name, event) in [
            ("CrcReadSuccess", crc.clone()),
            ("CrcReadFailure", crc.into_failure()),
            ("DomainMetadataLoadSuccess", domain.clone()),
            ("DomainMetadataLoadFailure", domain.into_failure()),
        ] {
            let text = event.to_string();
            let prefix =
                format!("{name}(operation_id={operation_id}, correlation_id={correlation_id:?}");
            assert!(text.starts_with(&prefix), "{text}");
        }
    }

    #[test]
    fn record_str_operation_sets_field_without_flipping() {
        let mut event = MetricEvent::TransactionCommitSuccess(commit_success(MetricId::new()));
        event.record_str("operation", "WRITE").unwrap();
        let MetricEvent::TransactionCommitSuccess(success) = event else {
            panic!("expected TransactionCommitSuccess");
        };
        assert_eq!(success.operation.as_deref(), Some("WRITE"));
    }

    #[test]
    fn record_u64_num_dv_updates_sets_field() {
        let mut event = MetricEvent::TransactionCommitSuccess(commit_success(MetricId::new()));
        event.record_u64("num_dv_updates", 7).unwrap();
        let MetricEvent::TransactionCommitSuccess(success) = event else {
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
                num_reused_sidecars: 0,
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
    }

    #[rstest]
    #[case::not_attempted(CheckpointWriteMode::NotAttempted, "not_attempted")]
    #[case::v1(CheckpointWriteMode::V1, "v1")]
    #[case::v2_without_sidecars(CheckpointWriteMode::V2WithoutSidecars, "v2_without_sidecars")]
    #[case::v2_with_sidecars(CheckpointWriteMode::V2WithSidecars, "v2_with_sidecars")]
    #[case::v2_reusing_eligible_sidecars(
        CheckpointWriteMode::V2ReusingEligibleSidecars,
        "v2_reusing_eligible_sidecars"
    )]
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
    #[case(CheckpointIneligibility::SidecarsDisabled, "sidecars_disabled")]
    #[case(CheckpointIneligibility::HistoricalSnapshot, "historical_snapshot")]
    #[case(CheckpointIneligibility::RowTracking, "row_tracking")]
    #[case(CheckpointIneligibility::SchemaSampling, "schema_sampling")]
    #[case(CheckpointIneligibility::CleanupRetention, "cleanup_retention")]
    #[case(CheckpointIneligibility::IncompatibleBase, "incompatible_base")]
    #[case(CheckpointIneligibility::ProtocolChange, "protocol_change")]
    #[case(CheckpointIneligibility::MetadataTransition, "metadata_transition")]
    #[case(CheckpointIneligibility::InheritedFile, "inherited_file")]
    #[case(CheckpointIneligibility::InvalidFileVersion, "invalid_file_version")]
    #[case(CheckpointIneligibility::SidecarAge, "sidecar_age")]
    #[case(CheckpointIneligibility::IncompleteSummary, "incomplete_summary")]
    #[case(CheckpointIneligibility::SchemaMismatch, "schema_mismatch")]
    fn checkpoint_fallback_round_trips_metric_label(
        #[case] reason: CheckpointIneligibility,
        #[case] label: &str,
    ) {
        let serialized: &'static str = reason.into();
        assert_eq!(serialized, label);
        assert_eq!(reason.as_ref(), label);
        assert_eq!(reason.to_string(), label);
        assert_eq!(CheckpointIneligibility::from_str(label).unwrap(), reason);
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

    /// Among snapshot load failures, only the build failure displays the hint outcome.
    #[rstest]
    fn snapshot_load_failure_display_includes_context_and_duration(
        #[values(Duration::ZERO, Duration::from_nanos(73))] duration: Duration,
        #[values(None, Some("snapshot-request"))] correlation_id: Option<&str>,
    ) {
        let operation_id = MetricId::new();
        let correlation_id = correlation_id.map(Arc::<str>::from);
        let table_type = TableType::CatalogManaged;
        let events = [
            (
                "LogSegmentLoadFailure",
                "",
                MetricEvent::LogSegmentLoadFailure(LogSegmentLoadFailure {
                    ctx: MetricContext {
                        correlation_id: correlation_id.clone(),
                        ..MetricContext::new(operation_id)
                    },
                    table_type,
                    load_type: LogSegmentLoadType::Incremental,
                    duration,
                }),
            ),
            (
                "ProtocolMetadataLoadFailure",
                "",
                MetricEvent::ProtocolMetadataLoadFailure(ProtocolMetadataLoadFailure {
                    ctx: MetricContext {
                        correlation_id: correlation_id.clone(),
                        ..MetricContext::new(operation_id)
                    },
                    table_type,
                    load_type: LogSegmentLoadType::Incremental,
                    duration,
                }),
            ),
            (
                "SnapshotBuildFailure",
                ", checkpoint_hint_outcome=recovery_failed",
                MetricEvent::SnapshotBuildFailure(SnapshotBuildFailure {
                    ctx: MetricContext {
                        correlation_id: correlation_id.clone(),
                        ..MetricContext::new(operation_id)
                    },
                    checkpoint_hint_outcome: CheckpointHintOutcome::RecoveryFailed,
                    table_type,
                    load_type: SnapshotLoadType::Incremental,
                    duration,
                }),
            ),
        ];
        for (name, checkpoint_outcome, event) in events {
            assert_eq!(
                event.to_string(),
                format!(
                    "{name}(id={operation_id}, table_type=catalog_managed, \
                     correlation_id={correlation_id:?}, load_type=incremental{checkpoint_outcome}, duration={duration:?})"
                )
            );
        }
    }

    #[test]
    fn into_failure_maps_commit_success_to_error_reason() {
        let id = MetricId::new();
        let failure = MetricEvent::TransactionCommitSuccess(commit_success(id)).into_failure();
        let MetricEvent::TransactionCommitFailure(failure) = failure else {
            panic!("expected TransactionCommitFailure");
        };
        assert_eq!(failure.ctx.operation_id, id);
        assert_eq!(failure.reason, CommitFailureReason::Error);
    }

    #[test]
    fn record_str_failure_reason_flip_preserves_correlation_id() {
        let mut success = commit_success(MetricId::new());
        success.ctx.correlation_id = Some("commit-req-1".into());
        let mut event = MetricEvent::TransactionCommitSuccess(success);
        event.record_str("failure_reason", "conflict").unwrap();
        let MetricEvent::TransactionCommitFailure(failure) = event else {
            panic!("expected TransactionCommitFailure");
        };
        assert_eq!(failure.ctx.correlation_id.as_deref(), Some("commit-req-1"));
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
        let MetricEvent::TransactionCommitFailure(failure) =
            MetricEvent::TransactionCommitSuccess(success).into_failure()
        else {
            panic!("expected TransactionCommitFailure");
        };

        // THEN: the failure retains every context field.
        assert_eq!(failure.ctx.correlation_id.as_deref(), Some("commit-req-2"));
        assert_eq!(failure.ctx, ctx);

        // GIVEN: the other success variants carry the same context.
        let events = [
            MetricEvent::LogSegmentLoadSuccess(LogSegmentLoadSuccess {
                ctx: ctx.clone(),
                ..LogSegmentLoadSuccess::empty()
            }),
            MetricEvent::ProtocolMetadataLoadSuccess(ProtocolMetadataLoadSuccess {
                ctx: ctx.clone(),
                ..ProtocolMetadataLoadSuccess::empty()
            }),
            MetricEvent::CheckpointWriteSuccess(CheckpointWriteSuccess {
                fallback: None,
                ctx: ctx.clone(),
                version: 3,
                outcome: CheckpointWriteOutcome::AlreadyExists,
                mode: CheckpointWriteMode::NotAttempted,
                duration: Duration::from_millis(4),
                processing_stats: CheckpointProcessingStats::default(),
                output_stats: CheckpointOutputStats::default(),
            }),
            MetricEvent::DomainMetadataLoadSuccess(DomainMetadataLoadSuccess {
                ctx: ctx.clone(),
                from_cache: false,
                num_domains_returned: 0,
                duration: Duration::ZERO,
            }),
            MetricEvent::SetTransactionLoadSuccess(SetTransactionLoadSuccess {
                ctx: ctx.clone(),
                from_cache: false,
                found: false,
                duration: Duration::ZERO,
            }),
            MetricEvent::CrcReadSuccess(CrcReadSuccess {
                ctx: ctx.clone(),
                bytes_read: 0,
                duration: Duration::ZERO,
            }),
            MetricEvent::ChecksumWriteSuccess(ChecksumWriteSuccess {
                ctx: ctx.clone(),
                outcome: ChecksumWriteOutcome::AlreadyExists,
                resolution_mode: ChecksumWriteResolutionMode::Cached,
                duration: Duration::ZERO,
            }),
        ];
        for event in events {
            assert_eq!(event.context(), &ctx);

            // WHEN: each event is converted to a failure.
            let mut failure = event.into_failure();

            // THEN: both the conversion and a repeated conversion preserve the context.
            assert_eq!(failure.context(), &ctx);
            assert_eq!(failure.clone().into_failure().context(), &ctx);
            if let MetricEvent::CrcReadFailure(_) = failure {
                // WHEN: the CRC failure is reclassified.
                failure.record_str("failure_reason", "not_found").unwrap();

                // THEN: changing its reason also retains the context.
                assert_eq!(failure.context(), &ctx);
            }
        }

        // GIVEN: a snapshot build with request context and incremental-load measurements.
        let snapshot = SnapshotBuildSuccess {
            ctx: MetricContext {
                correlation_id: Some("snap-req-3".into()),
                ..MetricContext::new(MetricId::new())
            },
            checkpoint_hint_outcome: Default::default(),
            table_type: TableType::PathBased,
            load_type: SnapshotLoadType::Incremental,
            version: 0,
            duration: Duration::from_nanos(37),
        };

        // WHEN: the snapshot success is converted to a failure.
        let MetricEvent::SnapshotBuildFailure(failure) =
            MetricEvent::SnapshotBuildSuccess(snapshot).into_failure()
        else {
            panic!("expected SnapshotBuildFailure");
        };

        // THEN: the failure retains the request and completed measurements.
        assert_eq!(failure.ctx.correlation_id.as_deref(), Some("snap-req-3"));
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
        let event = MetricEvent::ChecksumWriteSuccess(ChecksumWriteSuccess {
            ctx: MetricContext::new(MetricId::new()),
            outcome: ChecksumWriteOutcome::Written { bytes_written: 100 },
            resolution_mode: mode,
            duration,
        });
        let MetricEvent::ChecksumWriteFailure(event) = event.into_failure() else {
            panic!("expected ChecksumWriteFailure");
        };
        assert_eq!(event.resolution_mode, mode);
        assert_eq!(event.duration, duration);
    }
}
