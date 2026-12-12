//! Metrics collection for Delta Kernel operations.
//!
//! This module provides metrics tracking for various Delta operations including
//! snapshot creation, scans, and transactions. Metrics are collected during operations
//! and reported as events via the `MetricsReporter` trait.
//!
//! [`FrameReporterLayer`] separately reports dynamic enter/exit notifications for tracing spans
//! that opt in with [`ENABLE_CALL_FRAME_FIELD`]. It does not create or modify [`MetricEvent`]s.
//!
//! Every event owns a [`MetricContext`]. Operation IDs identify Kernel operations; optional
//! correlation IDs identify caller requests. Handler operations have independent operation IDs
//! and no caller correlation unless their API supplies it.
//!
//! # Example: Implementing a Custom MetricsReporter
//!
//! ```
//! use delta_kernel::metrics::{MetricsReporter, MetricEvent};
//!
//! #[derive(Debug)]
//! struct LoggingReporter;
//!
//! impl MetricsReporter for LoggingReporter {
//!     fn report(&self, event: MetricEvent) {
//!         match event {
//!             MetricEvent::LogSegmentLoadSuccess(e) => {
//!                 println!("Log segment loaded in {:?}: {} commits", e.duration, e.num_commit_files);
//!             }
//!             MetricEvent::SnapshotBuildSuccess(e) => {
//!                 println!("Snapshot completed: v{} in {:?}", e.version, e.duration);
//!             }
//!             MetricEvent::SnapshotBuildFailure(e) => {
//!                 println!("Snapshot {} failed after {:?}", e.ctx.operation_id, e.duration);
//!             }
//!             _ => {}
//!         }
//!     }
//! }
//! ```
//!
//! # Example: Implementing a Composite Reporter
//!
//! If you need to send metrics to multiple destinations, you can create a composite reporter:
//!
//! ```
//! use std::sync::Arc;
//! use delta_kernel::metrics::{MetricsReporter, MetricEvent};
//!
//! #[derive(Debug)]
//! struct CompositeReporter {
//!     reporters: Vec<Arc<dyn MetricsReporter>>,
//! }
//!
//! impl MetricsReporter for CompositeReporter {
//!     fn report(&self, event: MetricEvent) {
//!         for reporter in &self.reporters {
//!             reporter.report(event.clone());
//!         }
//!     }
//! }
//! ```
//!
//! # Handler Metrics
//!
//! Storage, JSON, and Parquet handler operations emit one event per read or copy operation.
//! An operation that returns an iterator fires its event when the iterator is exhausted or
//! dropped. An operation that returns no iterator fires when the call returns. The events are
//! `StorageListCompleted` / `StorageReadCompleted` / `StorageCopyCompleted` for storage,
//! `JsonReadCompleted` for `JsonHandler::read_json_files`, and `ParquetReadCompleted`
//! for `ParquetHandler::read_parquet_files`. `DefaultEngine` wraps its three handlers
//! in [`MeteredStorageHandler`], [`MeteredJsonHandler`], and [`MeteredParquetHandler`]
//! at construction; any other engine gets the same coverage by wrapping its [`Engine`]
//! in [`MeteredDeltaEngine`].
//!
//! These metrics are standalone and track aggregate handler performance without
//! correlating to specific Snapshot/Transaction operations.
//!
//! [`Engine`]: crate::Engine

mod declarative_checkpoint_write;
#[cfg(any(feature = "declarative-plans", test))]
pub(crate) use declarative_checkpoint_write::emit_declarative_checkpoint_write_completed;
pub use declarative_checkpoint_write::{
    CheckpointHintWriteMetrics, CheckpointPlanningMetrics, CheckpointWriteMetrics,
    DeclarativeCheckpointHintWriteOutcome, DeclarativeCheckpointWriteOutcome,
    DeclarativeCheckpointWriteReport,
};
pub(crate) mod events;
mod log_compaction_write;
#[cfg(any(feature = "declarative-plans", test))]
pub(crate) use log_compaction_write::emit_log_compaction_write_completed;
pub use log_compaction_write::{LogCompactionWriteOutcome, LogCompactionWriteReport};
mod scan_plan;
#[cfg(any(feature = "declarative-plans", test))]
pub(crate) use scan_plan::emit_scan_plan_completed;
pub use scan_plan::{
    CheckpointMetrics, CheckpointSource, MetadataPlanningReport, ReplayBase, ScanPlanOutcome,
    ScanPlanReport,
};
mod frame_reporter;
mod metered_engine;
mod metered_json;
mod metered_parquet;
mod metered_storage;
mod precounted_metrics_iterator;
pub(crate) mod reporter;
mod streaming_metrics_iterator;

use std::sync::Arc;

pub use events::{
    CheckpointHintOutcome, CheckpointOutputStats, CheckpointProcessingStats,
    CheckpointWriteFailure, CheckpointWriteMode, CheckpointWriteOutcome, CheckpointWriteStats,
    CheckpointWriteSuccess, ChecksumWriteFailure, ChecksumWriteOutcome,
    ChecksumWriteResolutionMode, ChecksumWriteSuccess, CommitFailureReason, CrcReadFailure,
    CrcReadFailureReason, CrcReadSuccess, DomainMetadataLoadSuccess, JsonReadCompleted,
    LastCheckpointReadCompleted, LastCheckpointReadOutcome, LogSegmentLoadFailure,
    LogSegmentLoadSuccess, LogSegmentLoadType, MetricContext, MetricEvent, MetricId,
    ParquetReadCompleted, ProtocolMetadataLoadFailure, ProtocolMetadataLoadSuccess,
    ProtocolMetadataSource, PublishCompleted, PublishOutcome, PublishPhaseMetrics,
    PublishPhaseOutcome, ScanMetadataCompleted, ScanType, SetTransactionLoadSuccess,
    SnapshotBuildFailure, SnapshotBuildSuccess, SnapshotLoadMetricContext, SnapshotLoadType,
    StorageCopyCompleted, StorageListCompleted, StorageReadCompleted, TableType,
    TransactionCommitFailure, TransactionCommitSuccess, emit_json_read_completed,
    emit_parquet_read_completed,
};
pub(crate) use events::{
    emit_log_segment_load, emit_log_segment_load_failure, emit_protocol_metadata_load,
    emit_protocol_metadata_load_failure,
};
pub use frame_reporter::{ENABLE_CALL_FRAME_FIELD, FrameReporter, FrameReporterLayer};
pub use metered_engine::MeteredDeltaEngine;
pub use metered_json::MeteredJsonHandler;
pub use metered_parquet::MeteredParquetHandler;
pub use metered_storage::MeteredStorageHandler;
pub(crate) use precounted_metrics_iterator::PrecountedMetricsIterator;
pub use reporter::{LoggingMetricsReporter, MetricsReporter, ReportGeneratorLayer};
pub(crate) use streaming_metrics_iterator::{MetricsIterator, emit_storage_span};
use tracing::Subscriber;
use tracing_subscriber::layer::{Layered, SubscriberExt as _};
use tracing_subscriber::registry::LookupSpan;

/// Extension trait that adds [`with_metrics_reporter_layer`] to any compatible tracing subscriber.
///
/// Only implemented for subscribers that also implement [`LookupSpan`], which is required by
/// [`ReportGeneratorLayer`] to store and retrieve per-span state.
///
/// [`with_metrics_reporter_layer`]: WithMetricsReporterLayer::with_metrics_reporter_layer
pub trait WithMetricsReporterLayer: Subscriber + for<'lookup> LookupSpan<'lookup> {
    /// Wrap this subscriber with a [`ReportGeneratorLayer`] that converts tracing spans into
    /// [`MetricEvent`]s and forwards them to `reporter`.
    ///
    /// # Example
    ///
    /// ```
    /// use std::sync::Arc;
    /// use delta_kernel::metrics::{WithMetricsReporterLayer, LoggingMetricsReporter};
    /// use tracing_subscriber::prelude::*;
    ///
    /// tracing_subscriber::registry()
    ///     .with_metrics_reporter_layer(
    ///         Arc::new(LoggingMetricsReporter::new(tracing::Level::INFO))
    ///     );
    /// ```
    ///
    /// # Important: keep a real global default subscriber installed
    ///
    /// Prefer installing this subscriber as the *global* default via
    /// [`tracing::dispatcher::set_global_default`] (or
    /// [`tracing_subscriber::util::SubscriberInitExt::init`]). The global path rebuilds
    /// the callsite interest cache internally and guarantees that every thread has a
    /// real subscriber to consult the first time it hits a callsite.
    ///
    /// If you need thread-local isolation -- e.g. per-test
    /// [`tracing_subscriber::util::SubscriberInitExt::set_default`] guards in a
    /// multi-threaded test binary -- also install a bare global default subscriber
    /// (e.g. `tracing_subscriber::registry().init()`) up front. Test code should
    /// prefer `test_utils::install_thread_local_metrics_reporter`, which bundles
    /// the global-subscriber install with the thread-local `set_default` so callers
    /// cannot accidentally skip the first step. Several kernel metrics are emitted
    /// from `Drop` impls (notably storage list/read completion in the default
    /// engine), and those `Drop` sites can run on threads that have no subscriber
    /// installed -- for example tokio worker threads owned by the `DefaultEngine`'s
    /// background runtime. If a no-subscriber thread is the first to hit such a
    /// callsite, tracing caches its `Interest` as `never` process-globally,
    /// silently disabling that metric for the rest of the process. Keeping a real
    /// global default active means every thread's "current dispatcher" is a real
    /// subscriber, so the cached interest stays in the `always`/`sometimes` regime.
    ///
    /// [`tracing::callsite::rebuild_interest_cache`] is *not* a reliable substitute on
    /// its own: it only re-evaluates callsites that are already registered, but
    /// callsites can be registered for the first time at any point on no-subscriber
    /// threads, re-poisoning the cache after the rebuild.
    ///
    /// [`tracing_subscriber::util::SubscriberInitExt::init`]: https://docs.rs/tracing-subscriber/latest/tracing_subscriber/util/trait.SubscriberInitExt.html#method.init
    /// [`tracing_subscriber::util::SubscriberInitExt::set_default`]: https://docs.rs/tracing-subscriber/latest/tracing_subscriber/util/trait.SubscriberInitExt.html#method.set_default
    fn with_metrics_reporter_layer(
        self,
        reporter: Arc<dyn MetricsReporter>,
    ) -> Layered<ReportGeneratorLayer, Self>
    where
        Self: Sized,
    {
        self.with(ReportGeneratorLayer::new(reporter))
    }
}

impl<S> WithMetricsReporterLayer for S
where
    S: Subscriber,
    for<'lookup> S: LookupSpan<'lookup>,
{
}

#[cfg(feature = "declarative-plans")]
pub(crate) fn elapsed_ns(start: std::time::Instant) -> u64 {
    u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX)
}
