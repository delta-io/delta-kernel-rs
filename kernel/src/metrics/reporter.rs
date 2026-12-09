//! Metrics reporter trait and tracing-layer integration.

use std::sync::Arc;
use std::time::Instant;

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Level, Span, Subscriber, event, warn};
use tracing_subscriber::Layer;
use tracing_subscriber::layer::Context;

use super::events::{
    CheckpointWriteSuccess, ChecksumWriteSuccess, CrcReadSuccess, DomainMetadataLoadSuccess,
    JsonReadCompleted, LastCheckpointReadCompleted, LogSegmentLoadSuccess, MetricEvent,
    ParquetReadCompleted, ProtocolMetadataLoadSuccess, PublishCompleted, STORAGE_SPAN,
    ScanMetadataCompleted, SetTransactionLoadSuccess, SnapshotBuildSuccess,
    TransactionCommitSuccess, storage_metric_from_attrs,
};
use super::{
    DeclarativeCheckpointWriteReport, LogCompactionWriteOutcome, LogCompactionWriteReport,
    ScanPlanReport,
};

// ====================================================================
// MetricsReporter trait + LoggingMetricsReporter
// ====================================================================

/// Receives [`MetricEvent`]s as they occur during Delta operations and forwards them to a
/// monitoring system. Reporter implementations must be cheap to call on any thread.
pub trait MetricsReporter: Send + Sync + std::fmt::Debug {
    /// Report a metric event.
    fn report(&self, event: MetricEvent);
}

/// A [`MetricsReporter`] that logs each event as a tracing event at the configured level.
#[derive(Debug)]
pub struct LoggingMetricsReporter {
    level: Level,
}

impl LoggingMetricsReporter {
    /// Create a new reporter that logs each [`MetricEvent`] at the given tracing level.
    pub fn new(level: Level) -> Self {
        Self { level }
    }
}

impl MetricsReporter for LoggingMetricsReporter {
    fn report(&self, metric: MetricEvent) {
        let ctx = metric.context();
        // event! needs a constant level. Detach from the parent span so the log line carries the
        // event payload alone, not the span context that produced it.
        macro_rules! log_metric {
            ($level:expr) => {
                event!(
                    parent: Span::none(),
                    $level,
                    operation_id = %ctx.operation_id,
                    correlation_id = ctx.correlation_id.as_deref(),
                    table_id = ctx.table_id.as_deref(),
                    table_path = ctx.table_path.as_deref(),
                    "{metric}"
                )
            };
        }
        match self.level {
            Level::ERROR => log_metric!(Level::ERROR),
            Level::WARN => log_metric!(Level::WARN),
            Level::INFO => log_metric!(Level::INFO),
            Level::DEBUG => log_metric!(Level::DEBUG),
            Level::TRACE => log_metric!(Level::TRACE),
        }
    }
}

// ====================================================================
// ReportGeneratorLayer
// ====================================================================

/// A [`tracing_subscriber::Layer`] that converts kernel tracing spans into [`MetricEvent`]s and
/// forwards them to a registered [`MetricsReporter`].
///
/// Typically added to a subscriber via
/// [`super::WithMetricsReporterLayer::with_metrics_reporter_layer`].
#[derive(Debug)]
pub struct ReportGeneratorLayer {
    reporter: Arc<dyn MetricsReporter>,
}

impl ReportGeneratorLayer {
    /// Create a new layer that forwards metric events to the given reporter.
    pub fn new(reporter: Arc<dyn MetricsReporter>) -> Self {
        Self { reporter }
    }

    /// Apply `record` to the visitor stashed on `span`, then drain its pending warnings. Warnings
    /// must be emitted *after* the `extensions_mut` lock is released; calling `warn!()` while
    /// holding it would re-enter the layer and deadlock.
    fn drain_into_visitor<S>(
        span: Option<tracing_subscriber::registry::SpanRef<'_, S>>,
        record: impl FnOnce(&mut EventVisitor),
    ) where
        S: Subscriber + for<'l> tracing_subscriber::registry::LookupSpan<'l>,
    {
        let warnings = span.and_then(|span| {
            let mut extensions = span.extensions_mut();
            let visitor = extensions.get_mut::<EventVisitor>()?;
            record(visitor);
            Some(std::mem::take(&mut visitor.pending_warnings))
        });
        for w in warnings.unwrap_or_default() {
            warn!("{w}");
        }
    }
}

impl<S> Layer<S> for ReportGeneratorLayer
where
    S: Subscriber + for<'lookup> tracing_subscriber::registry::LookupSpan<'lookup>,
{
    // CONSTRUCTION-TIME CHANNEL. Each Type::from_attrs(attrs) extracts fields bound at span
    // creation.
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let Some(metadata) = ctx.metadata(id) else {
            return;
        };
        let event = match metadata.name() {
            LogCompactionWriteReport::SPAN_NAME => {
                let report = LogCompactionWriteReport::from_attrs(attrs);
                Some(if report.outcome == LogCompactionWriteOutcome::Success {
                    MetricEvent::LogCompactionWriteCompleted(report)
                } else {
                    MetricEvent::LogCompactionWriteFailed(report)
                })
            }
            DeclarativeCheckpointWriteReport::SPAN_NAME => {
                Some(MetricEvent::DeclarativeCheckpointWriteCompleted(
                    DeclarativeCheckpointWriteReport::from_attrs(attrs),
                ))
            }
            ScanPlanReport::SPAN_NAME => Some(MetricEvent::ScanPlanGenerationCompleted(
                ScanPlanReport::from_attrs(attrs),
            )),
            CheckpointWriteSuccess::SPAN_NAME => Some(MetricEvent::CheckpointWriteSuccess(
                CheckpointWriteSuccess::from_attrs(attrs),
            )),
            LogSegmentLoadSuccess::SPAN_NAME => Some(MetricEvent::LogSegmentLoadSuccess(
                LogSegmentLoadSuccess::from_attrs(attrs),
            )),
            ProtocolMetadataLoadSuccess::SPAN_NAME => {
                Some(MetricEvent::ProtocolMetadataLoadSuccess(
                    ProtocolMetadataLoadSuccess::from_attrs(attrs),
                ))
            }
            SnapshotBuildSuccess::SPAN_NAME => Some(MetricEvent::SnapshotBuildSuccess(
                SnapshotBuildSuccess::from_attrs(attrs),
            )),
            TransactionCommitSuccess::SPAN_NAME => Some(MetricEvent::TransactionCommitSuccess(
                TransactionCommitSuccess::from_attrs(attrs),
            )),
            DomainMetadataLoadSuccess::SPAN_NAME => Some(MetricEvent::DomainMetadataLoadSuccess(
                DomainMetadataLoadSuccess::from_attrs(attrs),
            )),
            SetTransactionLoadSuccess::SPAN_NAME => Some(MetricEvent::SetTransactionLoadSuccess(
                SetTransactionLoadSuccess::from_attrs(attrs),
            )),
            CrcReadSuccess::SPAN_NAME => Some(MetricEvent::CrcReadSuccess(
                CrcReadSuccess::from_attrs(attrs),
            )),
            LastCheckpointReadCompleted::SPAN_NAME => {
                Some(MetricEvent::LastCheckpointReadCompleted(
                    LastCheckpointReadCompleted::from_attrs(attrs),
                ))
            }
            PublishCompleted::SPAN_NAME => Some(MetricEvent::PublishCompleted(
                PublishCompleted::from_attrs(attrs),
            )),
            ChecksumWriteSuccess::SPAN_NAME => Some(MetricEvent::ChecksumWriteSuccess(
                ChecksumWriteSuccess::from_attrs(attrs),
            )),
            JsonReadCompleted::SPAN_NAME => Some(MetricEvent::JsonReadCompleted(
                JsonReadCompleted::from_attrs(attrs),
            )),
            ParquetReadCompleted::SPAN_NAME => Some(MetricEvent::ParquetReadCompleted(
                ParquetReadCompleted::from_attrs(attrs),
            )),
            ScanMetadataCompleted::SPAN_NAME => Some(MetricEvent::ScanMetadataCompleted(
                ScanMetadataCompleted::from_attrs(attrs),
            )),
            STORAGE_SPAN => storage_metric_from_attrs(attrs),
            _ => None,
        };

        if let Some(span) = ctx.span(id) {
            let mut extensions = span.extensions_mut();
            extensions.insert(EventVisitor::new(event));
        }
    }

    // RUNTIME CHANNEL. on_event carries log lines, not metric writes; its only metric effect is the
    // `#[instrument(err)]` failure signal, handled by FailureFlipVisitor.
    fn on_event(&self, event: &tracing::Event<'_>, ctx: Context<'_, S>) {
        let Some(span) = ctx.event_span(event) else {
            return;
        };
        let mut extensions = span.extensions_mut();
        if let Some(visitor) = extensions.get_mut::<EventVisitor>() {
            event.record(&mut FailureFlipVisitor {
                event: &mut visitor.event,
            });
        }
    }

    fn on_record(&self, id: &Id, values: &Record<'_>, ctx: Context<'_, S>) {
        Self::drain_into_visitor(ctx.span(id), |v| values.record(v));
    }

    fn on_enter(&self, id: &Id, ctx: Context<'_, S>) {
        // Stash the start time on first entry. Spans entered and exited multiple times (e.g.
        // iterator adapters) keep the original timestamp so on_close measures wall time from the
        // span's first entry.
        if let Some(span) = ctx.span(id) {
            let mut extensions = span.extensions_mut();
            if extensions.get_mut::<Instant>().is_none() {
                extensions.insert(Instant::now());
            }
        }
    }

    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        let Some(metadata) = ctx.metadata(&id) else {
            return;
        };
        if metadata.fields().field("report").is_none() {
            return;
        }
        let Some(span) = ctx.span(&id) else { return };
        let event = {
            let mut extensions = span.extensions_mut();
            let duration = extensions.get_mut::<Instant>().map(|s| s.elapsed());
            let Some(visitor) = extensions.get_mut::<EventVisitor>() else {
                return;
            };
            if !visitor.duration_recorded
                && let (Some(d), Some(event)) = (duration, visitor.event.as_mut())
            {
                event.set_duration_if_applicable(d);
            }
            visitor.event.take()
        }; // unlock the extensions before reporting; the reporter is free to warn!() etc.
        if let Some(event) = event {
            self.reporter.report(event);
        }
    }
}

// ====================================================================
// EventVisitor: dispatches field updates to the inner MetricEvent struct
// ====================================================================

/// Per-span visitor stashed in the span's extensions. Responsible for:
///
/// 1. Holding the partially-constructed `MetricEvent` while the span runs.
/// 2. Implementing [`Visit`] so the layer can route `record_*` callbacks to the underlying
///    `MetricEvent` state.
/// 3. Accumulating any deferred warnings to emit after locks are released.
struct EventVisitor {
    event: Option<MetricEvent>,
    pending_warnings: Vec<String>,
    // Checkpoint data can finish before the reporting span closes. Preserve its recorded duration.
    duration_recorded: bool,
}

impl EventVisitor {
    fn new(event: Option<MetricEvent>) -> Self {
        Self {
            event,
            pending_warnings: vec![],
            duration_recorded: false,
        }
    }

    fn warn_invalid(&mut self, field: &Field, span_name: &str) {
        self.pending_warnings.push(format!(
            "Invalid field '{}' recorded on {span_name} span",
            field.name()
        ));
    }
}

impl Visit for EventVisitor {
    fn record_u64(&mut self, field: &Field, value: u64) {
        let Some(event) = self.event.as_mut() else {
            return;
        };
        match event.record_u64(field.name(), value) {
            Ok(()) if field.name() == "duration_ns" => {
                self.duration_recorded = true;
            }
            Ok(()) => {}
            Err(span_name) => self.warn_invalid(field, span_name),
        }
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        let Some(event) = self.event.as_mut() else {
            return;
        };
        if let Err(span_name) = event.record_bool(field.name(), value) {
            self.warn_invalid(field, span_name);
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        let Some(event) = self.event.as_mut() else {
            return;
        };
        if let Err(span_name) = event.record_str(field.name(), value) {
            self.warn_invalid(field, span_name);
        }
    }

    fn record_debug(&mut self, _field: &Field, _value: &dyn std::fmt::Debug) {
        // Kernel records every metric field as u64/bool/str (handled above). Anything arriving here
        // is a debug-formatted log field (or a numeric type tracing forwards to record_debug), not
        // a metric write.
    }
}

// ====================================================================
// FailureFlipVisitor: the event channel's only metric effect
// ====================================================================

/// Event-path visitor for the synthetic event `#[instrument(err)]` emits on `Err` return.
///
/// Marks the span's in-flight metric as failed and ignores every other field, so arbitrary
/// log-line fields never reach the metric allowlist.
struct FailureFlipVisitor<'a> {
    event: &'a mut Option<MetricEvent>,
}

impl Visit for FailureFlipVisitor<'_> {
    fn record_debug(&mut self, field: &Field, _value: &dyn std::fmt::Debug) {
        // `#[instrument(err)]` emits a synthetic event with an `error` field (via Display, hence
        // record_debug) when the wrapped fn returns Err. That field name is a tracing convention,
        // not kernel's.
        if field.name() == "error" {
            *self.event = self.event.take().map(MetricEvent::into_failure);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Error;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use serde_json::json;
    use test_utils::{LogWriter, ensure_metrics_compatible_global_subscriber};
    use tracing::field::Empty;
    use tracing::span::{Attributes, Id, Record};
    use tracing::subscriber::with_default;
    use tracing::{Subscriber, info, info_span, instrument};
    use tracing_subscriber::filter::{LevelFilter, filter_fn};
    use tracing_subscriber::fmt::layer;
    use tracing_subscriber::layer::{Identity, SubscriberExt as _};
    use tracing_subscriber::registry::LookupSpan;
    use tracing_subscriber::{Layer, Registry, registry, reload};
    use url::Url;
    use uuid::Uuid;

    use super::{LoggingMetricsReporter, MetricsReporter as _, ReportGeneratorLayer};
    use crate::FileMeta;
    use crate::checkpoint::{CheckpointInfo, SelectedCheckpointType};
    use crate::expressions::column_name;
    use crate::metrics::events::{
        SNAPSHOT_COMPLETED_SPAN, SnapshotLoadMetricContext, emit_log_segment_load_failure,
        emit_protocol_metadata_load_failure,
    };
    use crate::metrics::{
        CheckpointHintWriteMetrics, CheckpointMetrics, CheckpointOutputStats,
        CheckpointPlanningMetrics, CheckpointProcessingStats, CheckpointSource,
        CheckpointWriteMetrics, CheckpointWriteMode, CheckpointWriteOutcome, CheckpointWriteStats,
        CrcReadFailureReason, DeclarativeCheckpointHintWriteOutcome,
        DeclarativeCheckpointWriteOutcome, DeclarativeCheckpointWriteReport,
        LastCheckpointReadOutcome, LogCompactionWriteOutcome, LogCompactionWriteReport,
        MetadataPlanningReport, MetricContext, MetricEvent, MetricId, PublishOutcome,
        PublishPhaseOutcome, ReplayBase, ScanPlanOutcome, ScanPlanReport,
        WithMetricsReporterLayer as _, emit_declarative_checkpoint_write_completed,
        emit_log_compaction_write_completed, emit_scan_plan_completed,
    };
    use crate::scan::{PartitionValuesOptions, StatsOptions};
    use crate::schema::schema_ref;
    use crate::unit_test_utils::{CapturingReporter, install_thread_local_metrics_reporter};

    /// Run `f` under a subscriber that layers the metrics layer over an fmt layer capturing to a
    /// buffer, and return the captured log text -- so a test can assert on the warnings the metrics
    /// layer emits.
    fn capture_logs(f: impl FnOnce()) -> String {
        ensure_metrics_compatible_global_subscriber();
        let logs = Arc::new(Mutex::new(Vec::<u8>::new()));
        let logs_writer = Arc::clone(&logs);
        let subscriber = registry()
            .with(
                layer()
                    .with_writer(move || LogWriter(Arc::clone(&logs_writer)))
                    .with_ansi(false),
            )
            .with_metrics_reporter_layer(Arc::new(CapturingReporter::default()));
        with_default(subscriber, f);
        let bytes = logs.lock().unwrap().clone();
        String::from_utf8(bytes).unwrap()
    }

    #[rstest::rstest]
    #[case(None, CrcReadFailureReason::Error)]
    #[case(Some("not_found"), CrcReadFailureReason::NotFound)]
    #[case(Some("empty"), CrcReadFailureReason::Empty)]
    #[case(Some("parsing"), CrcReadFailureReason::Parsing)]
    #[case(Some("error"), CrcReadFailureReason::Error)]
    #[case(Some("cancelled"), CrcReadFailureReason::Cancelled)]
    #[case(Some("unknown"), CrcReadFailureReason::Error)]
    #[case(Some("future_reason"), CrcReadFailureReason::Error)]
    fn crc_failure_preserves_recorded_reason(
        #[case] label: Option<&str>,
        #[case] expected: CrcReadFailureReason,
    ) {
        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        {
            let span = info_span!(
                "crc_read_completed",
                report = Empty,
                bytes_read = Empty,
                failure_reason = Empty
            );
            let _entered = span.enter();
            if let Some(label) = label {
                span.record("failure_reason", label);
            }
            info!(
                failure_reason = "wrong",
                "log fields must not overwrite metric fields"
            );
            info!(error = %"injected error");
            span.record("bytes_read", 100_u64);
            span.record("failure_reason", false);
        }
        let events = reporter.events();
        let [MetricEvent::CrcReadFailure(event)] = events.as_slice() else {
            panic!("expected one CRC failure metric: {events:?}");
        };
        assert_eq!(event.reason, expected);
        assert_eq!(
            events[0].to_string(),
            format!(
                "CrcReadFailure(operation_id={}, correlation_id=None, reason={expected})",
                MetricId::nil()
            )
        );
    }

    #[test]
    fn crc_invalid_reason_warns_after_releasing_extension_lock() {
        let logs = capture_logs(|| {
            let span = info_span!("crc_read_completed", report = Empty, failure_reason = Empty);
            let _entered = span.enter();
            span.record("failure_reason", "not_a_reason");
        });
        assert!(
            logs.contains("Invalid field 'failure_reason' recorded on crc_read_completed span")
        );
    }

    #[rstest::rstest]
    #[case("success", "error")]
    #[case("hint_error", "written")]
    #[case("unknown_outcome", "written")]
    fn checkpoint_write_invalid_outcome_labels_discard_unvalidated_output(
        #[case] outcome: &str,
        #[case] hint_outcome: &str,
    ) {
        // GIVEN: wire fields that claim output with inconsistent or unknown terminal outcomes.
        ensure_metrics_compatible_global_subscriber();
        let reporter = Arc::new(CapturingReporter::default());
        let subscriber = registry().with(ReportGeneratorLayer::new(reporter.clone()));
        let operation_id = MetricId::new();

        // WHEN: the reporting layer decodes the complete attempt.
        with_default(subscriber, || {
            let _span = info_span!(
                DeclarativeCheckpointWriteReport::SPAN_NAME,
                report = Empty,
                operation_id = %operation_id,
                outcome,
                hint_outcome,
                hint_duration_ns = 11_u64,
                hint_serialized_size_bytes = 23_u64,
                num_actions = 11_u64,
                num_add_files = 7_u64,
                size_in_bytes = 23_u64,
            )
            .entered();
        });

        // THEN: the invalid payload cannot become a completed checkpoint with validated output.
        let events = reporter.events();
        let [MetricEvent::DeclarativeCheckpointWriteCompleted(report)] = events.as_slice() else {
            panic!("expected one checkpoint completion report: {events:?}");
        };
        assert_eq!(report.ctx.operation_id, operation_id);
        assert_eq!(
            report.outcome,
            DeclarativeCheckpointWriteOutcome::ValidationError
        );
    }

    #[rstest::rstest]
    #[case::written("written", SelectedCheckpointType::V1, true, true)]
    #[case::skipped("skipped", SelectedCheckpointType::V2, true, true)]
    #[case::executor("executor", SelectedCheckpointType::V2, false, false)]
    #[case::execution("execution", SelectedCheckpointType::V1, true, false)]
    #[case::validation("validation", SelectedCheckpointType::V2, true, true)]
    #[case::hint("hint", SelectedCheckpointType::V1, true, true)]
    #[case::file_already_exists("file_already_exists", SelectedCheckpointType::V1, true, false)]
    fn checkpoint_write_completion_preserves_partial_state_and_explicit_duration(
        #[case] scenario: &str,
        #[case] checkpoint_type: SelectedCheckpointType,
        #[case] populated: bool,
        #[case] resolved: bool,
        #[values((false, false), (true, false), (true, true))] filter_mode: (bool, bool),
        #[values(false, true)] reload_wrapped: bool,
    ) {
        // GIVEN: a completed attempt with recorded zeroes, nonzero measurements and partial state.
        let (accepted, span_only) = filter_mode;
        ensure_metrics_compatible_global_subscriber();
        let reporter = Arc::new(CapturingReporter::default());
        let reporting = ReportGeneratorLayer::new(reporter.clone());
        let reporting: Box<dyn Layer<Registry> + Send + Sync> = if reload_wrapped {
            Box::new(reload::Layer::new(reporting).0)
        } else {
            Box::new(reporting)
        };
        let filter = filter_fn(move |metadata| accepted && (!span_only || metadata.is_span()));
        let subscriber = registry()
            .with(reporting.with_filter(filter))
            .with(Identity::new().with_filter(LevelFilter::INFO));
        let ctx = MetricContext {
            table_id: Some("table-id".into()),
            table_path: Some("memory:///table/".into()),
            correlation_id: Some("".into()),
            ..MetricContext::new(MetricId::new())
        };
        let mut report = DeclarativeCheckpointWriteReport::new(ctx.clone(), 7, checkpoint_type);
        if populated {
            report = DeclarativeCheckpointWriteReport {
                planning: CheckpointPlanningMetrics {
                    duration_ns: 3,
                    num_plan_nodes: 13,
                    total_json_bytes: 19,
                    total_parquet_bytes: 30,
                    commit_start_version: Some(0),
                    commit_end_version: Some(2),
                    input_checkpoint: Some(CheckpointMetrics {
                        version: 0,
                        root_footer_calls: 1,
                        sidecar_footer_calls: 2,
                        metadata_query_calls: 3,
                        duration_ns: 31,
                        source: Some(CheckpointSource::Resolved),
                        info: resolved.then(|| {
                            Arc::new(CheckpointInfo {
                                checkpoint_type: SelectedCheckpointType::V1,
                                leaf_checkpoint_schema: schema_ref! { nullable "private_schema_field": STRING },
                                sidecars: vec![FileMeta {
                                    location: Url::parse("memory:///private-sidecar.parquet").unwrap(),
                                    last_modified: 0,
                                    size: 30,
                                }]
                                .into(),
                                size_in_bytes: 30,
                                last_checkpoint: Box::new(
                                    serde_json::from_value(json!({"version":0,"size":2})).unwrap(),
                                ),
                            })
                        }),
                    }),
                },
                execution_duration_ns: 5,
                ..report
            };
        }
        let output = CheckpointWriteMetrics {
            num_actions: 2,
            num_add_files: 1,
            size_in_bytes: 17,
        };
        let hint = CheckpointHintWriteMetrics {
            duration_ns: 11,
            serialized_size_bytes: if scenario == "skipped" { 0 } else { 23 },
        };
        report.outcome = match scenario {
            "written" => DeclarativeCheckpointWriteOutcome::CheckpointWritten {
                output,
                hint: DeclarativeCheckpointHintWriteOutcome::Written(hint),
            },
            "skipped" => DeclarativeCheckpointWriteOutcome::CheckpointWritten {
                output,
                hint: DeclarativeCheckpointHintWriteOutcome::SkippedNewer(hint),
            },
            "hint" => DeclarativeCheckpointWriteOutcome::CheckpointWritten {
                output,
                hint: DeclarativeCheckpointHintWriteOutcome::Failed(hint),
            },
            "executor" => DeclarativeCheckpointWriteOutcome::PlanningError,
            "execution" => DeclarativeCheckpointWriteOutcome::ExecutionError,
            "validation" => DeclarativeCheckpointWriteOutcome::ValidationError,
            "file_already_exists" => DeclarativeCheckpointWriteOutcome::FileAlreadyExists,
            _ => panic!("unexpected checkpoint metric scenario: {scenario}"),
        };
        report.duration_ns = 79;
        let display = report.to_string();
        assert!(display.starts_with(&format!(
            "DeclarativeCheckpointWriteReport(operation_id={}, table_id={:?}, table_path={:?}, \
             correlation_id={:?}, ",
            ctx.operation_id, ctx.table_id, ctx.table_path, ctx.correlation_id
        )));
        assert!(display.contains(&format!(
            "commit_start_version={:?}, commit_end_version={:?}",
            report.planning.commit_start_version, report.planning.commit_end_version
        )));
        if let Some(checkpoint) = &report.planning.input_checkpoint {
            assert!(display.contains(&format!(
                "checkpoint_version={}, source={:?}, root_footer_calls={}, \
                 sidecar_footer_calls={}, metadata_query_calls={}, checkpoint_duration_ns={}",
                checkpoint.version,
                checkpoint.source,
                checkpoint.root_footer_calls,
                checkpoint.sidecar_footer_calls,
                checkpoint.metadata_query_calls,
                checkpoint.duration_ns
            )));
        } else {
            assert!(!display.contains("checkpoint_version="));
        }
        assert!(display.ends_with(')'));
        assert!(display.contains("duration_ns=79"));
        assert!(display.contains(&format!("outcome={}", report.outcome)));
        assert!(!display.contains("private_schema_field"));
        assert!(!display.contains("private-sidecar"));
        assert!(!display.contains("MetricContext"));
        // WHEN: this thread synchronously emits through the Registry and per-layer filter.
        with_default(subscriber, || {
            emit_declarative_checkpoint_write_completed(&report);
        });
        // THEN: one event for this attempt retains its outcome and duration, or is filtered out.
        let events: Vec<_> = reporter
            .events()
            .into_iter()
            .filter(|event| event.context().operation_id == ctx.operation_id)
            .collect();
        if !accepted {
            assert!(events.is_empty());
            return;
        }
        let [event] = events.as_slice() else {
            panic!("expected one write report: {events:?}");
        };
        let MetricEvent::DeclarativeCheckpointWriteCompleted(actual) = event else {
            panic!("expected a checkpoint write report: {events:?}");
        };
        assert_eq!(format!("{actual:?}"), format!("{report:?}"));
        let mut event = events[0].clone().into_failure();
        event.set_duration_if_applicable(Duration::from_secs(5));
        assert_eq!(format!("{event:?}"), format!("{:?}", events[0]));
        assert_eq!(
            format!("{:?}", event.clone().into_failure()),
            format!("{event:?}")
        );
    }

    #[rstest::rstest]
    fn log_compaction_write_round_trip_preserves_fields_and_event_kind(
        #[values(
            LogCompactionWriteOutcome::Success,
            LogCompactionWriteOutcome::PlanningError,
            LogCompactionWriteOutcome::ExecutionError,
            LogCompactionWriteOutcome::AlreadyExists
        )]
        outcome: LogCompactionWriteOutcome,
        #[values(false, true)] selected: bool,
    ) {
        // GIVEN: a report with context, timings, output, and optionally selected commits.
        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        let ctx = MetricContext {
            table_id: Some("table-id".into()),
            table_path: Some("memory:///table/".into()),
            correlation_id: Some("request".into()),
            ..MetricContext::new(MetricId::new())
        };
        let report = LogCompactionWriteReport {
            outcome,
            duration_ns: 79,
            planning_duration_ns: 3,
            execution_duration_ns: 5,
            num_plan_nodes: 13,
            commit_start_version: selected.then_some(0),
            commit_end_version: selected.then_some(2),
            commit_total_size_bytes: 19,
            compaction_file_count: 1,
            size_in_bytes: 17,
            ..LogCompactionWriteReport::new(ctx.clone(), 0, 2)
        };

        // WHEN: the emit span is decoded and reported.
        emit_log_compaction_write_completed(&report);

        // THEN: the event kind and all fields survive, including the displayed context and range.
        let events = reporter.events();
        let [event] = events.as_slice() else {
            panic!("expected one compaction report: {events:?}");
        };
        let actual = match event {
            MetricEvent::LogCompactionWriteCompleted(actual)
                if outcome == LogCompactionWriteOutcome::Success =>
            {
                actual
            }
            MetricEvent::LogCompactionWriteFailed(actual)
                if outcome != LogCompactionWriteOutcome::Success =>
            {
                actual
            }
            _ => panic!("unexpected compaction report: {event:?}"),
        };
        assert_eq!(actual, &report);
        let display = event.to_string();
        assert!(display.contains(&ctx.operation_id.to_string()));
        assert!(display.contains("correlation_id=Some(\"request\")"));
        assert!(display.contains("table_id=Some(\"table-id\")"));
        assert!(display.contains("table_path=Some(\"memory:///table/\")"));
        assert!(display.contains(&format!(
            "commit_start_version={:?}",
            report.commit_start_version
        )));
        assert!(display.contains(&format!(
            "commit_end_version={:?}",
            report.commit_end_version
        )));
        assert_eq!(
            format!("{:?}", event.clone().into_failure()),
            format!("{event:?}")
        );
    }

    #[rstest::rstest]
    fn scan_plan_completion_respects_filter_and_reload(
        #[values(false, true)] accepted: bool,
        #[values(false, true)] reload_wrapped: bool,
        #[values(false, true)] with_checkpoint: bool,
        #[values(0, 64)] schema_depth: usize,
        #[values(
            StatsOptions::none(),
            StatsOptions::all_struct_with_extra_indexed(vec![column_name!("nested", "a.b")]),
            StatsOptions::struct_columns(vec![column_name!("nested", "a.b")]),
        )]
        stats: StatsOptions,
    ) {
        ensure_metrics_compatible_global_subscriber();
        let reporter = Arc::new(CapturingReporter::default());
        let reporting = ReportGeneratorLayer::new(reporter.clone());
        let reporting: Box<dyn Layer<Registry> + Send + Sync> = if reload_wrapped {
            Box::new(reload::Layer::new(reporting).0)
        } else {
            Box::new(reporting)
        };
        let level = if accepted {
            LevelFilter::INFO
        } else {
            LevelFilter::OFF
        };
        let subscriber = registry()
            .with(reporting.with_filter(level))
            .with(Identity::new().with_filter(LevelFilter::INFO));
        assert!(
            tracing::Dispatch::new(LookupOnlySubscriber(registry()))
                .downcast_ref::<Registry>()
                .is_none()
        );
        let stats = stats.with_variant_min_max_stats(true).with_collation_stats(
            "test.ASCII_CI.1",
            [crate::expressions::column_name!("nested")],
        );
        #[cfg(feature = "geo-type-in-dev")]
        let stats = stats.with_geometry_min_max_stats(true);
        let leaf_schema = (0..schema_depth).fold(schema_ref! {}, |schema, _| {
            Arc::new(
                crate::schema::StructType::try_new([crate::schema::StructField::nullable(
                    "nested",
                    schema.as_ref().clone(),
                )])
                .unwrap(),
            )
        });
        let report = ScanPlanReport {
            ctx: MetricContext {
                table_id: Some("table-test".into()),
                table_path: Some("s3://bucket/table%20path/".into()),
                correlation_id: with_checkpoint.then(|| Arc::from("")),
                ..MetricContext::new(MetricId::new())
            },
            outcome: ScanPlanOutcome::Plan,
            duration_ns: 17,
            num_plan_nodes: 3,
            checkpoint: with_checkpoint.then(|| CheckpointMetrics {
                version: 0,
                info: Some(Arc::new(CheckpointInfo {
                    checkpoint_type: SelectedCheckpointType::V2,
                    leaf_checkpoint_schema: leaf_schema,
                    sidecars: vec![FileMeta {
                        location: Url::parse("memory:///sidecar.parquet").unwrap(),
                        last_modified: 23,
                        size: 13,
                    }]
                    .into(),
                    size_in_bytes: 30,
                    last_checkpoint: Box::new(
                        serde_json::from_value(json!({
                            "version": 0, "size": 2,
                        }))
                        .unwrap(),
                    ),
                })),
                source: Some(CheckpointSource::Resolved),
                root_footer_calls: 2,
                sidecar_footer_calls: 3,
                metadata_query_calls: 4,
                duration_ns: 5,
            }),
            metadata_planning: MetadataPlanningReport {
                stats,
                partition_values: PartitionValuesOptions::with_struct()
                    .with_timestamp_timezone("UTC"),
                read_collations: true,
                has_filter: true,
                replay_base: Some(ReplayBase::Checkpoint),
                base_version: Some(0),
                commit_start_version: Some(1),
                commit_end_version: Some(2),
                commit_total_size_bytes: 11,
                compaction_file_count: 1,
                total_json_bytes: 19,
                total_parquet_bytes: 30,
            },
        };
        with_default(LookupOnlySubscriber(subscriber), || {
            emit_scan_plan_completed(&report)
        });
        let events = reporter.events();
        match (accepted, events.as_slice()) {
            (false, []) => {}
            (true, [MetricEvent::ScanPlanGenerationCompleted(actual)]) => {
                assert_eq!(events[0].context(), &report.ctx);
                assert_eq!(format!("{actual:?}"), format!("{report:?}"));
            }
            _ => panic!("unexpected scan-plan completions: {events:?}"),
        }
    }

    // LookupSpan support does not require exposing Registry through Subscriber::downcast_raw.
    struct LookupOnlySubscriber<S>(S);

    impl<S: Subscriber> Subscriber for LookupOnlySubscriber<S> {
        fn on_register_dispatch(&self, dispatch: &tracing::Dispatch) {
            self.0.on_register_dispatch(dispatch);
        }
        fn register_callsite(
            &self,
            metadata: &'static tracing::Metadata<'static>,
        ) -> tracing::subscriber::Interest {
            self.0.register_callsite(metadata)
        }
        fn max_level_hint(&self) -> Option<LevelFilter> {
            self.0.max_level_hint()
        }
        fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
            self.0.enabled(metadata)
        }
        fn new_span(&self, attrs: &Attributes<'_>) -> Id {
            self.0.new_span(attrs)
        }
        fn record(&self, span: &Id, values: &Record<'_>) {
            self.0.record(span, values);
        }
        fn record_follows_from(&self, span: &Id, follows: &Id) {
            self.0.record_follows_from(span, follows);
        }
        fn event(&self, event: &tracing::Event<'_>) {
            self.0.event(event);
        }
        fn enter(&self, span: &Id) {
            self.0.enter(span);
        }
        fn exit(&self, span: &Id) {
            self.0.exit(span);
        }
        fn clone_span(&self, id: &Id) -> Id {
            self.0.clone_span(id)
        }
        fn try_close(&self, id: Id) -> bool {
            self.0.try_close(id)
        }
    }

    impl<'a, S: Subscriber + LookupSpan<'a>> LookupSpan<'a> for LookupOnlySubscriber<S> {
        type Data = <S as LookupSpan<'a>>::Data;
        fn span_data(&'a self, id: &Id) -> Option<Self::Data> {
            self.0.span_data(id)
        }
        fn register_filter(&mut self) -> tracing_subscriber::filter::FilterId {
            self.0.register_filter()
        }
    }

    #[rstest::rstest]
    #[case::json(crate::metrics::emit_json_read_completed, false)]
    #[case::parquet(crate::metrics::emit_parquet_read_completed, false)]
    #[case::list(|id, n, b| crate::metrics::emit_storage_span(id, "list_completed", Duration::ZERO, n, b), false)]
    #[case::read(|id, n, b| crate::metrics::emit_storage_span(id, "read_completed", Duration::ZERO, n, b), false)]
    #[case::copy(|id, n, b| crate::metrics::emit_storage_span(id, "copy_completed", Duration::ZERO, n, b), false)]
    #[case::copy_with_context(|id, n, b| crate::metrics::emit_storage_span(id, "copy_completed", Duration::ZERO, n, b), true)]
    fn handler_events_and_logging_preserve_context(
        #[case] emit: fn(MetricId, u64, u64),
        #[case] with_context: bool,
        #[values(
            tracing::Level::ERROR,
            tracing::Level::WARN,
            tracing::Level::INFO,
            tracing::Level::DEBUG,
            tracing::Level::TRACE
        )]
        level: tracing::Level,
    ) {
        // GIVEN: a handler emits a completion carrying the ID created when its call began.
        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        let operation_id = MetricId::new();
        emit(operation_id, 2, 37);
        let mut events = reporter.events();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].context().operation_id, operation_id);
        if with_context {
            // Copy events omit context from Display, so only structured fields can expose it.
            let MetricEvent::StorageCopyCompleted(event) = &mut events[0] else {
                panic!("expected StorageCopyCompleted");
            };
            event.ctx.correlation_id = Some("copy-request".into());
            event.ctx.table_id = Some("copy-table-id".into());
            event.ctx.table_path = Some("memory:///copy-table/".into());
        }

        // WHEN: the reporter writes the metric at the configured level.
        let logs = capture_logs(|| LoggingMetricsReporter::new(level).report(events[0].clone()));

        // THEN: structured fields retain the operation ID and each optional context value.
        assert!(
            logs.contains(&format!("operation_id={operation_id}")),
            "{logs}"
        );
        for (field, expected) in [
            ("correlation_id", "copy-request"),
            ("table_id", "copy-table-id"),
            ("table_path", "memory:///copy-table/"),
        ] {
            if with_context {
                assert!(logs.contains(&format!("{field}=\"{expected}\"")), "{logs}");
            } else {
                assert!(!logs.contains(&format!("{field}=")), "{logs}");
            }
        }
    }

    #[rstest::rstest]
    #[case::missing(None, LastCheckpointReadOutcome::Unknown)]
    #[case::empty(Some(""), LastCheckpointReadOutcome::Unknown)]
    #[case::invalid(Some("not_an_outcome"), LastCheckpointReadOutcome::Unknown)]
    #[case::success(Some("success"), LastCheckpointReadOutcome::Success)]
    #[case::not_found(Some("not_found"), LastCheckpointReadOutcome::NotFound)]
    #[case::invalid_hint(Some("invalid"), LastCheckpointReadOutcome::Invalid)]
    #[case::error(Some("error"), LastCheckpointReadOutcome::Error)]
    #[case::unknown(Some("unknown"), LastCheckpointReadOutcome::Unknown)]
    fn last_checkpoint_read_decodes_outcome_and_records_duration(
        #[case] value: Option<&str>,
        #[case] expected: LastCheckpointReadOutcome,
        #[values(false, true)] error_event: bool,
    ) {
        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        {
            let span = info_span!("last_checkpoint.read", report = Empty, outcome = Empty);
            let _entered = span.enter();
            if let Some(value) = value {
                span.record("outcome", value);
            }
            info!(
                outcome = "invalid",
                "log fields must not overwrite metric fields"
            );
            if error_event {
                info!(error = %"injected error");
            }
        }
        let events = reporter.events();
        let [MetricEvent::LastCheckpointReadCompleted(event)] = events.as_slice() else {
            panic!("expected one last checkpoint metric: {events:?}");
        };
        let expected = if error_event && expected == LastCheckpointReadOutcome::Unknown {
            LastCheckpointReadOutcome::Error
        } else {
            expected
        };
        assert_eq!(event.outcome, expected);
        assert!(event.duration > Duration::ZERO);
    }

    #[test]
    fn last_checkpoint_invalid_outcome_warns_after_releasing_extension_lock() {
        let logs = capture_logs(|| {
            let span = info_span!("last_checkpoint.read", report = Empty, outcome = Empty);
            let _entered = span.enter();
            span.record("outcome", "not_an_outcome");
        });
        assert!(logs.contains("Invalid field 'outcome' recorded on last_checkpoint.read span"));
    }

    #[rstest::rstest]
    fn publish_records_phase_results_and_context(
        #[values(false, true)] failed: bool,
        #[values(0, 17, u64::MAX)] nanoseconds: u64,
    ) {
        // GIVEN: a publish span with completed committer work and no reference update.
        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        let operation_id = Uuid::new_v4();
        {
            let span = info_span!("snap.publish", report = Empty,
                operation_id = %operation_id, correlation_id = "request",
                is_catalog_managed = true, table_id = "table", table_path = "memory:///table/",
                num_commits_submitted = 2u64, num_metadata_lookups = 0u64,
                committer_duration_ns = nanoseconds, committer_outcome = "success", outcome = Empty);
            let _entered = span.enter();

            // WHEN: record the final result, then close the span.
            span.record("outcome", "success");
            if failed {
                info!(error = %"injected error");
            }
        }

        // THEN: failure conversion preserves precise phase timings, counts, and context.
        let events = reporter.events();
        let [MetricEvent::PublishCompleted(report)] = events.as_slice() else {
            panic!("expected one publish event: {events:?}");
        };
        assert_eq!(report.ctx.operation_id.as_bytes(), *operation_id.as_bytes());
        assert_eq!(report.ctx.correlation_id.as_deref(), Some("request"));
        assert_eq!(report.ctx.table_id.as_deref(), Some("table"));
        assert_eq!(report.ctx.table_path.as_deref(), Some("memory:///table/"));
        assert_eq!(report.table_type, crate::metrics::TableType::CatalogManaged);
        assert_eq!(
            report.outcome,
            if failed {
                PublishOutcome::Fail
            } else {
                PublishOutcome::Success
            }
        );
        assert_eq!(report.num_commits_submitted, 2);
        assert_eq!(report.num_metadata_lookups, 0);
        let committer = report.committer_phase_metrics.unwrap();
        assert_eq!(committer.duration, Duration::from_nanos(nanoseconds));
        assert_eq!(committer.outcome, PublishPhaseOutcome::Success);
        assert_eq!(report.snapshot_reference_update_phase_metrics, None);
    }

    #[test]
    fn publish_runtime_fields_retain_completed_work_on_failure() {
        // GIVEN: a publish span whose work is recorded as each phase completes.
        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        {
            let span = info_span!(
                "snap.publish",
                report = Empty,
                outcome = Empty,
                num_commits_submitted = Empty,
                num_metadata_lookups = Empty,
                committer_duration_ns = Empty,
                committer_outcome = Empty,
                snapshot_reference_update_duration_ns = Empty,
                snapshot_reference_update_outcome = Empty
            );
            let _entered = span.enter();

            // WHEN: publication succeeds and the second metadata lookup fails.
            span.record("num_commits_submitted", 2u64);
            span.record("committer_outcome", "success");
            span.record("committer_duration_ns", 17u64);
            span.record("num_metadata_lookups", 2u64);
            span.record("snapshot_reference_update_duration_ns", 23u64);
            span.record("snapshot_reference_update_outcome", "fail");
            info!(error = %"missing file");
        }

        // THEN: both phases retain independent results and exact nanoseconds.
        let events = reporter.events();
        let [MetricEvent::PublishCompleted(report)] = events.as_slice() else {
            panic!("expected one publish event: {events:?}");
        };
        assert_eq!(report.outcome, PublishOutcome::Fail);
        assert_eq!(report.num_commits_submitted, 2);
        assert_eq!(report.num_metadata_lookups, 2);
        assert_eq!(
            report.committer_phase_metrics.unwrap().duration,
            Duration::from_nanos(17)
        );
        assert_eq!(
            report.committer_phase_metrics.unwrap().outcome,
            PublishPhaseOutcome::Success
        );
        let update = report.snapshot_reference_update_phase_metrics.unwrap();
        assert_eq!(update.duration, Duration::from_nanos(23));
        assert_eq!(update.outcome, PublishPhaseOutcome::Fail);
    }

    #[test]
    fn publish_invalid_outcomes_warn_after_releasing_extension_lock() {
        let logs = capture_logs(|| {
            let span = info_span!(
                "snap.publish",
                report = Empty,
                outcome = Empty,
                committer_outcome = Empty,
                snapshot_reference_update_outcome = Empty
            );
            let _entered = span.enter();
            span.record("outcome", "invalid");
            span.record("committer_outcome", "invalid");
            span.record("snapshot_reference_update_outcome", "invalid");
        });
        for field in [
            "outcome",
            "committer_outcome",
            "snapshot_reference_update_outcome",
        ] {
            assert!(logs.contains(&format!(
                "Invalid field '{field}' recorded on snap.publish span"
            )));
        }
    }

    #[test]
    fn log_event_field_inside_reporting_span_does_not_warn() {
        // info_span! requires a string-literal name; assert it still matches the span const.
        assert_eq!(SNAPSHOT_COMPLETED_SPAN, "snap.build");
        let logs = capture_logs(|| {
            let span = info_span!(
                "snap.build",
                report = Empty,
                operation_id = %Uuid::new_v4(),
            );
            let _enter = span.enter();
            info!(log_tail_len = 5u64, "building snapshot");
        });
        assert!(
            !logs.contains("Invalid field"),
            "a log line's fields must not be judged as metric writes; got: {logs}"
        );
    }

    #[test]
    fn recorded_unknown_field_still_warns() {
        assert_eq!(SNAPSHOT_COMPLETED_SPAN, "snap.build");
        let logs = capture_logs(|| {
            let span = info_span!(
                "snap.build",
                report = Empty,
                operation_id = %Uuid::new_v4(),
                bogus = Empty,
            );
            span.record("bogus", 7u64);
        });
        assert!(
            logs.contains("Invalid field 'bogus' recorded on snap.build span"),
            "an unrecognized .record() field is a declared-field typo and must still warn; got: {logs}"
        );
    }

    #[rstest::rstest]
    fn checkpoint_recorded_duration_survives_span_close_and_errors(
        #[values(0u64, 17)] duration_ns: u64,
        #[values(false, true)] fail: bool,
    ) {
        let operation_id = MetricId::new();
        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        {
            let span = info_span!(
                "snap.checkpoint",
                report = Empty,
                operation_id = %operation_id,
                version = 42u64,
                outcome = Empty,
                mode = Empty,
                duration_ns = Empty,
                bytes_written = Empty,
                size_in_bytes = Empty,
                num_add_files = Empty,
                num_remove_files = Empty,
                num_actions = Empty,
                num_sidecars = Empty,
                log_tail_input_duration_ns = Empty,
                checkpoint_input_duration_ns = Empty,
                reconciliation_duration_ns = Empty,
                stats_transform_duration_ns = Empty,
                output_preparation_duration_ns = Empty,
                num_actions_from_log_tail = Empty,
                num_actions_from_checkpoint = Empty,
                parquet_write_duration_ns = Empty,
                verification_duration_ns = Empty,
                num_sidecars_written = Empty,
            );
            let _entered = span.enter();
            span.record("mode", "v2_with_sidecars");
            span.record("duration_ns", duration_ns);
            span.record("size_in_bytes", 50u64);
            span.record("num_add_files", 1u64);
            span.record("num_remove_files", 0u64);
            span.record("num_actions", 5u64);
            span.record("num_sidecars", 1u64);
            for (name, value) in [
                ("log_tail_input_duration_ns", 1u64),
                ("reconciliation_duration_ns", 2),
                ("stats_transform_duration_ns", 3),
                ("output_preparation_duration_ns", 4),
                ("num_actions_from_log_tail", 5),
                ("num_actions_from_checkpoint", 6),
                ("checkpoint_input_duration_ns", 7),
                ("parquet_write_duration_ns", 8),
                ("verification_duration_ns", 9),
                ("bytes_written", 10),
                ("num_sidecars_written", 11),
            ] {
                span.record(name, value);
            }
            if fail {
                info!(error = %"injected error");
            }
        }
        let events = reporter.events();
        assert_eq!(events.len(), 1);
        let (mode, duration, id, version, processing, output) = match (&events[0], fail) {
            (MetricEvent::CheckpointWriteFailure(event), true) => (
                event.mode,
                event.duration,
                event.ctx.operation_id,
                event.version,
                event.processing_stats,
                event.output_stats,
            ),
            (MetricEvent::CheckpointWriteSuccess(event), false) => {
                assert_eq!(
                    event.outcome,
                    CheckpointWriteOutcome::Written {
                        stats: CheckpointWriteStats {
                            size_in_bytes: 50,
                            num_add_files: 1,
                            num_remove_files: 0,
                            num_actions: 5,
                            num_sidecars: 1,
                        }
                    }
                );
                (
                    event.mode,
                    event.duration,
                    event.ctx.operation_id,
                    event.version,
                    event.processing_stats,
                    event.output_stats,
                )
            }
            (event, _) => panic!("unexpected checkpoint metric: {event:?}"),
        };
        assert_eq!(duration, Duration::from_nanos(duration_ns));
        assert_eq!(mode, CheckpointWriteMode::V2WithSidecars);
        assert_eq!(id, operation_id);
        assert_eq!(version, 42);
        assert_eq!(
            processing,
            CheckpointProcessingStats {
                log_tail_input_duration: Duration::from_nanos(1),
                checkpoint_input_duration: Duration::from_nanos(7),
                reconciliation_duration: Duration::from_nanos(2),
                stats_transform_duration: Duration::from_nanos(3),
                output_preparation_duration: Duration::from_nanos(4),
                num_actions_from_log_tail: 5,
                num_actions_from_checkpoint: 6,
            }
        );
        assert_eq!(
            output,
            CheckpointOutputStats {
                parquet_write_duration: Duration::from_nanos(8),
                verification_duration: Duration::from_nanos(9),
                bytes_written: 10,
                num_sidecars_written: 11,
            }
        );
    }

    #[test]
    fn checkpoint_invalid_enum_fields_warn_without_reentering_the_extension_lock() {
        let logs = capture_logs(|| {
            let span = info_span!(
                "snap.checkpoint",
                report = Empty,
                outcome = Empty,
                mode = Empty
            );
            span.record("outcome", "invalid");
            span.record("mode", "invalid");
        });
        assert!(logs.contains("Invalid field 'outcome' recorded on snap.checkpoint span"));
        assert!(logs.contains("Invalid field 'mode' recorded on snap.checkpoint span"));
    }

    // A log line whose field name collides with a real metric field must NOT overwrite the value a
    // genuine `span.record` wrote -- the core guarantee of narrowing on_event to
    // FailureFlipVisitor. capture_logs discards the reporter, so this test installs a
    // CapturingReporter to inspect the reported event.
    #[test]
    fn log_event_reusing_a_metric_field_name_does_not_overwrite_recorded_metric() {
        assert_eq!(SNAPSHOT_COMPLETED_SPAN, "snap.build");
        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        {
            let span = info_span!(
                "snap.build",
                report = Empty,
                operation_id = %Uuid::new_v4(),
                version = Empty,
            );
            let _enter = span.enter();
            span.record("version", 7u64); // real metric write via the on_record channel
            info!(version = 999u64, "noise"); // log line reusing the metric field name (on_event)
        } // span close -> report
        let events = reporter.events();
        let Some(MetricEvent::SnapshotBuildSuccess(success)) = events
            .iter()
            .find(|e| matches!(e, MetricEvent::SnapshotBuildSuccess(_)))
        else {
            panic!("expected a snapshot build success event; got: {events:?}");
        };
        assert_eq!(
            success.version, 7,
            "an on_event log field must not overwrite a span.record metric"
        );
    }

    #[instrument(
        name = SNAPSHOT_COMPLETED_SPAN,
        skip_all,
        fields(report, operation_id = %Uuid::new_v4()),
        err
    )]
    fn failing_build(delay: Duration) -> Result<(), Error> {
        std::thread::sleep(delay);
        Err(Error::other("boom"))
    }

    #[test]
    fn instrument_err_event_reports_elapsed_failure_duration() {
        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        let delay = Duration::from_millis(1);
        let _ = failing_build(delay);
        let events = reporter.events();
        assert!(
            matches!(events.as_slice(), [MetricEvent::SnapshotBuildFailure(event)] if event.duration >= delay),
            "expected one snapshot build failure with duration >= {delay:?}; got: {events:?}"
        );
    }

    #[rstest::rstest]
    fn failure_emitters_preserve_operation_duration(#[values(0u64, 73)] duration_ns: u64) {
        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        let context = SnapshotLoadMetricContext::for_test();
        let duration = Duration::from_nanos(duration_ns);

        emit_log_segment_load_failure(&context, duration);
        emit_protocol_metadata_load_failure(&context, duration);

        let events = reporter.events();
        let [
            MetricEvent::LogSegmentLoadFailure(segment),
            MetricEvent::ProtocolMetadataLoadFailure(pm),
        ] = events.as_slice()
        else {
            panic!("expected log-segment and protocol/metadata failures; got: {events:?}");
        };
        assert_eq!(segment.duration, duration);
        assert_eq!(pm.duration, duration);
    }

    #[instrument(name = SNAPSHOT_COMPLETED_SPAN, fields(report, operation_id = %Uuid::new_v4()), ret)]
    fn succeeding_build() -> Result<(), Error> {
        Ok(())
    }

    #[test]
    fn instrument_ret_event_does_not_flip_to_failure() {
        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        let _ = succeeding_build();
        let events = reporter.events();
        assert!(
            events
                .iter()
                .any(|e| matches!(e, MetricEvent::SnapshotBuildSuccess(_))),
            "#[instrument(ret)]'s `return` field must NOT flip success to failure; got: {events:?}"
        );
        assert!(
            !events
                .iter()
                .any(|e| matches!(e, MetricEvent::SnapshotBuildFailure(_))),
            "a successful #[instrument(ret)] must not emit a failure event; got: {events:?}"
        );
    }
}
