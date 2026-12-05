//! Completion metrics for the declarative checkpoint writer.

use std::fmt;

use strum::{AsRefStr, Display as StrumDisplay, EnumString, IntoStaticStr};
use tracing::field::{Field, Visit};
use tracing::span::Attributes;
use tracing::warn;
#[cfg(any(feature = "declarative-plans", test))]
use tracing::{field::Empty, info_span};

#[cfg(any(feature = "declarative-plans", test))]
use super::checkpoint::checkpoint_info_json;
use super::checkpoint::{record_checkpoint_text, record_checkpoint_u64};
use super::{CheckpointMetrics, MetricContext, MetricId};
use crate::Version;
use crate::checkpoint::SelectedCheckpointType;

/// Terminal result of a declarative checkpoint attempt, identifying the failed stage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, AsRefStr, StrumDisplay, EnumString, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub enum CheckpointWriteReportOutcome {
    /// Checkpoint validation succeeded and the hint was published or deliberately skipped.
    Success,
    /// Acquiring an executor or building the checkpoint plan failed.
    PlanningError,
    /// Executing the plan or decoding its complete result failed.
    ExecutionError,
    /// The returned checkpoint counts or descriptor failed validation.
    ValidationError,
    /// Constructing, serializing, or publishing the hint failed.
    HintError,
}

/// What the declarative writer did with the last-checkpoint hint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, AsRefStr, StrumDisplay, EnumString, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub enum CheckpointHintWriteOutcome {
    /// Checkpoint preparation, execution, or validation failed before hint handling.
    NotAttempted,
    /// The atomic hint write and its result conversion succeeded.
    Written,
    /// The snapshot records a newer checkpoint, so its hint was preserved.
    SkippedNewer,
    /// Hint construction, serialization, publication, or result conversion failed.
    Error,
}

/// One declarative checkpoint attempt, including partial state on error.
///
/// Emitted once by `CheckpointWriter::write_declarative_checkpoint` as
/// [`super::MetricEvent::DeclarativeCheckpointWriteCompleted`] on success or
/// [`super::MetricEvent::DeclarativeCheckpointWriteFailed`] on error. Selected input sizes
/// describe the plan, not measured reads. Execution errors expose no partial output counts.
#[derive(Debug, Clone)]
pub struct CheckpointWriteReport {
    /// Identity of this attempt and its known table; no caller correlation is inferred.
    pub ctx: MetricContext,
    /// Snapshot version being checkpointed.
    pub version: Version,
    /// Requested checkpoint specification, retained when the attempt fails.
    pub checkpoint_type: SelectedCheckpointType,
    /// Final API result, with the first failed stage on error.
    pub outcome: CheckpointWriteReportOutcome,
    /// Wall time from API entry through hint handling or an earlier error, excluding reporting.
    pub duration_ns: u64,
    /// Plan construction, including checkpoint discovery; absent before planning is attempted.
    pub planning_duration_ns: Option<u64>,
    /// Execution and typed result collection; absent before execution is attempted.
    pub execution_duration_ns: Option<u64>,
    /// Returned-count and descriptor validation, without additional storage reads.
    pub validation_duration_ns: Option<u64>,
    /// Nodes in the complete write plan, or zero if no plan was produced.
    pub num_plan_nodes: u64,
    /// Input-checkpoint discovery, including partial state on failure. Its time is within
    /// planning.
    pub checkpoint: Option<CheckpointMetrics>,
    /// Selected JSON input bytes; absent before metadata replay is planned.
    pub total_json_bytes: Option<u64>,
    /// Selected Parquet input bytes; absent before metadata replay is planned.
    pub total_parquet_bytes: Option<u64>,
    /// First selected commit version, absent when no commits are selected.
    pub commit_start_version: Option<Version>,
    /// Last selected commit version, absent when no commits are selected.
    pub commit_end_version: Option<Version>,
    /// Selected commit bytes; absent before metadata replay is planned.
    pub commit_total_size_bytes: Option<u64>,
    /// Validated action rows, including protocol and metadata; absent before validation.
    pub num_actions: Option<u64>,
    /// Validated active Add actions; absent before validation.
    pub num_add_files: Option<u64>,
    /// Validated checkpoint file size; retained with counts on hint failure or skip.
    pub size_in_bytes: Option<u64>,
    /// Hint handling outcome, independent of validated checkpoint output.
    pub hint_outcome: CheckpointHintWriteOutcome,
    /// Hint handling through skip, error, or publication, including construction and
    /// serialization.
    pub hint_duration_ns: Option<u64>,
    /// Prepared JSON payload length, not confirmed bytes written. Absent before serialization
    /// succeeds, including when hint publication is skipped.
    pub hint_serialized_size_bytes: Option<u64>,
}

impl CheckpointWriteReport {
    pub(crate) const SPAN_NAME: &str = "checkpoint.declarative_write_completed";

    pub(crate) fn new(
        ctx: MetricContext,
        version: Version,
        checkpoint_type: SelectedCheckpointType,
    ) -> Self {
        Self {
            ctx,
            version,
            checkpoint_type,
            outcome: CheckpointWriteReportOutcome::PlanningError,
            duration_ns: 0,
            planning_duration_ns: None,
            execution_duration_ns: None,
            validation_duration_ns: None,
            num_plan_nodes: 0,
            checkpoint: None,
            total_json_bytes: None,
            total_parquet_bytes: None,
            commit_start_version: None,
            commit_end_version: None,
            commit_total_size_bytes: None,
            num_actions: None,
            num_add_files: None,
            size_in_bytes: None,
            hint_outcome: CheckpointHintWriteOutcome::NotAttempted,
            hint_duration_ns: None,
            hint_serialized_size_bytes: None,
        }
    }

    pub(crate) fn from_attrs(attrs: &Attributes<'_>) -> Self {
        let mut report = Self::new(
            MetricContext::new(MetricId::from_attrs(attrs)),
            0,
            SelectedCheckpointType::V1,
        );
        attrs.record(&mut report);
        report
    }
}

#[cfg(any(feature = "declarative-plans", test))]
pub(crate) fn emit_checkpoint_write_completed(report: &CheckpointWriteReport) {
    let checkpoint = report.checkpoint.as_ref();
    let _span = info_span!(
        CheckpointWriteReport::SPAN_NAME,
        report = Empty,
        operation_id = %report.ctx.operation_id,
        table_id = report.ctx.table_id.as_deref(),
        table_path = report.ctx.table_path.as_deref(),
        correlation_id = report.ctx.correlation_id.as_deref(),
        version = report.version,
        checkpoint_type = match report.checkpoint_type {
            SelectedCheckpointType::V1 => "v1",
            SelectedCheckpointType::V2 => "v2",
        },
        outcome = report.outcome.as_ref(),
        duration_ns = report.duration_ns,
        planning_duration_ns = report.planning_duration_ns,
        execution_duration_ns = report.execution_duration_ns,
        validation_duration_ns = report.validation_duration_ns,
        num_plan_nodes = report.num_plan_nodes,
        total_json_bytes = report.total_json_bytes,
        total_parquet_bytes = report.total_parquet_bytes,
        commit_start_version = report.commit_start_version,
        commit_end_version = report.commit_end_version,
        commit_total_size_bytes = report.commit_total_size_bytes,
        checkpoint_version = checkpoint.map(|m| m.version),
        checkpoint_source = checkpoint.and_then(|m| m.source).map(<&'static str>::from),
        root_footer_calls = checkpoint.map(|m| m.root_footer_calls),
        sidecar_footer_calls = checkpoint.map(|m| m.sidecar_footer_calls),
        metadata_query_calls = checkpoint.map(|m| m.metadata_query_calls),
        checkpoint_duration_ns = checkpoint.map(|m| m.duration_ns),
        checkpoint_info = checkpoint.and_then(|m| m.info.as_deref()).and_then(checkpoint_info_json).as_deref(),
        num_actions = report.num_actions,
        num_add_files = report.num_add_files,
        size_in_bytes = report.size_in_bytes,
        hint_outcome = report.hint_outcome.as_ref(),
        hint_duration_ns = report.hint_duration_ns,
        hint_serialized_size_bytes = report.hint_serialized_size_bytes,
    )
    .entered();
    if report.outcome != CheckpointWriteReportOutcome::Success {
        tracing::info!(error = tracing::field::debug(report.outcome));
    }
}

impl Visit for CheckpointWriteReport {
    fn record_u64(&mut self, field: &Field, value: u64) {
        match field.name() {
            "version" => self.version = value,
            "duration_ns" => self.duration_ns = value,
            "planning_duration_ns" => self.planning_duration_ns = Some(value),
            "execution_duration_ns" => self.execution_duration_ns = Some(value),
            "validation_duration_ns" => self.validation_duration_ns = Some(value),
            "hint_duration_ns" => self.hint_duration_ns = Some(value),
            "hint_serialized_size_bytes" => self.hint_serialized_size_bytes = Some(value),
            "num_plan_nodes" => self.num_plan_nodes = value,
            "total_json_bytes" => self.total_json_bytes = Some(value),
            "total_parquet_bytes" => self.total_parquet_bytes = Some(value),
            "commit_start_version" => self.commit_start_version = Some(value),
            "commit_end_version" => self.commit_end_version = Some(value),
            "commit_total_size_bytes" => self.commit_total_size_bytes = Some(value),
            "num_actions" => self.num_actions = Some(value),
            "num_add_files" => self.num_add_files = Some(value),
            "size_in_bytes" => self.size_in_bytes = Some(value),
            _ => {
                record_checkpoint_u64(&mut self.checkpoint, field, value);
            }
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        if self.record_text(field.name(), value).is_err() {
            warn!(
                field = field.name(),
                "Invalid checkpoint-write metric field"
            );
        }
    }

    fn record_debug(&mut self, _: &Field, _: &dyn fmt::Debug) {}
}

impl CheckpointWriteReport {
    fn record_text(&mut self, name: &str, value: &str) -> Result<(), ()> {
        match name {
            "table_id" => self.ctx.table_id = Some(value.into()),
            "table_path" => self.ctx.table_path = Some(value.into()),
            "correlation_id" => self.ctx.correlation_id = Some(value.into()),
            "outcome" => self.outcome = value.parse().map_err(|_| ())?,
            "checkpoint_type" => {
                self.checkpoint_type = match value {
                    "v1" => SelectedCheckpointType::V1,
                    "v2" => SelectedCheckpointType::V2,
                    _ => return Err(()),
                };
            }
            "hint_outcome" => self.hint_outcome = value.parse().map_err(|_| ())?,
            _ => {
                record_checkpoint_text(&mut self.checkpoint, name, value)?;
            }
        }
        Ok(())
    }
}

impl fmt::Display for CheckpointWriteReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "CheckpointWriteReport(version={}, checkpoint_type={:?}, outcome={}, duration_ns={}, \
             planning_duration_ns={:?}, execution_duration_ns={:?}, validation_duration_ns={:?}, \
             num_plan_nodes={}, total_json_bytes={:?}, total_parquet_bytes={:?}, \
             num_actions={:?}, num_add_files={:?}, size_in_bytes={:?}, \
             hint_outcome={}, hint_duration_ns={:?}, hint_serialized_size_bytes={:?})",
            self.version,
            self.checkpoint_type,
            self.outcome,
            self.duration_ns,
            self.planning_duration_ns,
            self.execution_duration_ns,
            self.validation_duration_ns,
            self.num_plan_nodes,
            self.total_json_bytes,
            self.total_parquet_bytes,
            self.num_actions,
            self.num_add_files,
            self.size_in_bytes,
            self.hint_outcome,
            self.hint_duration_ns,
            self.hint_serialized_size_bytes,
        )
    }
}
