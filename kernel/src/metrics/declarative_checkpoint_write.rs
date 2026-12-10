//! Completion metrics for the declarative checkpoint writer.

use std::fmt;
use std::sync::Arc;

use strum::{AsRefStr, Display as StrumDisplay, EnumString, IntoStaticStr};
use tracing::field::{Field, Visit};
use tracing::span::Attributes;
use tracing::warn;
#[cfg(any(feature = "declarative-plans", test))]
use tracing::{field::Empty, info_span};

use super::scan_plan::checkpoint_info_from_json;
#[cfg(any(feature = "declarative-plans", test))]
use super::scan_plan::checkpoint_info_json;
use super::{CheckpointMetrics, MetricContext, MetricId};
use crate::Version;
use crate::checkpoint::SelectedCheckpointType;

/// Terminal result of a declarative checkpoint attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, AsRefStr, StrumDisplay, EnumString, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub enum DeclarativeCheckpointWriteOutcome {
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
    /// The checkpoint file already exists.
    FileAlreadyExists,
}

/// What the declarative writer did with the last-checkpoint hint.
#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, AsRefStr, StrumDisplay, EnumString, IntoStaticStr,
)]
#[strum(serialize_all = "snake_case")]
pub enum DeclarativeCheckpointHintWriteOutcome {
    /// Checkpoint preparation, execution, or validation failed before hint handling.
    #[default]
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
/// [`super::MetricEvent::DeclarativeCheckpointWriteSuccess`] on success or
/// [`super::MetricEvent::DeclarativeCheckpointWriteFailure`] on error. Selected input sizes
/// describe the plan, not measured reads. Numeric measurements default to zero, which can also be
/// an observed value. Use `outcome` and `hint.outcome` to interpret them. Output counts and bytes
/// are valid after successful validation (on success or hint failure).
#[derive(Debug, Clone)]
pub struct DeclarativeCheckpointWriteReport {
    /// Identity of this attempt and its known table; no caller correlation is inferred.
    pub ctx: MetricContext,
    /// Snapshot version being checkpointed.
    pub version: Version,
    /// Requested checkpoint specification, retained when the attempt fails.
    pub checkpoint_type: SelectedCheckpointType,
    /// Final API result, identifying an existing checkpoint file or the first failed stage.
    pub outcome: DeclarativeCheckpointWriteOutcome,
    /// Wall time from API entry through hint handling or an earlier error, excluding reporting.
    pub duration_ns: u64,
    /// Plan construction and selected replay inputs.
    pub planning: CheckpointPlanningMetrics,
    /// Execution and validated checkpoint output.
    pub write: CheckpointWriteMetrics,
    /// Last-checkpoint hint handling, independent of validated output.
    pub hint: CheckpointHintWriteMetrics,
}

/// Plan construction and the replay inputs selected for a declarative checkpoint.
///
/// Input sizes describe planned replay files, not measured reads. They exclude `_last_checkpoint`
/// hint reads and writes. Numeric measurements default to zero, which may be an observed value.
#[derive(Debug, Clone, Default)]
pub struct CheckpointPlanningMetrics {
    /// Plan construction time, including input-checkpoint discovery.
    pub duration_ns: u64,
    /// Nodes in the complete write plan, or zero if no plan was produced.
    pub num_plan_nodes: u64,
    /// Input-checkpoint discovery, including partial state on failure. Its time is within
    /// planning.
    pub input_checkpoint: Option<CheckpointMetrics>,
    /// Selected JSON input bytes.
    pub total_json_bytes: u64,
    /// Selected Parquet input bytes.
    pub total_parquet_bytes: u64,
    /// First selected commit version, absent when no commits are selected.
    pub commit_start_version: Option<Version>,
    /// Last selected commit version, absent when no commits are selected.
    pub commit_end_version: Option<Version>,
}

/// Execution time and validated output of a declarative checkpoint write.
///
/// Counts and size are valid after successful validation and survive hint errors or skips.
/// Numeric measurements default to zero; use the report's outcome to interpret them.
#[derive(Debug, Clone, Default)]
pub struct CheckpointWriteMetrics {
    /// Execution and typed result collection time.
    pub duration_ns: u64,
    /// Validated action rows, including protocol and metadata.
    pub num_actions: u64,
    /// Validated active Add actions.
    pub num_add_files: u64,
    /// Validated checkpoint file size in bytes.
    pub size_in_bytes: u64,
}

/// Hint handling for a declarative checkpoint attempt.
///
/// Defaults to [`DeclarativeCheckpointHintWriteOutcome::NotAttempted`] with zero measurements.
#[derive(Debug, Clone, Default)]
pub struct CheckpointHintWriteMetrics {
    /// Hint handling outcome, independent of validated checkpoint output.
    pub outcome: DeclarativeCheckpointHintWriteOutcome,
    /// Hint handling time through skip, error, or publication, including construction and
    /// serialization.
    pub duration_ns: u64,
    /// Prepared JSON payload length, not confirmed bytes written. Zero before serialization
    /// succeeds, including when hint publication is skipped.
    pub serialized_size_bytes: u64,
}

impl DeclarativeCheckpointWriteReport {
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
            outcome: DeclarativeCheckpointWriteOutcome::PlanningError,
            duration_ns: 0,
            planning: CheckpointPlanningMetrics::default(),
            write: CheckpointWriteMetrics::default(),
            hint: CheckpointHintWriteMetrics::default(),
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
pub(crate) fn emit_declarative_checkpoint_write_completed(
    report: &DeclarativeCheckpointWriteReport,
) {
    let checkpoint = report.planning.input_checkpoint.as_ref();
    let _span = info_span!(
        DeclarativeCheckpointWriteReport::SPAN_NAME,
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
        planning_duration_ns = report.planning.duration_ns,
        execution_duration_ns = report.write.duration_ns,
        num_plan_nodes = report.planning.num_plan_nodes,
        total_json_bytes = report.planning.total_json_bytes,
        total_parquet_bytes = report.planning.total_parquet_bytes,
        commit_start_version = report.planning.commit_start_version,
        commit_end_version = report.planning.commit_end_version,
        checkpoint_version = checkpoint.map(|m| m.version),
        checkpoint_source = checkpoint.and_then(|m| m.source).map(<&'static str>::from),
        root_footer_calls = checkpoint.map(|m| m.root_footer_calls),
        sidecar_footer_calls = checkpoint.map(|m| m.sidecar_footer_calls),
        metadata_query_calls = checkpoint.map(|m| m.metadata_query_calls),
        checkpoint_duration_ns = checkpoint.map(|m| m.duration_ns),
        checkpoint_info = checkpoint.and_then(|m| m.info.as_deref()).and_then(checkpoint_info_json).as_deref(),
        num_actions = report.write.num_actions,
        num_add_files = report.write.num_add_files,
        size_in_bytes = report.write.size_in_bytes,
        hint_outcome = report.hint.outcome.as_ref(),
        hint_duration_ns = report.hint.duration_ns,
        hint_serialized_size_bytes = report.hint.serialized_size_bytes,
    )
    .entered();
    if report.outcome != DeclarativeCheckpointWriteOutcome::Success {
        tracing::info!(error = tracing::field::debug(report.outcome));
    }
}

impl Visit for DeclarativeCheckpointWriteReport {
    fn record_u64(&mut self, field: &Field, value: u64) {
        match field.name() {
            "version" => self.version = value,
            "duration_ns" => self.duration_ns = value,
            "planning_duration_ns" => self.planning.duration_ns = value,
            "execution_duration_ns" => self.write.duration_ns = value,
            "hint_duration_ns" => self.hint.duration_ns = value,
            "hint_serialized_size_bytes" => self.hint.serialized_size_bytes = value,
            "num_plan_nodes" => self.planning.num_plan_nodes = value,
            "total_json_bytes" => self.planning.total_json_bytes = value,
            "total_parquet_bytes" => self.planning.total_parquet_bytes = value,
            "commit_start_version" => self.planning.commit_start_version = Some(value),
            "commit_end_version" => self.planning.commit_end_version = Some(value),
            "num_actions" => self.write.num_actions = value,
            "num_add_files" => self.write.num_add_files = value,
            "size_in_bytes" => self.write.size_in_bytes = value,
            "checkpoint_version" => {
                self.planning
                    .input_checkpoint
                    .get_or_insert_default()
                    .version = value
            }
            "root_footer_calls" => {
                self.planning
                    .input_checkpoint
                    .get_or_insert_default()
                    .root_footer_calls = value
            }
            "sidecar_footer_calls" => {
                self.planning
                    .input_checkpoint
                    .get_or_insert_default()
                    .sidecar_footer_calls = value
            }
            "metadata_query_calls" => {
                self.planning
                    .input_checkpoint
                    .get_or_insert_default()
                    .metadata_query_calls = value
            }
            "checkpoint_duration_ns" => {
                self.planning
                    .input_checkpoint
                    .get_or_insert_default()
                    .duration_ns = value
            }
            _ => {}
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

impl DeclarativeCheckpointWriteReport {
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
            "hint_outcome" => self.hint.outcome = value.parse().map_err(|_| ())?,
            "checkpoint_source" => {
                self.planning
                    .input_checkpoint
                    .get_or_insert_default()
                    .source = Some(value.parse().map_err(|_| ())?)
            }
            "checkpoint_info" => {
                self.planning.input_checkpoint.get_or_insert_default().info =
                    Some(Arc::new(checkpoint_info_from_json(value).map_err(|_| ())?))
            }
            _ => {}
        }
        Ok(())
    }
}

impl fmt::Display for DeclarativeCheckpointWriteReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "DeclarativeCheckpointWriteReport(operation_id={}, table_id={:?}, table_path={:?}, \
             correlation_id={:?}, version={}, checkpoint_type={:?}, outcome={}, duration_ns={}, \
             planning_duration_ns={}, execution_duration_ns={}, \
             num_plan_nodes={}, total_json_bytes={}, total_parquet_bytes={}, \
             commit_start_version={:?}, commit_end_version={:?}, \
             num_actions={}, num_add_files={}, size_in_bytes={}, \
             hint_outcome={}, hint_duration_ns={}, hint_serialized_size_bytes={}",
            self.ctx.operation_id,
            self.ctx.table_id,
            self.ctx.table_path,
            self.ctx.correlation_id,
            self.version,
            self.checkpoint_type,
            self.outcome,
            self.duration_ns,
            self.planning.duration_ns,
            self.write.duration_ns,
            self.planning.num_plan_nodes,
            self.planning.total_json_bytes,
            self.planning.total_parquet_bytes,
            self.planning.commit_start_version,
            self.planning.commit_end_version,
            self.write.num_actions,
            self.write.num_add_files,
            self.write.size_in_bytes,
            self.hint.outcome,
            self.hint.duration_ns,
            self.hint.serialized_size_bytes,
        )?;
        if let Some(checkpoint) = &self.planning.input_checkpoint {
            write!(
                f,
                ", checkpoint_version={}, source={:?}, root_footer_calls={}, \
                 sidecar_footer_calls={}, metadata_query_calls={}, checkpoint_duration_ns={}",
                checkpoint.version,
                checkpoint.source,
                checkpoint.root_footer_calls,
                checkpoint.sidecar_footer_calls,
                checkpoint.metadata_query_calls,
                checkpoint.duration_ns
            )?;
        }
        f.write_str(")")
    }
}
