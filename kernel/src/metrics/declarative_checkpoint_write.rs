//! Completion metrics for the declarative checkpoint writer.

use std::fmt;
use std::sync::Arc;

use strum::EnumString;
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
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeclarativeCheckpointWriteOutcome {
    /// Acquiring an executor or building the checkpoint plan failed.
    PlanningError,
    /// Executing the plan or decoding its complete result failed.
    ExecutionError,
    /// The returned checkpoint counts or descriptor failed validation.
    ValidationError,
    /// The checkpoint file already exists.
    FileAlreadyExists,
    /// Checkpoint data passed validation; hint handling may still have failed.
    CheckpointWritten {
        /// Validated checkpoint output, retained even if hint publication failed.
        output: CheckpointWriteMetrics,
        /// Terminal hint handling result.
        hint: DeclarativeCheckpointHintWriteOutcome,
    },
}

/// Hint handling after checkpoint data passed validation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeclarativeCheckpointHintWriteOutcome {
    /// The atomic hint write and its result conversion succeeded.
    Written(CheckpointHintWriteMetrics),
    /// The snapshot records a newer checkpoint, so its hint was preserved.
    SkippedNewer(CheckpointHintWriteMetrics),
    /// Hint construction, serialization, publication, or result conversion failed.
    Failed(CheckpointHintWriteMetrics),
}

impl AsRef<str> for DeclarativeCheckpointWriteOutcome {
    fn as_ref(&self) -> &str {
        match self {
            Self::PlanningError => "planning_error",
            Self::ExecutionError => "execution_error",
            Self::ValidationError => "validation_error",
            Self::FileAlreadyExists => "file_already_exists",
            Self::CheckpointWritten { hint, .. } => match hint {
                DeclarativeCheckpointHintWriteOutcome::Written(_)
                | DeclarativeCheckpointHintWriteOutcome::SkippedNewer(_) => "success",
                DeclarativeCheckpointHintWriteOutcome::Failed(_) => "hint_error",
            },
        }
    }
}

impl fmt::Display for DeclarativeCheckpointWriteOutcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_ref())
    }
}

impl AsRef<str> for DeclarativeCheckpointHintWriteOutcome {
    fn as_ref(&self) -> &str {
        match self {
            Self::Written(_) => "written",
            Self::SkippedNewer(_) => "skipped_newer",
            Self::Failed(_) => "error",
        }
    }
}

impl fmt::Display for DeclarativeCheckpointHintWriteOutcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_ref())
    }
}

/// One declarative checkpoint attempt, including partial state on error.
///
/// Emitted once by `CheckpointWriter::write_declarative_checkpoint` as
/// [`super::MetricEvent::DeclarativeCheckpointWriteCompleted`] for every outcome. Selected input
/// sizes describe the plan, not measured reads. Numeric measurements default to zero, which can
/// also be an observed value. Validated output and hint metrics exist only under
/// [`DeclarativeCheckpointWriteOutcome::CheckpointWritten`], including when hint handling fails.
#[derive(Debug, Clone)]
pub struct DeclarativeCheckpointWriteReport {
    /// Identity of this attempt and its known table; no caller correlation is inferred.
    pub ctx: MetricContext,
    /// Snapshot version being checkpointed.
    pub version: Version,
    /// Requested checkpoint specification, retained when the attempt fails.
    pub checkpoint_type: SelectedCheckpointType,
    /// Terminal result, carrying validated output only after validation succeeds.
    pub outcome: DeclarativeCheckpointWriteOutcome,
    /// Wall time from API entry through hint handling or an earlier error, excluding reporting.
    pub duration_ns: u64,
    /// Execution and typed result collection time, retained when execution or decoding fails.
    pub execution_duration_ns: u64,
    /// Plan construction and selected replay inputs.
    pub planning: CheckpointPlanningMetrics,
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
    /// Selected JSON input bytes summed across all planned replays.
    pub total_json_bytes: u64,
    /// Selected Parquet input bytes summed across all planned replays.
    pub total_parquet_bytes: u64,
    /// First selected commit version, absent when no commits are selected.
    pub commit_start_version: Option<Version>,
    /// Last selected commit version, absent when no commits are selected.
    pub commit_end_version: Option<Version>,
}

/// Validated output of a declarative checkpoint write, retained through hint errors or skips.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CheckpointWriteMetrics {
    /// Action rows in the root (including sidecar references) and all sidecars.
    pub num_actions: u64,
    /// Validated active Add actions.
    pub num_add_files: u64,
    /// Combined size of the root and all sidecars in bytes.
    pub size_in_bytes: u64,
}

/// Measurements of hint handling after checkpoint validation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CheckpointHintWriteMetrics {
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
            execution_duration_ns: 0,
            planning: CheckpointPlanningMetrics::default(),
        }
    }

    pub(crate) fn from_attrs(attrs: &Attributes<'_>) -> Self {
        let mut decoder = CheckpointWriteAttrs::new(MetricId::from_attrs(attrs));
        attrs.record(&mut decoder);
        decoder.finish()
    }
}

#[cfg(feature = "declarative-plans")]
impl CheckpointPlanningMetrics {
    pub(crate) fn record_replay(&mut self, replay: super::MetadataPlanningReport) {
        // File and non-file replays share a commit range but each reads its own inputs.
        self.total_json_bytes = self
            .total_json_bytes
            .saturating_add(replay.total_json_bytes);
        self.total_parquet_bytes = self
            .total_parquet_bytes
            .saturating_add(replay.total_parquet_bytes);
        self.commit_start_version = replay.commit_start_version.or(self.commit_start_version);
        self.commit_end_version = replay.commit_end_version.or(self.commit_end_version);
    }
}

#[cfg(any(feature = "declarative-plans", test))]
pub(crate) fn emit_declarative_checkpoint_write_completed(
    report: &DeclarativeCheckpointWriteReport,
) {
    let checkpoint = report.planning.input_checkpoint.as_ref();
    let (output, hint) = match &report.outcome {
        DeclarativeCheckpointWriteOutcome::CheckpointWritten { output, hint } => {
            (Some(output), Some(hint))
        }
        _ => (None, None),
    };
    let hint_label = hint.map(AsRef::as_ref).unwrap_or("not_attempted");
    let hint_metrics = hint.map(DeclarativeCheckpointHintWriteOutcome::metrics);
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
        execution_duration_ns = report.execution_duration_ns,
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
        num_actions = output.map_or(0, |m| m.num_actions),
        num_add_files = output.map_or(0, |m| m.num_add_files),
        size_in_bytes = output.map_or(0, |m| m.size_in_bytes),
        hint_outcome = hint_label,
        hint_duration_ns = hint_metrics.map_or(0, |m| m.duration_ns),
        hint_serialized_size_bytes = hint_metrics.map_or(0, |m| m.serialized_size_bytes),
    )
    .entered();
}

impl DeclarativeCheckpointHintWriteOutcome {
    fn metrics(&self) -> &CheckpointHintWriteMetrics {
        match self {
            Self::Written(metrics) | Self::SkippedNewer(metrics) | Self::Failed(metrics) => metrics,
        }
    }
}

// Flat tracing fields arrive independently; assemble the typed terminal result after visiting all.
#[derive(EnumString)]
#[strum(serialize_all = "snake_case")]
enum WriteLabel {
    Success,
    PlanningError,
    ExecutionError,
    ValidationError,
    HintError,
    FileAlreadyExists,
}

#[derive(PartialEq, Eq, EnumString)]
#[strum(serialize_all = "snake_case")]
enum HintLabel {
    NotAttempted,
    Written,
    SkippedNewer,
    Error,
}

struct CheckpointWriteAttrs {
    report: DeclarativeCheckpointWriteReport,
    outcome: Option<WriteLabel>,
    hint_outcome: Option<HintLabel>,
    output: [Option<u64>; 3],
    hint_duration_ns: Option<u64>,
    hint_serialized_size_bytes: Option<u64>,
    invalid: bool,
}

impl CheckpointWriteAttrs {
    fn new(operation_id: MetricId) -> Self {
        Self {
            report: DeclarativeCheckpointWriteReport::new(
                MetricContext::new(operation_id),
                0,
                SelectedCheckpointType::V1,
            ),
            outcome: None,
            hint_outcome: None,
            output: [None; 3],
            hint_duration_ns: None,
            hint_serialized_size_bytes: None,
            invalid: false,
        }
    }

    fn finish(mut self) -> DeclarativeCheckpointWriteReport {
        self.report.outcome = match self.decode_outcome() {
            Some(outcome) if !self.invalid => outcome,
            _ => {
                // from_attrs runs before the tracing layer acquires the span extensions lock.
                warn!("Invalid checkpoint-write metric fields");
                DeclarativeCheckpointWriteOutcome::ValidationError
            }
        };
        self.report
    }

    fn decode_outcome(&self) -> Option<DeclarativeCheckpointWriteOutcome> {
        let outcome = match self.outcome.as_ref()? {
            WriteLabel::Success | WriteLabel::HintError => {
                let [Some(num_actions), Some(num_add_files), Some(size_in_bytes)] = self.output
                else {
                    return None;
                };
                let metrics = CheckpointHintWriteMetrics {
                    duration_ns: self.hint_duration_ns?,
                    serialized_size_bytes: self.hint_serialized_size_bytes?,
                };
                let hint = match (&self.outcome, &self.hint_outcome) {
                    (Some(WriteLabel::Success), Some(HintLabel::Written)) => {
                        DeclarativeCheckpointHintWriteOutcome::Written(metrics)
                    }
                    (Some(WriteLabel::Success), Some(HintLabel::SkippedNewer)) => {
                        DeclarativeCheckpointHintWriteOutcome::SkippedNewer(metrics)
                    }
                    (Some(WriteLabel::HintError), Some(HintLabel::Error)) => {
                        DeclarativeCheckpointHintWriteOutcome::Failed(metrics)
                    }
                    _ => return None,
                };
                return Some(DeclarativeCheckpointWriteOutcome::CheckpointWritten {
                    output: CheckpointWriteMetrics {
                        num_actions,
                        num_add_files,
                        size_in_bytes,
                    },
                    hint,
                });
            }
            WriteLabel::PlanningError => DeclarativeCheckpointWriteOutcome::PlanningError,
            WriteLabel::ExecutionError => DeclarativeCheckpointWriteOutcome::ExecutionError,
            WriteLabel::ValidationError => DeclarativeCheckpointWriteOutcome::ValidationError,
            WriteLabel::FileAlreadyExists => DeclarativeCheckpointWriteOutcome::FileAlreadyExists,
        };
        if self
            .hint_outcome
            .as_ref()
            .is_some_and(|hint| *hint != HintLabel::NotAttempted)
            || self.output.iter().any(|value| value.unwrap_or(0) != 0)
            || self.hint_duration_ns.unwrap_or(0) != 0
            || self.hint_serialized_size_bytes.unwrap_or(0) != 0
        {
            return None;
        }
        Some(outcome)
    }

    fn record_number(&mut self, name: &str, value: u64) {
        match name {
            "version" => self.report.version = value,
            "duration_ns" => self.report.duration_ns = value,
            "planning_duration_ns" => self.report.planning.duration_ns = value,
            "execution_duration_ns" => self.report.execution_duration_ns = value,
            "hint_duration_ns" => self.hint_duration_ns = Some(value),
            "hint_serialized_size_bytes" => self.hint_serialized_size_bytes = Some(value),
            "num_plan_nodes" => self.report.planning.num_plan_nodes = value,
            "total_json_bytes" => self.report.planning.total_json_bytes = value,
            "total_parquet_bytes" => self.report.planning.total_parquet_bytes = value,
            "commit_start_version" => self.report.planning.commit_start_version = Some(value),
            "commit_end_version" => self.report.planning.commit_end_version = Some(value),
            "num_actions" => self.output[0] = Some(value),
            "num_add_files" => self.output[1] = Some(value),
            "size_in_bytes" => self.output[2] = Some(value),
            "checkpoint_version" => {
                self.report
                    .planning
                    .input_checkpoint
                    .get_or_insert_default()
                    .version = value
            }
            "root_footer_calls" => {
                self.report
                    .planning
                    .input_checkpoint
                    .get_or_insert_default()
                    .root_footer_calls = value
            }
            "sidecar_footer_calls" => {
                self.report
                    .planning
                    .input_checkpoint
                    .get_or_insert_default()
                    .sidecar_footer_calls = value
            }
            "metadata_query_calls" => {
                self.report
                    .planning
                    .input_checkpoint
                    .get_or_insert_default()
                    .metadata_query_calls = value
            }
            "checkpoint_duration_ns" => {
                self.report
                    .planning
                    .input_checkpoint
                    .get_or_insert_default()
                    .duration_ns = value
            }
            _ => {}
        }
    }

    fn record_text(&mut self, name: &str, value: &str) -> Result<(), ()> {
        match name {
            "table_id" => self.report.ctx.table_id = Some(value.into()),
            "table_path" => self.report.ctx.table_path = Some(value.into()),
            "correlation_id" => self.report.ctx.correlation_id = Some(value.into()),
            "outcome" => self.outcome = Some(value.parse().map_err(|_| ())?),
            "checkpoint_type" => {
                self.report.checkpoint_type = match value {
                    "v1" => SelectedCheckpointType::V1,
                    "v2" => SelectedCheckpointType::V2,
                    _ => return Err(()),
                };
            }
            "hint_outcome" => self.hint_outcome = Some(value.parse().map_err(|_| ())?),
            "checkpoint_source" => {
                self.report
                    .planning
                    .input_checkpoint
                    .get_or_insert_default()
                    .source = Some(value.parse().map_err(|_| ())?)
            }
            "checkpoint_info" => {
                self.report
                    .planning
                    .input_checkpoint
                    .get_or_insert_default()
                    .info = Some(Arc::new(checkpoint_info_from_json(value).map_err(|_| ())?))
            }
            _ => {}
        }
        Ok(())
    }
}

impl Visit for CheckpointWriteAttrs {
    fn record_u64(&mut self, field: &Field, value: u64) {
        self.record_number(field.name(), value);
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        if self.record_text(field.name(), value).is_err() {
            self.invalid = true;
        }
    }

    fn record_debug(&mut self, _: &Field, _: &dyn fmt::Debug) {}
}

impl fmt::Display for DeclarativeCheckpointWriteReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            ctx,
            version,
            checkpoint_type,
            outcome,
            duration_ns,
            execution_duration_ns,
            planning,
        } = self;
        let CheckpointPlanningMetrics {
            duration_ns: planning_duration_ns,
            num_plan_nodes,
            input_checkpoint,
            total_json_bytes,
            total_parquet_bytes,
            commit_start_version,
            commit_end_version,
        } = planning;
        let (output, hint) = match outcome {
            DeclarativeCheckpointWriteOutcome::CheckpointWritten { output, hint } => {
                (Some(output), Some(hint))
            }
            _ => (None, None),
        };
        let empty_output = CheckpointWriteMetrics::default();
        let CheckpointWriteMetrics {
            num_actions,
            num_add_files,
            size_in_bytes,
        } = output.unwrap_or(&empty_output);
        let hint_label = hint.map(AsRef::as_ref).unwrap_or("not_attempted");
        let empty_hint = CheckpointHintWriteMetrics::default();
        let CheckpointHintWriteMetrics {
            duration_ns: hint_duration_ns,
            serialized_size_bytes,
        } = hint
            .map(DeclarativeCheckpointHintWriteOutcome::metrics)
            .unwrap_or(&empty_hint);
        write!(
            f,
            "DeclarativeCheckpointWriteReport(operation_id={}, table_id={:?}, table_path={:?}, \
             correlation_id={:?}, version={}, checkpoint_type={:?}, outcome={}, duration_ns={}, \
             planning_duration_ns={}, execution_duration_ns={}, \
             num_plan_nodes={}, total_json_bytes={}, total_parquet_bytes={}, \
             commit_start_version={:?}, commit_end_version={:?}, \
             num_actions={}, num_add_files={}, size_in_bytes={}, \
             hint_outcome={}, hint_duration_ns={}, hint_serialized_size_bytes={}",
            ctx.operation_id,
            ctx.table_id,
            ctx.table_path,
            ctx.correlation_id,
            version,
            checkpoint_type,
            outcome,
            duration_ns,
            planning_duration_ns,
            execution_duration_ns,
            num_plan_nodes,
            total_json_bytes,
            total_parquet_bytes,
            commit_start_version,
            commit_end_version,
            num_actions,
            num_add_files,
            size_in_bytes,
            hint_label,
            hint_duration_ns,
            serialized_size_bytes,
        )?;
        if let Some(checkpoint) = input_checkpoint {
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
