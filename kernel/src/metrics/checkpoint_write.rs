//! Completion metrics for the declarative checkpoint writer.

use std::fmt;

use strum::{AsRefStr, Display as StrumDisplay, EnumString, IntoStaticStr};
use tracing::field::{Field, Visit};
use tracing::span::Attributes;
use tracing::warn;
#[cfg(any(feature = "declarative-plans", test))]
use tracing::{field::Empty, info_span};

#[cfg(any(feature = "declarative-plans", test))]
use super::scan_plan::{checkpoint_info_json, json_field};
use super::scan_plan::{record_checkpoint_text, record_checkpoint_u64};
use super::{CheckpointMetrics, MetadataPlanningReport, MetricContext, MetricId};
use crate::Version;
#[cfg(any(feature = "declarative-plans", test))]
use crate::scan::StructStats;

/// Terminal result of a declarative checkpoint attempt, identifying the failed stage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, AsRefStr, StrumDisplay, EnumString, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub enum CheckpointWriteReportOutcome {
    /// Checkpoint validation succeeded and the hint was published or deliberately skipped.
    Success,
    /// The engine did not supply a plan executor.
    ExecutorError,
    /// Building the checkpoint plan failed.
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

/// Validated contents of the single-part checkpoint, excluding its hint.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CheckpointWriteOutput {
    /// All retained checkpoint action rows, including protocol and metadata.
    pub num_actions: u64,
    /// Active Add actions in the checkpoint.
    pub num_add_files: u64,
    /// Size of the checkpoint file reported by the executor and checked by validation.
    pub size_in_bytes: u64,
}

/// One declarative checkpoint attempt, including partial state on error.
///
/// Emitted as [`super::MetricEvent::DeclarativeCheckpointWriteCompleted`] by
/// `CheckpointWriter::write_declarative_checkpoint`. Selected input sizes
/// describe the plan, not measured reads. Execution errors expose no partial output counts.
#[derive(Debug, Clone)]
pub struct CheckpointWriteReport {
    /// Identity of this attempt and its known table; no caller correlation is inferred.
    pub ctx: MetricContext,
    /// Snapshot version being checkpointed.
    pub version: Version,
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
    /// Input-checkpoint discovery, including partial state on failure. Its time is within planning.
    pub checkpoint: Option<CheckpointMetrics>,
    /// Configured planner options and selected inputs, absent until a planner exists.
    pub metadata_planning: Option<MetadataPlanningReport>,
    /// Validated output, retained when hint handling fails or skips; absent before validation.
    pub output: Option<CheckpointWriteOutput>,
    /// Hint handling outcome, independent of validated checkpoint output.
    pub hint_outcome: CheckpointHintWriteOutcome,
    /// Hint handling through skip, error, or publication, including construction and serialization.
    pub hint_duration_ns: Option<u64>,
    /// Prepared JSON payload length, not confirmed bytes written. Absent before serialization
    /// succeeds, including when hint publication is skipped.
    pub hint_serialized_size_bytes: Option<u64>,
}

impl CheckpointWriteReport {
    pub(crate) const SPAN_NAME: &str = "checkpoint.declarative_write_completed";

    pub(crate) fn new(ctx: MetricContext, version: Version) -> Self {
        Self {
            ctx,
            version,
            outcome: CheckpointWriteReportOutcome::ExecutorError,
            duration_ns: 0,
            planning_duration_ns: None,
            execution_duration_ns: None,
            validation_duration_ns: None,
            num_plan_nodes: 0,
            checkpoint: None,
            metadata_planning: None,
            output: None,
            hint_outcome: CheckpointHintWriteOutcome::NotAttempted,
            hint_duration_ns: None,
            hint_serialized_size_bytes: None,
        }
    }

    pub(crate) fn from_attrs(attrs: &Attributes<'_>) -> Self {
        let mut report = Self::new(MetricContext::new(MetricId::from_attrs(attrs)), 0);
        attrs.record(&mut report);
        report
    }
}

#[cfg(any(feature = "declarative-plans", test))]
pub(crate) fn emit_checkpoint_write_completed(report: &CheckpointWriteReport) {
    let metadata = report.metadata_planning.as_ref();
    let checkpoint = report.checkpoint.as_ref();
    let output = report.output.as_ref();
    let (stats_mode, columns) = match metadata.map(|m| &m.stats.struct_stats) {
        Some(StructStats::AllIndexed { extra_indexed }) => {
            ("all_indexed", extra_indexed.as_slice())
        }
        Some(StructStats::Columns { requested }) => ("columns", requested.as_slice()),
        _ => ("none", &[][..]),
    };
    let _span = info_span!(
        CheckpointWriteReport::SPAN_NAME,
        report = Empty,
        operation_id = %report.ctx.operation_id,
        table_id = report.ctx.table_id.as_deref(),
        table_path = report.ctx.table_path.as_deref(),
        correlation_id = report.ctx.correlation_id.as_deref(),
        version = report.version,
        outcome = report.outcome.as_ref(),
        duration_ns = report.duration_ns,
        planning_duration_ns = report.planning_duration_ns,
        execution_duration_ns = report.execution_duration_ns,
        validation_duration_ns = report.validation_duration_ns,
        num_plan_nodes = report.num_plan_nodes,
        metadata_planning_present = metadata.is_some(),
        stats_json = metadata.map(|m| m.stats.synthesize_json),
        stats_struct = stats_mode,
        stats_columns = json_field(columns).as_deref(),
        variant_min_max = metadata.map(|m| m.stats.variant_min_max),
        geometry_min_max = {
            #[cfg(feature = "geo-type-in-dev")]
            { metadata.map(|m| m.stats.geometry_min_max) }
            #[cfg(not(feature = "geo-type-in-dev"))]
            { None::<bool> }
        },
        partition_struct = metadata.map(|m| m.partition_values.parsed_struct),
        partition_timezone = metadata.and_then(|m| m.partition_values.timestamp_timezone.as_deref()),
        read_collations = metadata.map(|m| m.read_collations),
        has_filter = metadata.map(|m| m.has_filter),
        replay_base = metadata.and_then(|m| m.replay_base).map(<&'static str>::from),
        base_version = metadata.and_then(|m| m.base_version),
        commit_start_version = metadata.and_then(|m| m.commit_start_version),
        commit_end_version = metadata.and_then(|m| m.commit_end_version),
        commit_total_size_bytes = metadata.map(|m| m.commit_total_size_bytes),
        compaction_file_count = metadata.map(|m| m.compaction_file_count),
        total_json_bytes = metadata.map(|m| m.total_json_bytes),
        total_parquet_bytes = metadata.map(|m| m.total_parquet_bytes),
        checkpoint_version = checkpoint.map(|m| m.version),
        checkpoint_source = checkpoint.and_then(|m| m.source).map(<&'static str>::from),
        root_footer_calls = checkpoint.map(|m| m.root_footer_calls),
        sidecar_footer_calls = checkpoint.map(|m| m.sidecar_footer_calls),
        metadata_query_calls = checkpoint.map(|m| m.metadata_query_calls),
        checkpoint_duration_ns = checkpoint.map(|m| m.duration_ns),
        checkpoint_info = checkpoint.and_then(|m| m.info.as_deref()).and_then(checkpoint_info_json).as_deref(),
        output_present = output.is_some(),
        num_actions = output.map(|o| o.num_actions),
        num_add_files = output.map(|o| o.num_add_files),
        size_in_bytes = output.map(|o| o.size_in_bytes),
        hint_outcome = report.hint_outcome.as_ref(),
        hint_duration_ns = report.hint_duration_ns,
        hint_serialized_size_bytes = report.hint_serialized_size_bytes,
    );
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
            "num_actions" => {
                if let Some(o) = &mut self.output {
                    o.num_actions = value;
                }
            }
            "num_add_files" => {
                if let Some(o) = &mut self.output {
                    o.num_add_files = value;
                }
            }
            "size_in_bytes" => {
                if let Some(o) = &mut self.output {
                    o.size_in_bytes = value;
                }
            }
            _ => {
                if let Some(metadata) = &mut self.metadata_planning {
                    metadata.record_u64(field, value);
                }
                record_checkpoint_u64(&mut self.checkpoint, field, value);
            }
        }
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        match field.name() {
            "metadata_planning_present" => {
                self.metadata_planning = value.then(MetadataPlanningReport::default)
            }
            "output_present" => self.output = value.then(CheckpointWriteOutput::default),
            _ => {
                if let Some(metadata) = &mut self.metadata_planning {
                    metadata.record_bool(field, value);
                }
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
            "hint_outcome" => self.hint_outcome = value.parse().map_err(|_| ())?,
            _ => {
                if let Some(metadata) = &mut self.metadata_planning {
                    metadata.record_text(name, value)?;
                }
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
            "CheckpointWriteReport(version={}, outcome={}, duration_ns={}, \
             planning_duration_ns={:?}, execution_duration_ns={:?}, validation_duration_ns={:?}, \
             num_plan_nodes={}, total_json_bytes={:?}, total_parquet_bytes={:?}, \
             num_actions={:?}, num_add_files={:?}, size_in_bytes={:?}, \
             hint_outcome={}, hint_duration_ns={:?}, hint_serialized_size_bytes={:?})",
            self.version,
            self.outcome,
            self.duration_ns,
            self.planning_duration_ns,
            self.execution_duration_ns,
            self.validation_duration_ns,
            self.num_plan_nodes,
            self.metadata_planning.as_ref().map(|m| m.total_json_bytes),
            self.metadata_planning
                .as_ref()
                .map(|m| m.total_parquet_bytes),
            self.output.map(|o| o.num_actions),
            self.output.map(|o| o.num_add_files),
            self.output.map(|o| o.size_in_bytes),
            self.hint_outcome,
            self.hint_duration_ns,
            self.hint_serialized_size_bytes,
        )
    }
}
