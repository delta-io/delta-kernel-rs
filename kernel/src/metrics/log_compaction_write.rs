//! Completion metrics for declarative minor log compaction.

use std::fmt;

use strum::{AsRefStr, Display as StrumDisplay, EnumString, IntoStaticStr};
use tracing::field::{Field, Visit};
use tracing::span::Attributes;
use tracing::warn;
#[cfg(any(feature = "declarative-plans", test))]
use tracing::{field::Empty, info_span};

use super::{MetricContext, MetricId};
use crate::Version;

/// Result of one declarative log compaction attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, AsRefStr, StrumDisplay, EnumString, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
#[non_exhaustive]
pub enum LogCompactionWriteOutcome {
    /// The compacted file was written and its metadata returned.
    Success,
    /// Preconditions, segment selection, or plan construction failed.
    PlanningError,
    /// Execution or result decoding failed.
    ExecutionError,
    /// Execution reported an existing destination.
    AlreadyExists,
}

/// One [`crate::Snapshot::compact_log`] attempt, including partial state on error.
///
/// Selected input size describes the plan, not measured reads. Numeric measurements default to
/// zero, which can also be an observed value. Commit versions are absent until inputs are selected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogCompactionWriteReport {
    /// Identity of this attempt and its known table.
    pub ctx: MetricContext,
    /// First requested commit version, inclusive.
    pub start_version: Version,
    /// Last requested commit version, inclusive.
    pub end_version: Version,
    /// Final API result, with the failed stage on error.
    pub outcome: LogCompactionWriteOutcome,
    /// Wall time through return, excluding report encoding and delivery.
    pub duration_ns: u64,
    /// Time checking preconditions and constructing the plan.
    pub planning_duration_ns: u64,
    /// Time executing the plan and collecting its result.
    pub execution_duration_ns: u64,
    /// Nodes in the complete write plan, or zero if no plan was produced.
    pub num_plan_nodes: u64,
    /// First covered commit version, absent until inputs are selected.
    pub commit_start_version: Option<Version>,
    /// Last covered commit version, absent until inputs are selected.
    pub commit_end_version: Option<Version>,
    /// Combined size of selected commit and compaction files.
    pub commit_total_size_bytes: u64,
    /// Number of selected compaction files.
    pub compaction_file_count: u64,
    /// Size of the returned output file, or zero when no metadata was returned.
    pub size_in_bytes: u64,
}

impl LogCompactionWriteReport {
    pub(crate) const SPAN_NAME: &str = "log_compaction.write_completed";

    pub(crate) fn new(ctx: MetricContext, start_version: Version, end_version: Version) -> Self {
        Self {
            ctx,
            start_version,
            end_version,
            outcome: LogCompactionWriteOutcome::PlanningError,
            duration_ns: 0,
            planning_duration_ns: 0,
            execution_duration_ns: 0,
            num_plan_nodes: 0,
            commit_start_version: None,
            commit_end_version: None,
            commit_total_size_bytes: 0,
            compaction_file_count: 0,
            size_in_bytes: 0,
        }
    }

    pub(crate) fn from_attrs(attrs: &Attributes<'_>) -> Self {
        let mut report = Self::new(MetricContext::new(MetricId::from_attrs(attrs)), 0, 0);
        attrs.record(&mut report);
        report
    }
}

#[cfg(any(feature = "declarative-plans", test))]
pub(crate) fn emit_log_compaction_write_completed(report: &LogCompactionWriteReport) {
    let _span = info_span!(
        LogCompactionWriteReport::SPAN_NAME,
        report = Empty,
        operation_id = %report.ctx.operation_id,
        table_id = report.ctx.table_id.as_deref(),
        table_path = report.ctx.table_path.as_deref(),
        correlation_id = report.ctx.correlation_id.as_deref(),
        start_version = report.start_version,
        end_version = report.end_version,
        outcome = report.outcome.as_ref(),
        duration_ns = report.duration_ns,
        planning_duration_ns = report.planning_duration_ns,
        execution_duration_ns = report.execution_duration_ns,
        num_plan_nodes = report.num_plan_nodes,
        commit_start_version = report.commit_start_version,
        commit_end_version = report.commit_end_version,
        commit_total_size_bytes = report.commit_total_size_bytes,
        compaction_file_count = report.compaction_file_count,
        size_in_bytes = report.size_in_bytes,
    );
}

impl Visit for LogCompactionWriteReport {
    fn record_u64(&mut self, field: &Field, value: u64) {
        match field.name() {
            "start_version" => self.start_version = value,
            "end_version" => self.end_version = value,
            "duration_ns" => self.duration_ns = value,
            "planning_duration_ns" => self.planning_duration_ns = value,
            "execution_duration_ns" => self.execution_duration_ns = value,
            "num_plan_nodes" => self.num_plan_nodes = value,
            "commit_start_version" => self.commit_start_version = Some(value),
            "commit_end_version" => self.commit_end_version = Some(value),
            "commit_total_size_bytes" => self.commit_total_size_bytes = value,
            "compaction_file_count" => self.compaction_file_count = value,
            "size_in_bytes" => self.size_in_bytes = value,
            _ => {}
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        match field.name() {
            "table_id" => self.ctx.table_id = Some(value.into()),
            "table_path" => self.ctx.table_path = Some(value.into()),
            "correlation_id" => self.ctx.correlation_id = Some(value.into()),
            "outcome" => match value.parse() {
                Ok(outcome) => self.outcome = outcome,
                Err(_) => warn!(field = field.name(), "Invalid log-compaction metric field"),
            },
            _ => {}
        }
    }

    fn record_debug(&mut self, _: &Field, _: &dyn fmt::Debug) {}
}

impl fmt::Display for LogCompactionWriteReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "LogCompactionWriteReport(operation_id={}, correlation_id={:?}, table_id={:?}, \
             table_path={:?}, start_version={}, end_version={}, outcome={}, duration_ns={}, \
             planning_duration_ns={}, execution_duration_ns={}, num_plan_nodes={}, \
             commit_start_version={:?}, commit_end_version={:?}, \
             commit_total_size_bytes={}, compaction_file_count={}, size_in_bytes={})",
            self.ctx.operation_id,
            self.ctx.correlation_id,
            self.ctx.table_id,
            self.ctx.table_path,
            self.start_version,
            self.end_version,
            self.outcome,
            self.duration_ns,
            self.planning_duration_ns,
            self.execution_duration_ns,
            self.num_plan_nodes,
            self.commit_start_version,
            self.commit_end_version,
            self.commit_total_size_bytes,
            self.compaction_file_count,
            self.size_in_bytes,
        )
    }
}
