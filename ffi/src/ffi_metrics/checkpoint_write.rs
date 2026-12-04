//! Callback-scoped views of declarative checkpoint write metrics.

use delta_kernel::metrics as kernel;

use super::{MetadataPlanningReport, MetricContext, MetricEvent, scan_plan::with_metadata};
use crate::OptionalValue;
use crate::checkpoint::{FfiCheckpointMetrics, visit};

/// Terminal declarative checkpoint result, identifying the first failed stage.
///
/// cbindgen:prefix-with-name=true
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub enum CheckpointWriteReportOutcome {
    /// The checkpoint was validated and the hint published or skipped.
    Success,
    /// No executor was available.
    ExecutorError,
    /// Plan construction failed.
    PlanningError,
    /// Execution or typed result collection failed.
    ExecutionError,
    /// Checkpoint result validation failed.
    ValidationError,
    /// Hint handling failed.
    HintError,
}

impl From<kernel::CheckpointWriteReportOutcome> for CheckpointWriteReportOutcome {
    fn from(value: kernel::CheckpointWriteReportOutcome) -> Self {
        match value {
            kernel::CheckpointWriteReportOutcome::Success => Self::Success,
            kernel::CheckpointWriteReportOutcome::ExecutorError => Self::ExecutorError,
            kernel::CheckpointWriteReportOutcome::PlanningError => Self::PlanningError,
            kernel::CheckpointWriteReportOutcome::ExecutionError => Self::ExecutionError,
            kernel::CheckpointWriteReportOutcome::ValidationError => Self::ValidationError,
            kernel::CheckpointWriteReportOutcome::HintError => Self::HintError,
        }
    }
}

/// What the declarative checkpoint writer did with the hint.
///
/// cbindgen:prefix-with-name=true
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub enum CheckpointHintWriteOutcome {
    /// Hint handling was not reached.
    NotAttempted,
    /// Atomic publication and its result conversion succeeded.
    Written,
    /// The snapshot's newer hint was preserved.
    SkippedNewer,
    /// Hint construction, serialization, publication, or result conversion failed.
    Error,
}

impl From<kernel::CheckpointHintWriteOutcome> for CheckpointHintWriteOutcome {
    fn from(value: kernel::CheckpointHintWriteOutcome) -> Self {
        match value {
            kernel::CheckpointHintWriteOutcome::NotAttempted => Self::NotAttempted,
            kernel::CheckpointHintWriteOutcome::Written => Self::Written,
            kernel::CheckpointHintWriteOutcome::SkippedNewer => Self::SkippedNewer,
            kernel::CheckpointHintWriteOutcome::Error => Self::Error,
        }
    }
}

/// Validated single-part checkpoint contents, excluding the hint.
#[repr(C)]
pub struct CheckpointWriteOutput {
    /// Number of action rows, including protocol and metadata.
    pub num_actions: u64,
    /// Number of active Add actions.
    pub num_add_files: u64,
    /// Executor-reported checkpoint size checked by result validation.
    pub size_in_bytes: u64,
}

/// One completed declarative checkpoint attempt. Every pointer and nested string/path is borrowed
/// only for the metrics callback; copy retained values before returning. Each optional pointer is
/// NULL independently when that group is absent. No pointed-to value may be freed by the receiver.
#[repr(C)]
pub struct CheckpointWriteReport {
    pub ctx: MetricContext,
    pub version: u64,
    pub outcome: CheckpointWriteReportOutcome,
    /// Total elapsed time, including hint handling and excluding report delivery.
    pub duration_ns: u64,
    pub planning_duration_ns: OptionalValue<u64>,
    pub execution_duration_ns: OptionalValue<u64>,
    pub validation_duration_ns: OptionalValue<u64>,
    pub num_plan_nodes: u64,
    /// NULL before a planner is configured; selected bytes are not measured reads.
    pub metadata_planning: *const MetadataPlanningReport,
    /// Input checkpoint discovery, including partial lookup state.
    pub checkpoint: *const FfiCheckpointMetrics,
    /// NULL until returned output is validated; retained on hint failure or skip.
    pub output: *const CheckpointWriteOutput,
    pub hint_outcome: CheckpointHintWriteOutcome,
    pub hint_duration_ns: OptionalValue<u64>,
    /// Prepared JSON bytes, not confirmed bytes written. Absent on skip or serialization failure.
    pub hint_serialized_size_bytes: OptionalValue<u64>,
}

pub(super) fn with_event(event: &kernel::CheckpointWriteReport, f: impl FnOnce(MetricEvent)) {
    let deliver = |metadata_planning: *const MetadataPlanningReport| {
        let info = event
            .checkpoint
            .as_ref()
            .and_then(|metrics| metrics.info.as_deref());
        if let Err(error) = visit(info, |info| {
            let checkpoint = event
                .checkpoint
                .as_ref()
                .map(|metrics| FfiCheckpointMetrics {
                    version: metrics.version,
                    info,
                    source: metrics.source.map(Into::into).into(),
                    root_footer_calls: metrics.root_footer_calls,
                    sidecar_footer_calls: metrics.sidecar_footer_calls,
                    metadata_query_calls: metrics.metadata_query_calls,
                    duration_ns: metrics.duration_ns,
                });
            let output = event.output.map(|output| CheckpointWriteOutput {
                num_actions: output.num_actions,
                num_add_files: output.num_add_files,
                size_in_bytes: output.size_in_bytes,
            });
            let record = CheckpointWriteReport {
                ctx: (&event.ctx).into(),
                version: event.version,
                outcome: event.outcome.into(),
                duration_ns: event.duration_ns,
                planning_duration_ns: event.planning_duration_ns.into(),
                execution_duration_ns: event.execution_duration_ns.into(),
                validation_duration_ns: event.validation_duration_ns.into(),
                num_plan_nodes: event.num_plan_nodes,
                metadata_planning,
                checkpoint: checkpoint
                    .as_ref()
                    .map_or(std::ptr::null(), std::ptr::from_ref),
                output: output.as_ref().map_or(std::ptr::null(), std::ptr::from_ref),
                hint_outcome: event.hint_outcome.into(),
                hint_duration_ns: event.hint_duration_ns.into(),
                hint_serialized_size_bytes: event.hint_serialized_size_bytes.into(),
            };
            f(MetricEvent::DeclarativeCheckpointWriteCompleted(&record));
        }) {
            tracing::warn!(%error, "Failed to convert checkpoint-write metric checkpoint information");
        }
    };
    if let Some(metadata) = &event.metadata_planning {
        with_metadata(metadata, |metadata| deliver(&metadata));
    } else {
        deliver(std::ptr::null());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{TryFromStringSlice, ffi_metrics::with_ffi_event};
    use rstest::rstest;

    #[rstest]
    #[case::success(
        kernel::CheckpointWriteReportOutcome::Success,
        CheckpointWriteReportOutcome::Success
    )]
    #[case::executor(
        kernel::CheckpointWriteReportOutcome::ExecutorError,
        CheckpointWriteReportOutcome::ExecutorError
    )]
    #[case::planning(
        kernel::CheckpointWriteReportOutcome::PlanningError,
        CheckpointWriteReportOutcome::PlanningError
    )]
    #[case::execution(
        kernel::CheckpointWriteReportOutcome::ExecutionError,
        CheckpointWriteReportOutcome::ExecutionError
    )]
    #[case::validation(
        kernel::CheckpointWriteReportOutcome::ValidationError,
        CheckpointWriteReportOutcome::ValidationError
    )]
    #[case::hint(
        kernel::CheckpointWriteReportOutcome::HintError,
        CheckpointWriteReportOutcome::HintError
    )]
    fn callback_preserves_partial_groups_and_present_zeroes(
        #[case] outcome: kernel::CheckpointWriteReportOutcome,
        #[case] expected_outcome: CheckpointWriteReportOutcome,
        #[values(false, true)] present: bool,
        #[values(
            (kernel::CheckpointHintWriteOutcome::NotAttempted, CheckpointHintWriteOutcome::NotAttempted),
            (kernel::CheckpointHintWriteOutcome::Written, CheckpointHintWriteOutcome::Written),
            (kernel::CheckpointHintWriteOutcome::SkippedNewer, CheckpointHintWriteOutcome::SkippedNewer),
            (kernel::CheckpointHintWriteOutcome::Error, CheckpointHintWriteOutcome::Error),
        )]
        hint: (
            kernel::CheckpointHintWriteOutcome,
            CheckpointHintWriteOutcome,
        ),
    ) {
        // GIVEN: an owned report with optional zero values and borrowed nested column paths.
        let ctx = kernel::MetricContext {
            table_id: Some("table-id".into()),
            table_path: Some("memory:///table/".into()),
            correlation_id: Some("".into()),
            ..kernel::MetricContext::new(kernel::MetricId::new())
        };
        let report = kernel::CheckpointWriteReport {
            ctx: ctx.clone(),
            version: 0,
            outcome,
            duration_ns: 19,
            planning_duration_ns: present.then_some(0),
            execution_duration_ns: present.then_some(0),
            validation_duration_ns: present.then_some(0),
            num_plan_nodes: 7,
            checkpoint: present.then_some(kernel::CheckpointMetrics {
                version: 0,
                root_footer_calls: 2,
                duration_ns: 3,
                source: Some(kernel::CheckpointSource::Resolved),
                ..Default::default()
            }),
            metadata_planning: present.then(|| kernel::MetadataPlanningReport {
                stats: delta_kernel::scan::StatsOptions::struct_columns(vec![
                    delta_kernel::expressions::column_name!("nested", "a.b"),
                ]),
                partition_values: delta_kernel::scan::PartitionValuesOptions::with_struct()
                    .with_timestamp_timezone("UTC"),
                replay_base: Some(kernel::ReplayBase::Checkpoint),
                base_version: Some(0),
                total_json_bytes: 31,
                total_parquet_bytes: 47,
                commit_start_version: Some(1),
                commit_end_version: Some(2),
                commit_total_size_bytes: 31,
                read_collations: true,
                ..Default::default()
            }),
            output: present.then_some(kernel::CheckpointWriteOutput {
                num_actions: 2,
                num_add_files: 0,
                size_in_bytes: 17,
            }),
            hint_outcome: hint.0,
            hint_duration_ns: present.then_some(0),
            hint_serialized_size_bytes: present.then_some(0),
        };
        let event = kernel::MetricEvent::DeclarativeCheckpointWriteCompleted(report.clone());
        let mut calls = 0;
        // WHEN: the FFI adapter brackets all borrowed storage in the existing metric callback.
        with_ffi_event(&event, |event| {
            calls += 1;
            let MetricEvent::DeclarativeCheckpointWriteCompleted(record) = event else {
                panic!("wrong event")
            };
            // Safety: all views are read only inside the callback that owns their borrow.
            let record = unsafe { record.as_ref() }.unwrap();
            assert_eq!(record.ctx.operation_id.bytes, ctx.operation_id.as_bytes());
            for (field, expected) in [
                (&record.ctx.table_id, "table-id"),
                (&record.ctx.table_path, "memory:///table/"),
                (&record.ctx.correlation_id, ""),
            ] {
                let actual =
                    Option::from(field).map(|s| unsafe { String::try_from_slice(s).unwrap() });
                assert_eq!(actual.as_deref(), Some(expected));
            }
            assert_eq!(record.version, 0);
            assert_eq!(record.duration_ns, 19);
            assert_eq!(record.num_plan_nodes, 7);
            assert_eq!(record.outcome, expected_outcome);
            assert_eq!(record.hint_outcome, hint.1);
            for field in [
                &record.planning_duration_ns,
                &record.execution_duration_ns,
                &record.validation_duration_ns,
                &record.hint_duration_ns,
                &record.hint_serialized_size_bytes,
            ] {
                assert_eq!(Option::<&u64>::from(field).copied(), present.then_some(0));
            }
            assert_eq!(record.metadata_planning.is_null(), !present);
            assert_eq!(record.checkpoint.is_null(), !present);
            assert_eq!(record.output.is_null(), !present);
            if present {
                let metadata = unsafe { &*record.metadata_planning };
                assert_eq!(
                    (metadata.total_json_bytes, metadata.total_parquet_bytes),
                    (31, 47)
                );
                assert_eq!(metadata.base_version, OptionalValue::Some(0));
                assert_eq!(
                    unsafe { metadata.stats.try_to_kernel() }.unwrap(),
                    report.metadata_planning.as_ref().unwrap().stats
                );
                let OptionalValue::Some(timezone) = &metadata.partition_timezone else {
                    panic!("missing timezone")
                };
                assert_eq!(unsafe { String::try_from_slice(timezone) }.unwrap(), "UTC");
                let checkpoint = unsafe { &*record.checkpoint };
                assert_eq!(
                    (
                        checkpoint.version,
                        checkpoint.root_footer_calls,
                        checkpoint.duration_ns
                    ),
                    (0, 2, 3)
                );
                assert!(checkpoint.info.is_null());
                let output = unsafe { &*record.output };
                assert_eq!(
                    (
                        output.num_actions,
                        output.num_add_files,
                        output.size_in_bytes
                    ),
                    (2, 0, 17)
                );
            }
        });
        // THEN: exactly one callback receives the whole report, with no owned FFI allocation.
        assert_eq!(calls, 1);
    }
}
