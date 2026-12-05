//! Callback-scoped views of declarative checkpoint write metrics.

use delta_kernel::metrics as kernel;

use super::{MetricContext, MetricEvent};
use crate::OptionalValue;
use crate::checkpoint::{FfiCheckpointMetrics, FfiSelectedCheckpointType, visit};

/// Terminal declarative checkpoint result, identifying the first failed stage.
///
/// cbindgen:prefix-with-name=true
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub enum CheckpointWriteReportOutcome {
    /// The checkpoint was validated and the hint published or skipped.
    Success,
    /// Acquiring an executor or constructing the plan failed.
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

/// One completed declarative checkpoint attempt. Every pointer and nested string/path is borrowed
/// only for the metrics callback; copy retained values before returning. Each optional pointer is
/// NULL independently when that group is absent. No pointed-to value may be freed by the receiver.
#[repr(C)]
pub struct CheckpointWriteReport {
    pub ctx: MetricContext,
    pub version: u64,
    /// Requested checkpoint specification, including on failure.
    pub checkpoint_type: FfiSelectedCheckpointType,
    pub outcome: CheckpointWriteReportOutcome,
    /// Total elapsed time, including hint handling and excluding report delivery.
    pub duration_ns: u64,
    pub planning_duration_ns: OptionalValue<u64>,
    pub execution_duration_ns: OptionalValue<u64>,
    pub validation_duration_ns: OptionalValue<u64>,
    pub num_plan_nodes: u64,
    /// Selected input bytes; absent before metadata replay is planned, not measured reads.
    pub total_json_bytes: OptionalValue<u64>,
    pub total_parquet_bytes: OptionalValue<u64>,
    pub commit_start_version: OptionalValue<u64>,
    pub commit_end_version: OptionalValue<u64>,
    pub commit_total_size_bytes: OptionalValue<u64>,
    /// Input checkpoint discovery, including partial lookup state.
    pub checkpoint: *const FfiCheckpointMetrics,
    /// Validated output fields are absent before validation and retained on hint failure or skip.
    pub num_actions: OptionalValue<u64>,
    pub num_add_files: OptionalValue<u64>,
    pub size_in_bytes: OptionalValue<u64>,
    pub hint_outcome: CheckpointHintWriteOutcome,
    pub hint_duration_ns: OptionalValue<u64>,
    /// Prepared JSON bytes, not confirmed bytes written. Absent on skip or serialization failure.
    pub hint_serialized_size_bytes: OptionalValue<u64>,
}

pub(super) fn with_event(
    event: &kernel::CheckpointWriteReport,
    event_kind: fn(*const CheckpointWriteReport) -> MetricEvent,
    f: impl FnOnce(MetricEvent),
) {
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
        let record = CheckpointWriteReport {
            ctx: (&event.ctx).into(),
            version: event.version,
            checkpoint_type: event.checkpoint_type.into(),
            outcome: event.outcome.into(),
            duration_ns: event.duration_ns,
            planning_duration_ns: event.planning_duration_ns.into(),
            execution_duration_ns: event.execution_duration_ns.into(),
            validation_duration_ns: event.validation_duration_ns.into(),
            num_plan_nodes: event.num_plan_nodes,
            total_json_bytes: event.total_json_bytes.into(),
            total_parquet_bytes: event.total_parquet_bytes.into(),
            commit_start_version: event.commit_start_version.into(),
            commit_end_version: event.commit_end_version.into(),
            commit_total_size_bytes: event.commit_total_size_bytes.into(),
            checkpoint: checkpoint
                .as_ref()
                .map_or(std::ptr::null(), std::ptr::from_ref),
            num_actions: event.num_actions.into(),
            num_add_files: event.num_add_files.into(),
            size_in_bytes: event.size_in_bytes.into(),
            hint_outcome: event.hint_outcome.into(),
            hint_duration_ns: event.hint_duration_ns.into(),
            hint_serialized_size_bytes: event.hint_serialized_size_bytes.into(),
        };
        f(event_kind(&record));
    }) {
        tracing::warn!(%error, "Failed to convert checkpoint-write metric checkpoint information");
    }
}

#[cfg(test)]
mod tests {
    use delta_kernel::checkpoint::SelectedCheckpointType;
    use rstest::rstest;

    use super::*;
    use crate::TryFromStringSlice;
    use crate::ffi_metrics::with_ffi_event;

    #[rstest]
    #[case::success(
        kernel::CheckpointWriteReportOutcome::Success,
        CheckpointWriteReportOutcome::Success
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
        #[values(SelectedCheckpointType::V1, SelectedCheckpointType::V2)]
        checkpoint_type: SelectedCheckpointType,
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
        // GIVEN: an owned report with optional zero values and borrowed table identity.
        let ctx = kernel::MetricContext {
            table_id: Some("table-id".into()),
            table_path: Some("memory:///table/".into()),
            correlation_id: Some("".into()),
            ..kernel::MetricContext::new(kernel::MetricId::new())
        };
        let report = kernel::CheckpointWriteReport {
            ctx: ctx.clone(),
            version: 0,
            checkpoint_type,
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
            total_json_bytes: present.then_some(31),
            total_parquet_bytes: present.then_some(47),
            commit_start_version: present.then_some(1),
            commit_end_version: present.then_some(2),
            commit_total_size_bytes: present.then_some(0),
            num_actions: present.then_some(2),
            num_add_files: present.then_some(0),
            size_in_bytes: present.then_some(17),
            hint_outcome: hint.0,
            hint_duration_ns: present.then_some(0),
            hint_serialized_size_bytes: present.then_some(0),
        };
        let failed = outcome != kernel::CheckpointWriteReportOutcome::Success;
        let event = if failed {
            kernel::MetricEvent::DeclarativeCheckpointWriteFailed(report.clone())
        } else {
            kernel::MetricEvent::DeclarativeCheckpointWriteCompleted(report.clone())
        };
        let mut calls = 0;
        // WHEN: the FFI adapter brackets all borrowed storage in the existing metric callback.
        with_ffi_event(&event, |event| {
            calls += 1;
            let record = match event {
                MetricEvent::DeclarativeCheckpointWriteCompleted(record) => {
                    assert!(!failed, "failure reported as completed");
                    record
                }
                MetricEvent::DeclarativeCheckpointWriteFailed(record) => {
                    assert!(failed, "success reported as failed");
                    record
                }
                _ => panic!("wrong event"),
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
            assert_eq!(record.checkpoint_type, report.checkpoint_type.into());
            assert_eq!(record.num_actions, report.num_actions.into());
            assert_eq!(record.num_add_files, report.num_add_files.into());
            assert_eq!(record.size_in_bytes, report.size_in_bytes.into());
            assert_eq!(record.total_json_bytes, report.total_json_bytes.into());
            assert_eq!(
                record.total_parquet_bytes,
                report.total_parquet_bytes.into()
            );
            assert_eq!(
                record.commit_start_version,
                report.commit_start_version.into()
            );
            assert_eq!(record.commit_end_version, report.commit_end_version.into());
            assert_eq!(
                record.commit_total_size_bytes,
                report.commit_total_size_bytes.into()
            );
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
            assert_eq!(record.checkpoint.is_null(), !present);
            if present {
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
            }
        });
        // THEN: exactly one callback receives the whole report, with no owned FFI allocation.
        assert_eq!(calls, 1);
    }
}
