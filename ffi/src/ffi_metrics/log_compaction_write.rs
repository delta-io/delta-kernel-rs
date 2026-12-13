//! Callback-scoped views of declarative log compaction write metrics.

use delta_kernel::metrics as kernel;

use super::{MetricContext, MetricEvent};

/// Terminal result of a declarative log compaction attempt.
///
/// cbindgen:prefix-with-name=true
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub enum LogCompactionWriteOutcome {
    /// The compacted file was written and its metadata returned.
    Success,
    /// Preconditions, segment selection, or plan construction failed.
    PlanningError,
    /// Execution or result decoding failed.
    ExecutionError,
    /// The destination file already exists.
    FileAlreadyExists,
}

/// One completed declarative log compaction attempt. Context strings are borrowed only for the
/// metrics callback; copy retained values before returning. Numeric measurements default to zero,
/// which can also be an observed value.
#[repr(C)]
pub struct LogCompactionWriteReport {
    pub ctx: MetricContext,
    pub start_version: u64,
    pub end_version: u64,
    pub outcome: LogCompactionWriteOutcome,
    pub duration_ns: u64,
    pub planning_duration_ns: u64,
    pub execution_duration_ns: u64,
    pub num_plan_nodes: u64,
    /// Selected commit and compaction file bytes, not measured reads.
    pub commit_total_size_bytes: u64,
    pub compaction_file_count: u64,
    pub size_in_bytes: u64,
}

pub(super) fn with_event(event: &kernel::LogCompactionWriteReport, f: impl FnOnce(MetricEvent)) {
    let outcome = match event.outcome {
        kernel::LogCompactionWriteOutcome::Success => LogCompactionWriteOutcome::Success,
        kernel::LogCompactionWriteOutcome::PlanningError => {
            LogCompactionWriteOutcome::PlanningError
        }
        kernel::LogCompactionWriteOutcome::ExecutionError => {
            LogCompactionWriteOutcome::ExecutionError
        }
        kernel::LogCompactionWriteOutcome::FileAlreadyExists => {
            LogCompactionWriteOutcome::FileAlreadyExists
        }
        _ => {
            tracing::warn!("Failed to convert log-compaction write metric outcome");
            return;
        }
    };
    let record = LogCompactionWriteReport {
        ctx: (&event.ctx).into(),
        start_version: event.start_version,
        end_version: event.end_version,
        outcome,
        duration_ns: event.duration_ns,
        planning_duration_ns: event.planning_duration_ns,
        execution_duration_ns: event.execution_duration_ns,
        num_plan_nodes: event.num_plan_nodes,
        commit_total_size_bytes: event.commit_total_size_bytes,
        compaction_file_count: event.compaction_file_count,
        size_in_bytes: event.size_in_bytes,
    };
    f(MetricEvent::LogCompactionWriteCompleted(record));
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::TryFromStringSlice;
    use crate::ffi_metrics::with_ffi_event;

    #[rstest]
    #[case(
        kernel::LogCompactionWriteOutcome::Success,
        LogCompactionWriteOutcome::Success
    )]
    #[case(
        kernel::LogCompactionWriteOutcome::PlanningError,
        LogCompactionWriteOutcome::PlanningError
    )]
    #[case(
        kernel::LogCompactionWriteOutcome::ExecutionError,
        LogCompactionWriteOutcome::ExecutionError
    )]
    #[case(
        kernel::LogCompactionWriteOutcome::FileAlreadyExists,
        LogCompactionWriteOutcome::FileAlreadyExists
    )]
    fn callback_preserves_report_and_context(
        #[case] outcome: kernel::LogCompactionWriteOutcome,
        #[case] expected: LogCompactionWriteOutcome,
        #[values(false, true)] present: bool,
    ) {
        // GIVEN: a report with optional context, and explicit zero or nonzero measurements.
        let report = kernel::LogCompactionWriteReport {
            ctx: kernel::MetricContext {
                table_id: present.then(|| "table-id".into()),
                table_path: present.then(|| "memory:///table/".into()),
                correlation_id: present.then(|| "".into()),
                ..kernel::MetricContext::new(kernel::MetricId::new())
            },
            start_version: 0,
            end_version: 2,
            outcome,
            duration_ns: 19,
            planning_duration_ns: 3,
            execution_duration_ns: if present { 5 } else { 0 },
            num_plan_nodes: if present { 13 } else { 0 },
            commit_total_size_bytes: if present { 31 } else { 0 },
            compaction_file_count: u64::from(present),
            size_in_bytes: if present { 17 } else { 0 },
        };
        let ctx = report.ctx.clone();
        let event = kernel::MetricEvent::LogCompactionWriteCompleted(report.clone());
        let mut calls = 0;

        // WHEN: the FFI adapter forwards the completed report to the callback.
        with_ffi_event(&event, |event| {
            calls += 1;
            let MetricEvent::LogCompactionWriteCompleted(record) = event else {
                panic!("expected a log-compaction write event");
            };
            assert_eq!(record.ctx.operation_id.bytes, ctx.operation_id.as_bytes());
            for (field, value) in [
                (&record.ctx.table_id, "table-id"),
                (&record.ctx.table_path, "memory:///table/"),
                (&record.ctx.correlation_id, ""),
            ] {
                let actual =
                    Option::from(field).map(|s| unsafe { String::try_from_slice(s).unwrap() });
                assert_eq!(actual.as_deref(), present.then_some(value));
            }
            assert_eq!((record.start_version, record.end_version), (0, 2));
            assert_eq!(record.outcome, expected);
            assert_eq!(record.duration_ns, report.duration_ns);
            assert_eq!(record.planning_duration_ns, report.planning_duration_ns);
            assert_eq!(record.execution_duration_ns, report.execution_duration_ns);
            assert_eq!(record.num_plan_nodes, report.num_plan_nodes);
            assert_eq!(
                record.commit_total_size_bytes,
                report.commit_total_size_bytes
            );
            assert_eq!(record.compaction_file_count, report.compaction_file_count);
            assert_eq!(record.size_in_bytes, report.size_in_bytes);
        });

        // THEN: exactly one callback receives the complete borrowed view.
        assert_eq!(calls, 1);
    }
}
