//! Callback-scoped views of declarative checkpoint write metrics.

use delta_kernel::metrics as kernel;

use super::{MetricContext, MetricEvent};
use crate::OptionalValue;
use crate::checkpoint::{FfiCheckpointMetrics, FfiSelectedCheckpointType, visit};

/// Terminal result of a declarative checkpoint attempt.
///
/// cbindgen:prefix-with-name=true
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub enum DeclarativeCheckpointWriteOutcome {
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
    /// The checkpoint file already exists.
    FileAlreadyExists,
}

impl From<&kernel::DeclarativeCheckpointWriteOutcome> for DeclarativeCheckpointWriteOutcome {
    fn from(value: &kernel::DeclarativeCheckpointWriteOutcome) -> Self {
        match value {
            kernel::DeclarativeCheckpointWriteOutcome::CheckpointWritten { hint, .. } => match hint
            {
                kernel::DeclarativeCheckpointHintWriteOutcome::Written(_)
                | kernel::DeclarativeCheckpointHintWriteOutcome::SkippedNewer(_) => Self::Success,
                kernel::DeclarativeCheckpointHintWriteOutcome::Failed(_) => Self::HintError,
            },
            kernel::DeclarativeCheckpointWriteOutcome::PlanningError => Self::PlanningError,
            kernel::DeclarativeCheckpointWriteOutcome::ExecutionError => Self::ExecutionError,
            kernel::DeclarativeCheckpointWriteOutcome::ValidationError => Self::ValidationError,
            kernel::DeclarativeCheckpointWriteOutcome::FileAlreadyExists => Self::FileAlreadyExists,
        }
    }
}

/// What the declarative checkpoint writer did with the hint.
///
/// cbindgen:prefix-with-name=true
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub enum DeclarativeCheckpointHintWriteOutcome {
    /// Hint handling was not reached.
    NotAttempted,
    /// Atomic publication and its result conversion succeeded.
    Written,
    /// The snapshot's newer hint was preserved.
    SkippedNewer,
    /// Hint construction, serialization, publication, or result conversion failed.
    Error,
}

impl From<&kernel::DeclarativeCheckpointHintWriteOutcome>
    for DeclarativeCheckpointHintWriteOutcome
{
    fn from(value: &kernel::DeclarativeCheckpointHintWriteOutcome) -> Self {
        match value {
            kernel::DeclarativeCheckpointHintWriteOutcome::Written(_) => Self::Written,
            kernel::DeclarativeCheckpointHintWriteOutcome::SkippedNewer(_) => Self::SkippedNewer,
            kernel::DeclarativeCheckpointHintWriteOutcome::Failed(_) => Self::Error,
        }
    }
}

/// One completed declarative checkpoint attempt. Nested pointers and strings are borrowed only for
/// the metrics callback; copy retained values before returning. Optional pointers are NULL when
/// absent. No pointed-to value may be freed by the receiver. Numeric measurements default to zero,
/// which can also be an observed value; use `outcome` and `hint_outcome` to interpret them.
/// Validated output is meaningful on success or hint failure. Commit versions remain optional.
#[repr(C)]
pub struct DeclarativeCheckpointWriteReport {
    pub ctx: MetricContext,
    pub version: u64,
    /// Requested checkpoint specification, including on failure.
    pub checkpoint_type: FfiSelectedCheckpointType,
    /// Final API result, identifying an existing checkpoint file or the first failed stage.
    pub outcome: DeclarativeCheckpointWriteOutcome,
    /// Total elapsed time, including hint handling and excluding report delivery.
    pub duration_ns: u64,
    pub planning_duration_ns: u64,
    pub execution_duration_ns: u64,
    pub num_plan_nodes: u64,
    /// Selected input bytes, not measured reads.
    pub total_json_bytes: u64,
    pub total_parquet_bytes: u64,
    pub commit_start_version: OptionalValue<u64>,
    pub commit_end_version: OptionalValue<u64>,
    /// Input checkpoint discovery, including partial lookup state.
    pub checkpoint: *const FfiCheckpointMetrics,
    /// Validated output, retained on hint failure or skip.
    pub num_actions: u64,
    pub num_add_files: u64,
    pub size_in_bytes: u64,
    pub hint_outcome: DeclarativeCheckpointHintWriteOutcome,
    pub hint_duration_ns: u64,
    /// Prepared JSON bytes, not confirmed bytes written. Zero on skip or serialization failure.
    pub hint_serialized_size_bytes: u64,
}

pub(super) fn with_event(
    event: &kernel::DeclarativeCheckpointWriteReport,
    f: impl FnOnce(MetricEvent),
) {
    let (output, hint) = match &event.outcome {
        kernel::DeclarativeCheckpointWriteOutcome::CheckpointWritten { output, hint } => {
            (Some(output), Some(hint))
        }
        _ => (None, None),
    };
    let hint_metrics = hint.map(|hint| match hint {
        kernel::DeclarativeCheckpointHintWriteOutcome::Written(metrics)
        | kernel::DeclarativeCheckpointHintWriteOutcome::SkippedNewer(metrics)
        | kernel::DeclarativeCheckpointHintWriteOutcome::Failed(metrics) => metrics,
    });
    let info = event
        .planning
        .input_checkpoint
        .as_ref()
        .and_then(|metrics| metrics.info.as_deref());
    if let Err(error) = visit(info, |info| {
        let checkpoint =
            event
                .planning
                .input_checkpoint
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
        let record = DeclarativeCheckpointWriteReport {
            ctx: (&event.ctx).into(),
            version: event.version,
            checkpoint_type: event.checkpoint_type.into(),
            outcome: (&event.outcome).into(),
            duration_ns: event.duration_ns,
            planning_duration_ns: event.planning.duration_ns,
            execution_duration_ns: event.execution_duration_ns,
            num_plan_nodes: event.planning.num_plan_nodes,
            total_json_bytes: event.planning.total_json_bytes,
            total_parquet_bytes: event.planning.total_parquet_bytes,
            commit_start_version: event.planning.commit_start_version.into(),
            commit_end_version: event.planning.commit_end_version.into(),
            checkpoint: checkpoint
                .as_ref()
                .map_or(std::ptr::null(), std::ptr::from_ref),
            num_actions: output.map_or(0, |output| output.num_actions),
            num_add_files: output.map_or(0, |output| output.num_add_files),
            size_in_bytes: output.map_or(0, |output| output.size_in_bytes),
            hint_outcome: hint.map_or(
                DeclarativeCheckpointHintWriteOutcome::NotAttempted,
                Into::into,
            ),
            hint_duration_ns: hint_metrics.map_or(0, |metrics| metrics.duration_ns),
            hint_serialized_size_bytes: hint_metrics
                .map_or(0, |metrics| metrics.serialized_size_bytes),
        };
        f(MetricEvent::DeclarativeCheckpointWriteCompleted(record));
    }) {
        tracing::warn!(%error, "Failed to convert checkpoint-write metric checkpoint information");
    }
}

#[cfg(test)]
mod tests {
    use delta_kernel::checkpoint::SelectedCheckpointType;
    use kernel::{
        DeclarativeCheckpointHintWriteOutcome as KernelHint,
        DeclarativeCheckpointWriteOutcome as KernelOutcome,
    };
    use rstest::rstest;

    use super::*;
    use crate::TryFromStringSlice;
    use crate::checkpoint::FfiCheckpointSource;
    #[cfg(feature = "declarative-plans")]
    use crate::checkpoint::checkpoint_handles;
    use crate::ffi_metrics::with_ffi_event;
    #[cfg(feature = "declarative-plans")]
    use crate::{free_engine, free_snapshot};

    fn report(
        present: bool,
        hint: fn(kernel::CheckpointHintWriteMetrics) -> KernelHint,
    ) -> kernel::DeclarativeCheckpointWriteReport {
        kernel::DeclarativeCheckpointWriteReport {
            ctx: kernel::MetricContext {
                table_id: Some("table-id".into()),
                table_path: Some("memory:///table/".into()),
                correlation_id: Some("".into()),
                ..kernel::MetricContext::new(kernel::MetricId::new())
            },
            version: 0,
            checkpoint_type: SelectedCheckpointType::V2,
            outcome: KernelOutcome::CheckpointWritten {
                output: kernel::CheckpointWriteMetrics {
                    num_actions: if present { 2 } else { 0 },
                    num_add_files: if present { 1 } else { 0 },
                    size_in_bytes: if present { 17 } else { 0 },
                },
                hint: hint(kernel::CheckpointHintWriteMetrics {
                    duration_ns: if present { 11 } else { 0 },
                    serialized_size_bytes: if present { 23 } else { 0 },
                }),
            },
            duration_ns: 19,
            execution_duration_ns: if present { 5 } else { 0 },
            planning: kernel::CheckpointPlanningMetrics {
                duration_ns: if present { 3 } else { 0 },
                num_plan_nodes: if present { 13 } else { 0 },
                input_checkpoint: present.then_some(kernel::CheckpointMetrics {
                    version: 0,
                    root_footer_calls: 2,
                    sidecar_footer_calls: 5,
                    metadata_query_calls: 7,
                    duration_ns: 3,
                    source: Some(kernel::CheckpointSource::Resolved),
                    ..Default::default()
                }),
                total_json_bytes: if present { 31 } else { 0 },
                total_parquet_bytes: if present { 47 } else { 0 },
                commit_start_version: present.then_some(0),
                commit_end_version: present.then_some(2),
            },
        }
    }

    #[rstest]
    #[case::written(
        (report(true, KernelHint::Written).outcome, DeclarativeCheckpointWriteOutcome::Success),
        DeclarativeCheckpointHintWriteOutcome::Written,
        (SelectedCheckpointType::V1, FfiSelectedCheckpointType::V1), true
    )]
    #[case::skipped(
        (report(true, KernelHint::SkippedNewer).outcome, DeclarativeCheckpointWriteOutcome::Success),
        DeclarativeCheckpointHintWriteOutcome::SkippedNewer,
        (SelectedCheckpointType::V2, FfiSelectedCheckpointType::V2), true
    )]
    #[case::executor(
        (KernelOutcome::PlanningError, DeclarativeCheckpointWriteOutcome::PlanningError),
        DeclarativeCheckpointHintWriteOutcome::NotAttempted,
        (SelectedCheckpointType::V2, FfiSelectedCheckpointType::V2), false
    )]
    #[case::execution(
        (KernelOutcome::ExecutionError, DeclarativeCheckpointWriteOutcome::ExecutionError),
        DeclarativeCheckpointHintWriteOutcome::NotAttempted,
        (SelectedCheckpointType::V1, FfiSelectedCheckpointType::V1), true
    )]
    #[case::validation(
        (KernelOutcome::ValidationError, DeclarativeCheckpointWriteOutcome::ValidationError),
        DeclarativeCheckpointHintWriteOutcome::NotAttempted,
        (SelectedCheckpointType::V2, FfiSelectedCheckpointType::V2), true
    )]
    #[case::hint(
        (report(true, KernelHint::Failed).outcome, DeclarativeCheckpointWriteOutcome::HintError),
        DeclarativeCheckpointHintWriteOutcome::Error,
        (SelectedCheckpointType::V1, FfiSelectedCheckpointType::V1), true
    )]
    #[case::file_already_exists(
        (KernelOutcome::FileAlreadyExists, DeclarativeCheckpointWriteOutcome::FileAlreadyExists),
        DeclarativeCheckpointHintWriteOutcome::NotAttempted,
        (SelectedCheckpointType::V1, FfiSelectedCheckpointType::V1), true
    )]
    fn callback_preserves_partial_groups_and_present_zeroes(
        #[case] outcome: (KernelOutcome, DeclarativeCheckpointWriteOutcome),
        #[case] hint_outcome: DeclarativeCheckpointHintWriteOutcome,
        #[case] checkpoint_type: (SelectedCheckpointType, FfiSelectedCheckpointType),
        #[case] present: bool,
    ) {
        // GIVEN: representative transport values and explicit expected FFI enum mappings.
        let mut report = report(present, KernelHint::Written);
        report.outcome = outcome.0;
        report.checkpoint_type = checkpoint_type.0;
        let ctx = report.ctx.clone();
        let written = matches!(&report.outcome, KernelOutcome::CheckpointWritten { .. });
        let event = kernel::MetricEvent::DeclarativeCheckpointWriteCompleted(report.clone());
        let mut calls = 0;
        // WHEN: the FFI adapter brackets all borrowed storage in the existing metric callback.
        with_ffi_event(&event, |event| {
            calls += 1;
            let record = match event {
                MetricEvent::DeclarativeCheckpointWriteCompleted(record) => record,
                _ => panic!("wrong event"),
            };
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
            assert_eq!(record.checkpoint_type, checkpoint_type.1);
            assert_eq!(record.num_actions, if written { 2 } else { 0 });
            assert_eq!(record.num_add_files, if written { 1 } else { 0 });
            assert_eq!(record.size_in_bytes, if written { 17 } else { 0 });
            assert_eq!(record.total_json_bytes, report.planning.total_json_bytes);
            assert_eq!(
                record.total_parquet_bytes,
                report.planning.total_parquet_bytes
            );
            assert_eq!(
                record.commit_start_version,
                report.planning.commit_start_version.into()
            );
            assert_eq!(
                record.commit_end_version,
                report.planning.commit_end_version.into()
            );
            assert_eq!(record.duration_ns, 19);
            assert_eq!(record.num_plan_nodes, report.planning.num_plan_nodes);
            assert_eq!(record.outcome, outcome.1);
            assert_eq!(record.hint_outcome, hint_outcome);
            assert_eq!(record.execution_duration_ns, report.execution_duration_ns);
            assert_eq!(record.planning_duration_ns, report.planning.duration_ns);
            assert_eq!(record.hint_duration_ns, if written { 11 } else { 0 });
            assert_eq!(
                record.hint_serialized_size_bytes,
                if written { 23 } else { 0 }
            );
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
                assert_eq!(
                    checkpoint.source,
                    OptionalValue::Some(FfiCheckpointSource::Resolved)
                );
                assert_eq!(checkpoint.sidecar_footer_calls, 5);
                assert_eq!(checkpoint.metadata_query_calls, 7);
                assert!(checkpoint.info.is_null());
            }
        });
        // THEN: exactly one callback receives the whole report, with no owned FFI allocation.
        assert_eq!(calls, 1);
    }

    #[cfg(feature = "declarative-plans")]
    #[rstest]
    #[tokio::test]
    async fn callback_copies_resolved_checkpoint_information(#[values(false, true)] failed: bool) {
        // GIVEN: resolved V2 metadata whose handles can be released before reporting.
        let (snapshot, engine, _) =
            checkpoint_handles(Some(FfiSelectedCheckpointType::V2), true, false).await;
        let info = unsafe { snapshot.as_ref() }
            .reader()
            .get_checkpoint_info(unsafe { engine.as_ref() }.engine().as_ref())
            .unwrap()
            .unwrap();
        unsafe {
            free_snapshot(snapshot);
            free_engine(engine);
        }
        let mut report = report(
            true,
            if failed {
                KernelHint::Failed
            } else {
                KernelHint::Written
            },
        );
        report.planning.input_checkpoint = Some(kernel::CheckpointMetrics {
            info: Some(info),
            ..Default::default()
        });
        let event = kernel::MetricEvent::DeclarativeCheckpointWriteCompleted(report);
        let mut copied = None;
        let mut calls = 0;

        // WHEN: the callback copies the nested schema and hint before their borrowed views expire.
        with_ffi_event(&event, |event| {
            calls += 1;
            let record = match event {
                MetricEvent::DeclarativeCheckpointWriteCompleted(record) => record,
                _ => panic!("expected a checkpoint-write event"),
            };
            assert_eq!(
                record.outcome,
                if failed {
                    DeclarativeCheckpointWriteOutcome::HintError
                } else {
                    DeclarativeCheckpointWriteOutcome::Success
                }
            );
            let checkpoint = unsafe { record.checkpoint.as_ref() }.unwrap();
            let info = unsafe { checkpoint.info.as_ref() }.unwrap();
            assert_eq!(info.checkpoint_type, FfiSelectedCheckpointType::V2);
            assert_eq!((info.leaf_file_count, info.size_in_bytes), (1, 30));
            copied = Some((
                unsafe { String::try_from_slice(&info.leaf_schema) }.unwrap(),
                unsafe { info.last_checkpoint.try_to_kernel() }.unwrap(),
            ));
        });
        drop(event);

        // THEN: owned copies retain the fixture metadata after all source report storage is
        // dropped.
        assert_eq!(calls, 1);
        let (schema, hint) = copied.unwrap();
        assert_eq!(schema, r#"{"type":"struct","fields":[]}"#);
        assert_eq!((hint.version(), hint.size()), (0, 7));
        let sidecars = hint.v2_checkpoint().unwrap().sidecar_files().unwrap();
        assert_eq!(sidecars.len(), 1);
        assert_eq!(sidecars[0].path, "leaf.parquet");
        assert_eq!(sidecars[0].size_in_bytes, 13);
        assert_eq!(sidecars[0].modification_time, 23);
    }
}
