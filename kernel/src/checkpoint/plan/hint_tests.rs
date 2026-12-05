use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use ::test_utils::table_builder::{LogState, TestTableBuilder};
use rstest::rstest;
use serde_json::{Value, json};

use super::write_tests::{checkpoint_table, file_bytes};
use super::{CHECKPOINT_SCHEMA_THRESHOLD, CheckpointResult};
use crate::arrow::array::StringArray;
use crate::checkpoint::{CheckpointWriter, SelectedCheckpointType};
use crate::engine::DelegatingEngine;
use crate::engine::arrow_data::ArrowEngineData;
use crate::engine::arrow_utils::parse_json_impl;
use crate::engine::sync::SyncEngine;
use crate::expressions::TryFromStructRows;
use crate::last_checkpoint_hint::LastCheckpointHint;
use crate::metrics::{CheckpointHintWriteOutcome, CheckpointWriteReportOutcome, MetricEvent};
use crate::plans::{IoOperation, Operation, PlanExecutor, PlanResult};
use crate::schema::{DataType, StructField, StructType, ToSchema, schema_ref};
use crate::unit_test_utils::{CapturingReporter, install_thread_local_metrics_reporter};
use crate::{Engine, EngineData, Error, KernelError, KernelResult, Snapshot, Version};

/// Asserts the condition, version and diagnostic details of a checkpoint integrity failure.
pub(super) fn assert_checkpoint_integrity_error(error: Error, version: Version, message: &str) {
    assert!(error.to_string().contains(message), "{error}");
    let Error::Delta(error) = error else {
        panic!("expected a Delta integrity error, got {error:?}");
    };
    assert_eq!(error.name(), "DELTA_TXN_LOG_FAILED_INTEGRITY");
    assert_eq!(error.sql_state(), Some("XXKDS"));
    assert_eq!(error.parameters()[0].value(), version.to_string());
}

fn result_rows(writer: &CheckpointWriter) -> KernelResult<[Value; 1]> {
    Ok([json!({
        "statistics": {"numActions": 2, "numOfAddFiles": 0, "sizeInBytes": 17},
        "root": {"location": writer.checkpoint_path()?, "size": 17, "lastModified": 19},
        "protocol": writer.snapshot.table_configuration().protocol(),
        "metaData": writer.snapshot.table_configuration().metadata(),
        "numProtocols": 1, "numMetadata": 1,
    })])
}

fn checkpoint_result(rows: [Value; 1]) -> KernelResult<CheckpointResult> {
    let batch = parse_json_impl(
        &StringArray::from(rows.map(|row| row.to_string()).to_vec()),
        CheckpointResult::schema_ref().clone(),
    )?;
    CheckpointResult::collect_batches(std::iter::once(Ok(
        Box::new(ArrowEngineData::new(batch)) as Box<dyn EngineData>
    )))
}

#[rstest]
#[case::negative_actions([-1, 0, 17], Some("numActions must be non-negative, got -1"))]
#[case::minimum_actions(
    [i64::MIN, i64::MAX, 17],
    Some("numActions must be non-negative, got -9223372036854775808")
)]
#[case::negative_adds([1, -1, 17], Some("numOfAddFiles must be non-negative, got -1"))]
#[case::minimum_adds(
    [i64::MAX, i64::MIN, 17],
    Some("numOfAddFiles must be non-negative, got -9223372036854775808")
)]
#[case::too_many_adds([1, 2, 17], Some("numOfAddFiles (2) exceeds numActions (1)"))]
#[case::too_few_non_adds([2, 1, 17], Some("got 1 (numActions=2, numOfAddFiles=1)"))]
#[case::empty_boundary([2, 0, 17], None)]
#[case::maximum_actions_boundary([i64::MAX, i64::MAX - 2, 17], None)]
#[case::negative_bytes([1, 0, -1], Some("sizeInBytes must be non-negative, got -1"))]
#[case::first_failure([1, 2, -1], Some("sizeInBytes must be non-negative, got -1"))]
#[case::short_bytes([2, 0, 16], Some("Checkpoint byte count does not match root file"))]
#[case::long_bytes([2, 0, 18], Some("Checkpoint byte count does not match root file"))]
fn checkpoint_statistics_decoder_validates_counts_and_root(
    #[case] counts: [i64; 3],
    #[case] expected_error: Option<&str>,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a complete result whose counts or byte size may be inconsistent.
    let (_table, snapshot, engine) = checkpoint_table("empty", None)?;
    let writer = snapshot.create_checkpoint_writer(&engine)?;
    let mut rows = result_rows(&writer)?;
    rows[0]["statistics"] =
        json!({"numActions": counts[0], "numOfAddFiles": counts[1], "sizeInBytes": counts[2]});
    // WHEN: the writer validates the complete result.
    let result = checkpoint_result(rows)?;
    let validation = result.validate(writer.snapshot.version(), &writer.checkpoint_path()?);
    // THEN: invalid inputs report integrity failures; valid statistics retain their values.
    if let Some(message) = expected_error {
        assert_checkpoint_integrity_error(
            validation.unwrap_err(),
            writer.snapshot.version(),
            message,
        );
    } else {
        let stats = validation?;
        assert_eq!(stats.num_actions, counts[0]);
        assert_eq!(stats.num_of_add_files, counts[1]);
        assert_eq!(stats.size_in_bytes, counts[2]);
    }
    Ok(())
}

#[rstest]
#[case::wrong_version(
    "00000000000000000001.checkpoint.parquet",
    17,
    "Checkpoint root does not match this writer"
)]
#[case::wrong_directory(
    "other/00000000000000000000.checkpoint.parquet",
    17,
    "Checkpoint root does not match this writer"
)]
#[case::negative_size("00000000000000000000.checkpoint.parquet", -1, "Negative root size")]
#[case::malformed_name(
    "not-a-log-file.parquet",
    17,
    "Checkpoint root does not match this writer"
)]
#[case::commit_file(
    "00000000000000000000.json",
    17,
    "Checkpoint root does not match this writer"
)]
fn checkpoint_statistics_decoder_rejects_invalid_root(
    #[case] path: &str,
    #[case] size: i64,
    #[case] expected_error: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a result with a malformed or mismatched checkpoint descriptor.
    let (_table, snapshot, engine) = checkpoint_table("empty", None)?;
    let writer = snapshot.create_checkpoint_writer(&engine)?;
    let mut rows = result_rows(&writer)?;
    rows[0]["root"]["location"] = json!(writer.snapshot.log_segment().log_root.join(path)?);
    rows[0]["root"]["size"] = json!(size);
    // WHEN: the writer validates the descriptor before returning a hint.
    let error = checkpoint_result(rows)?
        .validate(writer.snapshot.version(), &writer.checkpoint_path()?)
        .unwrap_err();
    // THEN: the failure identifies checkpoint integrity at this writer's version.
    assert_checkpoint_integrity_error(error, writer.snapshot.version(), expected_error);
    Ok(())
}

#[rstest]
#[case::missing_protocol(0, 1)]
#[case::duplicate_protocol(2, 1)]
#[case::missing_metadata(1, 0)]
#[case::duplicate_metadata(1, 2)]
fn checkpoint_result_requires_one_protocol_and_metadata(
    #[case] num_protocols: i64,
    #[case] num_metadata: i64,
) -> Result<(), Box<dyn std::error::Error>> {
    let (_table, snapshot, engine) = checkpoint_table("empty", None)?;
    let writer = snapshot.create_checkpoint_writer(&engine)?;
    let mut rows = result_rows(&writer)?;
    rows[0]["numProtocols"] = json!(num_protocols);
    rows[0]["numMetadata"] = json!(num_metadata);
    let error = checkpoint_result(rows)?
        .validate(writer.snapshot.version(), &writer.checkpoint_path()?)
        .unwrap_err();
    assert_checkpoint_integrity_error(
        error,
        writer.snapshot.version(),
        &format!("received protocol={num_protocols}, metadata={num_metadata}"),
    );
    Ok(())
}

#[rstest]
#[case::below(CHECKPOINT_SCHEMA_THRESHOLD - 1, true)]
#[case::at(CHECKPOINT_SCHEMA_THRESHOLD, true)]
#[case::above(CHECKPOINT_SCHEMA_THRESHOLD + 1, false)]
fn checkpoint_schema_respects_length_limit(
    #[case] length: usize,
    #[case] included: bool,
    #[values("", "雪😀")] prefix: &str,
) -> KernelResult<(), Box<dyn std::error::Error>> {
    // GIVEN: a physical schema with exactly the requested UTF-16 JSON length.
    let empty = schema_ref! { nullable "": STRING };
    let overhead = serde_json::to_string(&empty)?.encode_utf16().count();
    let name = format!(
        "{prefix}{}",
        "x".repeat(length - overhead - prefix.encode_utf16().count())
    );
    let schema = Arc::new(StructType::try_new([StructField::nullable(
        name,
        DataType::STRING,
    )])?);
    let (_table, snapshot, engine) = checkpoint_table("empty", None)?;
    let writer = snapshot.create_checkpoint_writer(&engine)?;
    // WHEN: the result becomes a hint at this schema-size boundary.
    let hint = checkpoint_result(result_rows(&writer)?)?
        .validate(writer.snapshot.version(), &writer.checkpoint_path()?)?
        .into_last_checkpoint_hint(writer.snapshot.version(), schema.clone())?;
    // THEN: schemas at the inclusive limit are retained, including non-ASCII field names.
    assert_eq!(hint.checkpoint_schema, included.then_some(schema));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_preserves_a_newer_hint() -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: an older snapshot that knows about a newer checkpoint hint.
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(2).with_checkpoint_at([2]))
        .build()?;
    let engine = SyncEngine::new_with_store(table.store().clone());
    let snapshot = Snapshot::builder_for(table.table_root())
        .at_version(1)
        .build(&engine)?;
    assert_eq!(snapshot.log_segment().last_checkpoint_version(), Some(2));
    let writer = snapshot.create_checkpoint_writer(&engine)?;
    let hint_path = LastCheckpointHint::path(&writer.snapshot.log_segment().log_root)?;
    let previous_hint = file_bytes(&engine, &hint_path)?;
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    // WHEN: the older snapshot writes its checkpoint.
    writer.write_declarative_checkpoint(&engine)?;

    // THEN: the checkpoint was written and the newer hint is unchanged.
    assert!(!file_bytes(&engine, &writer.checkpoint_path()?)?.is_empty());
    assert_eq!(file_bytes(&engine, &hint_path)?, previous_hint);
    let events = super::write_tests::checkpoint_write_events(&reporter);
    let [MetricEvent::DeclarativeCheckpointWriteCompleted(report)] = events.as_slice() else {
        panic!("expected one successful write report: {events:?}")
    };
    assert_eq!(report.outcome, CheckpointWriteReportOutcome::Success);
    assert_eq!(
        report.hint_outcome,
        CheckpointHintWriteOutcome::SkippedNewer
    );
    assert!(report.num_actions.is_some());
    assert!(report.num_add_files.is_some());
    assert!(report.size_in_bytes.is_some());
    assert!(report.hint_duration_ns.is_some());
    assert_eq!(report.hint_serialized_size_bytes, None);
    Ok(())
}

#[rstest]
#[case::invalid_counts(false)]
#[case::late_stream_error(true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_invalid_result_leaves_hint_unchanged(
    #[case] late_stream_error: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: an existing hint and an executor with invalid counts or a late result-stream error.
    let (_table, snapshot, inner) = checkpoint_table("predecessor", None)?;
    let writer = snapshot.create_checkpoint_writer(&inner)?;
    let hint_path = LastCheckpointHint::path(&writer.snapshot.log_segment().log_root)?;
    let previous = file_bytes(&inner, &hint_path)?;
    let mut rows = result_rows(&writer)?;
    if !late_stream_error {
        rows[0]["numProtocols"] = json!(2);
    }
    let executor = Arc::new(InvalidCheckpointResult {
        inner: inner.require_plan_executor()?,
        rows,
        late_stream_error,
        hint_writes: AtomicUsize::new(0),
    });
    let engine = DelegatingEngine::new(Arc::new(inner)).with_plan_executor(executor.clone());
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());

    // WHEN: the public write API collects the completed batch and any following stream error.
    let error = writer.write_declarative_checkpoint(&engine).unwrap_err();

    // THEN: the original error is preserved and the data remains without any hint write.
    if late_stream_error {
        assert!(
            matches!(error, Error::Kernel(ref error)
            if matches!(error.without_backtrace(), KernelError::Generic(message)
                if message == "late result failure")),
            "{error}"
        );
    } else {
        assert_checkpoint_integrity_error(error, writer.snapshot.version(), "received protocol=2");
    }
    assert_eq!(executor.hint_writes.load(Ordering::SeqCst), 0);
    assert_eq!(file_bytes(&engine, &hint_path)?, previous);
    assert!(!file_bytes(&engine, &writer.checkpoint_path()?)?.is_empty());
    let events = super::write_tests::checkpoint_write_events(&reporter);
    let [MetricEvent::DeclarativeCheckpointWriteFailed(report)] = events.as_slice() else {
        panic!("expected one failed write report: {events:?}")
    };
    assert_eq!(
        report.outcome,
        if late_stream_error {
            CheckpointWriteReportOutcome::ExecutionError
        } else {
            CheckpointWriteReportOutcome::ValidationError
        }
    );
    assert!(report.execution_duration_ns.is_some());
    assert_eq!(report.validation_duration_ns.is_some(), !late_stream_error);
    assert_eq!(
        report.hint_outcome,
        CheckpointHintWriteOutcome::NotAttempted
    );
    assert_eq!(report.hint_duration_ns, None);
    assert_eq!(report.hint_serialized_size_bytes, None);
    assert_eq!(
        (
            report.num_actions,
            report.num_add_files,
            report.size_in_bytes
        ),
        (None, None, None)
    );
    Ok(())
}

struct InvalidCheckpointResult {
    inner: Arc<dyn PlanExecutor>,
    rows: [Value; 1],
    late_stream_error: bool,
    hint_writes: AtomicUsize,
}

impl PlanExecutor for InvalidCheckpointResult {
    fn execute_op(&self, op: Operation) -> KernelResult<PlanResult> {
        let checkpoint_result = matches!(&op, Operation::QueryPlan(plan)
            if plan.schema == *CheckpointResult::schema_ref());
        if matches!(&op, Operation::IoOperation(IoOperation::WriteBytes { .. })) {
            self.hint_writes.fetch_add(1, Ordering::SeqCst);
        }
        let result = self.inner.execute_op(op)?;
        if checkpoint_result && let PlanResult::Data(batches) = result {
            for batch in batches {
                batch?;
            }
            let batch = super::result_tests::result_batch(&self.rows)?;
            let data = Box::new(ArrowEngineData::new(batch)) as Box<dyn EngineData>;
            let error = self
                .late_stream_error
                .then(|| Err(KernelError::generic("late result failure")));
            return Ok(PlanResult::Data(Box::new(
                std::iter::once(Ok(data)).chain(error),
            )));
        }
        Ok(result)
    }
}

struct FailHintWrite {
    inner: Arc<dyn PlanExecutor>,
}

impl PlanExecutor for FailHintWrite {
    fn execute_op(&self, op: Operation) -> KernelResult<PlanResult> {
        if matches!(&op, Operation::IoOperation(IoOperation::WriteBytes { .. })) {
            return Err(KernelError::generic("hint publication failure"));
        }
        self.inner.execute_op(op)
    }
}

#[rstest]
#[case::no_hint("mixed")]
#[case::existing_hint("predecessor")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_hint_publication_failure_leaves_hint_unchanged(
    #[case] state: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a checkpoint executor that fails the first hint write, after writing the data.
    let (_table, snapshot, inner) = checkpoint_table(state, None)?;
    let hint_path = LastCheckpointHint::path(&snapshot.log_segment().log_root)?;
    let previous = (state == "predecessor")
        .then(|| file_bytes(&inner, &hint_path))
        .transpose()?;
    let executor = Arc::new(FailHintWrite {
        inner: inner.require_plan_executor()?,
    });
    let engine = DelegatingEngine::new(Arc::new(inner)).with_plan_executor(executor);
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());

    // WHEN: hint publication fails after the checkpoint data has completed.
    let writer = snapshot.clone().create_checkpoint_writer(&engine)?;
    ::test_utils::assert_result_error_with_message(
        writer.write_declarative_checkpoint(&engine),
        "hint publication failure",
    );
    let path = writer.checkpoint_path()?;
    let data = file_bytes(&engine, &path)?;
    let error = writer.write_declarative_checkpoint(&engine).unwrap_err();
    assert!(matches!(error, Error::Kernel(error)
        if matches!(error.without_backtrace(), KernelError::FileAlreadyExists(_))));
    assert_eq!(file_bytes(&engine, &path)?, data);
    // THEN: the reports retain validated output for hint failure and no output for retry failure.
    let events = super::write_tests::checkpoint_write_events(&reporter);
    let [
        MetricEvent::DeclarativeCheckpointWriteFailed(report),
        MetricEvent::DeclarativeCheckpointWriteFailed(retry),
    ] = events.as_slice()
    else {
        panic!("expected hint failure followed by an existing-file failure: {events:?}")
    };
    assert_eq!(report.checkpoint_type, SelectedCheckpointType::V1);
    assert_eq!(report.outcome, CheckpointWriteReportOutcome::HintError);
    assert!(report.num_actions.is_some());
    assert!(report.num_add_files.is_some());
    assert_eq!(report.size_in_bytes, data.len().try_into().ok());
    assert_eq!(report.hint_outcome, CheckpointHintWriteOutcome::Error);
    assert!(report.hint_duration_ns.is_some());
    assert!(
        report
            .hint_serialized_size_bytes
            .is_some_and(|bytes| bytes > 0)
    );
    assert_eq!(retry.outcome, CheckpointWriteReportOutcome::ExecutionError);
    assert_eq!(
        (retry.num_actions, retry.num_add_files, retry.size_in_bytes),
        (None, None, None)
    );
    // THEN: the old hint is unchanged, or no hint was created.
    if let Some(previous) = previous {
        assert_eq!(file_bytes(&engine, &hint_path)?, previous);
    } else {
        assert!(engine.storage_handler().head(&hint_path).is_err());
    }

    Ok(())
}
