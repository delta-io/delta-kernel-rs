use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use ::test_utils::table_builder::{FeatureSet, LogState, TestTableBuilder};
use rstest::rstest;
use serde_json::{Value, json};

use super::write_tests::{checkpoint_table, file_bytes};
use super::{CHECKPOINT_SCHEMA_THRESHOLD, CheckpointResult};
use crate::arrow::array::StringArray;
use crate::checkpoint::{CheckpointWriter, SelectedCheckpointType};
use crate::engine::arrow_data::ArrowEngineData;
use crate::engine::arrow_utils::parse_json_impl;
use crate::engine::sync::SyncEngine;
use crate::engine::{CountingEngine, DelegatingEngine};
use crate::expressions::TryFromStructRows;
use crate::last_checkpoint_hint::LastCheckpointHint;
use crate::metrics::{
    CheckpointSource, DeclarativeCheckpointHintWriteOutcome as HintOutcome,
    DeclarativeCheckpointWriteOutcome as WriteOutcome, MetricEvent, MetricId,
};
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
        "numProtocols": 1, "numMetadata": 1, "numRemoves": 0, "numSidecars": 0,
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
#[case::short_bytes(
    [2, 0, 16],
    Some("Checkpoint byte count does not match root file: statistics=16, root=17")
)]
#[case::long_bytes(
    [2, 0, 18],
    Some("Checkpoint byte count does not match root file: statistics=18, root=17")
)]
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
    let validation = result.validate(&writer);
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
#[case::negative_removes([2, 0, 17], -1, 0, Some("numRemoves must be non-negative, got -1"))]
#[case::missing_checkpoint_metadata([2, 0, 17], 0, 0, Some("At least 3 non-Add actions"))]
#[case::too_many_removes([3, 0, 17], 1, 0, Some("Remove count exceeds available"))]
#[case::sidecars_bytes_equal_root([4, 1, 17], 0, 1, Some("Checkpoint byte count"))]
#[case::sidecars_bytes_below_root([4, 1, 16], 0, 1, Some("Checkpoint byte count"))]
#[case::v2_empty_with_zero_sidecars([3, 0, 17], 0, 0, None)]
#[case::v2_with_sidecars([6, 1, 25], 1, 2, None)]
fn checkpoint_statistics_decoder_validates_removes_and_sidecars(
    #[case] counts: [i64; 3],
    #[case] num_removes: i64,
    #[case] num_sidecars: i64,
    #[case] expected_error: Option<&str>,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a V2 result with varying remove counts and sidecar byte totals.
    let (_table, snapshot, engine) = checkpoint_table("v2_empty", None)?;
    let writer = snapshot.create_checkpoint_writer(&engine)?;
    let mut rows = result_rows(&writer)?;
    rows[0]["statistics"] =
        json!({"numActions": counts[0], "numOfAddFiles": counts[1], "sizeInBytes": counts[2]});
    rows[0]["numRemoves"] = json!(num_removes);
    rows[0]["numSidecars"] = json!(num_sidecars);
    // WHEN: the writer validates the decoded result.
    let validation = checkpoint_result(rows)?.validate(&writer);
    // THEN: invalid totals fail integrity checks and valid statistics are preserved.
    if let Some(message) = expected_error {
        assert_checkpoint_integrity_error(validation.unwrap_err(), 0, message);
    } else {
        let stats = validation?;
        assert_eq!(
            [
                stats.num_actions,
                stats.num_of_add_files,
                stats.size_in_bytes
            ],
            counts
        );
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
    let error = checkpoint_result(rows)?.validate(&writer).unwrap_err();
    // THEN: the failure identifies checkpoint integrity at this writer's version.
    assert_checkpoint_integrity_error(error, writer.snapshot.version(), expected_error);
    Ok(())
}

#[rstest]
#[case::missing_protocol(0, 1, Some("protocol"))]
#[case::duplicate_protocol(2, 1, None)]
#[case::missing_metadata(1, 0, Some("metaData"))]
#[case::duplicate_metadata(1, 2, None)]
#[case::null_protocol(1, 1, Some("protocol"))]
#[case::null_metadata(1, 1, Some("metaData"))]
fn checkpoint_result_requires_one_protocol_and_metadata(
    #[case] num_protocols: i64,
    #[case] num_metadata: i64,
    #[case] null_payload: Option<&str>,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: aggregate counts with absent payloads or duplicate actions.
    let (_table, snapshot, engine) = checkpoint_table("empty", None)?;
    let writer = snapshot.create_checkpoint_writer(&engine)?;
    let mut rows = result_rows(&writer)?;
    rows[0]["numProtocols"] = json!(num_protocols);
    rows[0]["numMetadata"] = json!(num_metadata);
    if let Some(field) = null_payload {
        rows[0][field] = Value::Null;
    }
    // WHEN: the typed result is decoded and validated.
    let error = checkpoint_result(rows)?.validate(&writer).unwrap_err();
    // THEN: each inconsistency reports checkpoint integrity with the actual counts.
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
        .validate(&writer)?
        .into_last_checkpoint_hint(writer.snapshot.version(), schema.clone())?;
    // THEN: schemas at the inclusive limit are retained, including non-ASCII field names.
    assert_eq!(hint.checkpoint_schema, included.then_some(schema));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_invalid_result_leaves_hint_unchanged() -> Result<(), Box<dyn std::error::Error>>
{
    // GIVEN: an existing hint and an executor returning duplicate protocol counts after writing.
    let (_table, snapshot, inner) = checkpoint_table("predecessor", None)?;
    let writer = snapshot.create_checkpoint_writer(&inner)?;
    let hint_path = LastCheckpointHint::path(&writer.snapshot.log_segment().log_root)?;
    let previous = file_bytes(&inner, &hint_path)?;
    let mut rows = result_rows(&writer)?;
    rows[0]["numProtocols"] = json!(2);
    let executor = Arc::new(InvalidCheckpointResult {
        inner: inner.require_plan_executor()?,
        rows,
        late_stream_error: false,
        hint_writes: AtomicUsize::new(0),
    });
    let engine = DelegatingEngine::new(Arc::new(inner)).with_plan_executor(executor.clone());

    // WHEN: the public write API receives the inconsistent completed result.
    let error = writer.write_declarative_checkpoint(&engine).unwrap_err();

    // THEN: the data remains, but validation prevents any hint write.
    assert_checkpoint_integrity_error(error, writer.snapshot.version(), "received protocol=2");
    assert_eq!(executor.hint_writes.load(Ordering::SeqCst), 0);
    assert_eq!(file_bytes(&engine, &hint_path)?, previous);
    assert!(!file_bytes(&engine, &writer.checkpoint_path()?)?.is_empty());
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
#[case::v2_sidecars("v2_mixed")]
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
    // THEN: the old hint is unchanged, or no hint was created.
    if let Some(previous) = previous {
        assert_eq!(file_bytes(&engine, &hint_path)?, previous);
    } else {
        assert!(engine.storage_handler().head(&hint_path).is_err());
    }

    Ok(())
}

#[rstest]
#[case::empty("empty", "success", "written")]
#[case::mixed("mixed", "success", "written")]
#[case::predecessor("predecessor", "success", "written")]
#[case::no_executor("no_executor", "planning_error", "not_attempted")]
#[case::known("known", "file_already_exists", "not_attempted")]
#[case::known_no_executor("known_no_executor", "planning_error", "not_attempted")]
#[case::v2("v2", "success", "written")]
#[case::v2_known("v2_known", "file_already_exists", "not_attempted")]
#[case::v2_no_executor("v2_no_executor", "planning_error", "not_attempted")]
#[case::v2_predecessor("v2_predecessor", "success", "written")]
#[case::lookup("lookup", "planning_error", "not_attempted")]
#[case::invalid_counts("invalid_counts", "validation_error", "not_attempted")]
#[case::null_protocol("null_protocol", "validation_error", "not_attempted")]
#[case::null_metadata("null_metadata", "validation_error", "not_attempted")]
#[case::late_stream("late_stream", "execution_error", "not_attempted")]
#[case::hint_failure("hint_failure", "hint_error", "error")]
#[case::hint_failure_existing("hint_failure_existing", "hint_error", "error")]
#[case::newer_hint("newer_hint", "success", "skipped_newer")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_reports_real_write_and_retry(
    #[case] scenario: &str,
    #[case] first_outcome: &str,
    #[case] first_hint: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: real checkpoint inputs, with only the selected operation boundary made to fail.
    let state = match scenario {
        "predecessor"
        | "lookup"
        | "invalid_counts"
        | "null_protocol"
        | "null_metadata"
        | "late_stream"
        | "hint_failure_existing" => "predecessor",
        "v2_predecessor" => "v2_predecessor",
        "empty" | "no_executor" | "known" | "known_no_executor" => "empty",
        _ => "mixed",
    };
    let v2 = scenario.starts_with("v2");
    let has_predecessor = matches!(state, "predecessor" | "v2_predecessor");
    let no_executor = scenario.ends_with("no_executor");
    let (table, mut snapshot, inner) = if v2 && scenario != "v2_predecessor" {
        let table = TestTableBuilder::new()
            .with_features(FeatureSet::new().v2_checkpoint())
            .with_log_state(
                LogState::with_latest_version(0)
                    .maybe_with_checkpoint_at((scenario != "v2").then_some(0)),
            )
            .build()?;
        let engine = SyncEngine::new_with_store(table.store().clone());
        let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
        (table, snapshot, engine)
    } else {
        checkpoint_table(state, None)?
    };
    let log = snapshot.log_segment().log_root.clone();
    let hint_path = LastCheckpointHint::path(&log)?;
    if matches!(scenario, "known" | "known_no_executor" | "newer_hint") {
        snapshot
            .clone()
            .create_checkpoint_writer(&inner)?
            .write_declarative_checkpoint(&inner)?;
        let builder = Snapshot::builder_for(table.table_root());
        snapshot = if scenario == "newer_hint" {
            builder.at_version(1).build(&inner)?
        } else {
            builder.build(&inner)?
        };
    }
    let mut missing_path = None;
    if scenario == "lookup" {
        inner.storage_handler().delete(&hint_path)?;
        snapshot = Snapshot::builder_for(table.table_root()).build(&inner)?;
        let input = &snapshot.log_segment().listed.checkpoint_parts[0]
            .location
            .location;
        missing_path =
            Some(crate::object_store::path::Path::from_url_path(input.path())?.to_string());
        inner.storage_handler().delete(input)?;
    }
    let mut expected_hint = inner
        .storage_handler()
        .head(&hint_path)
        .ok()
        .map(|_| file_bytes(&inner, &hint_path))
        .transpose()?;
    let planned = !matches!(first_outcome, "planning_error" | "file_already_exists");
    let predecessor_version = snapshot.log_segment().checkpoint_version;
    let start_version = predecessor_version.map_or(0, |version| version + 1);
    let mut json_bytes = 0;
    if planned {
        for version in start_version..=snapshot.version() {
            json_bytes += inner
                .storage_handler()
                .head(&log.join(&format!("{version:020}.json"))?)?
                .size;
        }
    }
    if v2 {
        // The file and non-file branches each replay the commit range.
        json_bytes *= 2;
    }
    let parquet_bytes: u64 = if has_predecessor && scenario != "lookup" {
        let info = snapshot.checkpoint_info(&inner)?.unwrap();
        if planned {
            snapshot.log_segment().listed.checkpoint_parts[0]
                .location
                .size
                + info.sidecars.iter().map(|file| file.size).sum::<u64>()
        } else {
            0
        }
    } else {
        0
    };
    let writer = snapshot.clone().create_checkpoint_writer(&inner)?;
    let counted = Arc::new(CountingEngine::new(Arc::new(inner)));
    let mut engine = DelegatingEngine::new(counted.clone());
    let invalid = match scenario {
        "invalid_counts" | "null_protocol" | "null_metadata" | "late_stream" => {
            let mut rows = result_rows(&writer)?;
            match scenario {
                "invalid_counts" => rows[0]["numProtocols"] = json!(2),
                "null_protocol" => rows[0]["protocol"] = Value::Null,
                "null_metadata" => rows[0]["metaData"] = Value::Null,
                _ => {}
            }
            let executor = Arc::new(InvalidCheckpointResult {
                inner: counted.require_plan_executor()?,
                rows,
                late_stream_error: scenario == "late_stream",
                hint_writes: AtomicUsize::new(0),
            });
            engine = engine.with_plan_executor(executor.clone());
            Some(executor)
        }
        "hint_failure" | "hint_failure_existing" => {
            engine = engine.with_plan_executor(Arc::new(FailHintWrite {
                inner: counted.require_plan_executor()?,
            }));
            None
        }
        _ => None,
    };
    if no_executor {
        engine = engine.without_plan_executor();
    }
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let mut previous_id = None;
    let mut checkpoint_bytes = None;

    for attempt in 0..2 {
        // WHEN: the same writer is called twice, including collisions after a completed data write.
        let outcome = if attempt == 0 {
            first_outcome
        } else if first_outcome == "planning_error" {
            "planning_error"
        } else {
            "file_already_exists"
        };
        let result = writer.write_declarative_checkpoint(&engine);
        // THEN: failures retain their original error, rather than an error inferred from metrics.
        match outcome {
            "success" => result?,
            "file_already_exists" => {
                assert!(matches!(result.unwrap_err(), Error::Kernel(error)
                    if matches!(error.without_backtrace(), KernelError::FileAlreadyExists(_))));
            }
            "validation_error" => assert_checkpoint_integrity_error(
                result.unwrap_err(),
                snapshot.version(),
                match scenario {
                    "null_protocol" => "protocol payload present=false",
                    "null_metadata" => "metadata payload present=false",
                    _ => "received protocol=2",
                },
            ),
            "execution_error" | "hint_error" => {
                let message = if outcome == "execution_error" {
                    "late result failure"
                } else {
                    "hint publication failure"
                };
                assert!(matches!(result.unwrap_err(), Error::Kernel(error)
                    if matches!(error.without_backtrace(), KernelError::Generic(actual)
                        if actual == message)));
            }
            "planning_error" if scenario == "lookup" => {
                assert!(matches!(result.unwrap_err(), Error::Kernel(error)
                    if matches!(error.without_backtrace(), KernelError::FileNotFound(path)
                        if Some(path) == missing_path.as_ref())));
            }
            "planning_error" => {
                ::test_utils::assert_result_error_with_message(
                    result,
                    "does not provide a PlanExecutor",
                );
            }
            _ => panic!("unexpected test outcome: {outcome}"),
        }
        let reports: Vec<_> = reporter
            .events()
            .into_iter()
            .filter_map(|event| match event {
                MetricEvent::DeclarativeCheckpointWriteCompleted(report) => Some(report),
                _ => None,
            })
            .collect();
        assert_eq!(reports.len(), attempt + 1, "one report per public call");
        let report = reports.last().unwrap();
        let (ctx, planning) = (&report.ctx, &report.planning);
        let (output, hint) = match &report.outcome {
            WriteOutcome::CheckpointWritten { output, hint } => (Some(output), Some(hint)),
            _ => (None, None),
        };
        let hint_metrics = hint.map(|hint| match hint {
            HintOutcome::Written(metrics)
            | HintOutcome::SkippedNewer(metrics)
            | HintOutcome::Failed(metrics) => metrics,
        });
        assert_eq!(report.outcome.as_ref(), outcome);
        assert_ne!(ctx.operation_id, MetricId::nil());
        assert_ne!(Some(ctx.operation_id), previous_id);
        previous_id = Some(ctx.operation_id);
        assert_eq!(
            ctx.table_id.as_deref(),
            Some(snapshot.table_configuration().metadata().id())
        );
        assert_eq!(
            ctx.table_path.as_deref(),
            Some(snapshot.table_root().as_str())
        );
        assert!(ctx.correlation_id.is_none());
        assert_eq!(report.version, snapshot.version());
        assert_eq!(
            report.checkpoint_type,
            if v2 {
                SelectedCheckpointType::V2
            } else {
                SelectedCheckpointType::V1
            }
        );
        assert!(
            report.duration_ns
                >= planning.duration_ns
                    + report.execution_duration_ns
                    + hint_metrics.map_or(0, |metrics| metrics.duration_ns)
        );
        assert_eq!(planning.num_plan_nodes > 0, planned);
        assert_eq!(
            (planning.total_json_bytes, planning.total_parquet_bytes),
            (json_bytes, parquet_bytes)
        );
        assert_eq!(
            (planning.commit_start_version, planning.commit_end_version),
            (
                planned.then_some(start_version),
                planned.then_some(snapshot.version())
            )
        );
        if has_predecessor {
            let checkpoint = planning.input_checkpoint.as_ref().unwrap();
            assert_eq!(checkpoint.version, predecessor_version.unwrap());
            assert!(planning.duration_ns >= checkpoint.duration_ns);
            assert_eq!(checkpoint.sidecar_footer_calls, 0);
            if scenario == "lookup" {
                assert_eq!(checkpoint.source, Some(CheckpointSource::Resolved));
                assert!(checkpoint.info.is_none());
                assert!(checkpoint.root_footer_calls + checkpoint.metadata_query_calls > 0);
            } else {
                assert_eq!(checkpoint.source, Some(CheckpointSource::SnapshotCache));
                assert!(checkpoint.info.is_some());
                assert_eq!(
                    checkpoint.root_footer_calls + checkpoint.metadata_query_calls,
                    0
                );
            }
        } else {
            assert!(planning.input_checkpoint.is_none());
        }
        if !planned {
            assert_eq!(report.execution_duration_ns, 0);
            if scenario != "lookup" {
                counted.assert_no_io();
                assert_eq!(planning.duration_ns, 0);
            }
        }
        let validated = attempt == 0 && matches!(outcome, "success" | "hint_error");
        if validated {
            let write = output.unwrap();
            let hint = hint.unwrap();
            let metrics = hint_metrics.unwrap();
            let stored = file_bytes(&engine, &writer.checkpoint_path()?)?;
            assert!(!stored.is_empty());
            checkpoint_bytes = Some(stored.clone());
            let sidecars = if scenario == "v2_predecessor" {
                Snapshot::builder_for(table.table_root())
                    .build(&engine)?
                    .checkpoint_info(&engine)?
                    .unwrap()
                    .sidecars
                    .clone()
            } else {
                [].into()
            };
            let sidecar_bytes: u64 = sidecars.iter().map(|file| file.size).sum();
            let counts = match scenario {
                "empty" => (2, 0),
                "v2" => (3, 0),
                "v2_predecessor" => (7 + sidecars.len() as u64, 1),
                "newer_hint" => (3, 1),
                _ => (6, 1),
            };
            assert_eq!((write.num_actions, write.num_add_files), counts);
            assert_eq!(write.size_in_bytes, stored.len() as u64 + sidecar_bytes);
            assert_eq!(hint.as_ref(), first_hint);
            match first_hint {
                "written" => {
                    let bytes = file_bytes(&engine, &hint_path)?;
                    assert_eq!(metrics.serialized_size_bytes, bytes.len() as u64);
                    expected_hint = Some(bytes);
                }
                "error" => assert!(metrics.serialized_size_bytes > 0),
                "skipped_newer" => assert_eq!(metrics.serialized_size_bytes, 0),
                _ => panic!("validated profiles must reach hint handling"),
            }
        } else {
            assert!(output.is_none(), "failed data has no validated output");
            assert!(hint.is_none(), "failed data never reaches hint handling");
            if attempt == 0 {
                assert_eq!(first_hint, "not_attempted");
            }
        }
        if planned && checkpoint_bytes.is_none() {
            checkpoint_bytes = Some(file_bytes(&engine, &writer.checkpoint_path()?)?);
        }
    }
    // THEN: failed validation, publication and retries preserve data and any previous hint.
    if let Some(executor) = invalid {
        assert_eq!(executor.hint_writes.load(Ordering::SeqCst), 0);
    }
    if let Some(bytes) = checkpoint_bytes {
        assert!(!bytes.is_empty());
        assert_eq!(file_bytes(&engine, &writer.checkpoint_path()?)?, bytes);
    }
    if let Some(expected) = expected_hint {
        assert_eq!(file_bytes(&engine, &hint_path)?, expected);
    } else {
        assert!(engine.storage_handler().head(&hint_path).is_err());
    }
    Ok(())
}
