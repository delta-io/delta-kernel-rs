use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use rstest::rstest;
use serde_json::{Value, json};

use super::write_tests::{checkpoint_table, file_bytes};
use super::{CHECKPOINT_SCHEMA_THRESHOLD, CheckpointResult};
use crate::arrow::array::StringArray;
use crate::checkpoint::CheckpointWriter;
use crate::engine::arrow_data::ArrowEngineData;
use crate::engine::arrow_utils::parse_json_impl;
use crate::engine::sync::SyncEngine;
use crate::engine::{CountingEngine, DelegatingEngine};
use crate::expressions::TryFromStructRows;
use crate::last_checkpoint_hint::LastCheckpointHint;
use crate::plans::{IoOperation, Operation, PlanExecutor, PlanResult};
use crate::schema::{DataType, StructField, StructType, ToSchema, schema_ref};
use crate::{Engine, EngineData, Error, FileMeta, KernelError, KernelResult, Version};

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
        "statistics": {"numActions": 2 + i64::from(writer.schema_context.is_v2), "numOfAddFiles": 0, "sizeInBytes": 17},
        "root": {"location": writer.checkpoint_path()?, "size": 17, "lastModified": 19},
        "protocol": writer.snapshot.table_configuration().protocol(),
        "metaData": writer.snapshot.table_configuration().metadata(),
        "numProtocols": 1, "numMetadata": 1,
        "checkpointMetadata": writer.schema_context.is_v2.then(|| json!({"version":writer.version})),
        "numCheckpointMetadata": i64::from(writer.schema_context.is_v2),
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
#[case::negative_actions(false, [-1, 0, 17], Some("numActions must be non-negative, got -1"))]
#[case::minimum_actions(
    false,
    [i64::MIN, i64::MAX, 17],
    Some("numActions must be non-negative, got -9223372036854775808")
)]
#[case::negative_adds(false, [1, -1, 17], Some("numOfAddFiles must be non-negative, got -1"))]
#[case::minimum_adds(
    false,
    [i64::MAX, i64::MIN, 17],
    Some("numOfAddFiles must be non-negative, got -9223372036854775808")
)]
#[case::too_many_adds(false, [1, 2, 17], Some("numOfAddFiles (2) exceeds numActions (1)"))]
#[case::too_few_non_adds(false, [2, 1, 17], Some("got 1 (numActions=2, numOfAddFiles=1)"))]
#[case::empty_boundary(false, [2, 0, 17], None)]
#[case::maximum_actions_boundary(false, [i64::MAX, i64::MAX - 2, 17], None)]
#[case::negative_bytes(false, [1, 0, -1], Some("sizeInBytes must be non-negative, got -1"))]
#[case::first_failure(false, [1, 2, -1], Some("sizeInBytes must be non-negative, got -1"))]
#[case::short_bytes(false, [2, 0, 16], Some("Checkpoint byte count does not match root file"))]
#[case::long_bytes(false, [2, 0, 18], Some("Checkpoint byte count does not match root file"))]
#[case::v2_too_few_non_adds(true, [3, 1, 17], Some("At least 3 non-Add actions"))]
#[case::v2_empty_boundary(true, [3, 0, 17], None)]
#[case::v2_maximum_actions_boundary(true, [i64::MAX, i64::MAX - 3, 17], None)]
#[case::v2_maximum_too_few_non_adds(true, [i64::MAX, i64::MAX - 2, 17], Some("got 2"))]
#[case::v2_negative_actions(true, [i64::MIN, i64::MAX, 17], Some("numActions must be non-negative, got -9223372036854775808"))]
#[case::v2_short_bytes(true, [3, 0, 16], Some("Checkpoint byte count does not match root file"))]
#[case::v2_long_bytes(true, [3, 0, 18], Some("Checkpoint byte count does not match root file"))]
fn checkpoint_statistics_decoder_validates_counts_and_root(
    #[case] v2: bool,
    #[case] counts: [i64; 3],
    #[case] expected_error: Option<&str>,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a complete result whose counts or byte size may be inconsistent.
    let (_table, snapshot, engine) = checkpoint_table(v2, "empty", None)?;
    let writer = snapshot.create_checkpoint_writer(&engine)?;
    let mut rows = result_rows(&writer)?;
    rows[0]["statistics"] =
        json!({"numActions": counts[0], "numOfAddFiles": counts[1], "sizeInBytes": counts[2]});
    // WHEN: the writer validates the complete result.
    let result = checkpoint_result(rows)?;
    let validation = result.validate(
        writer.snapshot.version(),
        &writer.checkpoint_path()?,
        writer.schema_context.is_v2,
    );
    // THEN: invalid inputs report integrity failures; valid statistics retain their values.
    if let Some(message) = expected_error {
        assert_checkpoint_integrity_error(
            validation.unwrap_err(),
            writer.snapshot.version(),
            message,
        );
    } else {
        let (stats, _) = validation?;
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
    #[values(false, true)] v2: bool,
    #[case] path: &str,
    #[case] size: i64,
    #[case] expected_error: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a result with a malformed or mismatched checkpoint descriptor.
    let (_table, snapshot, engine) = checkpoint_table(v2, "empty", None)?;
    let writer = snapshot.create_checkpoint_writer(&engine)?;
    let mut rows = result_rows(&writer)?;
    rows[0]["root"]["location"] = json!(writer.snapshot.log_segment().log_root.join(path)?);
    rows[0]["root"]["size"] = json!(size);
    // WHEN: the writer validates the descriptor before returning a hint.
    let error = checkpoint_result(rows)?
        .validate(
            writer.snapshot.version(),
            &writer.checkpoint_path()?,
            writer.schema_context.is_v2,
        )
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
    #[values(false, true)] v2: bool,
    #[case] num_protocols: i64,
    #[case] num_metadata: i64,
) -> Result<(), Box<dyn std::error::Error>> {
    let (_table, snapshot, engine) = checkpoint_table(v2, "empty", None)?;
    let writer = snapshot.create_checkpoint_writer(&engine)?;
    let mut rows = result_rows(&writer)?;
    rows[0]["numProtocols"] = json!(num_protocols);
    rows[0]["numMetadata"] = json!(num_metadata);
    let error = checkpoint_result(rows)?
        .validate(
            writer.snapshot.version(),
            &writer.checkpoint_path()?,
            writer.schema_context.is_v2,
        )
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
    let (_table, snapshot, engine) = checkpoint_table(false, "empty", None)?;
    let writer = snapshot.create_checkpoint_writer(&engine)?;
    // WHEN: the result becomes a hint at this schema-size boundary.
    let hint = checkpoint_result(result_rows(&writer)?)?
        .validate(writer.snapshot.version(), &writer.checkpoint_path()?, false)?
        .0
        .into_last_checkpoint_hint(writer.snapshot.version(), schema.clone())?;
    // THEN: schemas at the inclusive limit are retained, including non-ASCII field names.
    assert_eq!(hint.checkpoint_schema, included.then_some(schema));
    Ok(())
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_preserves_a_newer_hint(
    #[values(false, true)] v2: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: an older snapshot that knows about a newer checkpoint hint.
    let (_table, snapshot, engine) = checkpoint_table(v2, "newer_hint", None)?;
    assert_eq!(snapshot.log_segment().last_checkpoint_version(), Some(2));
    let writer = snapshot.create_checkpoint_writer(&engine)?;
    let hint_path = LastCheckpointHint::path(&writer.snapshot.log_segment().log_root)?;
    let previous_hint = file_bytes(&engine, &hint_path)?;
    // WHEN: the older snapshot writes its checkpoint.
    writer.write_declarative_checkpoint(&engine)?;

    // THEN: the checkpoint was written and the newer hint is unchanged.
    assert!(!file_bytes(&engine, &writer.checkpoint_path()?)?.is_empty());
    assert_eq!(file_bytes(&engine, &hint_path)?, previous_hint);
    Ok(())
}

#[rstest]
#[case::invalid_protocol(|row: &mut Value| row["numProtocols"] = json!(2), "received protocol=2")]
#[case::invalid_statistics(
    |row: &mut Value| row["statistics"]["numActions"] = json!(-1),
    "numActions must be non-negative"
)]
#[case::invalid_root(
    |row: &mut Value| row["root"]["location"] = json!("memory:///wrong.parquet"),
    "Checkpoint root does not match this writer"
)]
#[case::invalid_checkpoint_metadata(
    |row: &mut Value| row["numCheckpointMetadata"] = json!(-1),
    "Checkpoint metadata does not match this writer"
)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_invalid_result_leaves_hint_unchanged(
    #[values(false, true)] v2: bool,
    #[values(false, true)] newer_hint: bool,
    #[case] edit: fn(&mut Value),
    #[case] expected_error: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: an existing hint and an executor returning invalid metadata after writing the root.
    let state = if newer_hint {
        "newer_hint"
    } else {
        "predecessor"
    };
    let (_table, snapshot, inner) = checkpoint_table(v2, state, None)?;
    if newer_hint {
        assert_eq!(snapshot.log_segment().last_checkpoint_version(), Some(2));
    }
    let writer = snapshot.create_checkpoint_writer(&inner)?;
    let hint_path = LastCheckpointHint::path(&writer.snapshot.log_segment().log_root)?;
    let previous = file_bytes(&inner, &hint_path)?;
    let mut rows = result_rows(&writer)?;
    edit(&mut rows[0]);
    let executor = Arc::new(InvalidCheckpointResult {
        inner: inner.require_plan_executor()?,
        rows,
        execute_write: true,
        hint_writes: AtomicUsize::new(0),
        head_reads: AtomicUsize::new(0),
        head_response: None,
    });
    let engine = DelegatingEngine::new(Arc::new(inner)).with_plan_executor(executor.clone());

    // WHEN: the public write API receives the inconsistent completed result.
    let error = writer.write_declarative_checkpoint(&engine).unwrap_err();

    // THEN: validation precedes newer-hint preservation and prevents every hint write.
    assert_checkpoint_integrity_error(error, writer.snapshot.version(), expected_error);
    assert_eq!(executor.hint_writes.load(Ordering::SeqCst), 0);
    assert_eq!(executor.head_reads.load(Ordering::SeqCst), 0);
    assert_eq!(file_bytes(&engine, &hint_path)?, previous);
    assert!(!file_bytes(&engine, &writer.checkpoint_path()?)?.is_empty());
    Ok(())
}

#[rstest]
#[case::missing(None)]
#[case::different_size(Some(&b"short"[..]))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_reads_v2_root_metadata_before_preserving_a_newer_hint(
    #[values(false, true)] v2: bool,
    #[case] root_bytes: Option<&'static [u8]>,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a newer hint and reported metadata for a missing or differently sized older root.
    let (_table, snapshot, setup) = checkpoint_table(v2, "newer_hint", None)?;
    assert_eq!(snapshot.log_segment().last_checkpoint_version(), Some(2));
    let writer = snapshot.create_checkpoint_writer(&setup)?;
    let hint_path = LastCheckpointHint::path(&writer.snapshot.log_segment().log_root)?;
    let previous = file_bytes(&setup, &hint_path)?;
    if let Some(bytes) = root_bytes {
        setup
            .storage_handler()
            .put(&writer.checkpoint_path()?, bytes.into(), false)?;
    }
    let executor = Arc::new(InvalidCheckpointResult {
        inner: setup.require_plan_executor()?,
        rows: result_rows(&writer)?,
        execute_write: false,
        hint_writes: AtomicUsize::new(0),
        head_reads: AtomicUsize::new(0),
        head_response: None,
    });
    let no_io = CountingEngine::new_no_io(Arc::new(SyncEngine::new()));
    let engine = DelegatingEngine::new(Arc::new(no_io)).with_plan_executor(executor.clone());

    // WHEN: the public API validates that result before preserving the newer hint.
    let result = writer.write_declarative_checkpoint(&engine);

    // THEN: V2 requires the root to exist, while a size difference permits newer-hint preservation.
    if v2 && root_bytes.is_none() {
        ::test_utils::assert_result_error_with_message(result, "not found");
    } else {
        result?;
    }
    assert_eq!(executor.head_reads.load(Ordering::SeqCst), usize::from(v2));
    assert_eq!(executor.hint_writes.load(Ordering::SeqCst), 0);
    assert_eq!(file_bytes(&setup, &hint_path)?, previous);
    Ok(())
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_hint_uses_observed_storage_size_for_v2(
    #[values(false, true)] v2: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: an executor reporting a complete result with a different size from the stored root.
    let (_table, snapshot, setup) = checkpoint_table(v2, "empty", None)?;
    let writer = snapshot.create_checkpoint_writer(&setup)?;
    let hint_path = LastCheckpointHint::path(&writer.snapshot.log_segment().log_root)?;
    let executor = Arc::new(InvalidCheckpointResult {
        inner: setup.require_plan_executor()?,
        rows: result_rows(&writer)?,
        execute_write: true,
        hint_writes: AtomicUsize::new(0),
        head_reads: AtomicUsize::new(0),
        head_response: None,
    });
    let no_io = CountingEngine::new_no_io(Arc::new(SyncEngine::new()));
    let engine = DelegatingEngine::new(Arc::new(no_io)).with_plan_executor(executor.clone());

    // WHEN: the public API writes the checkpoint and publishes its hint.
    writer.write_declarative_checkpoint(&engine)?;

    // THEN: V2 records the observed storage size; V1 retains the completed result's size.
    let stored = setup.storage_handler().head(&writer.checkpoint_path()?)?;
    assert_ne!(stored.size, 17);
    let hint: LastCheckpointHint = serde_json::from_slice(&file_bytes(&setup, &hint_path)?)?;
    assert_eq!(hint.version, writer.snapshot.version());
    assert_eq!(
        hint.size_in_bytes,
        Some(if v2 { stored.size_as_i64()? } else { 17 })
    );
    assert_eq!(executor.head_reads.load(Ordering::SeqCst), usize::from(v2));
    assert_eq!(executor.hint_writes.load(Ordering::SeqCst), 1);
    Ok(())
}

#[rstest]
#[case::empty(|_| vec![], "Expected exactly one checkpoint root")]
#[case::duplicate(
    |file: crate::FileMeta| vec![Ok(file.clone()), Ok(file)],
    "Expected exactly one checkpoint root"
)]
#[case::late_error(
    |file: crate::FileMeta| vec![Ok(file), Err(KernelError::generic("late root metadata error"))],
    "late root metadata error"
)]
#[case::oversized_size(
    |mut file: crate::FileMeta| {
        file.size = i64::MAX as u64 + 1;
        vec![Ok(file)]
    },
    "exceeds i64::MAX"
)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_requires_one_complete_representable_root_metadata_result(
    #[case] response: HeadResponse,
    #[case] expected_error: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a V2 write followed by invalid metadata or an erroneous executor HEAD response.
    let (_table, snapshot, setup) = checkpoint_table(true, "empty", None)?;
    let writer = snapshot.create_checkpoint_writer(&setup)?;
    let hint_path = LastCheckpointHint::path(&writer.snapshot.log_segment().log_root)?;
    let executor = Arc::new(InvalidCheckpointResult {
        inner: setup.require_plan_executor()?,
        rows: result_rows(&writer)?,
        execute_write: true,
        hint_writes: AtomicUsize::new(0),
        head_reads: AtomicUsize::new(0),
        head_response: Some(response),
    });
    let no_io = CountingEngine::new_no_io(Arc::new(SyncEngine::new()));
    let engine = DelegatingEngine::new(Arc::new(no_io)).with_plan_executor(executor.clone());

    // WHEN: the public API verifies the completed root.
    let result = writer.write_declarative_checkpoint(&engine);

    // THEN: malformed results and late errors prevent every hint write.
    ::test_utils::assert_result_error_with_message(result, expected_error);
    assert_eq!(executor.head_reads.load(Ordering::SeqCst), 1);
    assert_eq!(executor.hint_writes.load(Ordering::SeqCst), 0);
    assert!(setup.storage_handler().head(&hint_path).is_err());
    assert!(!file_bytes(&setup, &writer.checkpoint_path()?)?.is_empty());
    Ok(())
}

type HeadResponse = fn(FileMeta) -> Vec<KernelResult<FileMeta>>;

struct InvalidCheckpointResult {
    inner: Arc<dyn PlanExecutor>,
    rows: [Value; 1],
    execute_write: bool,
    hint_writes: AtomicUsize,
    head_reads: AtomicUsize,
    head_response: Option<HeadResponse>,
}

impl PlanExecutor for InvalidCheckpointResult {
    fn execute_op(&self, op: Operation) -> KernelResult<PlanResult> {
        let checkpoint_result = matches!(&op, Operation::QueryPlan(plan)
            if plan.schema == *CheckpointResult::schema_ref());
        if matches!(&op, Operation::IoOperation(IoOperation::WriteBytes { .. })) {
            self.hint_writes.fetch_add(1, Ordering::SeqCst);
        }
        if matches!(&op, Operation::IoOperation(IoOperation::HeadFile { .. })) {
            self.head_reads.fetch_add(1, Ordering::SeqCst);
            let result = self.inner.execute_op(op)?;
            return match self.head_response {
                Some(response) => {
                    let metadata = result.into_file_meta()?.next().unwrap()?;
                    Ok(PlanResult::FileMeta(Box::new(
                        response(metadata).into_iter(),
                    )))
                }
                None => Ok(result),
            };
        }
        if checkpoint_result {
            if self.execute_write {
                for batch in self.inner.execute_op(op)?.into_data()? {
                    batch?;
                }
            }
            let batch = super::result_tests::result_batch(&self.rows)?;
            let data = Box::new(ArrowEngineData::new(batch)) as Box<dyn EngineData>;
            return Ok(PlanResult::Data(Box::new(std::iter::once(Ok(data)))));
        }
        self.inner.execute_op(op)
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
    #[values(false, true)] v2: bool,
    #[case] state: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a checkpoint executor that fails the first hint write, after writing the data.
    let (_table, snapshot, inner) = checkpoint_table(v2, state, None)?;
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
#[case::missing(true, Value::Null, 0)]
#[case::missing_payload(true, Value::Null, 1)]
#[case::missing_count(true, json!({"version":0}), 0)]
#[case::duplicate(true, json!({"version":0}), 2)]
#[case::wrong_version(true, json!({"version":1}), 1)]
#[case::negative_version(true, json!({"version":-1}), 1)]
#[case::unexpected_payload(false, json!({"version":0}), 0)]
#[case::unexpected_count(false, Value::Null, 1)]
fn checkpoint_result_rejects_mismatched_checkpoint_metadata(
    #[case] v2: bool,
    #[case] metadata: Value,
    #[case] count: i64,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: an inline result whose checkpoint metadata payload, count or version disagrees.
    let (_table, snapshot, engine) = checkpoint_table(v2, "empty", None)?;
    let writer = snapshot.create_checkpoint_writer(&engine)?;
    let mut rows = result_rows(&writer)?;
    rows[0]["checkpointMetadata"] = metadata;
    rows[0]["numCheckpointMetadata"] = json!(count);
    // WHEN: the writer validates the result before publishing its hint.
    let error = checkpoint_result(rows)?
        .validate(writer.snapshot.version(), &writer.checkpoint_path()?, v2)
        .unwrap_err();
    // THEN: the mismatch is reported as a Delta integrity failure.
    assert_checkpoint_integrity_error(
        error,
        writer.snapshot.version(),
        "Checkpoint metadata does not match this writer",
    );
    Ok(())
}
