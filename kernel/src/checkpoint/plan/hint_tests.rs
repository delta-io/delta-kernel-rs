use std::sync::Arc;

use ::test_utils::table_builder::{LogState, TestTableBuilder};
use rstest::rstest;
use serde_json::{Value, json};

use super::write_tests::{checkpoint_table, file_bytes};
use super::{CHECKPOINT_SCHEMA_THRESHOLD, CheckpointResult};
use crate::arrow::array::StringArray;
use crate::checkpoint::CheckpointWriter;
use crate::checkpoint::tests::assert_checkpoint_integrity_error;
use crate::engine::arrow_data::ArrowEngineData;
use crate::engine::arrow_utils::parse_json_impl;
use crate::engine::sync::SyncEngine;
use crate::expressions::{Expression as Expr, TryFromStructRows, col};
use crate::last_checkpoint_hint::LastCheckpointHint;
use crate::plans::PlanBuilder;
use crate::schema::{DataType, StructField, StructType, ToSchema, schema_ref};
use crate::{Engine, EngineData, KernelResult, Snapshot};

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
    Some(concat!(
        "got -18446744073709551615 (numActions=-9223372036854775808, ",
        "numOfAddFiles=9223372036854775807)"
    ))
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
#[case::multiple_failures(
    [1, 2, -1],
    Some(concat!(
        "Checkpoint statistics are incorrect:\n",
        "\tsizeInBytes must be non-negative, got -1\n",
        "\tnumOfAddFiles (2) exceeds numActions (1)\n",
        "\tAt least 2 non-Add actions are required for protocol and metadata; ",
        "got -1 (numActions=1, numOfAddFiles=2)"
    ))
)]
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
        validation?;
        let stats = result.statistics;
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
        .into_last_checkpoint_hint(writer.snapshot.version(), schema.clone())?;
    // THEN: schemas at the inclusive limit are retained, including non-ASCII field names.
    assert_eq!(hint.checkpoint_schema, included.then_some(schema));
    Ok(())
}

#[rstest]
#[case::invalid_statistics(
    |row: &mut Value| row["statistics"]["numActions"] = json!(-1),
    "Checkpoint statistics are incorrect"
)]
#[case::invalid_root(
    |row: &mut Value| row["root"]["location"] = json!("memory:///wrong.parquet"),
    "Checkpoint root does not match this writer"
)]
#[case::missing_file(|_: &mut Value| {}, "not found")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_validates_results_before_skipping_a_newer_hint(
    #[case] edit: fn(&mut Value),
    #[case] expected_error: &str,
) -> Result<(), Box<dyn std::error::Error>> {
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
    assert!(
        engine
            .storage_handler()
            .head(&writer.checkpoint_path()?)
            .is_err()
    );

    // WHEN: execution returns invalid metadata or describes a missing checkpoint.
    let [mut row] = result_rows(&writer)?;
    edit(&mut row);
    let schema = CheckpointResult::schema_ref().clone();
    let plan = PlanBuilder::values(
        schema_ref! { not_null "json": STRING },
        vec![vec![row.to_string().into()]],
    )?
    .project(Expr::parse_json(col!("json"), schema.clone()), schema)?
    .build()?;
    let result = writer.execute_checkpoint_plan(
        &engine,
        engine.require_plan_executor()?.as_ref(),
        plan,
        schema_ref! { nullable "value": LONG },
    );

    // THEN: validation still fails, and the newer hint is unchanged.
    ::test_utils::assert_result_error_with_message(result, expected_error);
    assert_eq!(file_bytes(&engine, &hint_path)?, previous_hint);
    Ok(())
}
