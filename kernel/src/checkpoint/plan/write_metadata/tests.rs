use std::sync::Arc;

use rstest::rstest;
use serde_json::{Value, json};

use super::super::result::RESULT_SCHEMA;
use super::super::write_tests::checkpoint_table;
use super::CHECKPOINT_SCHEMA_THRESHOLD;
use crate::arrow::array::StringArray;
use crate::checkpoint::CheckpointWriter;
use crate::checkpoint::tests::assert_checkpoint_integrity_error;
use crate::engine::arrow_data::ArrowEngineData;
use crate::engine::arrow_utils::parse_json_impl;
use crate::last_checkpoint_hint::LastCheckpointHint;
use crate::plans::PlanResult;
use crate::schema::{DataType, StructField, StructType, schema, schema_ref};
use crate::{EngineData, Error, FileMeta, KernelError, KernelResult};

fn result_rows(writer: &CheckpointWriter) -> KernelResult<[Value; 4]> {
    Ok([
        json!({"statistics": {"numActions": 2, "numOfAddFiles": 0, "sizeInBytes": 17}}),
        json!({"root": {"location": writer.checkpoint_path()?, "size": 17, "lastModified": 19, "numOfRemoveFiles": 0,
            "checkpointSchema": serde_json::to_string(&schema! { nullable "value": LONG })?}}),
        json!({"protocol": writer.snapshot.table_configuration().protocol()}),
        json!({"metaData": writer.snapshot.table_configuration().metadata()}),
    ])
}

fn data_result(rows: [Value; 4]) -> KernelResult<PlanResult> {
    let batch = parse_json_impl(
        &StringArray::from(rows.map(|row| row.to_string()).to_vec()),
        RESULT_SCHEMA.clone(),
    )?;
    Ok(PlanResult::Data(Box::new(std::iter::once(Ok(
        Box::new(ArrowEngineData::new(batch)) as Box<dyn EngineData>,
    )))))
}

#[rstest]
#[case::negative_actions([-1, 0, 17], Some("Invalid checkpoint statistics"))]
#[case::negative_adds([1, -1, 17], Some("Invalid checkpoint statistics"))]
#[case::too_many_adds([1, 2, 17], Some("Invalid checkpoint statistics"))]
#[case::too_few_non_adds([2, 1, 17], Some("Invalid checkpoint statistics"))]
#[case::empty_boundary([2, 0, 17], None)]
#[case::negative_bytes([1, 0, -1], Some("Invalid checkpoint statistics"))]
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
    // WHEN: the writer validates the complete result before returning hint bytes.
    let bytes = writer
        .checkpoint_info_from_result(data_result(rows)?)
        .map(|info| info.hint_bytes.unwrap());
    // THEN: inconsistent inputs fail with a Delta integrity error; valid inputs describe the hint.
    if let Some(message) = expected_error {
        assert_checkpoint_integrity_error(bytes.unwrap_err(), writer.snapshot.version(), message);
    } else {
        let hint: LastCheckpointHint = serde_json::from_slice(&bytes?)?;
        assert_eq!(hint.size, counts[0]);
        assert_eq!(hint.num_of_add_files, Some(counts[1]));
        assert_eq!(hint.size_in_bytes, Some(counts[2]));
    }
    Ok(())
}

#[test]
fn checkpoint_statistics_decoder_preserves_late_errors() -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: complete result data followed by a stream error.
    let (_table, snapshot, engine) = checkpoint_table("empty", None)?;
    let writer = snapshot.create_checkpoint_writer(&engine)?;
    let batches = data_result(result_rows(&writer)?)?
        .into_data()?
        .chain(std::iter::once(Err(KernelError::generic(
            "late checkpoint result error",
        ))));
    // WHEN: the writer consumes the complete result stream.
    let error = writer
        .checkpoint_info_from_result(PlanResult::Data(Box::new(batches)))
        .unwrap_err();
    // THEN: no hint is returned and the source error retains its type and message.
    assert!(matches!(&error, Error::Kernel(_)));
    assert!(error.to_string().contains("late checkpoint result error"));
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
#[case::malformed_name("not-a-log-file.parquet", 17, "Invalid checkpoint root file")]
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
    rows[1]["root"]["location"] = json!(writer.snapshot.log_segment().log_root.join(path)?);
    rows[1]["root"]["size"] = json!(size);
    // WHEN: the writer validates the descriptor before returning a hint.
    let error = writer
        .checkpoint_info_from_result(data_result(rows)?)
        .unwrap_err();
    // THEN: the failure identifies checkpoint integrity at this writer's version.
    assert_checkpoint_integrity_error(error, writer.snapshot.version(), expected_error);
    Ok(())
}

#[rstest]
#[case::negative(-1)]
#[case::too_many(1)]
#[case::overflow(i64::MAX)]
fn checkpoint_statistics_decoder_rejects_invalid_remove_count(
    #[case] num_removes: i64,
) -> Result<(), Box<dyn std::error::Error>> {
    let (_table, snapshot, engine) = checkpoint_table("empty", None)?;
    let writer = snapshot.create_checkpoint_writer(&engine)?;
    let mut rows = result_rows(&writer)?;
    rows[1]["root"]["numOfRemoveFiles"] = json!(num_removes);
    let error = writer
        .checkpoint_info_from_result(data_result(rows)?)
        .unwrap_err();
    assert_checkpoint_integrity_error(
        error,
        writer.snapshot.version(),
        "Invalid checkpoint Remove count",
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
    // WHEN: the writer serializes the hint at this schema-size boundary.
    let bytes = writer.serialize_checkpoint_hint(
        &crate::checkpoint::LastCheckpointHintStats {
            num_actions: 2,
            num_of_add_files: 0,
            size_in_bytes: 17,
        },
        &FileMeta::new(writer.checkpoint_path()?, 19, 17),
        schema.clone(),
    )?;
    // THEN: schemas at the inclusive limit are retained, including non-ASCII field names.
    let hint: LastCheckpointHint = serde_json::from_slice(&bytes)?;
    assert_eq!(hint.checkpoint_schema, included.then_some(schema));
    Ok(())
}
