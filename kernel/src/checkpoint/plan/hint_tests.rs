use std::sync::Arc;

use rstest::rstest;
use serde_json::{Value, json};

use super::write_tests::checkpoint_table;
use super::{CHECKPOINT_SCHEMA_THRESHOLD, CheckpointResult};
use crate::arrow::array::StringArray;
use crate::checkpoint::CheckpointWriter;
use crate::checkpoint::tests::assert_checkpoint_integrity_error;
use crate::engine::arrow_data::ArrowEngineData;
use crate::engine::arrow_utils::parse_json_impl;
use crate::last_checkpoint_hint::LastCheckpointHint;
use crate::plans::PlanResult;
use crate::schema::{DataType, StructField, StructType, ToSchema, schema_ref};
use crate::{EngineData, Error, FileMeta, KernelError, KernelResult};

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

fn data_result(rows: [Value; 1]) -> KernelResult<PlanResult> {
    let batch = parse_json_impl(
        &StringArray::from(rows.map(|row| row.to_string()).to_vec()),
        CheckpointResult::schema_ref().clone(),
    )?;
    Ok(PlanResult::Data(Box::new(std::iter::once(Ok(
        Box::new(ArrowEngineData::new(batch)) as Box<dyn EngineData>,
    )))))
}

#[rstest]
#[case::negative_actions(false, [-1, 0, 17], Some("Invalid checkpoint statistics"))]
#[case::negative_adds(false, [1, -1, 17], Some("Invalid checkpoint statistics"))]
#[case::too_many_adds(false, [1, 2, 17], Some("Invalid checkpoint statistics"))]
#[case::too_few_non_adds(false, [2, 1, 17], Some("Invalid checkpoint statistics"))]
#[case::empty_boundary(false, [2, 0, 17], None)]
#[case::negative_bytes(false, [1, 0, -1], Some("Invalid checkpoint statistics"))]
#[case::short_bytes(false, [2, 0, 16], Some("Checkpoint byte count does not match root file"))]
#[case::long_bytes(false, [2, 0, 18], Some("Checkpoint byte count does not match root file"))]
#[case::v2_too_few_non_adds(true, [3, 1, 17], Some("Invalid checkpoint statistics"))]
#[case::v2_empty_boundary(true, [3, 0, 17], None)]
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
    // WHEN: the writer validates the complete result before returning hint bytes.
    let bytes = writer
        .checkpoint_hint_from_result(data_result(rows)?, schema_ref! { nullable "value": LONG })
        .map(|(_, bytes)| bytes);
    // THEN: inconsistent inputs fail with a Delta integrity error; valid inputs describe the hint.
    if let Some(message) = expected_error {
        assert_checkpoint_integrity_error(bytes.unwrap_err(), writer.snapshot.version(), message);
    } else {
        let hint: LastCheckpointHint = serde_json::from_slice(&bytes?)?;
        assert_eq!(hint.size, counts[0]);
        assert_eq!(hint.num_of_add_files, Some(counts[1]));
        assert_eq!(hint.size_in_bytes, Some(counts[2]));
        assert!(hint.v2_checkpoint.is_none());
    }
    Ok(())
}

#[rstest]
fn checkpoint_statistics_decoder_preserves_late_errors(
    #[values(false, true)] v2: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: complete result data followed by a stream error.
    let (_table, snapshot, engine) = checkpoint_table(v2, "empty", None)?;
    let writer = snapshot.create_checkpoint_writer(&engine)?;
    let batches = data_result(result_rows(&writer)?)?
        .into_data()?
        .chain(std::iter::once(Err(KernelError::generic(
            "late checkpoint result error",
        ))));
    // WHEN: the writer consumes the complete result stream.
    let error = writer
        .checkpoint_hint_from_result(
            PlanResult::Data(Box::new(batches)),
            schema_ref! { nullable "value": LONG },
        )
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
    let error = writer
        .checkpoint_hint_from_result(data_result(rows)?, schema_ref! { nullable "value": LONG })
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
    let error = writer
        .checkpoint_hint_from_result(data_result(rows)?, schema_ref! { nullable "value": LONG })
        .unwrap_err();
    assert_checkpoint_integrity_error(
        error,
        writer.snapshot.version(),
        "Expected one protocol and metadata action",
    );
    Ok(())
}

#[rstest]
#[case::missing(true, Value::Null, 0)]
#[case::missing_payload(true, Value::Null, 1)]
#[case::missing_count(true, json!({"version":0}), 0)]
#[case::duplicate(true, json!({"version":0}), 2)]
#[case::wrong_version(true, json!({"version":1}), 1)]
#[case::unexpected_payload(false, json!({"version":0}), 0)]
#[case::unexpected_count(false, Value::Null, 1)]
fn checkpoint_result_rejects_mismatched_checkpoint_metadata(
    #[case] v2: bool,
    #[case] metadata: Value,
    #[case] count: i64,
) -> Result<(), Box<dyn std::error::Error>> {
    let (_table, snapshot, engine) = checkpoint_table(v2, "empty", None)?;
    let writer = snapshot.create_checkpoint_writer(&engine)?;
    let mut rows = result_rows(&writer)?;
    rows[0]["checkpointMetadata"] = metadata;
    rows[0]["numCheckpointMetadata"] = json!(count);
    let error = writer
        .checkpoint_hint_from_result(data_result(rows)?, schema_ref! { nullable "value": LONG })
        .unwrap_err();
    assert_checkpoint_integrity_error(
        error,
        writer.snapshot.version(),
        "Checkpoint metadata does not match this writer",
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
