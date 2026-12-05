use std::sync::Arc;

use rstest::rstest;
use serde_json::{Value, json};

use super::CheckpointResult;
use crate::actions::Protocol;
use crate::arrow::array::{AsArray as _, StringArray, StructArray};
use crate::arrow::record_batch::RecordBatch;
use crate::engine::arrow_data::ArrowEngineData;
use crate::engine::arrow_utils::parse_json_impl;
use crate::expressions::TryFromStructRows;
use crate::schema::{DataType, StructField, StructType, ToSchema};
use crate::table_features::TableFeature;
use crate::{EngineData, KernelError, KernelResult, KernelResultIterator};

fn result_rows() -> KernelResult<Vec<Value>> {
    let metadata = serde_json::to_value(crate::checkpoint::tests::create_metadata_action())?;
    Ok(vec![json!({
        "statistics": {"numActions": 2, "numOfAddFiles": 0, "sizeInBytes": 17},
        "root": {
            "location": "memory:///_delta_log/00000000000000000000.checkpoint.parquet",
            "size": 17, "lastModified": 19,
        },
        "protocol": Protocol::try_new_modern(TableFeature::EMPTY_LIST, TableFeature::EMPTY_LIST)?,
        "metaData": metadata["metaData"], "numProtocols": 1, "numMetadata": 1,
        "numCheckpointMetadata": 0,
    })])
}

pub(super) fn result_batch(rows: &[Value]) -> KernelResult<RecordBatch> {
    // Allow malformed required values to reach the typed result decoder.
    let mut fields = Vec::new();
    for field in CheckpointResult::schema_ref().fields() {
        let data_type = match field.data_type() {
            DataType::Struct(nested) => StructType::try_new(
                nested
                    .fields()
                    .map(|child| StructField::nullable(child.name(), child.data_type().clone())),
            )?
            .into(),
            other => other.clone(),
        };
        fields.push(StructField::nullable(field.name(), data_type));
    }
    let schema = Arc::new(StructType::try_new(fields)?);
    parse_json_impl(
        &StringArray::from(rows.iter().map(Value::to_string).collect::<Vec<_>>()),
        schema,
    )
}

fn result_batches(
    batch: RecordBatch,
    rows_per_batch: usize,
) -> impl KernelResultIterator<Box<dyn EngineData>> {
    (0..batch.num_rows())
        .step_by(rows_per_batch)
        .map(move |offset| {
            let len = rows_per_batch.min(batch.num_rows() - offset);
            Ok(Box::new(ArrowEngineData::new(batch.slice(offset, len))) as Box<dyn EngineData>)
        })
}

#[rstest]
#[case::invalid_protocol(|rows: &mut Vec<Value>| rows[0]["protocol"]["minReaderVersion"] = json!(0), "min_reader_version must be >=")]
#[case::null_metadata_format(|rows: &mut Vec<Value>| rows[0]["metaData"]["format"] = Value::Null, "cannot be null")]
#[case::null_metadata_configuration(|rows: &mut Vec<Value>| rows[0]["metaData"]["configuration"] = Value::Null, "cannot be null")]
#[case::missing_statistics(|rows: &mut Vec<Value>| rows[0]["statistics"] = Value::Null, "cannot be null")]
#[case::missing_root(|rows: &mut Vec<Value>| rows[0]["root"] = Value::Null, "cannot be null")]
#[case::missing_action_count(|rows: &mut Vec<Value>| rows[0]["statistics"]["numActions"] = Value::Null, "cannot be null")]
#[case::missing_add_count(|rows: &mut Vec<Value>| rows[0]["statistics"]["numOfAddFiles"] = Value::Null, "cannot be null")]
#[case::missing_byte_count(|rows: &mut Vec<Value>| rows[0]["statistics"]["sizeInBytes"] = Value::Null, "cannot be null")]
#[case::missing_root_location(|rows: &mut Vec<Value>| rows[0]["root"]["location"] = Value::Null, "cannot be null")]
#[case::missing_root_size(|rows: &mut Vec<Value>| rows[0]["root"]["size"] = Value::Null, "cannot be null")]
#[case::missing_root_time(|rows: &mut Vec<Value>| rows[0]["root"]["lastModified"] = Value::Null, "cannot be null")]
#[case::missing_protocol(|rows: &mut Vec<Value>| rows[0]["protocol"] = Value::Null, "cannot be null")]
#[case::missing_metadata(|rows: &mut Vec<Value>| rows[0]["metaData"] = Value::Null, "cannot be null")]
#[case::missing_protocol_count(|rows: &mut Vec<Value>| rows[0]["numProtocols"] = Value::Null, "cannot be null")]
#[case::missing_metadata_count(|rows: &mut Vec<Value>| rows[0]["numMetadata"] = Value::Null, "cannot be null")]
#[case::missing_checkpoint_metadata_count(|rows: &mut Vec<Value>| rows[0]["numCheckpointMetadata"] = Value::Null, "cannot be null")]
#[case::missing_checkpoint_metadata_version(|rows: &mut Vec<Value>| rows[0]["checkpointMetadata"] = json!({"version":null}), "cannot be null")]
fn checkpoint_result_rejects_invalid_payloads(
    #[case] edit: fn(&mut Vec<Value>),
    #[case] expected_error: &str,
) -> KernelResult<()> {
    let mut rows = result_rows()?;
    edit(&mut rows);
    let result = CheckpointResult::collect_batches(result_batches(result_batch(&rows)?, 1));
    ::test_utils::assert_result_error_with_message(result, expected_error);
    Ok(())
}

#[rstest]
#[case::empty(0, false, Some("0 rows"))]
#[case::complete(1, false, None)]
#[case::duplicate(2, false, Some("at least 2 rows"))]
#[case::late_error(1, true, Some("late checkpoint result error"))]
fn checkpoint_result_requires_one_complete_row(
    #[values(false, true)] v2: bool,
    #[case] count: usize,
    #[case] late_error: bool,
    #[case] expected_error: Option<&str>,
    #[values(1, usize::MAX)] rows_per_batch: usize,
) -> KernelResult<()> {
    // GIVEN: result rows with optional duplicates, batch splits or late errors.
    let mut row = result_rows()?.remove(0);
    if v2 {
        row["statistics"]["numActions"] = json!(3);
        row["checkpointMetadata"] = json!({"version":0});
        row["numCheckpointMetadata"] = json!(1);
    }
    let rows = vec![row; count];
    // WHEN: the complete result stream is collected.
    let batches = result_batches(result_batch(&rows)?, rows_per_batch)
        .chain(late_error.then(|| Err(KernelError::generic("late checkpoint result error"))));
    let result = CheckpointResult::collect_batches(batches);
    // THEN: exactly one complete descriptor is required and its payload values are retained.
    if let Some(message) = expected_error {
        ::test_utils::assert_result_error_with_message(result, message);
    } else {
        let result = result?;
        assert_eq!(result.statistics.num_actions, 2 + i64::from(v2));
        assert_eq!(result.statistics.num_of_add_files, 0);
        assert_eq!(result.statistics.size_in_bytes, 17);
        assert_eq!(
            result.root.location,
            rows[0]["root"]["location"].as_str().unwrap()
        );
        assert_eq!(result.root.size, 17);
        assert_eq!(result.root.last_modified, 19);
        assert_eq!(
            result.checkpoint_metadata.map(|metadata| metadata.version),
            v2.then_some(0)
        );
        assert_eq!(result.num_checkpoint_metadata, i64::from(v2));
        assert_eq!(serde_json::to_value(result.protocol)?, rows[0]["protocol"]);
        assert_eq!(serde_json::to_value(result.meta_data)?, rows[0]["metaData"]);
    }
    Ok(())
}

#[rstest]
#[case("statistics")]
#[case("root")]
#[case("protocol")]
#[case("metaData")]
fn checkpoint_result_rejects_hidden_children_of_null_payload(
    #[case] field: &str,
) -> KernelResult<()> {
    // GIVEN: a NULL required payload whose children still contain values.
    let batch = result_batch(&result_rows()?)?;
    let index = batch.schema().index_of(field)?;
    let payload = batch.column(index).as_struct();
    let mut columns = batch.columns().to_vec();
    columns[index] = Arc::new(StructArray::new(
        payload.fields().clone(),
        payload.columns().to_vec(),
        Some(crate::arrow::buffer::NullBuffer::new_null(1)),
    ));
    let batch = RecordBatch::try_new(batch.schema(), columns)?;
    // WHEN: the descriptor is decoded.
    let result = CheckpointResult::collect_batches(result_batches(batch, 1));
    // THEN: child values cannot hide the required parent's NULL.
    ::test_utils::assert_result_error_with_message(result, "cannot be null");
    Ok(())
}
