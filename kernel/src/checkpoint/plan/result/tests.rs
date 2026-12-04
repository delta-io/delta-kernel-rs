use std::sync::Arc;

use rstest::rstest;
use serde_json::{Value, json};

use super::{CheckpointResult, RESULT_SCHEMA};
use crate::actions::Protocol;
use crate::arrow::array::{Array as _, AsArray as _, StringArray, StructArray, UInt32Array};
use crate::arrow::compute::take;
use crate::arrow::record_batch::RecordBatch;
use crate::engine::arrow_data::ArrowEngineData;
use crate::engine::arrow_utils::parse_json_impl;
use crate::expressions::TryFromStructRows;
use crate::schema::{DataType, StructField, StructType, schema};
use crate::table_features::TableFeature;
use crate::{EngineData, KernelError, KernelResult, KernelResultIterator};

fn result_rows() -> KernelResult<Vec<Value>> {
    Ok(vec![
        json!({"statistics": {"numActions": 1, "numOfAddFiles": 0, "sizeInBytes": 17}}),
        json!({"root": {
            "location": "memory:///_delta_log/00000000000000000000.checkpoint.parquet",
            "size": 17, "lastModified": 19, "numOfRemoveFiles": 0,
            "checkpointSchema": serde_json::to_string(&schema! { nullable "value": LONG })?,
        }}),
        json!({"protocol": Protocol::try_new_modern(TableFeature::EMPTY_LIST, TableFeature::EMPTY_LIST)?}),
        serde_json::to_value(crate::checkpoint::tests::create_metadata_action())?,
    ])
}

fn result_batch(rows: &[Value]) -> KernelResult<RecordBatch> {
    // Allow malformed required values to reach the typed result decoder.
    let mut fields = Vec::new();
    for field in RESULT_SCHEMA.fields() {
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
#[case::invalid_protocol(|rows: &mut Vec<Value>| rows[2]["protocol"]["minReaderVersion"] = json!(0), "min_reader_version must be >=")]
#[case::null_metadata_format(|rows: &mut Vec<Value>| rows[3]["metaData"]["format"] = Value::Null, "cannot be null")]
#[case::metadata_configuration_null(|rows: &mut Vec<Value>| rows[3]["metaData"]["configuration"] = Value::Null, "cannot be null")]
#[case::missing_statistics(|rows: &mut Vec<Value>| { rows.remove(0); }, "0 rows")]
#[case::duplicate_statistics(|rows: &mut Vec<Value>| rows.push(rows[0].clone()), "at least 2 rows")]
#[case::missing_root(|rows: &mut Vec<Value>| { rows.remove(1); }, "0 rows")]
#[case::missing_root_schema(|rows: &mut Vec<Value>| { rows[1]["root"].as_object_mut().unwrap().remove("checkpointSchema"); }, "cannot be null")]
#[case::duplicate_root(|rows: &mut Vec<Value>| rows.push(rows[1].clone()), "at least 2 rows")]
#[case::no_result_arm(|rows: &mut Vec<Value>| rows.insert(2, json!({})), "exactly one non-null variant")]
#[case::multiple_result_arms(|rows: &mut Vec<Value>| rows.insert(2, json!({"statistics": rows[0]["statistics"], "root": rows[1]["root"]})), "exactly one non-null variant")]
#[case::orphan_root_size(|rows: &mut Vec<Value>| rows[0]["root"] = json!({"size": 17}), "cannot be null")]
#[case::orphan_root_time(|rows: &mut Vec<Value>| rows[0]["root"] = json!({"lastModified": 19}), "cannot be null")]
#[case::schema_on_statistics(|rows: &mut Vec<Value>| rows[0]["root"] = json!({"checkpointSchema": "not JSON"}), "cannot be null")]
#[case::orphan_add_count(|rows: &mut Vec<Value>| rows[1]["statistics"] = json!({"numOfAddFiles": 0}), "cannot be null")]
#[case::orphan_byte_count(|rows: &mut Vec<Value>| rows[1]["statistics"] = json!({"sizeInBytes": 17}), "cannot be null")]
#[case::missing_action_count(|rows: &mut Vec<Value>| rows[0]["statistics"]["numActions"] = Value::Null, "cannot be null")]
#[case::missing_add_count(|rows: &mut Vec<Value>| rows[0]["statistics"]["numOfAddFiles"] = Value::Null, "cannot be null")]
#[case::missing_byte_count(|rows: &mut Vec<Value>| rows[0]["statistics"]["sizeInBytes"] = Value::Null, "cannot be null")]
#[case::missing_root_location(|rows: &mut Vec<Value>| rows[1]["root"]["location"] = Value::Null, "cannot be null")]
#[case::missing_root_size(|rows: &mut Vec<Value>| rows[1]["root"]["size"] = Value::Null, "cannot be null")]
#[case::missing_remove_count(|rows: &mut Vec<Value>| rows[1]["root"]["numOfRemoveFiles"] = Value::Null, "cannot be null")]
#[case::missing_root_time(|rows: &mut Vec<Value>| rows[1]["root"]["lastModified"] = Value::Null, "cannot be null")]
#[case::missing_protocol(|rows: &mut Vec<Value>| { rows.remove(2); }, "0 rows")]
#[case::duplicate_protocol(|rows: &mut Vec<Value>| rows.push(rows[2].clone()), "at least 2 rows")]
#[case::missing_metadata(|rows: &mut Vec<Value>| { rows.remove(3); }, "0 rows")]
#[case::duplicate_metadata(|rows: &mut Vec<Value>| rows.push(rows[3].clone()), "at least 2 rows")]
fn checkpoint_result_rejects_invalid_payloads(
    #[case] edit: fn(&mut Vec<Value>),
    #[case] expected_error: &str,
    #[values(1, usize::MAX)] rows_per_batch: usize,
) -> KernelResult<()> {
    // GIVEN: one invalid change to otherwise complete checkpoint payloads.
    let mut rows = result_rows()?;
    edit(&mut rows);
    // WHEN: typed collection consumes the payloads across batch boundaries.
    let result =
        CheckpointResult::collect_batches(result_batches(result_batch(&rows)?, rows_per_batch));
    // THEN: the invalid shape or cardinality is rejected.
    ::test_utils::assert_result_error_with_message(result, expected_error);
    Ok(())
}

#[rstest]
fn checkpoint_result_decodes_required_payloads(
    #[values(false, true)] hidden_root_children: bool,
    #[values(1, usize::MAX)] rows_per_batch: usize,
) -> KernelResult<()> {
    // GIVEN: valid payloads, optionally with populated children below null root parents.
    let rows = result_rows()?;
    let mut batch = result_batch(&rows)?;
    if hidden_root_children {
        let root = batch["root"].as_struct();
        let repeated = take(root, &UInt32Array::from(vec![1; batch.num_rows()]), None)?;
        let children = repeated.as_struct().columns().to_vec();
        assert!(children.iter().all(|child| child.null_count() == 0));
        let root = StructArray::new(root.fields().clone(), children, root.nulls().cloned());
        let mut columns = batch.columns().to_vec();
        columns[1] = Arc::new(root);
        batch = RecordBatch::try_new(batch.schema(), columns)?;
    }
    // WHEN: every required payload is collected across batch boundaries.
    let result = CheckpointResult::collect_batches(result_batches(batch, rows_per_batch))?;
    // THEN: parent null masks are respected and every payload retains its values.
    assert_eq!(result.statistics.num_actions, 1);
    assert_eq!(result.statistics.num_of_add_files, 0);
    assert_eq!(result.statistics.size_in_bytes, 17);
    assert_eq!(
        result.root.location,
        rows[1]["root"]["location"].as_str().unwrap()
    );
    assert_eq!(result.root.size, 17);
    assert_eq!(result.root.last_modified, 19);
    assert_eq!(
        result.root.checkpoint_schema,
        rows[1]["root"]["checkpointSchema"].as_str().unwrap()
    );
    assert_eq!(serde_json::to_value(result.protocol)?, rows[2]["protocol"]);
    assert_eq!(serde_json::to_value(result.meta_data)?, rows[3]["metaData"]);
    Ok(())
}

#[rstest]
fn checkpoint_result_rejects_late_errors(
    #[values(1, usize::MAX)] rows_per_batch: usize,
) -> KernelResult<()> {
    // GIVEN: complete payloads followed by a source failure.
    let batches = result_batches(result_batch(&result_rows()?)?, rows_per_batch).chain(
        std::iter::once(Err(KernelError::generic("late checkpoint result error"))),
    );
    // WHEN: typed collection reaches the end of the result stream.
    let result = CheckpointResult::collect_batches(batches);
    // THEN: the late failure prevents returning a successful result.
    ::test_utils::assert_result_error_with_message(result, "late checkpoint result error");
    Ok(())
}
