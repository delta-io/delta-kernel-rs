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
use crate::{EngineData, KernelError, KernelResult};

#[rstest]
#[case::valid(&["statistics", "root", "protocol", "metaData", "hintCounts"], None)]
#[case::valid_hidden_root(&["statistics", "root_hidden", "protocol", "metaData", "hintCounts"], None)]
#[case::invalid_protocol(&["statistics", "root", "invalid_protocol", "metaData", "hintCounts"], Some("min_reader_version must be >="))]
#[case::null_metadata_format(&["statistics", "root", "protocol", "null_metadata_format", "hintCounts"], Some("cannot be null"))]
#[case::metadata_configuration_null(&["statistics", "root", "protocol", "metadata_without_configuration", "hintCounts"], Some("cannot be null"))]
#[case::missing_statistics(&["root", "protocol", "metaData", "hintCounts"], Some("0 rows"))]
#[case::duplicate_statistics(&["statistics", "statistics", "root", "protocol", "metaData", "hintCounts"], Some("at least 2 rows"))]
#[case::missing_root(&["statistics", "protocol", "metaData", "hintCounts"], Some("0 rows"))]
#[case::missing_root_schema(&["statistics", "root_without_schema", "protocol", "metaData", "hintCounts"], Some("cannot be null"))]
#[case::duplicate_root(&["statistics", "root", "root", "protocol", "metaData", "hintCounts"], Some("at least 2 rows"))]
#[case::no_result_arm(&["statistics", "root", "empty", "protocol", "metaData", "hintCounts"], Some("exactly one non-null variant"))]
#[case::multiple_result_arms(&["statistics", "root", "overlapping", "protocol", "metaData", "hintCounts"], Some("exactly one non-null variant"))]
#[case::orphan_root_size(&["statistics_with_root_size", "root", "protocol", "metaData", "hintCounts"], Some("cannot be null"))]
#[case::orphan_root_time(&["statistics_with_root_time", "root", "protocol", "metaData", "hintCounts"], Some("cannot be null"))]
#[case::schema_on_statistics(&["statistics_with_schema", "root", "protocol", "metaData", "hintCounts"], Some("cannot be null"))]
#[case::orphan_add_count(&["statistics", "root_with_adds", "protocol", "metaData", "hintCounts"], Some("cannot be null"))]
#[case::orphan_byte_count(&["statistics", "root_with_bytes", "protocol", "metaData", "hintCounts"], Some("cannot be null"))]
#[case::missing_action_count(&["statistics_without_actions", "root", "protocol", "metaData", "hintCounts"], Some("cannot be null"))]
#[case::missing_add_count(&["statistics_without_adds", "root", "protocol", "metaData", "hintCounts"], Some("cannot be null"))]
#[case::missing_byte_count(&["statistics_without_bytes", "root", "protocol", "metaData", "hintCounts"], Some("cannot be null"))]
#[case::missing_root_location(&["statistics", "root_without_location", "protocol", "metaData", "hintCounts"], Some("cannot be null"))]
#[case::missing_root_size(&["statistics", "root_without_size", "protocol", "metaData", "hintCounts"], Some("cannot be null"))]
#[case::missing_root_time(&["statistics", "root_without_time", "protocol", "metaData", "hintCounts"], Some("cannot be null"))]
#[case::late_error(&["statistics", "root", "late", "protocol", "metaData", "hintCounts"], Some("late checkpoint result error"))]
#[case::missing_protocol(&["statistics", "root", "metaData", "hintCounts"], Some("0 rows"))]
#[case::duplicate_protocol(&["statistics", "root", "protocol", "protocol", "metaData", "hintCounts"], Some("at least 2 rows"))]
#[case::missing_metadata(&["statistics", "root", "protocol", "hintCounts"], Some("0 rows"))]
#[case::duplicate_metadata(&["statistics", "root", "protocol", "metaData", "metaData", "hintCounts"], Some("at least 2 rows"))]
#[case::nullable_tags(&["statistics", "root", "protocol", "metaData", "hintCounts", "checkpointMetadata", "sidecar"], None)]
#[case::valid_v2(&["statistics", "root", "protocol", "metaData", "checkpointMetadata", "hintCounts"], None)]
#[case::duplicate_checkpoint_metadata(&["statistics", "root", "protocol", "metaData", "checkpointMetadata", "checkpointMetadata", "hintCounts"], Some("at least 2 rows"))]
#[case::missing_hint_counts(&["statistics", "root", "protocol", "metaData"], Some("0 rows"))]
#[case::duplicate_hint_counts(&["statistics", "root", "protocol", "metaData", "hintCounts", "hintCounts"], Some("at least 2 rows"))]
#[case::partial_hint_counts(&["statistics", "root", "protocol", "metaData", "partial_hintCounts"], Some("cannot be null"))]
#[case::counts_with_statistics(&["statistics", "root", "protocol", "metaData", "hintCounts", "counts_with_statistics"], Some("exactly one non-null variant"))]
#[case::schema_on_sidecar(&["statistics", "root", "protocol", "metaData", "hintCounts", "sidecar_with_schema"], Some("cannot be null"))]
fn checkpoint_result_decodes_required_payloads(
    #[case] arms: &[&str],
    #[case] expected_error: Option<&str>,
    #[values(1, usize::MAX)] rows_per_batch: usize,
) -> KernelResult<()> {
    let protocol = Protocol::try_new_modern(TableFeature::EMPTY_LIST, TableFeature::EMPTY_LIST)?;
    let metadata = serde_json::to_value(crate::checkpoint::tests::create_metadata_action())?;
    let location = "memory:///_delta_log/00000000000000000000.checkpoint.parquet";
    let checkpoint_schema = serde_json::to_string(&schema! { nullable "value": LONG })?;
    let statistics = json!({"numActions":1,"numOfAddFiles":0,"sizeInBytes":17});
    let root = json!({"location":location,"size":17,"lastModified":19,
        "checkpointSchema":checkpoint_schema});
    let rows = arms
        .iter()
        .filter(|arm| **arm != "late")
        .map(|arm| {
            match *arm {
                "statistics" => json!({"statistics": statistics}),
                "root" | "root_hidden" => json!({"root": root}),
                "protocol" => json!({"protocol": protocol}),
                "invalid_protocol" => {
                    let mut invalid = serde_json::to_value(&protocol).unwrap();
                    invalid["minReaderVersion"] = json!(0);
                    json!({"protocol": invalid})
                }
                "null_metadata_format" => {
                    let mut invalid = metadata.clone();
                    invalid["metaData"]["format"] = Value::Null;
                    invalid
                }
                "metaData" => metadata.clone(),
                "metadata_without_configuration" => {
                    let mut row = metadata.clone();
                    row["metaData"]["configuration"] = Value::Null;
                    row
                }
                "checkpointMetadata" => json!({"checkpointMetadata":{"version":0,"tags":{"kept":"value","ignored":null}}}),
                "sidecar" => json!({"sidecar":{"path":"part.parquet","sizeInBytes":17,"modificationTime":19,"tags":{"kept":"value","ignored":null}}}),
                "hintCounts" => json!({"hintCounts":{"numNonFileActions":2,"numSidecars":0}}),
                "partial_hintCounts" => json!({"hintCounts":{"numNonFileActions":2}}),
                "counts_with_statistics" => json!({"statistics":statistics,"hintCounts":{"numNonFileActions":2,"numSidecars":0}}),
                "sidecar_with_schema" => json!({"sidecar":{"path":"part.parquet","sizeInBytes":17,"modificationTime":19},"root":{"checkpointSchema":"not JSON"}}),
                "root_without_schema" => {
                    let mut partial = root.clone();
                    partial.as_object_mut().unwrap().remove("checkpointSchema");
                    json!({"root": partial})
                }
                "empty" => json!({}),
                "overlapping" => json!({"statistics": statistics, "root": root}),
                "statistics_with_root_size" => {
                    json!({"statistics": statistics, "root": {"size": 17}})
                }
                "statistics_with_root_time" => {
                    json!({"statistics": statistics, "root": {"lastModified": 19}})
                }
                "statistics_with_schema" => {
                    json!({"statistics": statistics, "root": {"checkpointSchema": "not JSON"}})
                }
                "root_with_adds" => json!({"root": root, "statistics": {"numOfAddFiles": 0}}),
                "root_with_bytes" => json!({"root": root, "statistics": {"sizeInBytes": 17}}),
                "statistics_without_actions"
                | "statistics_without_adds"
                | "statistics_without_bytes" => {
                    let mut partial = statistics.clone();
                    let name = match *arm {
                        "statistics_without_actions" => "numActions",
                        "statistics_without_adds" => "numOfAddFiles",
                        _ => "sizeInBytes",
                    };
                    partial[name] = Value::Null;
                    json!({"statistics": partial})
                }
                "root_without_location" | "root_without_size" | "root_without_time" => {
                    let mut partial = root.clone();
                    let name = match *arm {
                        "root_without_location" => "location",
                        "root_without_size" => "size",
                        _ => "lastModified",
                    };
                    partial[name] = Value::Null;
                    json!({"root": partial})
                }
                _ => unreachable!(),
            }
            .to_string()
        })
        .collect::<Vec<_>>();
    let schema = RESULT_SCHEMA.clone();
    // Allow malformed required values to reach the typed result decoder.
    let mut fields = Vec::new();
    for field in schema.fields() {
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
    let batch = parse_json_impl(&StringArray::from(rows), schema)?;
    let batch = if arms.contains(&"root_hidden") {
        let root = batch["root"].as_struct();
        let repeated = take(root, &UInt32Array::from(vec![1; batch.num_rows()]), None)?;
        let children = repeated.as_struct().columns().to_vec();
        assert!(children.iter().all(|child| child.null_count() == 0));
        let root = StructArray::new(root.fields().clone(), children, root.nulls().cloned());
        let mut columns = batch.columns().to_vec();
        columns[1] = Arc::new(root);
        RecordBatch::try_new(batch.schema(), columns)?
    } else {
        batch
    };
    let batches = (0..batch.num_rows())
        .step_by(rows_per_batch)
        .map(|offset| {
            let len = rows_per_batch.min(batch.num_rows() - offset);
            Ok(Box::new(ArrowEngineData::new(batch.slice(offset, len))) as Box<dyn EngineData>)
        })
        .chain(
            arms.contains(&"late")
                .then(|| Err(KernelError::generic("late checkpoint result error"))),
        );
    let result = CheckpointResult::collect_batches(batches);
    if let Some(expected_error) = expected_error {
        ::test_utils::assert_result_error_with_message(result, expected_error);
    } else {
        let result = result?;
        assert_eq!(result.statistics.num_actions, 1);
        assert_eq!(result.statistics.num_of_add_files, 0);
        assert_eq!(result.statistics.size_in_bytes, 17);
        assert_eq!(result.root.location, location);
        assert_eq!(result.root.size, 17);
        assert_eq!(result.root.last_modified, 19);
        assert_eq!(result.root.checkpoint_schema, checkpoint_schema);
        assert_eq!(
            result
                .checkpoint_metadata
                .as_ref()
                .map(|metadata| metadata.version),
            arms.contains(&"checkpointMetadata").then_some(0),
        );
        assert_eq!(result.hint_counts.num_non_file_actions, 2);
        assert_eq!(result.hint_counts.num_sidecars, 0);
        assert!(result.txn.is_empty());
        assert!(result.domain_metadata.is_empty());
        assert_eq!(result.sidecar.len(), usize::from(arms.contains(&"sidecar")));
        for tags in result
            .checkpoint_metadata
            .iter()
            .map(|metadata| &metadata.tags)
            .chain(result.sidecar.iter().map(|sidecar| &sidecar.tags))
        {
            assert_eq!(tags.as_ref().unwrap().len(), 1);
            assert_eq!(
                tags.as_ref().unwrap().get("kept").map(String::as_str),
                Some("value")
            );
        }
        assert_eq!(result.protocol, protocol);
        assert_eq!(
            serde_json::to_value(result.meta_data)?,
            metadata["metaData"]
        );
    }
    Ok(())
}
