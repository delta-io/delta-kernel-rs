mod plan_batches;

use std::io::Cursor;
use std::sync::{Arc, Mutex};

use delta_kernel::KernelError;
use delta_kernel::actions::get_all_actions_schema;
use delta_kernel::arrow::array::{
    Array, ArrayRef, Int32Array, LargeStringArray, MapArray, RecordBatch, StringArray,
    StringViewArray, StructArray,
};
use delta_kernel::arrow::buffer::OffsetBuffer;
use delta_kernel::arrow::datatypes::{DataType, Schema};
use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::engine::arrow_conversion::{TryIntoArrow, TryIntoKernel};
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::engine::plans::PlanBasedEngine;
use delta_kernel::plans::PlanBuilder;

use delta_integrity::lint::{self, Config, DiagnosticKind, RawCommit};

use plan_batches::BatchExecutor;

#[test]
fn rejected_metadata_field_preserves_independent_feature_and_source_violation() {
    // GIVEN: standard Arrow cannot read the metadata name, although its property is well formed.
    let commit = RawCommit::new(
        0,
        concat!(
            "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n",
            "{\"metaData\":{\"id\":\"12345678-1234-1234-1234-123456789abc\",",
            "\"name\":false,\"format\":{\"provider\":\"parquet\",\"options\":{}},",
            "\"schemaString\":\"{\\\"type\\\":\\\"struct\\\",\\\"fields\\\":[]}\",",
            "\"partitionColumns\":[],",
            "\"configuration\":{\"delta.enableChangeDataFeed\":\"true\"}}}\n",
        ),
    );
    // WHEN: source checks and typed metadata semantics inspect the same original bytes.
    let report = lint::inspect_commits(&[commit], 0, &Config::default()).unwrap();
    // THEN: the source error survives beside the independently proved feature contradiction.
    assert!(report.findings().iter().any(|finding| {
        finding.rule == "metadata.fields" && finding.kind == DiagnosticKind::Violation
    }));
    assert!(!report.findings().iter().any(|finding| {
        finding.rule == "metadata.feature.use" && finding.kind == DiagnosticKind::Blocked
    }));
    assert!(report.findings().iter().any(|finding| {
        finding.rule == "metadata.feature.use" && finding.kind == DiagnosticKind::Violation
    }));
}

#[test]
fn native_arrow_reads_metadata_configuration_through_the_same_semantic_backend() {
    // GIVEN: canonical native action arrays with an enabled feature missing protocol support.
    let input = concat!(
        "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n",
        "{\"metaData\":{\"id\":\"12345678-1234-1234-1234-123456789abc\",",
        "\"format\":{\"provider\":\"parquet\",\"options\":{}},",
        "\"schemaString\":\"{\\\"type\\\":\\\"struct\\\",\\\"fields\\\":[]}\",",
        "\"partitionColumns\":[],",
        "\"configuration\":{\"delta.enableChangeDataFeed\":\"true\"}}}\n",
    );
    let schema: Schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
    let batches = ReaderBuilder::new(Arc::new(schema))
        .build(Cursor::new(input))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    // WHEN: the public native Arrow and original JSON APIs inspect that commit.
    let native = lint::inspect_arrow(&batches, 0, &Config::default());
    let bytes = lint::inspect_commits(&[RawCommit::new(0, input)], 0, &Config::default()).unwrap();
    // THEN: both run the same feature dependency predicate over their typed values.
    for report in [&native, &bytes] {
        assert!(
            report.findings().iter().any(|finding| {
                finding.rule == "metadata.feature.use" && finding.kind == DiagnosticKind::Violation
            }),
            "{}",
            report.to_text()
        );
    }
}

#[test]
fn canonical_file_type_has_a_complete_metadata_type_contract() {
    // GIVEN: file is a canonical Kernel type with explicit reader and writer feature support.
    let input = concat!(
        "{\"protocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,",
        "\"readerFeatures\":[\"fileType\"],\"writerFeatures\":[\"fileType\"]}}\n",
        "{\"metaData\":{\"id\":\"12345678-1234-1234-1234-123456789abc\",",
        "\"format\":{\"provider\":\"parquet\",\"options\":{}},",
        "\"schemaString\":\"{\\\"type\\\":\\\"struct\\\",\\\"fields\\\":[",
        "{\\\"name\\\":\\\"payload\\\",\\\"type\\\":\\\"file\\\",",
        "\\\"nullable\\\":true,\\\"metadata\\\":{}}]}\",",
        "\"partitionColumns\":[],\"configuration\":{}}}\n",
    );
    // WHEN: source representation and typed metadata semantics inspect the file column.
    let report = lint::inspect_commits(&[RawCommit::new(0, input)], 0, &Config::default()).unwrap();
    // THEN: metadata type and feature checks complete without claiming physical file validation.
    for rule in ["metadata.schema.type", "metadata.feature.use"] {
        assert!(
            !report.findings().iter().any(|finding| finding.rule == rule),
            "{}",
            report.to_text()
        );
        assert!(
            report
                .coverage()
                .iter()
                .filter(|entry| entry.rule == rule)
                .all(|entry| {
                    matches!(
                        entry.disposition,
                        lint::Disposition::Evaluated | lint::Disposition::Inapplicable
                    )
                })
        );
    }
}

#[test]
fn timestamp_semantics_ignore_unrelated_free_form_commit_info_fields() {
    // GIVEN: required ICT is usable while optional client provenance uses arbitrary JSON values.
    let input = concat!(
        "{\"commitInfo\":{\"inCommitTimestamp\":100,",
        "\"timestamp\":{\"client\":\"free\"},\"operationMetrics\":[1,2]}}\n",
        "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":7,",
        "\"writerFeatures\":[\"inCommitTimestamp\"]}}\n",
        "{\"metaData\":{\"id\":\"12345678-1234-1234-1234-123456789abc\",",
        "\"format\":{\"provider\":\"parquet\",\"options\":{}},",
        "\"schemaString\":\"{\\\"type\\\":\\\"struct\\\",\\\"fields\\\":[]}\",",
        "\"partitionColumns\":[],",
        "\"configuration\":{\"delta.enableInCommitTimestamps\":\"true\"}}}\n",
    );
    // WHEN: timestamp consumers read their required typed projection.
    let report = lint::inspect_commits(&[RawCommit::new(0, input)], 0, &Config::default()).unwrap();
    // THEN: unrelated producer metadata cannot reject a valid timestamp obligation.
    assert!(
        !report.findings().iter().any(|finding| {
            matches!(
                finding.rule.as_str(),
                "metadata.commitInfo" | "metadata.timestamp.history"
            )
        }),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .coverage()
            .iter()
            .filter(|entry| entry.rule == "metadata.commitInfo")
            .all(|entry| {
                matches!(
                    entry.disposition,
                    lint::Disposition::Evaluated | lint::Disposition::Inapplicable
                )
            })
    );
}

#[test]
fn native_duplicate_property_is_ambiguous_while_an_independent_feature_use_is_checked() {
    // GIVEN: native buffers preserve conflicting activation values and another active property.
    let input = concat!(
        "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n",
        "{\"metaData\":{\"id\":\"12345678-1234-1234-1234-123456789abc\",",
        "\"format\":{\"provider\":\"parquet\",\"options\":{}},",
        "\"schemaString\":\"{\\\"type\\\":\\\"struct\\\",\\\"fields\\\":[]}\",",
        "\"partitionColumns\":[],\"configuration\":{}}}\n",
    );
    let schema: Schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
    let mut batches = ReaderBuilder::new(Arc::new(schema))
        .with_batch_size(1)
        .build(Cursor::new(input))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let batch = batches.pop().unwrap();
    let metadata_index = batch.schema().index_of("metaData").unwrap();
    let metadata = batch
        .column(metadata_index)
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    let config_index = metadata
        .fields()
        .iter()
        .position(|field| field.name() == "configuration")
        .unwrap();
    let DataType::Map(entry_field, sorted) = metadata.column(config_index).data_type() else {
        panic!("map expected")
    };
    let DataType::Struct(entry_fields) = entry_field.data_type() else {
        panic!("entries expected")
    };
    let entries = StructArray::try_new(
        entry_fields.clone(),
        vec![
            Arc::new(StringArray::from(vec![
                "delta.enableRowTracking",
                "delta.enableRowTracking",
                "delta.enableChangeDataFeed",
            ])) as ArrayRef,
            Arc::new(StringArray::from(vec!["true", "false", "true"])) as ArrayRef,
        ],
        None,
    )
    .unwrap();
    let map = MapArray::try_new(
        entry_field.clone(),
        OffsetBuffer::new(vec![0, 3].into()),
        entries,
        None,
        *sorted,
    )
    .unwrap();
    let mut metadata_columns = metadata.columns().to_vec();
    metadata_columns[config_index] = Arc::new(map);
    let metadata = StructArray::try_new(
        metadata.fields().clone(),
        metadata_columns,
        metadata.nulls().cloned(),
    )
    .unwrap();
    let mut columns = batch.columns().to_vec();
    columns[metadata_index] = Arc::new(metadata);
    batches.push(RecordBatch::try_new(batch.schema(), columns).unwrap());
    // WHEN: metadata callbacks consume the observed native map without selecting either duplicate.
    let report = lint::inspect_arrow(&batches, 0, &Config::default());
    // THEN: activation stays ambiguous with nonunique evidence beside the independent violation.
    let gaps: Vec<_> = report
        .findings()
        .iter()
        .filter(|finding| {
            finding.rule == "metadata.feature.use" && finding.kind == DiagnosticKind::Blocked
        })
        .collect();
    assert!(!gaps.is_empty(), "{}", report.to_text());
    assert!(
        gaps.iter().any(|finding| finding
            .primary
            .as_ref()
            .is_some_and(|origin| !origin.unique)),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .findings()
            .iter()
            .any(|finding| finding.rule == "metadata.feature.use"
                && finding.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
}

#[test]
fn native_timestamp_position_remains_unproven_for_either_batch_order() {
    // GIVEN: plan-compatible native batches have timestamps but no original JSON ordering witness.
    let input = concat!(
        "{\"commitInfo\":{\"inCommitTimestamp\":100}}\n",
        "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":7,",
        "\"writerFeatures\":[\"inCommitTimestamp\"]}}\n",
        "{\"metaData\":{\"id\":\"12345678-1234-1234-1234-123456789abc\",",
        "\"format\":{\"provider\":\"parquet\",\"options\":{}},",
        "\"schemaString\":\"{\\\"type\\\":\\\"struct\\\",\\\"fields\\\":[]}\",",
        "\"partitionColumns\":[],",
        "\"configuration\":{\"delta.enableInCommitTimestamps\":\"true\"}}}\n",
    );
    let schema: Schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
    let mut batches = ReaderBuilder::new(Arc::new(schema))
        .with_batch_size(1)
        .build(Cursor::new(input))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    for _ in 0..2 {
        // WHEN: the same observed commit is presented in either stream batch order.
        let report = lint::inspect_arrow(&batches, 0, &Config::default());
        // THEN: position has an explicit gap and never becomes a position contradiction.
        let findings: Vec<_> = report
            .findings()
            .iter()
            .filter(|finding| finding.rule == "metadata.commitInfo")
            .collect();
        assert!(
            findings
                .iter()
                .any(|finding| finding.kind == DiagnosticKind::Blocked
                    && finding.observed.contains("ordering")),
            "{}",
            report.to_text()
        );
        assert!(
            !findings
                .iter()
                .any(|finding| finding.kind == DiagnosticKind::Violation),
            "{}",
            report.to_text()
        );
        batches.reverse();
    }
}

#[test]
fn late_plan_failure_cannot_prove_missing_metadata_or_unique_governing_protocol() {
    // GIVEN: only a valid protocol row is observed before the action stream fails.
    let schema: Schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
    let batch = ReaderBuilder::new(Arc::new(schema))
        .build(Cursor::new(
            "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n",
        ))
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let kernel_schema = Arc::new(batch.schema().as_ref().try_into_kernel().unwrap());
    let engine = PlanBasedEngine::new(
        None,
        Arc::new(BatchExecutor(Mutex::new(Some(vec![
            Ok(Box::new(ArrowEngineData::new(batch))),
            Err(KernelError::generic("late action stream failure")),
        ])))),
    );
    let plan = PlanBuilder::values(kernel_schema, vec![])
        .unwrap()
        .build()
        .unwrap();
    // WHEN: the public plan boundary returns its owned partial report.
    let failure = lint::inspect_plan(&engine, plan, 0, &Config::default()).unwrap_err();
    let report = failure.partial_report();
    // THEN: missing and conflicting governing actions remain possible, never proven absent/unique.
    assert!(!report.scope().evidence_enumeration_closed);
    assert!(
        report
            .findings()
            .iter()
            .any(|finding| finding.rule == "metadata.state"
                && finding.kind == DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
    assert!(
        !report.findings().iter().any(|finding| matches!(
            finding.rule.as_str(),
            "metadata.state"
                | "metadata.protocol.compatibility"
                | "metadata.property.feature"
                | "metadata.feature.use"
        ) && finding.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
}

fn encoded_strings(encoding: &str, values: Vec<&str>) -> ArrayRef {
    match encoding {
        "utf8" => Arc::new(StringArray::from(values)),
        "large" => Arc::new(LargeStringArray::from(values)),
        "view" => Arc::new(StringViewArray::from(values)),
        "numeric" => Arc::new(Int32Array::from(vec![1; values.len()])),
        _ => panic!("unknown test encoding"),
    }
}

#[rstest::rstest]
fn native_property_string_encodings_preserve_feature_activation(
    #[values("utf8", "large", "view", "numeric")] key_encoding: &str,
    #[values("utf8", "large", "view")] value_encoding: &str,
) {
    // GIVEN: a complete native metadata action uses valid Arrow logical-string encodings.
    let input = concat!(
        "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n",
        "{\"metaData\":{\"id\":\"12345678-1234-1234-1234-123456789abc\",",
        "\"format\":{\"provider\":\"parquet\",\"options\":{}},",
        "\"schemaString\":\"{\\\"type\\\":\\\"struct\\\",\\\"fields\\\":[]}\",",
        "\"partitionColumns\":[],\"configuration\":{}}}\n",
    );
    let schema: Schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
    let mut batches = ReaderBuilder::new(Arc::new(schema))
        .with_batch_size(1)
        .build(Cursor::new(input))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let batch = batches.pop().unwrap();
    let metadata_index = batch.schema().index_of("metaData").unwrap();
    let metadata = batch
        .column(metadata_index)
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    let config_index = metadata
        .fields()
        .iter()
        .position(|field| field.name() == "configuration")
        .unwrap();
    let DataType::Map(entry_field, sorted) = metadata.column(config_index).data_type() else {
        panic!("map expected")
    };
    let DataType::Struct(entry_fields) = entry_field.data_type() else {
        panic!("entries expected")
    };
    let keys = encoded_strings(key_encoding, vec!["delta.enableRowTracking"]);
    let values = encoded_strings(value_encoding, vec!["true"]);
    let entries = StructArray::try_new(
        vec![
            Arc::new(
                entry_fields[0]
                    .as_ref()
                    .clone()
                    .with_data_type(keys.data_type().clone()),
            ),
            Arc::new(
                entry_fields[1]
                    .as_ref()
                    .clone()
                    .with_data_type(values.data_type().clone()),
            ),
        ]
        .into(),
        vec![keys, values],
        None,
    )
    .unwrap();
    let entry_field = Arc::new(
        entry_field
            .as_ref()
            .clone()
            .with_data_type(entries.data_type().clone()),
    );
    let map = MapArray::try_new(
        entry_field,
        OffsetBuffer::new(vec![0, 1].into()),
        entries,
        None,
        *sorted,
    )
    .unwrap();
    let mut metadata_fields = metadata.fields().to_vec();
    metadata_fields[config_index] = Arc::new(
        metadata_fields[config_index]
            .as_ref()
            .clone()
            .with_data_type(map.data_type().clone()),
    );
    let mut metadata_columns = metadata.columns().to_vec();
    metadata_columns[config_index] = Arc::new(map);
    let metadata = StructArray::try_new(
        metadata_fields.into(),
        metadata_columns,
        metadata.nulls().cloned(),
    )
    .unwrap();
    let mut fields = batch.schema().fields().to_vec();
    fields[metadata_index] = Arc::new(
        fields[metadata_index]
            .as_ref()
            .clone()
            .with_data_type(metadata.data_type().clone()),
    );
    let mut columns = batch.columns().to_vec();
    columns[metadata_index] = Arc::new(metadata);
    batches.push(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap());
    // WHEN: the same semantic backend inspects the string-keyed configuration map.
    let report = lint::inspect_arrow(&batches, 0, &Config::default());
    // THEN: supported strings preserve activation; an unreadable key cannot prove inactivity.
    let expected = if key_encoding == "numeric" {
        DiagnosticKind::Blocked
    } else {
        DiagnosticKind::Violation
    };
    assert!(
        report
            .findings()
            .iter()
            .any(|finding| finding.rule == "metadata.feature.use" && finding.kind == expected),
        "{}",
        report.to_text()
    );
}

#[rstest::rstest]
fn restore_context_projection_does_not_reject_independent_timestamp_fields(
    #[values(serde_json::json!("0"),serde_json::json!(false),serde_json::json!({"bad":0}))]
    version:serde_json::Value,
) {
    // GIVEN: RESTORE context has open client parameters and a usable required timestamp.
    let info = serde_json::json!({"commitInfo":{
        "operation":"RESTORE","inCommitTimestamp":100,
        "operationParameters":{"version":version,"client":{"free":[1,2]}},
        "timestamp":{"client":"free"},"operationMetrics":[1,2]
    }});
    let input = format!(
        "{info}\n{}\n{}\n",
        serde_json::json!({"protocol":{"minReaderVersion":1,"minWriterVersion":7,
            "writerFeatures":["inCommitTimestamp"]}}),
        serde_json::json!({"metaData":{
            "id":"12345678-1234-1234-1234-123456789abc",
            "format":{"provider":"parquet","options":{}},
            "schemaString":r#"{"type":"struct","fields":[]}"#,
            "partitionColumns":[],"configuration":{"delta.enableInCommitTimestamps":"true"}
        }})
    );
    // WHEN: supplementary context and core timestamp projections are prepared independently.
    let report = lint::inspect_commits(&[RawCommit::new(0, input)], 0, &Config::default()).unwrap();
    // THEN: invalid or irrelevant context never erases the valid timestamp contract.
    assert!(
        !report.findings().iter().any(|finding| matches!(
            finding.rule.as_str(),
            "metadata.commitInfo" | "metadata.timestamp.history"
        )),
        "{}",
        report.to_text()
    );
}
