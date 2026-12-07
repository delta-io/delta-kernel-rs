use std::collections::HashMap;
use std::fs;
use std::io::Cursor;
use std::process::Command;
use std::sync::Arc;

use delta_integrity::lint::{self, Config, DiagnosticKind};
use delta_kernel::arrow::array::{Int32Array, Int64Array, RecordBatch};
use delta_kernel::arrow::datatypes::{DataType, Field, Schema};
use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::metadata::ParquetMetaDataWriter;
use parquet::file::properties::WriterProperties;
use rstest::rstest;
use serde_json::{Value, json};
use tempfile::TempDir;

fn table() -> TempDir {
    let table = tempfile::tempdir().unwrap();
    fs::create_dir(table.path().join("_delta_log")).unwrap();
    table
}

fn parquet() -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let batch =
        RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1, 2]))]).unwrap();
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    bytes
}

fn commit(table: &TempDir, actions: &[Value]) {
    let schema = json!({"type":"struct", "fields":[{"name":"id", "type":"long",
        "nullable":true,"metadata":{}}]});
    let mut lines = vec![
        json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}}),
        json!({"metaData":{"id":"12345678-1234-1234-1234-123456789abc",
            "format":{"provider":"parquet","options":{}},"schemaString":schema.to_string(),
            "partitionColumns":[],"configuration":{}}}),
        json!({"commitInfo":{}}),
    ];
    lines.extend_from_slice(actions);
    fs::write(
        table.path().join("_delta_log/00000000000000000000.json"),
        lines.iter().map(|v| format!("{v}\n")).collect::<String>(),
    )
    .unwrap();
}

fn add(path: &str, size: usize) -> Value {
    json!({"add":{"path":path,"size":size,"modificationTime":1,
        "partitionValues":{},"dataChange":true}})
}

fn content() -> Config {
    Config {
        content: true,
        warnings_as_errors: false,
        ..Config::default()
    }
}

#[test]
fn missing_live_file_is_observed_with_its_original_reference() {
    // GIVEN: a complete current bootstrap references a missing object.
    let table = table();
    commit(&table, &[add("missing.parquet", 100)]);
    // WHEN: content inspection acquires original file evidence.
    let report = lint::inspect_local(table.path().to_str().unwrap(), 0, &content()).unwrap();
    // THEN: a concrete missing-object finding retains the actual add path witness.
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.rule.starts_with("content.file.")
                && d.kind != DiagnosticKind::Blocked
                && d.observed.contains("missing.parquet")),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::correct(0, false)]
#[case::incorrect(7, true)]
fn physical_length_compares_actual_parquet_bytes(#[case] extra: usize, #[case] violation: bool) {
    // GIVEN: an original add and an independently written, readable Parquet object.
    let table = table();
    let bytes = parquet();
    fs::write(table.path().join("data.parquet"), &bytes).unwrap();
    commit(&table, &[add("data.parquet", bytes.len() + extra)]);
    // WHEN: the public local entrypoint reads physical metadata.
    let report = lint::inspect_local(table.path().to_str().unwrap(), 0, &content()).unwrap();
    // THEN: only an actual declared-length contradiction is a physical violation.
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == "content.file.physical"
                && d.kind == DiagnosticKind::Violation
                && d.observed.contains("length")),
        violation,
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::live(false)]
#[case::tombstone(true)]
fn missing_references_are_recommendations_without_generation_proof(#[case] removed: bool) {
    // GIVEN: an original live or retained remove path has no corresponding storage object.
    let table = table();
    let action = if removed {
        json!({"remove":{"path":"gone.parquet","dataChange":true,
        "deletionTimestamp":1}})
    } else {
        add("gone.parquet", 100)
    };
    commit(&table, &[action]);
    // WHEN: the API observes a typed local NotFound without object-generation evidence.
    let report = lint::inspect_local(table.path().to_str().unwrap(), 0, &content()).unwrap();
    // THEN: absence is advice and never a false immutability or VACUUM corruption claim.
    let missing = report
        .findings()
        .iter()
        .find(|d| d.rule == "content.file.missing")
        .unwrap();
    assert_eq!(missing.kind, DiagnosticKind::Advice);
    assert_eq!(missing.severity, lint::Severity::Warning);
    assert_eq!(missing.basis, lint::Basis::Recommendation);
    assert!(missing.primary.as_ref().unwrap().source.first_line > 0);
    assert!(
        !report
            .findings()
            .iter()
            .any(|d| d.rule == "content.file.live" && d.kind == DiagnosticKind::Violation)
    );
    if removed {
        assert!(
            !report.findings().iter().any(|d| [
                "content.file.physical",
                "content.file.live",
                "content.file.missing"
            ]
            .contains(&d.rule.as_str())
                && d.kind == DiagnosticKind::Blocked),
            "{}",
            report.to_text()
        );
    }
    let promoted = lint::inspect_local(
        table.path().to_str().unwrap(),
        0,
        &Config {
            warnings_as_errors: true,
            ..content()
        },
    )
    .unwrap();
    assert_eq!(
        promoted
            .findings()
            .iter()
            .find(|d| d.rule == "content.file.missing")
            .unwrap()
            .severity,
        lint::Severity::Error
    );
}

#[rstest]
#[case::empty(vec![])]
#[case::garbage(b"not a parquet file".to_vec())]
#[case::trailer({let mut b=parquet();let n=b.len();b[n-1]=b'!';b})]
fn malformed_parquet_framing_is_a_located_contradiction(#[case] bytes: Vec<u8>) {
    // GIVEN: the actual object contradicts Parquet framing while its declared length is correct.
    let table = table();
    fs::write(table.path().join("bad.parquet"), &bytes).unwrap();
    commit(&table, &[add("bad.parquet", bytes.len())]);
    // WHEN: content inspection decodes only metadata.
    let report = lint::inspect_local(table.path().to_str().unwrap(), 0, &content()).unwrap();
    // THEN: corruption is a violation with exact owned original fragment bytes.
    let finding = report
        .findings()
        .iter()
        .find(|d| d.rule == "content.file.physical" && d.kind == DiagnosticKind::Violation)
        .unwrap();
    let origin = finding.primary.as_ref().unwrap();
    let source = report
        .sources()
        .iter()
        .find(|s| s.id == origin.source)
        .unwrap();
    assert_eq!(
        source.bytes,
        bytes[origin.source.byte_offset..origin.source.byte_offset + source.bytes.len()]
    );
    assert_eq!(origin.source.first_line, 0);
}

#[test]
fn physical_report_owns_fragments_at_original_offsets_after_input_removal() {
    // GIVEN: a real two-row Parquet object whose metadata is independent of log statistics.
    let table = table();
    let bytes = parquet();
    fs::write(table.path().join("data.parquet"), &bytes).unwrap();
    commit(&table, &[add("data.parquet", bytes.len())]);
    // WHEN: the report outlives its storage inputs.
    let report = lint::inspect_local(table.path().to_str().unwrap(), 0, &content()).unwrap();
    let object = url::Url::from_file_path(table.path().join("data.parquet")).unwrap();
    drop(table);
    // THEN: the owned binary blocks are actual fragments, not a full-file retention or fake JSON.
    let fragments: Vec<_> = report
        .sources()
        .iter()
        .filter(|s| s.id.source == object.as_str())
        .collect();
    assert_eq!(fragments.len(), 2);
    assert!(fragments.iter().any(|s| s.id.byte_offset > 0));
    for source in fragments {
        assert_eq!(
            source.bytes,
            bytes[source.id.byte_offset..source.id.byte_offset + source.bytes.len()]
        );
        assert!(source.bytes.len() < bytes.len());
    }
}

fn set_schema(table: &TempDir, fields: Value, configuration: Value) {
    let path = table.path().join("_delta_log/00000000000000000000.json");
    let mut lines: Vec<Value> = fs::read_to_string(&path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    lines[1]["metaData"]["schemaString"] =
        json!(json!({"type":"struct","fields":fields}).to_string());
    lines[1]["metaData"]["configuration"] = configuration;
    fs::write(
        path,
        lines.iter().map(|v| format!("{v}\n")).collect::<String>(),
    )
    .unwrap();
}

#[rstest]
#[case::required_valid(false, false, None)]
#[case::required_too_many(false, false, Some(3))]
#[case::required_too_few(false, false, Some(1))]
#[case::nullable_valid(true, false, None)]
#[case::nullable_too_many(true, false, Some(3))]
#[case::nullable_missing_null_marker(true, false, Some(1))]
#[case::repeated_population(false, true, None)]
fn non_repeated_column_counts_include_null_markers(
    #[case] nullable: bool,
    #[case] repeated: bool,
    #[case] count: Option<i64>,
) {
    // GIVEN: a two-row file has an independent column count, including any null marker.
    let table = table();
    let dtype = if repeated {
        DataType::List(Arc::new(Field::new("element", DataType::Int64, true)))
    } else {
        DataType::Int64
    };
    let schema = Arc::new(Schema::new(vec![Field::new("id", dtype, nullable)]));
    let input = if repeated {
        "{\"id\":[1,2]}\n{\"id\":[]}\n"
    } else if nullable {
        "{\"id\":1}\n{\"id\":null}\n"
    } else {
        "{\"id\":1}\n{\"id\":2}\n"
    };
    let batch = ReaderBuilder::new(schema.clone())
        .build(Cursor::new(input))
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    if let Some(count) = count {
        let builder =
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes.clone())).unwrap();
        let mut metadata = builder.metadata().as_ref().clone().into_builder();
        let mut groups = metadata.take_row_groups();
        let columns = vec![
            groups[0]
                .column(0)
                .clone()
                .into_builder()
                .set_num_values(count)
                .build()
                .unwrap(),
        ];
        groups[0] = groups[0]
            .clone()
            .into_builder()
            .set_column_metadata(columns)
            .build()
            .unwrap();
        let metadata = metadata.set_row_groups(groups).build();
        let n = bytes.len();
        let size = u32::from_le_bytes(bytes[n - 8..n - 4].try_into().unwrap()) as usize;
        bytes.truncate(n - 8 - size);
        ParquetMetaDataWriter::new(&mut bytes, &metadata)
            .finish()
            .unwrap();
    }
    fs::write(table.path().join("data.parquet"), &bytes).unwrap();
    commit(&table, &[add("data.parquet", bytes.len())]);
    let logical = if repeated {
        json!({"type":"array","elementType":"long","containsNull":true})
    } else {
        json!("long")
    };
    set_schema(
        &table,
        json!([{"name":"id","type":logical,
        "nullable":nullable,"metadata":{}}]),
        json!({}),
    );
    // WHEN: public inspection reads only the independently mutated footer.
    let report = lint::inspect_local(table.path().to_str().unwrap(), 0, &content()).unwrap();
    // THEN: non-repeated counts equal rows; repeated populations are not equated to rows.
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == "content.file.physical" && d.kind == DiagnosticKind::Violation),
        count.is_some(),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::required_parent_missing(false, false, false, false)]
#[case::nullable_parent_missing(true, false, false, false)]
#[case::optional_child_missing(false, true, false, false)]
#[case::required_child_present(false, false, true, false)]
#[case::empty_file(false, false, false, true)]
fn missing_nested_columns_retain_qualified_schema_gaps(
    #[case] nullable_parent: bool,
    #[case] nullable_child: bool,
    #[case] present: bool,
    #[case] empty: bool,
) {
    // GIVEN: a nonempty struct may omit a required child beside a known physical sibling.
    let table = table();
    let mut children = vec![Field::new("sibling", DataType::Int64, false)];
    if present {
        children.push(Field::new("wanted", DataType::Int64, nullable_child));
    }
    let schema = Arc::new(Schema::new(vec![Field::new(
        "parent",
        DataType::Struct(children.into()),
        nullable_parent,
    )]));
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, schema.clone(), None).unwrap();
    if !empty {
        let batch = ReaderBuilder::new(schema)
            .build(Cursor::new("{\"parent\":{\"sibling\":1,\"wanted\":2}}\n"))
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        writer.write(&batch).unwrap();
    }
    writer.close().unwrap();
    fs::write(table.path().join("data.parquet"), &bytes).unwrap();
    commit(&table, &[add("data.parquet", bytes.len())]);
    set_schema(
        &table,
        json!([{"name":"parent","nullable":nullable_parent,"metadata":{},
        "type":{"type":"struct","fields":[
            {"name":"sibling","type":"long","nullable":false,"metadata":{}},
            {"name":"wanted","type":"long","nullable":nullable_child,"metadata":{}}
        ]}}]),
        json!({}),
    );
    // WHEN: the shared physical-schema comparison walks the original nested schema.
    let report = lint::inspect_local(table.path().to_str().unwrap(), 0, &content()).unwrap();
    // THEN: required missing children keep a gap, without asserting unknown ancestor populations.
    let physical: Vec<_> = report
        .findings()
        .iter()
        .filter(|d| d.rule == "content.file.physical")
        .collect();
    assert!(
        !physical.iter().any(|d| d.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert_eq!(physical.iter().any(|d| d.kind == DiagnosticKind::Blocked
        && d.observed.contains("absent nonnullable")),
        !nullable_child && !present && !empty, "{}", report.to_text());
}

#[rstest]
#[case::matching("long", false)]
#[case::incompatible("string", true)]
fn physical_schema_checks_present_types(#[case] logical: &str, #[case] violation: bool) {
    // GIVEN: actual Parquet physical INT64 is independent of the logged logical schema.
    let table = table();
    let bytes = parquet();
    fs::write(table.path().join("data.parquet"), &bytes).unwrap();
    commit(&table, &[add("data.parquet", bytes.len())]);
    set_schema(
        &table,
        json!([{"name":"id","type":logical,"nullable":true,"metadata":{}}]),
        json!({}),
    );
    // WHEN: the same public content entrypoint inspects its footer schema.
    let report = lint::inspect_local(table.path().to_str().unwrap(), 0, &content()).unwrap();
    // THEN: an incompatible present type is independently detected.
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == "content.file.physical"
                && d.kind == DiagnosticKind::Violation
                && d.expected.contains("field types")),
        violation,
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::valid(None)]
#[case::negative_second_group(Some(-1))]
#[case::wrong_positive_second_group_total(Some(1))]
fn all_row_groups_are_checked_without_reading_rows(#[case] bad_total: Option<i64>) {
    // GIVEN: standard Parquet has two groups and only the later metadata may be malformed.
    let table = table();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let batch =
        RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1, 2]))]).unwrap();
    let mut bytes = Vec::new();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(1))
        .build();
    let mut writer = ArrowWriter::try_new(&mut bytes, schema, Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    if let Some(total) = bad_total {
        let builder =
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes.clone())).unwrap();
        assert_eq!(builder.metadata().num_row_groups(), 2);
        let mut metadata = builder.metadata().as_ref().clone().into_builder();
        let mut groups = metadata.take_row_groups();
        groups[1] = groups[1]
            .clone()
            .into_builder()
            .set_total_byte_size(total)
            .build()
            .unwrap();
        let metadata = metadata.set_row_groups(groups).build();
        let n = bytes.len();
        let size = u32::from_le_bytes(bytes[n - 8..n - 4].try_into().unwrap()) as usize;
        bytes.truncate(n - 8 - size);
        ParquetMetaDataWriter::new(&mut bytes, &metadata)
            .finish()
            .unwrap();
    }
    fs::write(table.path().join("data.parquet"), &bytes).unwrap();
    let mut action = add("data.parquet", bytes.len());
    if bad_total.is_some() {
        action["add"]["stats"] = json!(json!({"numRecords":3}).to_string());
    }
    commit(&table, &[action]);
    // WHEN: public inspection validates metadata rather than opening a row iterator.
    let report = lint::inspect_local(table.path().to_str().unwrap(), 0, &content()).unwrap();
    // THEN: a malformed later group is as visible as the first; legal groups remain accepted.
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == "content.file.physical" && d.kind == DiagnosticKind::Violation),
        bad_total.is_some(),
        "{}",
        report.to_text()
    );
    if bad_total.is_some() {
        assert!(
            report
                .findings()
                .iter()
                .any(|d| d.rule == "content.file.physical"
                    && d.kind == DiagnosticKind::Violation
                    && d.expected.contains("record count")),
            "an unrelated row-group byte error must not hide a count contradiction: {}",
            report.to_text()
        );
    }
}

#[rstest]
#[case::correct(Some(5), false)]
#[case::wrong(Some(7), true)]
#[case::absent(None, true)]
fn mapped_physical_fields_check_original_field_ids(
    #[case] id: Option<i32>,
    #[case] violation: bool,
) {
    // GIVEN: the log logical name differs from its physical name and declared mapping ID.
    let table = table();
    let mut field = Field::new("physical_id", DataType::Int64, true);
    if let Some(id) = id {
        field = field.with_metadata(HashMap::from([(
            "PARQUET:field_id".to_string(),
            id.to_string(),
        )]));
    }
    let schema = Arc::new(Schema::new(vec![field]));
    let batch =
        RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1, 2]))]).unwrap();
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    fs::write(table.path().join("data.parquet"), &bytes).unwrap();
    commit(&table, &[add("data.parquet", bytes.len())]);
    set_schema(
        &table,
        json!([{"name":"logical","type":"long","nullable":false,
        "metadata":{"delta.columnMapping.physicalName":"physical_id","delta.columnMapping.id":5}}]),
        json!({"delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":"5"}),
    );
    // WHEN: the footer is compared before its physical field IDs can be erased by projection.
    let report = lint::inspect_local(table.path().to_str().unwrap(), 0, &content()).unwrap();
    // THEN: ID mismatches are visible, while optional Parquet repetition is legal for NOT NULL.
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == "content.file.physical" && d.kind == DiagnosticKind::Violation),
        violation,
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::matching(2, false)]
#[case::wrong(3, true)]
fn footer_record_count_uses_the_shared_prepared_statistics(#[case] count: u64, #[case] bad: bool) {
    // GIVEN: original statistics and actual footer row counts are independent declarations.
    let table = table();
    let bytes = parquet();
    fs::write(table.path().join("data.parquet"), &bytes).unwrap();
    let mut action = add("data.parquet", bytes.len());
    action["add"]["stats"] = json!(json!({"numRecords":count}).to_string());
    commit(&table, &[action]);
    // WHEN: the public pipeline prepares stats once and reads the original Parquet footer.
    let report = lint::inspect_local(table.path().to_str().unwrap(), 0, &content()).unwrap();
    // THEN: physical counts consume the shared fact and preserve both original witnesses.
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == "content.file.physical"
                && d.kind == DiagnosticKind::Violation
                && d.expected.contains("record count")),
        bad,
        "{}",
        report.to_text()
    );
}

#[test]
fn raw_commits_have_physical_gaps_without_inventing_object_evidence() {
    // GIVEN: original log bytes identify a file without granting any storage observations.
    let table = table();
    commit(&table, &[add("data.parquet", 100)]);
    let bytes = fs::read(table.path().join("_delta_log/00000000000000000000.json")).unwrap();
    // WHEN: the caller uses the raw-byte API rather than a table engine.
    let report = lint::inspect_commits(&[lint::RawCommit::new(0, bytes)], 0, &content()).unwrap();
    // THEN: physical checking is explicitly blocked and no synthetic object source is retained.
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == "content.file.physical"
                && d.kind == DiagnosticKind::Blocked
                && d.observed.contains("I/O"))
    );
    assert!(
        !report
            .sources()
            .iter()
            .any(|s| s.id.source.ends_with("data.parquet"))
    );
}

#[test]
fn native_actions_have_owned_physical_io_gaps() {
    // GIVEN: a canonical Arrow batch contains a real file reference but no object source.
    let table = table();
    commit(&table, &[add("data.parquet", 100)]);
    let bytes = fs::read(table.path().join("_delta_log/00000000000000000000.json")).unwrap();
    let schema: Schema = delta_kernel::actions::get_all_actions_schema()
        .as_ref()
        .try_into_arrow()
        .unwrap();
    let batches: Vec<_> = ReaderBuilder::new(Arc::new(schema))
        .build(Cursor::new(bytes))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    // WHEN: native content inspection executes without a storage engine.
    let report = lint::inspect_arrow(&batches, 0, &content());
    // THEN: it retains an explicit logical reference gap and fabricates no object bytes.
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == "content.file.physical"
                && d.kind == DiagnosticKind::Blocked
                && d.observed.contains("I/O")),
        "{}",
        report.to_text()
    );
    assert!(
        !report
            .sources()
            .iter()
            .any(|s| s.id.source.ends_with("data.parquet"))
    );
}

#[rstest]
#[case::metadata_only(false)]
#[case::content(true)]
fn cli_content_selection_controls_original_footer_inspection(#[case] physical: bool) {
    // GIVEN: a real local table references a malformed data object with a truthful declared size.
    let table = table();
    fs::write(table.path().join("bad.parquet"), b"not parquet").unwrap();
    commit(&table, &[add("bad.parquet", 11)]);
    // WHEN: the production CLI selects metadata only or includes content.
    let mut command = Command::new(env!("CARGO_BIN_EXE_delta-integrity"));
    command.arg(table.path()).args([
        "--version",
        "0",
        "--no-warnings-as-errors",
        "--format",
        "json",
    ]);
    if physical {
        command.arg("--content");
    }
    let output = command.output().unwrap();
    assert!(output.stderr.is_empty());
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    // THEN: the JSON report exposes actual physical contradictions only when content was selected.
    let findings = report["findings"].as_array().unwrap();
    assert_eq!(
        findings
            .iter()
            .any(|d| d["rule"] == "content.file.physical" && d["kind"] == "violation"),
        physical,
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
}

#[rstest]
#[case::no_statistics(false)]
#[case::recomputed_statistics(true)]
fn historical_file_schema_survives_no_stats_and_analyze_readd(#[case] analyze: bool) {
    // GIVEN: a real INT32 file was introduced under an integer schema, optionally with stats.
    let table = table();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)]));
    let batch =
        RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![1, 2]))]).unwrap();
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    fs::write(table.path().join("data.parquet"), &bytes).unwrap();
    let mut action = add("data.parquet", bytes.len());
    if analyze {
        action["add"]["stats"] = json!(json!({"numRecords":2}).to_string());
    }
    commit(&table, &[action.clone()]);
    set_schema(
        &table,
        json!([{"name":"id","type":"integer","nullable":true,"metadata":{}}]),
        json!({}),
    );
    let original =
        fs::read_to_string(table.path().join("_delta_log/00000000000000000000.json")).unwrap();
    let mut metadata: Value = serde_json::from_str(original.lines().nth(1).unwrap()).unwrap();
    metadata["metaData"]["schemaString"] = json!(
        json!({"type":"struct","fields":[
        {"name":"id","type":"double","nullable":true,"metadata":{}}]})
        .to_string()
    );
    let mut next = format!("{metadata}\n{{\"commitInfo\":{{\"operation\":\"ANALYZE\"}}}}\n");
    if analyze {
        action["add"]["stats"] = json!(
            json!({"numRecords":2,"minValues":{"id":1.0},
            "maxValues":{"id":2.0}})
            .to_string()
        );
        next.push_str(&format!("{action}\n"));
    }
    fs::write(
        table.path().join("_delta_log/00000000000000000001.json"),
        next,
    )
    .unwrap();
    // WHEN: the same ordered replay retains file origin separately from newer statistics schema.
    let report = lint::inspect_local(table.path().to_str().unwrap(), 1, &content()).unwrap();
    // THEN: the unchanged older physical file is not compared to the latest double schema.
    assert!(
        !report
            .findings()
            .iter()
            .any(|d| d.rule == "content.file.physical"
                && (d.kind == DiagnosticKind::Violation || d.kind == DiagnosticKind::Blocked)),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::compatible("long", false)]
#[case::incompatible("string", true)]
fn nested_collection_schemas_compare_qualified_named_children(
    #[case] child_type: &str,
    #[case] bad: bool,
) {
    // GIVEN: a standard Parquet list contains structs with a physical INT64 child.
    let table = table();
    let child = Field::new("n", DataType::Int64, true);
    let item = Field::new(
        "element",
        DataType::Struct(vec![Arc::new(child)].into()),
        true,
    );
    let schema = Arc::new(Schema::new(vec![Field::new(
        "items",
        DataType::List(Arc::new(item)),
        true,
    )]));
    let batch = ReaderBuilder::new(schema.clone())
        .build(Cursor::new(b"{\"items\":[{\"n\":1}]}\n"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    fs::write(table.path().join("data.parquet"), &bytes).unwrap();
    commit(&table, &[add("data.parquet", bytes.len())]);
    set_schema(
        &table,
        json!([{"name":"items","nullable":true,"metadata":{},"type":{
        "type":"array","containsNull":true,"elementType":{"type":"struct","fields":[{
            "name":"n","type":child_type,"nullable":true,"metadata":{}}]}}}]),
        json!({}),
    );
    // WHEN: footer schemas are compared recursively without reading list values or data pages.
    let report = lint::inspect_local(table.path().to_str().unwrap(), 0, &content()).unwrap();
    // THEN: mismatched nested types are violations, and matching types have no gap.
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == "content.file.physical" && d.kind == DiagnosticKind::Violation),
        bad,
        "{}",
        report.to_text()
    );
    if !bad {
        assert!(
            !report
                .findings()
                .iter()
                .any(|d| d.rule == "content.file.physical" && d.kind == DiagnosticKind::Blocked),
            "{}",
            report.to_text()
        );
    }
}

#[rstest]
#[case::matching(2, false)]
#[case::contradiction(3, true)]
fn retained_remove_footers_use_known_original_add_schema_and_count(
    #[case] records: u64,
    #[case] bad: bool,
) {
    // GIVEN: a retained tombstone has a known earlier add and its Parquet object still exists.
    let table = table();
    let bytes = parquet();
    fs::write(table.path().join("data.parquet"), &bytes).unwrap();
    let mut action = add("data.parquet", bytes.len());
    action["add"]["stats"] = json!(json!({"numRecords":records}).to_string());
    commit(&table, &[action]);
    fs::write(
        table.path().join("_delta_log/00000000000000000001.json"),
        format!(
            "{}\n",
            json!({"remove":{"path":"data.parquet","dataChange":true,
            "deletionTimestamp":1}})
        ),
    )
    .unwrap();
    // WHEN: the same replay cursor supplies original facts while observing the retained object.
    let report = lint::inspect_local(table.path().to_str().unwrap(), 1, &content()).unwrap();
    // THEN: no remove.stats is invented; an independent count contradiction points to the old add.
    assert!(
        !report
            .findings()
            .iter()
            .any(|d| d.rule == "content.file.physical" && d.kind == DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
    let mismatch = report.findings().iter().find(|d| {
        d.rule == "content.file.physical"
            && d.kind == DiagnosticKind::Violation
            && d.expected.contains("record count")
    });
    assert_eq!(mismatch.is_some(), bad, "{}", report.to_text());
    if let Some(mismatch) = mismatch {
        assert_eq!(mismatch.primary.as_ref().unwrap().source.version, 0);
        assert_eq!(mismatch.target, 1);
        assert!(
            mismatch
                .related
                .iter()
                .any(|origin| origin.source.source.ends_with("data.parquet"))
        );
    }
}

#[rstest]
#[case::older_add(false, false, true)]
#[case::remove_without_size(true, false, false)]
#[case::remove_with_bad_size(true, true, true)]
fn retained_original_lengths_are_checked_at_the_selected_version(
    #[case] removed: bool,
    #[case] remove_size: bool,
    #[case] bad: bool,
) {
    // GIVEN: a real object was added in an older commit and survives or has a retained tombstone.
    let table = table();
    let bytes = parquet();
    fs::write(table.path().join("older.parquet"), &bytes).unwrap();
    commit(&table, &[add("older.parquet", bytes.len() + 7)]);
    let mut next = json!({"commitInfo":{}});
    if removed {
        next = json!({"remove":{"path":"older.parquet","dataChange":true,
            "deletionTimestamp":1}});
        if remove_size {
            next["remove"]["size"] = json!(bytes.len() + 11);
        }
    }
    fs::write(
        table.path().join("_delta_log/00000000000000000001.json"),
        format!("{next}\n"),
    )
    .unwrap();
    // WHEN: selected-version inspection borrows the retained original rather than a current action.
    let report = lint::inspect_local(table.path().to_str().unwrap(), 1, &content()).unwrap();
    // THEN: absent remove size is legal; contradictions retain the original source version.
    let lengths: Vec<_> = report
        .findings()
        .iter()
        .filter(|d| {
            d.rule == "content.file.physical"
                && d.kind == DiagnosticKind::Violation
                && d.expected.contains("object length")
        })
        .collect();
    assert_eq!(!lengths.is_empty(), bad, "{}", report.to_text());
    for finding in lengths {
        assert_eq!(finding.target, 1);
        assert_eq!(
            finding.primary.as_ref().unwrap().source.version,
            u64::from(removed)
        );
        assert!(
            finding
                .related
                .iter()
                .any(|o| o.source.source.ends_with("older.parquet"))
        );
    }
}

#[rstest]
#[case::length(false)]
#[case::footer_self_check(true)]
fn independent_physical_contradictions_survive_unconstructible_add(#[case] corrupt: bool) {
    // GIVEN: a required Add field is absent, but its path/size and an original object are observed.
    let table = table();
    let bytes = if corrupt {
        b"not parquet".to_vec()
    } else {
        parquet()
    };
    fs::write(table.path().join("partial.parquet"), &bytes).unwrap();
    let mut action = add("partial.parquet", bytes.len() + 7);
    action["add"]
        .as_object_mut()
        .unwrap()
        .remove("modificationTime");
    commit(&table, &[action]);
    // WHEN: source checks and physical acquisition run beside failed full canonical construction.
    let report = lint::inspect_local(table.path().to_str().unwrap(), 0, &content()).unwrap();
    // THEN: the independent length contradiction and optional footer contradiction remain original.
    for expected in ["declared size equals actual object length"]
        .into_iter()
        .chain(corrupt.then_some("readable Parquet metadata and valid framing"))
    {
        let finding = report
            .findings()
            .iter()
            .find(|d| {
                d.rule == "content.file.physical"
                    && d.kind == DiagnosticKind::Violation
                    && d.expected == expected
            })
            .unwrap_or_else(|| panic!("missing {expected}: {}", report.to_text()));
        assert!(finding.primary.is_some());
        assert!(
            finding
                .primary
                .iter()
                .chain(finding.related.iter())
                .any(|o| o.source.source.ends_with("partial.parquet"))
        );
    }
}

#[test]
fn physical_prerequisite_causes_keep_schema_before_length_order() {
    // GIVEN: an observed Add has negative size and no usable physical schema association.
    let table = table();
    let bytes = parquet();
    fs::write(table.path().join("ordered.parquet"), &bytes).unwrap();
    let mut action = add("ordered.parquet", bytes.len());
    action["add"]["size"] = json!(-1);
    commit(&table, &[action]);
    let log = table.path().join("_delta_log/00000000000000000000.json");
    let mut lines: Vec<Value> = fs::read_to_string(&log)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    lines
        .iter_mut()
        .find_map(|line| line.get_mut("metaData"))
        .unwrap()["schemaString"] = json!("{");
    fs::write(
        &log,
        lines
            .iter()
            .map(|line| format!("{line}\n"))
            .collect::<String>(),
    )
    .unwrap();
    // WHEN: the public API collects both independent physical prerequisite gaps.
    let report = lint::inspect_local(table.path().to_str().unwrap(), 0, &content()).unwrap();
    // THEN: inspection-local fact IDs retain the established schema-before-length allocation order.
    let cause_number = |needle: &str| {
        let finding = report
            .findings()
            .iter()
            .find(|d| {
                d.rule == "content.file.physical"
                    && d.kind == DiagnosticKind::Blocked
                    && d.observed.contains(needle)
            })
            .unwrap_or_else(|| panic!("missing {needle}: {}", report.to_text()));
        finding
            .causes
            .iter()
            .filter_map(|id| id.strip_prefix("fact:0:"))
            .map(|n| n.parse::<usize>().unwrap())
            .min()
            .unwrap()
    };
    assert!(
        cause_number("physical-file schema") < cause_number("declared file length"),
        "{}",
        report.to_text()
    );
}
