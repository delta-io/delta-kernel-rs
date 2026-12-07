pub mod common;

use std::fs;
use std::io::Cursor;
use std::process::Command;
use std::sync::Arc;

use delta_integrity::lint::{self, Config, DiagnosticKind};
use delta_kernel::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use parquet::arrow::ArrowWriter;
use rstest::rstest;
use serde_json::{Value, json};

use common::RuleObservations;

#[rstest]
#[case::records("stats_parsed", "numRecords", 3)]
#[case::partition("partitionValues_parsed", "p", 2)]
fn parsed_checkpoint_values_contradict_original_declarations(
    #[case] projection: &str,
    #[case] field: &str,
    #[case] value: i64,
) {
    // GIVEN: original stats declare two rows and partition p=1 independently of the checkpoint.
    let data_type = DataType::Struct(vec![Field::new(field, DataType::Int64, true)].into());
    // WHEN: an actual Parquet checkpoint changes one typed declaration.
    let (report, _) = inspect_projection(projection, data_type, Some(json!({field:value})), true);
    // THEN: the independently observed contradiction is a violation, not only a coverage gap.
    assert!(
        report
            .findings()
            .iter()
            .any(|f| f.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::different(3, true)]
#[case::equal(2, false)]
fn parsed_null_count_agrees_with_original(#[case] value: i64, #[case] violation: bool) {
    // GIVEN: null counts are usable even when an unrelated bound is malformed.
    let dt = DataType::Struct(
        vec![Field::new(
            "nullCount",
            DataType::Struct(vec![Field::new("p", DataType::Int64, true)].into()),
            true,
        )]
        .into(),
    );
    // WHEN: the checkpoint carries an independently typed null count.
    let (report, _) = inspect_declared(
        "stats_parsed",
        dt,
        Some(json!({"nullCount":{"p":value}})),
        true,
        r#"{"numRecords":5,"nullCount":{"p":2},"minValues":{"p":"bad"}}"#,
        Some("1"),
    );
    // THEN: a malformed bound does not erase the count comparison.
    let in_group = |finding: &lint::Diagnostic, group: &str| {
        finding.kind == DiagnosticKind::Violation
            && finding
                .primary
                .as_ref()
                .is_some_and(|origin| origin.path.contains(&lint::PathSegment::Key(group.into())))
    };
    assert_eq!(
        report
            .findings()
            .iter()
            .filter(|finding| in_group(finding, "nullCount"))
            .count()
            > 0,
        violation,
        "{}",
        report.to_text()
    );
    assert!(
        report
            .findings()
            .iter()
            .any(|finding| in_group(finding, "minValues")),
        "malformed independent bound was lost: {}",
        report.to_text()
    );
}

#[rstest]
#[case::different(2, true)]
#[case::equal(1, false)]
fn parsed_bound_uses_original_schema(#[case] value: i64, #[case] violation: bool) {
    // GIVEN: the original minimum is a long under its emitting schema.
    let dt = DataType::Struct(
        vec![Field::new(
            "minValues",
            DataType::Struct(vec![Field::new("p", DataType::Int64, true)].into()),
            true,
        )]
        .into(),
    );
    // WHEN: the checkpoint preserves or changes that independently typed minimum.
    let (report, _) = inspect_declared(
        "stats_parsed",
        dt,
        Some(json!({"minValues":{"p":value}})),
        true,
        r#"{"numRecords":5,"minValues":{"p":1},"maxValues":{"p":9}}"#,
        Some("1"),
    );
    // THEN: schema-qualified bounds are compared rather than blanket blocked.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
}

#[rstest]
#[case::utc_offset(
    "timestamp",
    TimeUnit::Microsecond,
    Some("UTC"),
    "1970-01-01T01:00:00.001+01:00",
    "1970-01-01T00:00:00.001Z",
    false
)]
#[case::timezone_is_display(
    "timestamp",
    TimeUnit::Microsecond,
    Some("America/New_York"),
    "1970-01-01T00:00:00.001Z",
    "1970-01-01T00:00:00.001Z",
    false
)]
#[case::millis_interval(
    "timestamp",
    TimeUnit::Microsecond,
    Some("UTC"),
    "1970-01-01T00:00:00.001Z",
    "1970-01-01T00:00:00.001999Z",
    false
)]
#[case::outside_interval(
    "timestamp",
    TimeUnit::Microsecond,
    Some("UTC"),
    "1970-01-01T00:00:00.001Z",
    "1970-01-01T00:00:00.002Z",
    true
)]
#[case::milliseconds(
    "timestamp",
    TimeUnit::Millisecond,
    Some("UTC"),
    "1970-01-01T00:00:00.001Z",
    "1970-01-01T00:00:00.002Z",
    true
)]
#[case::ntz(
    "timestamp_ntz",
    TimeUnit::Microsecond,
    None,
    "1970-01-01 00:00:00.001",
    "1970-01-01 00:00:00.002",
    true
)]
fn timestamp_bound_agreement(
    #[case] delta_type: &str,
    #[case] unit: TimeUnit,
    #[case] timezone: Option<&str>,
    #[case] original: &str,
    #[case] parsed: &str,
    #[case] violation: bool,
) {
    // GIVEN: original JSON timestamp bounds and an explicitly declared parsed timestamp type.
    let dt = DataType::Struct(
        vec![Field::new(
            "minValues",
            DataType::Struct(
                vec![Field::new(
                    "p",
                    DataType::Timestamp(unit, timezone.map(Into::into)),
                    true,
                )]
                .into(),
            ),
            true,
        )]
        .into(),
    );
    let stats = json!({"numRecords":5,"minValues":{"p":original}}).to_string();
    // WHEN: actual Parquet retains timezone metadata and precision independently of the JSON.
    let (report, _) = inspect_typed(
        "stats_parsed",
        dt,
        Some(json!({"minValues":{"p":parsed}})),
        true,
        &stats,
        Some(""),
        delta_type,
    );
    // THEN: only compatible instants/local values within the protocol interval agree.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    if !violation {
        assert!(report.is_complete(), "{}", report.to_text());
    }
}

#[test]
fn naive_timestamp_partition_does_not_assume_the_writer_zone() {
    // GIVEN: a partition timestamp omits the writer's timezone.
    let dt = DataType::Struct(
        vec![Field::new(
            "p",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        )]
        .into(),
    );
    // WHEN: a parsed timestamp happens to equal an interpretation in UTC.
    let (report, _) = inspect_typed(
        "partitionValues_parsed",
        dt,
        Some(json!({"p":"1970-01-01T00:00:00Z"})),
        true,
        r#"{"numRecords":2}"#,
        Some("1970-01-01 00:00:00"),
        "timestamp",
    );
    // THEN: no host/session timezone is invented to certify this agreement.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(!report.is_complete(), "{}", report.to_text());
}

fn inspect_projection(
    projection: &str,
    data_type: DataType,
    value: Option<Value>,
    original_file: bool,
) -> (RuleObservations, Vec<u8>) {
    inspect_declared(
        projection,
        data_type,
        value,
        original_file,
        r#"{"numRecords":2}"#,
        Some("1"),
    )
}

fn inspect_declared(
    projection: &str,
    data_type: DataType,
    value: Option<Value>,
    original_file: bool,
    stats: &str,
    partition: Option<&str>,
) -> (RuleObservations, Vec<u8>) {
    inspect_typed(
        projection,
        data_type,
        value,
        original_file,
        stats,
        partition,
        "long",
    )
}

fn inspect_typed(
    projection: &str,
    data_type: DataType,
    value: Option<Value>,
    original_file: bool,
    stats: &str,
    partition: Option<&str>,
    delta_type: &str,
) -> (RuleObservations, Vec<u8>) {
    let table = tempfile::tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    let mut rows = std::str::from_utf8(common::VALID_COMMIT)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|row| row.get("commitInfo").is_none())
        .collect::<Vec<_>>();
    let metadata = &mut rows
        .iter_mut()
        .find(|row| row.get("metaData").is_some())
        .unwrap()["metaData"];
    metadata["schemaString"] = json!({"type":"struct","fields":[
        {"name":"p","type":delta_type,"nullable":true,"metadata":{}}
    ]})
    .to_string()
    .into();
    metadata["partitionColumns"] = json!(["p"]);
    let add = json!({"add":{"path":"a.parquet","partitionValues":{"p":partition},
        "stats":stats,"size":10,"modificationTime":1,"dataChange":true}});
    let mut original = rows
        .iter()
        .map(|row| format!("{row}\n"))
        .collect::<String>();
    if original_file {
        original.push_str(&format!("{add}\n"));
    }
    fs::write(log.join("00000000000000000000.json"), original).unwrap();
    let mut checkpoint_add = add;
    checkpoint_add["add"]["dataChange"] = json!(false);
    if let Some(value) = value {
        checkpoint_add["add"][projection] = value;
    }
    rows.push(checkpoint_add);

    let checkpoint_bytes = write_checkpoint(&log, 0, &rows, projection, data_type);
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    (
        RuleObservations::new(report, &["checkpoint.state.payload"]),
        checkpoint_bytes,
    )
}

#[rstest]
#[case::tight_corrupt(
    r#"{"numRecords":50,"tightBounds":true,"nullCount":{"p":30}}"#,
    21,
    true
)]
#[case::tight_recomputed(
    r#"{"numRecords":50,"tightBounds":true,"nullCount":{"p":5}}"#,
    21,
    false
)]
#[case::wide_physical(
    r#"{"numRecords":50,"tightBounds":false,"nullCount":{"p":50}}"#,
    21,
    false
)]
#[case::no_nulls(r#"{"numRecords":50,"nullCount":{"p":0}}"#, 0, false)]
fn tight_null_counts_use_the_matching_population(
    #[case] stats: &str,
    #[case] deleted: i64,
    #[case] violation: bool,
) {
    // GIVEN: stats.numRecords is physical while tight null counts describe live rows.
    let report = inspect_raw_stats(stats, deleted, "long", &["content.stats.null-count"]);
    // WHEN/THEN: actual declared DV cardinality changes only the tight count limit.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
}

#[rstest]
#[case::duplicates(r#"{"numRecords":1,"numRecords":"bad"}"#, true, true)]
#[case::reverse(r#"{"numRecords":"bad","numRecords":1}"#, true, true)]
#[case::bad_null_sibling(r#"{"numRecords":2,"nullCount":{"a":"bad","p":1}}"#, true, false)]
#[case::negative(r#"{"numRecords":-1}"#, true, false)]
#[case::fraction(r#"{"numRecords":1.5}"#, true, false)]
#[case::count_with_bad_bound(r#"{"numRecords":2,"minValues":{"p":"bad"}}"#, false, false)]
fn stats_structure_preserves_independent_occurrences(
    #[case] stats: &str,
    #[case] violation: bool,
    #[case] ambiguous: bool,
) {
    // GIVEN: malformed and duplicate stats retain their original document occurrences.
    let report = inspect_raw_stats(
        stats,
        0,
        "long",
        &["content.stats.fields", "content.stats.counts"],
    );
    // WHEN/THEN: duplicates block selection and malformed observed fields still contradict shape.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    if ambiguous {
        assert!(
            report
                .findings()
                .iter()
                .any(|f| f.kind == DiagnosticKind::Blocked)
        );
    }
}

fn inspect_raw_stats(
    stats: &str,
    deleted: i64,
    delta_type: &str,
    rules: &[&str],
) -> RuleObservations {
    RuleObservations::new(
        lint::inspect_commits(
            &[lint::RawCommit::new(
                0,
                raw_stats_bytes(stats, deleted, delta_type),
            )],
            0,
            &Config {
                metadata: false,
                content: true,
                warnings_as_errors: false,
            },
        )
        .unwrap(),
        rules,
    )
}

fn raw_stats_bytes(stats: &str, deleted: i64, delta_type: &str) -> Vec<u8> {
    let mut rows = std::str::from_utf8(common::VALID_COMMIT)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    rows[1]["metaData"]["schemaString"] = json!({"type":"struct","fields":[
        {"name":"p","type":delta_type,"nullable":true,"metadata":{}}
    ]})
    .to_string()
    .into();
    let mut add = json!({"path":"a.parquet","size":10,"modificationTime":1,
        "partitionValues":{},"dataChange":true,"stats":stats});
    if deleted > 0 {
        add["deletionVector"] = json!({"storageType":"i","pathOrInlineDv":"abc",
        "sizeInBytes":10,"cardinality":deleted});
    }
    rows.push(json!({"add":add}));
    let bytes = rows
        .iter()
        .map(|row| format!("{row}\n"))
        .collect::<String>();
    bytes.into_bytes()
}

#[rstest]
#[case::different(r#"{"numRecords":3}"#, true, true)]
#[case::reordered(r#"{ "tightBounds":true, "numRecords":2 }"#, false, true)]
#[case::malformed(r#"{"numRecords":"bad"}"#, true, false)]
fn crc_statistics_compare_semantic_values(
    #[case] retained: &str,
    #[case] violation: bool,
    #[case] complete: bool,
) {
    // GIVEN: original physical counts are independent of CRC JSON key order.
    let table = tempfile::tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    let mut rows = std::str::from_utf8(common::VALID_COMMIT)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    let mut file = json!({"path":"a.parquet","size":10,"modificationTime":1,
        "partitionValues":{},"dataChange":true,"stats":r#"{"numRecords":2,"tightBounds":true}"#});
    rows.push(json!({"add":file}));
    fs::write(
        log.join("00000000000000000000.json"),
        rows.iter()
            .map(|row| format!("{row}\n"))
            .collect::<String>(),
    )
    .unwrap();
    file["stats"] = json!(retained);
    let crc = json!({"tableSizeBytes":10,"numFiles":1,"numMetadata":1,"numProtocol":1,
        "metadata":rows[1]["metaData"],"protocol":rows[0]["protocol"],"allFiles":[file]});
    fs::write(log.join("00000000000000000000.crc"), crc.to_string()).unwrap();
    // WHEN: the actual local CRC is checked against one original replay.
    let report = RuleObservations::new(
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap(),
        &["crc.collections"],
    );
    // THEN: key order and whitespace do not hide or invent a count contradiction.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(report.is_complete(), complete, "{}", report.to_text());
}

#[rstest]
#[case::physical_valid(2, None, true, false, "p", false)]
#[case::physical_impossible(3, None, true, true, "p", false)]
#[case::tight_live_valid(1, Some(1), true, false, "p", false)]
#[case::tight_live_impossible(2, Some(1), true, true, "p", false)]
#[case::wide_physical_valid(2, Some(1), false, false, "p", false)]
#[case::wide_physical_impossible(3, Some(1), false, false, "p", false)]
#[case::unknown_column(3, None, true, false, "unknown", false)]
#[case::repeated_descendant(3, None, true, false, "p", true)]
fn retained_null_counts_check_their_own_population_without_an_original_leaf(
    #[case] nulls: i64,
    #[case] deleted: Option<i64>,
    #[case] tight: bool,
    #[case] violation: bool,
    #[case] column: &str,
    #[case] repeated: bool,
) {
    // GIVEN: independent original stats omit nullCount, while the CRC supplies its own count.
    let table = tempfile::tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    let mut rows = std::str::from_utf8(common::VALID_COMMIT)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    let dtype = if repeated {
        json!({"type":"array","elementType":"long","containsNull":true})
    } else {
        json!("long")
    };
    rows[1]["metaData"]["schemaString"] = json!(
        json!({"type":"struct","fields":[
            {"name":"p","nullable":true,"metadata":{},"type":dtype}
        ]})
        .to_string()
    );
    let mut file = json!({"path":"a.parquet","size":10,"modificationTime":1,
        "partitionValues":{},"dataChange":true,
        "stats":json!({"numRecords":2,"tightBounds":tight}).to_string()});
    if let Some(deleted) = deleted {
        file["deletionVector"] = json!({"storageType":"i","pathOrInlineDv":"00000",
            "sizeInBytes":0,"cardinality":deleted});
    }
    rows.push(json!({"add":file}));
    fs::write(
        log.join("00000000000000000000.json"),
        rows.iter()
            .map(|row| format!("{row}\n"))
            .collect::<String>(),
    )
    .unwrap();
    let count = if repeated {
        json!({"element":nulls})
    } else {
        json!(nulls)
    };
    file["stats"] = json!(
        json!({"numRecords":2,"tightBounds":tight,
        "nullCount":{column:count}})
        .to_string()
    );
    let crc = json!({"tableSizeBytes":10,"numFiles":1,"numMetadata":1,"numProtocol":1,
        "metadata":rows[1]["metaData"],"protocol":rows[0]["protocol"],"allFiles":[file]});
    let bytes = crc.to_string().into_bytes();
    fs::write(log.join("00000000000000000000.crc"), &bytes).unwrap();
    // WHEN: comparison consumes the once-prepared retained population before its original leaf.
    let report = RuleObservations::new(
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap(),
        &["crc.collections"],
    );
    // THEN: impossible self-counts fail without inventing an independently observed null count.
    let finding = report.findings().iter().find(|finding| {
        finding.kind == DiagnosticKind::Violation && finding.expected.contains("nullCount")
    });
    assert_eq!(finding.is_some(), violation, "{}", report.to_text());
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert!(!report.is_complete(), "{}", report.to_text());
    if let Some(finding) = finding {
        let primary = finding.primary.as_ref().unwrap();
        assert!(primary.source.source.ends_with(".crc"));
        assert!(primary.path.contains(&lint::PathSegment::Embedded));
        let source = report
            .sources()
            .iter()
            .find(|source| source.id == primary.source)
            .unwrap();
        assert_eq!(source.bytes, bytes);
    }
}

#[rstest]
#[case::valid(2, false)]
#[case::impossible(3, true)]
fn retained_null_counts_do_not_require_original_statistics(
    #[values("crc", "checkpoint_json", "checkpoint_parsed")] artifact: &str,
    #[values(None, Some("{broken"))] original_stats: Option<&str>,
    #[case] nulls: i64,
    #[case] violation: bool,
) {
    // GIVEN: the original file/schema is known, but original statistics are absent or unreadable.
    let table = tempfile::tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    let mut rows = std::str::from_utf8(common::VALID_COMMIT)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    rows[1]["metaData"]["schemaString"] = json!(
        json!({"type":"struct","fields":[
            {"name":"p","type":"long","nullable":true,"metadata":{}}
        ]})
        .to_string()
    );
    let mut file = json!({"path":"a.parquet","size":10,"modificationTime":1,
        "partitionValues":{},"dataChange":true});
    if let Some(stats) = original_stats {
        file["stats"] = json!(stats);
    }
    rows.push(json!({"add":file}));
    fs::write(
        log.join("00000000000000000000.json"),
        rows.iter()
            .map(|row| format!("{row}\n"))
            .collect::<String>(),
    )
    .unwrap();
    let own_stats = json!({"numRecords":2,"nullCount":{"p":nulls}});
    let (rule, bytes) = if artifact == "crc" {
        file["stats"] = json!(own_stats.to_string());
        let crc = json!({"tableSizeBytes":10,"numFiles":1,"numMetadata":1,"numProtocol":1,
            "metadata":rows[1]["metaData"],"protocol":rows[0]["protocol"],"allFiles":[file]});
        let bytes = crc.to_string().into_bytes();
        fs::write(log.join("00000000000000000000.crc"), &bytes).unwrap();
        ("crc.collections", bytes)
    } else {
        file["dataChange"] = json!(false);
        if artifact == "checkpoint_json" {
            file["stats"] = json!(own_stats.to_string());
        } else {
            file.as_object_mut().unwrap().remove("stats");
            file["stats_parsed"] = own_stats;
        }
        *rows.last_mut().unwrap() = json!({"add":file});
        let dtype = DataType::Struct(
            vec![
                Field::new("numRecords", DataType::Int64, true),
                Field::new(
                    "nullCount",
                    DataType::Struct(vec![Field::new("p", DataType::Int64, true)].into()),
                    true,
                ),
            ]
            .into(),
        );
        let checkpoint_rows = rows
            .iter()
            .filter(|row| row.get("commitInfo").is_none())
            .cloned()
            .collect::<Vec<_>>();
        let bytes = write_checkpoint(&log, 0, &checkpoint_rows, "stats_parsed", dtype);
        ("checkpoint.state.payload", bytes)
    };
    // WHEN: the public path checks a retained document's own independently readable population.
    let full = lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    assert!(
        !full
            .findings()
            .iter()
            .any(|finding| finding.rule.starts_with("checkpoint.")
                && !finding.rule.starts_with("checkpoint.state.")
                && finding.kind == DiagnosticKind::Violation),
        "{}",
        full.to_text()
    );
    let report = RuleObservations::new(full, &[rule]);
    // THEN: impossible counts fail; missing originals still block cross-representation equality.
    let finding = report.findings().iter().find(|finding| {
        finding.kind == DiagnosticKind::Violation && finding.expected.contains("nullCount")
    });
    assert_eq!(finding.is_some(), violation, "{}", report.to_text());
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert!(!report.is_complete(), "{}", report.to_text());
    assert_eq!(report.exit_code(), 1);
    if let Some(finding) = finding {
        let primary = finding.primary.as_ref().unwrap();
        let source = report
            .sources()
            .iter()
            .find(|source| source.id == primary.source)
            .unwrap();
        assert_eq!(source.bytes, bytes);
        assert!(
            primary
                .path
                .contains(&lint::PathSegment::Key("nullCount".into()))
        );
    }
}

#[rstest]
#[case::compute_equal("COMPUTE STATS", false, true, false)]
#[case::compute_changed("COMPUTE STATS", true, true, false)]
#[case::analyze_equal("ANALYZE", false, true, false)]
#[case::analyze_changed("ANALYZE", true, true, false)]
#[case::unqualified_equal("WRITE", false, true, true)]
#[case::unchanged_schema_readd("WRITE", false, false, false)]
fn recomputed_equal_numeric_bounds_use_the_recomputation_schema(
    #[case] operation: &str,
    #[case] changed: bool,
    #[case] widened: bool,
    #[case] gap: bool,
) {
    // GIVEN: an original LONG file remains physical LONG after a supported decimal widening.
    let table = tempfile::tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("p", DataType::Int64, true)]));
    let batch = ReaderBuilder::new(schema.clone())
        .build(Cursor::new("{\"p\":1}\n{\"p\":2}\n"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    fs::write(table.path().join("a.parquet"), &bytes).unwrap();
    let mut rows = std::str::from_utf8(common::VALID_COMMIT)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    rows[0]["protocol"] = json!({"minReaderVersion":3,"minWriterVersion":7,
        "readerFeatures":["typeWidening"],"writerFeatures":["typeWidening"]});
    rows[1]["metaData"]["partitionColumns"] = json!([]);
    rows[1]["metaData"]["configuration"] = json!({"delta.enableTypeWidening":"true"});
    rows[1]["metaData"]["schemaString"] = json!(
        json!({"type":"struct","fields":[
        {"name":"p","type":"long","nullable":true,"metadata":{}}]})
        .to_string()
    );
    let original_stats = r#"{"numRecords":2,"minValues":{"p":1},"maxValues":{"p":2}}"#;
    let mut file = json!({"path":"a.parquet","size":bytes.len(),"modificationTime":1,
        "partitionValues":{},"dataChange":true,"stats":original_stats});
    rows.push(json!({"add":file}));
    fs::write(
        log.join("00000000000000000000.json"),
        rows.iter()
            .map(|row| format!("{row}\n"))
            .collect::<String>(),
    )
    .unwrap();
    let mut metadata = rows[1].clone();
    if widened {
        metadata["metaData"]["schemaString"] = json!(
            json!({"type":"struct","fields":[
                {"name":"p","type":"decimal(21,1)","nullable":true,"metadata":{
                    "delta.typeChanges":[{"fromType":"long","toType":"decimal(21,1)"}]}}
            ]})
            .to_string()
        );
    }
    fs::write(
        log.join("00000000000000000001.json"),
        format!("{metadata}\n"),
    )
    .unwrap();
    file["dataChange"] = json!(false);
    file["stats"] = json!(if !widened {
        original_stats
    } else if changed {
        r#"{"numRecords":2,"minValues":{"p":1.1},"maxValues":{"p":2.1}}"#
    } else {
        r#"{"numRecords":2,"minValues":{"p":1.0},"maxValues":{"p":2.0}}"#
    });
    fs::write(
        log.join("00000000000000000002.json"),
        format!(
            "{}\n{}\n",
            json!({"commitInfo":{"operation":operation}}),
            json!({"add":file})
        ),
    )
    .unwrap();
    // WHEN: stats are recomputed under the snapshot schema, even if their numeric values match.
    let report = RuleObservations::new(
        lint::inspect_local(
            table.path().to_str().unwrap(),
            2,
            &Config {
                content: true,
                ..Config::default()
            },
        )
        .unwrap(),
        &[
            "content.stats.types",
            "content.stats.schema",
            "content.file.physical",
        ],
    );
    // THEN: decimal stats use their new emission schema; the same physical file keeps LONG.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert_eq!(report.is_complete(), !gap, "{}", report.to_text());
    assert!(
        !report
            .findings()
            .iter()
            .any(|finding| finding.rule == "content.file.physical"
                && finding.kind == DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
    if gap {
        assert!(
            report
                .findings()
                .iter()
                .any(|finding| finding.rule == "content.stats.schema"
                    && finding.kind == DiagnosticKind::Blocked
                    && finding.observed.contains("emission")),
            "{}",
            report.to_text()
        );
    }
}

fn write_checkpoint(
    log: &std::path::Path,
    version: u64,
    rows: &[Value],
    projection: &str,
    data_type: DataType,
) -> Vec<u8> {
    // Dynamic checkpoint projections extend the canonical action schema only in this fixture.
    let canonical: Schema = delta_kernel::actions::get_all_actions_schema()
        .as_ref()
        .try_into_arrow()
        .unwrap();
    let fields = canonical
        .fields()
        .iter()
        .filter(|field| matches!(field.name().as_str(), "protocol" | "metaData" | "add"))
        .map(|field| {
            if field.name() != "add" {
                return field.clone();
            }
            let DataType::Struct(fields) = field.data_type() else {
                panic!("canonical add is a struct");
            };
            let mut fields = fields.to_vec();
            fields.push(Arc::new(Field::new(projection, data_type.clone(), true)));
            Arc::new(
                field
                    .as_ref()
                    .clone()
                    .with_data_type(DataType::Struct(fields.into())),
            )
        })
        .collect::<Vec<_>>();
    let schema = Arc::new(Schema::new(fields));
    let json = rows
        .iter()
        .map(|row| format!("{row}\n"))
        .collect::<String>();
    let reader = ReaderBuilder::new(schema.clone())
        .build(Cursor::new(json))
        .unwrap();
    let checkpoint = log.join(format!("{version:020}.checkpoint.parquet"));
    let mut writer =
        ArrowWriter::try_new(fs::File::create(&checkpoint).unwrap(), schema, None).unwrap();
    for batch in reader {
        writer.write(&batch.unwrap()).unwrap();
    }
    writer.close().unwrap();
    fs::read(checkpoint).unwrap()
}

#[rstest]
#[case::ambiguous_readd(false, Some(0), false, false, false, false)]
#[case::restored(true, Some(0), false, true, false, false)]
#[case::missing_restore_target(true, None, false, false, false, false)]
#[case::removed_at_target(true, Some(1), false, false, false, false)]
#[case::ambiguous_changed_retained_stat(false, Some(0), true, false, false, false)]
#[case::restored_changed_retained_stat(true, Some(0), true, true, true, false)]
#[case::ambiguous_changed_retained_count(false, Some(0), false, false, true, true)]
fn readded_statistics_retain_the_emitting_schema(
    #[case] restore: bool,
    #[case] target: Option<u64>,
    #[case] corrupt: bool,
    #[case] complete: bool,
    #[case] expected_violation: bool,
    #[case] corrupt_records: bool,
) {
    // GIVEN: an old decimal column is dropped before the same file's stats are re-added.
    let table = tempfile::tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    let mut base = std::str::from_utf8(common::VALID_COMMIT)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    base[1]["metaData"]["schemaString"] = json!({"type":"struct","fields":[
        {"name":"p","type":"decimal(10,4)","nullable":true,"metadata":{}}]})
    .to_string()
    .into();
    let old_stats = r#"{"numRecords":2,"minValues":{"p":1.2300}}"#;
    let new_stats = r#"{ "minValues":{"p":123e-2},"numRecords":2 }"#;
    let mut file = json!({"path":"a.parquet","size":10,"modificationTime":1,
        "dataChange":true,"partitionValues":{},"stats":old_stats});
    let mut first = base.clone();
    first.push(json!({"add":file}));
    fs::write(
        log.join("00000000000000000000.json"),
        first
            .iter()
            .map(|row| format!("{row}\n"))
            .collect::<String>(),
    )
    .unwrap();
    let intermediate = if restore {
        json!({"remove":{"path":"a.parquet","dataChange":true}})
    } else {
        json!({"commitInfo":{}})
    };
    fs::write(
        log.join("00000000000000000001.json"),
        format!("{intermediate}\n"),
    )
    .unwrap();
    let mut metadata = base[1].clone();
    metadata["metaData"]["schemaString"] = json!({"type":"struct","fields":[
        {"name":"q","type":"long","nullable":true,"metadata":{}}]})
    .to_string()
    .into();
    fs::write(
        log.join("00000000000000000002.json"),
        format!("{metadata}\n"),
    )
    .unwrap();
    file["stats"] = json!(new_stats);
    let mut info = json!({"commitInfo":{}});
    if restore {
        info["commitInfo"] = json!({"operation":"RESTORE"});
        if let Some(version) = target {
            info["commitInfo"]["operationParameters"] = json!({"version":version.to_string()});
        }
    }
    fs::write(
        log.join("00000000000000000003.json"),
        format!("{info}\n{}\n", json!({"add":file})),
    )
    .unwrap();
    // WHEN: the checkpoint projects out that dropped bound but preserves the JSON information.
    file["dataChange"] = json!(false);
    if corrupt {
        file["stats"] = json!(r#"{"numRecords":2,"minValues":{"p":1.2400}}"#);
    }
    if corrupt_records {
        file["stats"] = json!(r#"{"numRecords":3,"minValues":{"p":123e-2}}"#);
    }
    let checkpoint = vec![base[0].clone(), metadata, json!({"add":file})];
    write_checkpoint(
        &log,
        3,
        &checkpoint,
        "stats_parsed",
        DataType::Struct(vec![Field::new("numRecords", DataType::Int64, true)].into()),
    );
    let report = RuleObservations::new(
        lint::inspect_local(table.path().to_str().unwrap(), 3, &Config::default()).unwrap(),
        &["checkpoint.state.payload"],
    );
    // THEN: qualified history supports comparison; ambiguous emissions keep Error gaps.
    assert_eq!(
        report.has_violations(),
        expected_violation,
        "{}",
        report.to_text()
    );
    assert_eq!(report.is_complete(), complete, "{}", report.to_text());
    if !restore {
        assert!(
            report
                .findings()
                .iter()
                .any(|finding| finding.kind == DiagnosticKind::Blocked
                    && finding.severity == lint::Severity::Error),
            "{}",
            report.to_text()
        );
        assert_eq!(report.exit_code(), 1);
    }
}

#[rstest]
#[case::short_valid("short", r#"{"numRecords":2,"minValues":{"p":32767}}"#, false)]
#[case::short_overflow("short", r#"{"numRecords":2,"minValues":{"p":32768}}"#, true)]
#[case::decimal_precision("decimal(3,1)", r#"{"numRecords":2,"minValues":{"p":100.0}}"#, true)]
#[case::decimal_scale("decimal(3,1)", r#"{"numRecords":2,"minValues":{"p":1.23}}"#, true)]
#[case::float_nan("double", r#"{"numRecords":2,"minValues":{"p":"NaN"}}"#, false)]
#[case::float_infinity("float", r#"{"numRecords":2,"minValues":{"p":"-Infinity"}}"#, false)]
fn bounds_keep_exact_type_and_range_constraints(
    #[case] dtype: &str,
    #[case] stats: &str,
    #[case] violation: bool,
) {
    // GIVEN: each literal is checked in the actual schema that emitted it.
    let report = inspect_raw_stats(stats, 0, dtype, &["content.stats.types"]);
    // WHEN/THEN: supported special floats stay valid and integer/decimal overflow is visible.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
}

#[rstest]
#[case::valid(1, false)]
#[case::corrupt(-1,true)]
fn native_counts_match_raw_report_behavior(#[case] count: i64, #[case] violation: bool) {
    // GIVEN: the same serialized stats text is carried by native Arrow and raw commit input.
    let stats = json!({"numRecords":count}).to_string();
    let bytes = raw_stats_bytes(&stats, 0, "long");
    let canonical: Schema = delta_kernel::actions::get_all_actions_schema()
        .as_ref()
        .try_into_arrow()
        .unwrap();
    let batches = ReaderBuilder::new(Arc::new(canonical))
        .with_batch_size(1)
        .build(Cursor::new(&bytes))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let config = Config {
        metadata: false,
        content: true,
        warnings_as_errors: false,
    };
    // WHEN: both public seams execute the same named count callback over all current occurrences.
    let native = RuleObservations::new(
        lint::inspect_arrow(&batches, 0, &config),
        &["content.stats.counts"],
    );
    let raw = RuleObservations::new(
        lint::inspect_commits(&[lint::RawCommit::new(0, bytes)], 0, &config).unwrap(),
        &["content.stats.counts"],
    );
    // THEN: the contradiction and completeness agree without invented native JSON byte spans.
    assert_eq!(native.has_violations(), violation, "{}", native.to_text());
    assert_eq!(raw.has_violations(), violation, "{}", raw.to_text());
    assert_eq!(native.is_complete(), raw.is_complete());
    assert!(native.findings().iter().all(|finding| {
        finding
            .primary
            .as_ref()
            .is_none_or(|origin| origin.span.is_none())
    }));
}

#[rstest]
#[case::valid(1, false)]
#[case::corrupt(-1,true)]
fn cli_reports_statistics_predicates(#[case] count: i64, #[case] violation: bool) {
    // GIVEN: a local table selects content checks; unrelated unmigrated rules remain explicit gaps.
    let table = tempfile::tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(
        log.join("00000000000000000000.json"),
        raw_stats_bytes(&json!({"numRecords":count}).to_string(), 0, "long"),
    )
    .unwrap();
    // WHEN: the real CLI prints its owned JSON Report.
    let output = Command::new(env!("CARGO_BIN_EXE_delta-integrity"))
        .arg(table.path())
        .args([
            "--version",
            "0",
            "--content",
            "--no-metadata",
            "--no-warnings-as-errors",
            "--format",
            "json",
        ])
        .output()
        .unwrap();
    // THEN: fixed Error/Protocol count findings survive process/report serialization.
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stderr.is_empty());
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    let findings = report["findings"].as_array().unwrap();
    let count_findings = findings
        .iter()
        .filter(|finding| {
            finding["rule"] == "content.stats.counts" && finding["kind"] == "violation"
        })
        .collect::<Vec<_>>();
    assert_eq!(!count_findings.is_empty(), violation, "{report}");
    assert!(
        count_findings
            .iter()
            .all(|finding| finding["basis"] == "protocol" && finding["severity"] == "error")
    );
}

#[rstest]
#[case::equal(1, false)]
#[case::corrupt(2, true)]
fn parsed_partitions_use_literal_physical_mapping_names(
    #[case] value: i64,
    #[case] violation: bool,
) {
    // GIVEN: the logical name differs from a physical name containing dots and slashes.
    let table = tempfile::tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    let mut rows = std::str::from_utf8(common::VALID_COMMIT)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    rows.retain(|row| row.get("commitInfo").is_none());
    rows[0] = json!({"protocol":{"minReaderVersion":2,"minWriterVersion":5}});
    rows[1]["metaData"]["configuration"] = json!({"delta.columnMapping.mode":"name",
        "delta.columnMapping.maxColumnId":"1"});
    rows[1]["metaData"]["partitionColumns"] = json!(["logical"]);
    rows[1]["metaData"]["schemaString"] = json!({"type":"struct","fields":[
        {"name":"logical","type":"long","nullable":true,"metadata":{
            "delta.columnMapping.id":1,"delta.columnMapping.physicalName":"phys.p/x"}}
    ]})
    .to_string()
    .into();
    let mut file = json!({"path":"a.parquet","size":10,"modificationTime":1,"dataChange":true,
        "partitionValues":{"phys.p/x":"1"}});
    rows.push(json!({"add":file}));
    fs::write(
        log.join("00000000000000000000.json"),
        rows.iter()
            .map(|row| format!("{row}\n"))
            .collect::<String>(),
    )
    .unwrap();
    // WHEN: a Parquet struct declares the independent typed value under that exact physical key.
    file["dataChange"] = json!(false);
    file["partitionValues_parsed"] = json!({"phys.p/x":value});
    *rows.last_mut().unwrap() = json!({"add":file});
    write_checkpoint(
        &log,
        0,
        &rows,
        "partitionValues_parsed",
        DataType::Struct(vec![Field::new("phys.p/x", DataType::Int64, true)].into()),
    );
    let report = RuleObservations::new(
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap(),
        &["checkpoint.state.payload"],
    );
    // THEN: mapping is resolved without splitting literal names into paths or using logical names.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert!(report.is_complete(), "{}", report.to_text());
    if violation {
        assert!(
            report
                .findings()
                .iter()
                .any(|finding| finding
                    .primary
                    .as_ref()
                    .is_some_and(|origin| origin.path.last()
                        == Some(&lint::PathSegment::Key("phys.p/x".into()))))
        );
    }
}

#[rstest]
#[case::null(None, Value::Null, false)]
#[case::empty_null(Some(""), Value::Null, false)]
#[case::null_changed(None,json!(0),true)]
fn null_partition_encodings_remain_real_keys(
    #[case] encoded: Option<&str>,
    #[case] parsed: Value,
    #[case] violation: bool,
) {
    // GIVEN: null and empty numeric encodings are permitted partition nulls.
    let dt = DataType::Struct(vec![Field::new("p", DataType::Int64, true)].into());
    // WHEN: the actual parsed cell remains null or changes to a non-null numeric value.
    let (report, _) = inspect_declared(
        "partitionValues_parsed",
        dt,
        Some(json!({"p":parsed})),
        true,
        r#"{"numRecords":2}"#,
        encoded,
    );
    // THEN: the key's nullness is compared without confusing absent map keys and struct padding.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert!(report.is_complete(), "{}", report.to_text());
}

#[rstest]
#[case::old_checkpoint(0, DataType::Int16, false)]
#[case::new_checkpoint(1, DataType::Int32, false)]
#[case::wrong_materialization_type(1, DataType::Int16, true)]
fn checkpoints_bind_to_their_own_version_schema(
    #[case] checkpoint_version: u64,
    #[case] parsed_type: DataType,
    #[case] violation: bool,
) {
    // GIVEN: an old SMALLINT file remains live after the table's column widens to INT.
    let table = tempfile::tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    let mut rows = std::str::from_utf8(common::VALID_COMMIT)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|row| row.get("commitInfo").is_none())
        .collect::<Vec<_>>();
    let schema = |dtype| {
        json!({"type":"struct","fields":[
        {"name":"p","type":dtype,"nullable":true,"metadata":{}}]})
        .to_string()
    };
    rows[1]["metaData"]["schemaString"] = json!(schema("short"));
    let mut file = json!({"path":"a.parquet","size":10,"modificationTime":1,"dataChange":true,
        "partitionValues":{},"stats":r#"{"numRecords":2,"minValues":{"p":1}}"#});
    rows.push(json!({"add":file}));
    fs::write(
        log.join("00000000000000000000.json"),
        rows.iter()
            .map(|row| format!("{row}\n"))
            .collect::<String>(),
    )
    .unwrap();
    let mut current = rows[1].clone();
    current["metaData"]["schemaString"] = json!(schema("integer"));
    fs::write(
        log.join("00000000000000000001.json"),
        format!("{current}\n"),
    )
    .unwrap();
    if checkpoint_version == 1 {
        rows[1] = current;
    }
    file["dataChange"] = json!(false);
    file["stats_parsed"] = json!({"minValues":{"p":1}});
    *rows.last_mut().unwrap() = json!({"add":file});
    // WHEN: the original checkpoint declares an old or new typed statistics projection.
    write_checkpoint(
        &log,
        checkpoint_version,
        &rows,
        "stats_parsed",
        DataType::Struct(
            vec![Field::new(
                "minValues",
                DataType::Struct(vec![Field::new("p", parsed_type, true)].into()),
                true,
            )]
            .into(),
        ),
    );
    let report = RuleObservations::new(
        lint::inspect_local(table.path().to_str().unwrap(), 1, &Config::default()).unwrap(),
        &["checkpoint.state.payload"],
    );
    // THEN: later metadata never reinterprets an older checkpoint or erases the emission schema.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert!(report.is_complete(), "{}", report.to_text());
}
