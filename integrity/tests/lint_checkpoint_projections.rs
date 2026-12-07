pub mod common;

use std::fs;
use std::io::Cursor;
use std::sync::Arc;

use delta_integrity::lint::{self, Config, DiagnosticKind, PathSegment};
use delta_kernel::arrow::datatypes::{DataType, Field, Schema};
use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use parquet::arrow::ArrowWriter;
use rstest::rstest;
use serde_json::{Value, json};

use common::RuleObservations;

#[rstest]
#[case::absent(None, false)]
#[case::null(Some(Value::Null), false)]
#[case::present(Some(json!(2)), true)]
fn parsed_projection_comparison_is_explicit(
    #[values("stats_parsed", "partitionValues_parsed")] projection: &str,
    #[case] value: Option<Value>,
    #[case] blocked: bool,
) {
    // GIVEN: optional typed projections are declared in an otherwise matching Parquet checkpoint.
    let field = if projection == "stats_parsed" {
        "numRecords"
    } else {
        "p"
    };
    let data_type = DataType::Struct(vec![Field::new(field, DataType::Int64, true)].into());
    let value = value.map(|value| {
        if value.is_null() {
            value
        } else {
            json!({field:value})
        }
    });

    // WHEN: the public path compares the checkpoint with independent original commit bytes.
    let (report, checkpoint_bytes) = inspect_projection(projection, data_type, value, true);

    // THEN: known partition scalars compare; unavailable original counts retain a precise gap.
    let blocked = blocked && projection == "stats_parsed";
    assert_eq!(report.is_complete(), !blocked, "{}", report.to_text());
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|finding| finding.kind == DiagnosticKind::Blocked),
        blocked,
        "{}",
        report.to_text()
    );
    assert!(!report.has_violations(), "{}", report.to_text());
    if blocked {
        let finding = report
            .findings()
            .iter()
            .find(|finding| finding.kind == DiagnosticKind::Blocked)
            .unwrap();
        let primary = finding.primary.as_ref().unwrap();
        assert_eq!(
            primary.path.last(),
            Some(&PathSegment::Key("numRecords".into()))
        );
        assert_eq!(primary.source.first_line, 0);
        assert!(primary.span.is_none());
        let source = report
            .sources()
            .iter()
            .find(|source| source.id == primary.source)
            .unwrap();
        assert_eq!(source.bytes, checkpoint_bytes);
        assert!(source.bytes.starts_with(b"PAR1"));
    }
}

#[rstest]
fn parsed_projection_rejects_nonobjects(
    #[values("stats_parsed", "partitionValues_parsed")] projection: &str,
) {
    // GIVEN: the original Parquet payload has a scalar where a parsed struct is expected.
    let data_type = DataType::Utf8;
    // WHEN: independent commit replay and the original checkpoint pass through inspect_local.
    let (report, bytes) =
        inspect_projection(projection, data_type, Some(json!("not a struct")), true);

    // THEN: the observed contradiction and the unresolved comparison are both retained.
    assert!(report.has_violations(), "{}", report.to_text());
    assert!(!report.is_complete(), "{}", report.to_text());
    for kind in [DiagnosticKind::Violation, DiagnosticKind::Blocked] {
        let finding = report
            .findings()
            .iter()
            .find(|finding| finding.kind == kind)
            .unwrap();
        let primary = finding.primary.as_ref().unwrap();
        assert_eq!(
            primary.path.last(),
            Some(&PathSegment::Key(projection.into()))
        );
        assert!(primary.span.is_none());
        assert!(
            report
                .sources()
                .iter()
                .any(|source| source.id == primary.source && source.bytes == bytes)
        );
    }
}

#[rstest]
#[case::valid(DataType::Int64, json!(2), false)]
#[case::null(DataType::Int64, Value::Null, false)]
#[case::negative(DataType::Int64, json!(-1), true)]
#[case::string(DataType::Utf8, json!("2"), true)]
#[case::boolean(DataType::Boolean, json!(true), true)]
#[case::fraction(DataType::Float64, json!(1.5), true)]
fn parsed_stats_validate_counts_without_schema_inference(
    #[values(false, true)] nested_null_count: bool,
    #[case] count_type: DataType,
    #[case] count: Value,
    #[case] violation: bool,
) {
    // GIVEN: a typed record count or nested null count with literal dotted/slashed column names.
    let null = count.is_null();
    let (field, data_type, value, path) = if nested_null_count {
        (
            "nullCount",
            DataType::Struct(
                vec![Field::new(
                    "a.b",
                    DataType::Struct(vec![Field::new("x/y", count_type, true)].into()),
                    true,
                )]
                .into(),
            ),
            json!({"a.b":{"x/y":count}}),
            vec!["nullCount", "a.b", "x/y"],
        )
    } else {
        ("numRecords", count_type, count, vec!["numRecords"])
    };
    let data_type = DataType::Struct(vec![Field::new(field, data_type, true)].into());

    // WHEN: standard Parquet decoding retains the projection's actual typed cells.
    let (report, bytes) =
        inspect_projection("stats_parsed", data_type, Some(json!({field:value})), true);

    // THEN: invalid counts fail; nulls make no claim; unreadable comparisons stay open.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(report.is_complete(), null, "{}", report.to_text());
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|finding| finding.kind == DiagnosticKind::Blocked),
        !null
    );
    if violation {
        let finding = report
            .findings()
            .iter()
            .find(|finding| finding.kind == DiagnosticKind::Violation)
            .unwrap();
        let primary = finding.primary.as_ref().unwrap();
        let suffix = path
            .into_iter()
            .map(|key| PathSegment::Key(key.into()))
            .collect::<Vec<_>>();
        assert!(primary.path.ends_with(&suffix));
        assert_eq!(primary.source.first_line, 0);
        assert!(primary.span.is_none());
        assert!(
            report
                .sources()
                .iter()
                .any(|source| source.id == primary.source && source.bytes == bytes)
        );
    }
}

#[rstest]
#[case::null_count("nullCount", DataType::Int64, json!(1))]
#[case::min_values("minValues", DataType::Utf8, json!("not a struct"))]
#[case::max_values("maxValues", DataType::Boolean, json!(true))]
#[case::tight_bounds("tightBounds", DataType::Utf8, json!("true"))]
fn parsed_stats_reject_known_member_shape_errors(
    #[case] field: &str,
    #[case] data_type: DataType,
    #[case] value: Value,
) {
    // GIVEN: known stats envelope members have independently checkable representation contracts.
    let data_type = DataType::Struct(vec![Field::new(field, data_type, true)].into());
    // WHEN: the original typed member is inspected without any dynamic bound-type inference.
    let (report, _) =
        inspect_projection("stats_parsed", data_type, Some(json!({field:value})), true);
    // THEN: the member's shape violates its contract, with the projection comparison still open.
    assert!(report.has_violations(), "{}", report.to_text());
    assert!(!report.is_complete(), "{}", report.to_text());
    let finding = report
        .findings()
        .iter()
        .find(|finding| finding.kind == DiagnosticKind::Violation)
        .unwrap();
    assert_eq!(
        finding.primary.as_ref().unwrap().path.last(),
        Some(&PathSegment::Key(field.into()))
    );
}

#[rstest]
fn parsed_projections_remain_obligations_without_an_original_file(
    #[values("stats_parsed", "partitionValues_parsed")] projection: &str,
) {
    // GIVEN: a checkpoint add has no independently retained original file identity.
    let data_type = DataType::Utf8;
    // WHEN: that add also contains a malformed typed projection.
    let (report, _) = inspect_projection(projection, data_type, Some(json!("not a struct")), false);
    // THEN: the payload's independent contradiction and unresolved comparison are both visible.
    assert!(report.has_violations(), "{}", report.to_text());
    assert!(!report.is_complete(), "{}", report.to_text());
}

fn inspect_projection(
    projection: &str,
    data_type: DataType,
    value: Option<Value>,
    original_file: bool,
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
        {"name":"p","type":"long","nullable":true,"metadata":{}}
    ]})
    .to_string()
    .into();
    metadata["partitionColumns"] = json!(["p"]);
    let add = json!({"add":{"path":"a.parquet","partitionValues":{"p":"2"},"size":10,
        "modificationTime":1,"dataChange":true}});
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
    let checkpoint = log.join("00000000000000000000.checkpoint.parquet");
    let mut writer =
        ArrowWriter::try_new(fs::File::create(&checkpoint).unwrap(), schema, None).unwrap();
    for batch in reader {
        writer.write(&batch.unwrap()).unwrap();
    }
    writer.close().unwrap();
    let checkpoint_bytes = fs::read(checkpoint).unwrap();
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    (
        RuleObservations::new(report, &["checkpoint.state.payload"]),
        checkpoint_bytes,
    )
}
