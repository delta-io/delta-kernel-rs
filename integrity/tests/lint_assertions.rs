use std::io::Cursor;
use std::sync::Arc;

use delta_integrity::lint::{self, Config, DiagnosticKind, RawCommit};
use delta_kernel::actions::get_all_actions_schema;
use delta_kernel::arrow::array::{
    Array, ArrayRef, Float64Array, Int32Array, Int64Array, StringArray, StructArray, new_null_array,
};
use delta_kernel::arrow::datatypes::{DataType, Field, Schema};
use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use rstest::rstest;

const RULE: &str = "content.action.ranges";

fn config() -> Config {
    Config {
        metadata: false,
        content: true,
        warnings_as_errors: false,
    }
}

fn file(action: &str, size: Option<&str>) -> String {
    let size = size.map_or_else(String::new, |value| format!(",\"size\":{value}"));
    format!(
        concat!(
            "{{\"{action}\":{{\"path\":\"a\",\"partitionValues\":{{}},",
            "\"modificationTime\":-1,\"dataChange\":false{size}}}}}\n"
        ),
        action = action,
        size = size
    )
}

fn kinds(report: &lint::Report) -> Vec<DiagnosticKind> {
    report
        .findings()
        .iter()
        .filter(|f| f.rule == RULE)
        .map(|f| f.kind)
        .collect()
}

#[rstest]
#[case::zero("0", false)]
#[case::positive("1", false)]
#[case::max("9223372036854775807", false)]
#[case::negative("-1", true)]
#[case::min("-9223372036854775808", true)]
fn canonical_raw_and_native_sizes_have_the_same_range_result(
    #[values("add", "remove", "cdc")] action: &str,
    #[case] size: &str,
    #[case] negative: bool,
) {
    // GIVEN: file actions differ in signed size, with an unrelated negative timestamp.
    let input = file(action, Some(size));
    let schema: Schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
    let batches = ReaderBuilder::new(Arc::new(schema))
        .with_batch_size(1)
        .build(Cursor::new(&input))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    // WHEN: original bytes and native Arrow cross their public inspection seams.
    let raw = lint::inspect_commits(&[RawCommit::new(0, input)], 0, &config()).unwrap();
    let native = lint::inspect_arrow(&batches, 0, &config());
    // THEN: both evaluate the same signed requirement, without checking modificationTime.
    let expected = if negative {
        vec![DiagnosticKind::Violation]
    } else {
        vec![]
    };
    assert_eq!(kinds(&raw), expected, "{}", raw.to_text());
    assert_eq!(kinds(&native), expected, "{}", native.to_text());
    for report in [&raw, &native] {
        let coverage = report
            .coverage()
            .iter()
            .find(|c| c.rule == RULE && c.subject == lint::Subject::Commit)
            .unwrap();
        assert_eq!(coverage.disposition, lint::Disposition::Evaluated);
        assert!(coverage.enumeration_closed);
    }
}

#[rstest]
fn optional_remove_size_is_legal_in_raw_and_native(
    #[values(None, Some("null"))] size: Option<&str>,
) {
    // GIVEN: the canonical remove size is optional.
    let input = file("remove", size);
    let schema: Schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
    let batches = ReaderBuilder::new(Arc::new(schema))
        .build(Cursor::new(&input))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    // WHEN: both public inspectors evaluate this optional operand.
    let raw = lint::inspect_commits(&[RawCommit::new(0, input)], 0, &config()).unwrap();
    let native = lint::inspect_arrow(&batches, 0, &config());
    // THEN: absence and NULL create neither a range violation nor a coverage gap.
    assert!(kinds(&raw).is_empty(), "{}", raw.to_text());
    assert!(kinds(&native).is_empty(), "{}", native.to_text());
}

#[rstest]
#[case::absent(None)]
#[case::null(Some("null"))]
#[case::string(Some(r#""-1""#))]
#[case::fraction(Some("-1.5"))]
#[case::boolean(Some("false"))]
#[case::object(Some("{}"))]
fn unusable_size_is_not_coerced_into_a_range_result(
    #[values("add", "cdc", "remove")] action: &str,
    #[case] size: Option<&str>,
) {
    let report =
        lint::inspect_commits(&[RawCommit::new(0, file(action, size))], 0, &config()).unwrap();
    let optional = action == "remove" && (size.is_none() || size == Some("null"));
    assert_eq!(
        kinds(&report).contains(&DiagnosticKind::Blocked),
        !optional,
        "{}",
        report.to_text()
    );
    assert!(
        !kinds(&report).contains(&DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::duplicate(r#"{"add":{"size":-4,"size":1}}"#)]
#[case::equal_duplicate(r#"{"remove":{"size":-4,"size":-4}}"#)]
#[case::null_duplicate(r#"{"remove":{"size":null,"size":-4}}"#)]
#[case::parent(r#"{"add":{"size":-4},"add":{"size":1}}"#)]
fn duplicate_operand_or_parent_cannot_select_a_value(#[case] line: &str) {
    let report = lint::inspect_commits(&[RawCommit::new(0, line)], 0, &config()).unwrap();
    assert!(
        kinds(&report).contains(&DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
    assert!(
        !kinds(&report).contains(&DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .findings()
            .iter()
            .filter(|f| f.rule == RULE)
            .flat_map(|f| f.primary.iter().chain(&f.related))
            .any(|origin| !origin.unique)
    );
}

#[test]
fn three_failures_survive_an_unknown_operand_and_a_prior_commit() {
    // GIVEN: a later selected commit has three bad actions around an unknown fourth size.
    let input = format!(
        "{}{}{}{}",
        file("add", Some("-1")),
        file("add", Some("null")),
        file("remove", Some("-2")),
        file("cdc", Some("-3"))
    );
    let commits = [
        RawCommit::new(0, file("add", Some("0"))),
        RawCommit::new(1, input),
    ];
    // WHEN: selected-version inspection advances its existing history cursor.
    let report = lint::inspect_commits(&commits, 1, &config()).unwrap();
    // THEN: NULL is a local gap; no action failure or later action is lost.
    assert_eq!(
        kinds(&report)
            .iter()
            .filter(|k| **k == DiagnosticKind::Violation)
            .count(),
        3,
        "{}",
        report.to_text()
    );
    assert!(kinds(&report).contains(&DiagnosticKind::Blocked));
    assert!(
        report
            .findings()
            .iter()
            .filter(|f| f.rule == RULE)
            .all(|f| f.target == 1)
    );
}

#[rstest]
#[case::string(DataType::Utf8, Arc::new(StringArray::from(vec!["-9"])) as ArrayRef)]
#[case::fraction(DataType::Float64, Arc::new(Float64Array::from(vec![-9.5])) as ArrayRef)]
#[case::int32(DataType::Int32, Arc::new(Int32Array::from(vec![-9])) as ArrayRef)]
#[case::wrong_null(DataType::Utf8, new_null_array(&DataType::Utf8, 1))]
fn native_wrong_declared_types_and_nulls_remain_local_gaps(
    #[case] wrong_type: DataType,
    #[case] wrong_value: ArrayRef,
) {
    // GIVEN: native batches retain negative Long operands, a NULL and an incompatible declaration.
    let batches: Vec<_> = [
        (
            DataType::Int64,
            Arc::new(Int64Array::from(vec![-1])) as ArrayRef,
        ),
        (DataType::Int64, new_null_array(&DataType::Int64, 1)),
        (wrong_type, wrong_value),
        (
            DataType::Int64,
            Arc::new(Int64Array::from(vec![-2])) as ArrayRef,
        ),
        (
            DataType::Int64,
            Arc::new(Int64Array::from(vec![-3])) as ArrayRef,
        ),
    ]
    .into_iter()
    .map(|(data_type, sizes)| {
        let action =
            StructArray::from(vec![(Arc::new(Field::new("size", data_type, true)), sizes)]);
        delta_kernel::arrow::array::RecordBatch::from(StructArray::from(vec![(
            Arc::new(Field::new("add", action.data_type().clone(), true)),
            Arc::new(action) as ArrayRef,
        )]))
    })
    .collect();
    // WHEN: the public native inspector consumes every batch.
    let report = lint::inspect_arrow(&batches, 0, &config());
    // THEN: all negatives fail; unreadable operands are neither cast nor treated as NULL success.
    assert_eq!(
        kinds(&report)
            .iter()
            .filter(|k| **k == DiagnosticKind::Violation)
            .count(),
        3,
        "{}",
        report.to_text()
    );
    assert_eq!(
        kinds(&report)
            .iter()
            .filter(|k| **k == DiagnosticKind::Blocked)
            .count(),
        2,
        "{}",
        report.to_text()
    );
    assert!(
        report
            .findings()
            .iter()
            .filter(|f| f.rule == RULE)
            .all(|f| f.primary.as_ref().is_some_and(|p| p.span.is_none()))
    );
}

#[rstest]
#[case::duplicate_operand(true)]
#[case::duplicate_parent(false)]
fn native_ambiguous_inputs_never_select_a_negative_operand(#[case] child: bool) {
    // GIVEN: either a child name or its action name is duplicated in a native schema.
    let sizes: ArrayRef = Arc::new(Int64Array::from(vec![-8]));
    let size = Arc::new(Field::new("size", DataType::Int64, true));
    let children = if child {
        vec![(size.clone(), sizes.clone()), (size, sizes)]
    } else {
        vec![(size, sizes)]
    };
    let action: ArrayRef = Arc::new(StructArray::from(children));
    let field = Arc::new(Field::new("add", action.data_type().clone(), true));
    let columns = if child {
        vec![(field, action)]
    } else {
        vec![(field.clone(), action.clone()), (field, action)]
    };
    let batch = delta_kernel::arrow::array::RecordBatch::from(StructArray::from(columns));
    // WHEN: native inspection qualifies the schema before expression evaluation.
    let report = lint::inspect_arrow(&[batch], 0, &config());
    // THEN: an ambiguous parent or operand is a gap, never one selected negative value.
    assert!(
        kinds(&report).contains(&DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
    assert!(
        !kinds(&report).contains(&DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
}

#[test]
fn open_enumeration_preserves_all_independent_negative_actions() {
    // GIVEN: an invalid JSON line separates three readable negative file actions.
    let input = format!(
        "{}not-json\n{}{}",
        file("add", Some("-1")),
        file("remove", Some("-2")),
        file("cdc", Some("-3"))
    );
    // WHEN: the public inspector retains partial source evidence.
    let report = lint::inspect_commits(&[RawCommit::new(0, input)], 0, &config()).unwrap();
    // THEN: each failure survives and scoped enumeration remains explicitly open.
    assert_eq!(
        kinds(&report)
            .iter()
            .filter(|k| **k == DiagnosticKind::Violation)
            .count(),
        3,
        "{}",
        report.to_text()
    );
    for action in ["add", "remove", "cdc"] {
        assert!(report.findings().iter().any(|f| {
            f.rule == RULE
                && f.kind == DiagnosticKind::Blocked
                && f.observed
                    .contains(&format!("{action} assertion action enumeration"))
        }));
    }
    assert!(
        report
            .coverage()
            .iter()
            .filter(|c| c.rule == RULE)
            .all(|c| !c.enumeration_closed)
    );
}

#[test]
fn unrelated_actions_do_not_create_a_file_range_obligation() {
    let report = lint::inspect_commits(
        &[RawCommit::new(
            0,
            "{\"txn\":{\"appId\":\"a\",\"version\":1}}\n",
        )],
        0,
        &config(),
    )
    .unwrap();
    assert!(kinds(&report).is_empty(), "{}", report.to_text());
    let coverage = report
        .coverage()
        .iter()
        .find(|c| c.rule == RULE && c.subject == lint::Subject::Commit)
        .unwrap();
    assert_eq!(coverage.disposition, lint::Disposition::Inapplicable);
    assert!(coverage.enumeration_closed);
}

#[rstest]
#[case::bad_stats(r#""stats":false"#)]
#[case::bad_path(r#""path":{}"#)]
#[case::bad_flag(r#""dataChange":"bad""#)]
fn readable_size_survives_an_unrelated_full_action_reader_failure(#[case] bad: &str) {
    // GIVEN: a negative size is well typed beside a field the full action reader rejects.
    let input = format!("{{\"add\":{{\"size\":-7,{bad}}}}}\n");
    // WHEN: the public inspector uses the shared action preparation.
    let report = lint::inspect_commits(&[RawCommit::new(0, input)], 0, &config()).unwrap();
    // THEN: the independent range contradiction survives with its original size location.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| f.rule == RULE)
        .collect();
    assert_eq!(
        findings
            .iter()
            .filter(|f| f.kind == DiagnosticKind::Violation)
            .count(),
        1,
        "{}",
        report.to_text()
    );
    assert!(
        !findings.iter().any(|f| f.kind == DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
}

#[test]
fn every_negative_file_size_is_reported_at_its_original_operand() {
    // GIVEN: independent add, remove and CDC actions all carry negative sizes.
    let input = concat!(
        "{\"add\":{\"path\":\"a\",\"size\":-1,\"dataChange\":true}}\n",
        "{\"remove\":{\"path\":\"b\",\"size\":-2,\"dataChange\":true}}\n",
        "{\"cdc\":{\"path\":\"c\",\"size\":-3,\"dataChange\":false}}\n",
    );
    // WHEN: the public inspector evaluates the range requirement.
    let report = lint::inspect_commits(&[RawCommit::new(0, input)], 0, &config()).unwrap();
    // THEN: every failure retains its real operand and owned original bytes.
    let failures: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| f.rule == RULE && f.kind == DiagnosticKind::Violation)
        .collect();
    assert_eq!(failures.len(), 3, "{}", report.to_text());
    for (failure, expected) in failures.iter().zip(["-1", "-2", "-3"]) {
        assert!(failure.observed.contains(expected), "{failure:?}");
        let origin = failure.primary.as_ref().expect("original operand");
        let source = report
            .sources()
            .iter()
            .find(|s| s.id == origin.source)
            .unwrap();
        assert_eq!(
            origin.path.last(),
            Some(&lint::PathSegment::Key("size".into()))
        );
        let line = input.lines().nth(origin.source.first_line - 1).unwrap();
        assert_eq!(source.bytes, format!("{line}\n").as_bytes());
        assert!(line.contains(expected));
        assert!(
            origin.span.is_none(),
            "shared typed locations have no fabricated byte span"
        );
    }
}
