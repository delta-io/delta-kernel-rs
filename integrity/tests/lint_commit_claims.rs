use std::fs;
use std::io::Cursor;
use std::process::Command;
use std::sync::Arc;

use delta_kernel::actions::get_all_actions_schema;
use delta_kernel::arrow::datatypes::{DataType, Field, Schema};
use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;

use delta_integrity::lint::{self, Basis, Config, DiagnosticKind, RawCommit, Severity};
use rstest::rstest;

const RULE: &str = "content.commitInfo.data-change";
const ADD_TRUE: &str = concat!(
    r#"{"add":{"path":"a","partitionValues":{},"size":1,"modificationTime":1,"#,
    r#""dataChange":true}}"#,
);

fn config() -> Config {
    Config {
        metadata: false,
        content: true,
        warnings_as_errors: true,
    }
}

#[rstest]
#[case("false", ADD_TRUE, true)]
#[case("true", ADD_TRUE, false)]
#[case("false", "", false)]
#[case("false", r#"{"txn":{"appId":"app","version":1}}"#, false)]
#[case(
    "false",
    r#"{"cdc":{"path":"c.parquet","partitionValues":{},"size":1,"dataChange":false}}"#,
    false
)]
#[case("omitted", ADD_TRUE, false)]
fn explicit_commit_data_change_matches_its_file_cohort(
    #[case] claim: &str,
    #[case] actions: &str,
    #[case] violation: bool,
) {
    // GIVEN: an optional claim belongs to the same commit as its complete original file cohort.
    let info = if claim == "omitted" {
        "{}".into()
    } else {
        format!("{{\"dataChange\":{claim}}}")
    };
    let input = format!("{{\"commitInfo\":{info}}}\n{actions}\n");
    // WHEN: content checks inspect the public original-byte seam.
    let report = lint::inspect_commits(&[RawCommit::new(0, input)], 0, &config()).unwrap();
    // THEN: only a contradicted present claim is a consistency violation.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|finding| finding.rule == RULE)
        .collect();
    assert_eq!(
        findings
            .iter()
            .any(|finding| finding.kind == DiagnosticKind::Violation),
        violation,
        "{}",
        report.to_text()
    );
    assert!(
        findings
            .iter()
            .all(|finding| finding.kind != DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
    let entry = report
        .coverage()
        .iter()
        .find(|entry| entry.rule == RULE)
        .expect("claim rule registered");
    assert!(entry.enumeration_closed);
    if violation {
        let finding = findings
            .iter()
            .find(|finding| finding.kind == DiagnosticKind::Violation)
            .unwrap();
        assert_eq!(finding.basis, Basis::Consistency);
        assert_eq!(finding.severity, Severity::Error);
    }
}

#[rstest]
#[case::unrelated_bad_add(r#"{"add":{"size":"bad"},"commitInfo":{"dataChange":false}}"#)]
#[case::bad_operation(r#"{"commitInfo":{"operation":false,"dataChange":false}}"#)]
#[case::bad_timestamp(r#"{"commitInfo":{"inCommitTimestamp":{},"dataChange":false}}"#)]
#[case::bad_transaction(r#"{"commitInfo":{"txnId":[],"dataChange":false}}"#)]
fn independent_claim_survives_unrelated_reader_rejections(#[case] line: &str) {
    // GIVEN: the explicit false summary is readable despite another malformed action or CI field.
    let input = format!("{line}\n{{\"add\":{{\"path\":\"a\",\"dataChange\":true}}}}\n");
    // WHEN: content checks consume the public source-qualified commit.
    let report = lint::inspect_commits(&[RawCommit::new(0, input)], 0, &config()).unwrap();
    // THEN: an independently true file still disproves the summary.
    assert!(
        report
            .findings()
            .iter()
            .any(|finding| finding.rule == RULE && finding.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
}

#[test]
fn metadata_reader_ignores_an_unrelated_bad_action_on_the_same_line() {
    // GIVEN: an unusable add shares a line with a valid protocol, without changing that protocol.
    let input = concat!(
        r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2},"add":{"size":"bad"}}"#,
        "\n",
        r#"{"commitInfo":{}}"#,
        "\n",
    );
    // WHEN: the default metadata selection consumes whole-commit P&M.
    let report = lint::inspect_commits(&[RawCommit::new(0, input)], 0, &Config::default()).unwrap();
    // THEN: the protocol version remains independently readable.
    assert!(
        !report
            .findings()
            .iter()
            .any(|finding| finding.rule == "metadata.protocol.version"
                && finding.kind == DiagnosticKind::Blocked
                && finding.observed.contains("standard Arrow reader")),
        "{}",
        report.to_text()
    );
}

#[test]
fn native_claim_uses_the_same_typed_action_cohort() {
    // GIVEN: native canonical actions include the optional Boolean commit summary extension.
    let canonical: Schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
    let fields: Vec<_> = canonical
        .fields()
        .iter()
        .map(|field| {
            if field.name() == "commitInfo" {
                let DataType::Struct(fields) = field.data_type() else {
                    panic!("CI struct")
                };
                let mut fields = fields.to_vec();
                fields.push(Arc::new(Field::new("dataChange", DataType::Boolean, true)));
                Arc::new(
                    field
                        .as_ref()
                        .clone()
                        .with_data_type(DataType::Struct(fields.into())),
                )
            } else {
                field.clone()
            }
        })
        .collect();
    let input = concat!(
        r#"{"commitInfo":{"dataChange":false}}"#,
        "\n",
        r#"{"add":{"path":"a","partitionValues":{},"size":1,"modificationTime":1,"#,
        r#""dataChange":true}}"#,
        "\n"
    );
    let batches = ReaderBuilder::new(Arc::new(Schema::new(fields)))
        .with_batch_size(1)
        .build(Cursor::new(input))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    // WHEN: the public native API inspects all batches as one commit.
    let report = lint::inspect_arrow(&batches, 0, &config());
    // THEN: the shared typed predicate finds the same observed contradiction.
    assert!(
        report
            .findings()
            .iter()
            .any(|finding| finding.rule == RULE && finding.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::nested_duplicate(r#"{"commitInfo":{"dataChange":false,"dataChange":true}}"#)]
#[case::duplicate_actions(concat!(
    r#"{"commitInfo":{"dataChange":false}}"#, "\n",
    r#"{"commitInfo":{"dataChange":true}}"#,
))]
#[case::duplicate_outer(r#"{"commitInfo":{"dataChange":false},"commitInfo":{"dataChange":true}}"#)]
#[case::malformed(r#"{"commitInfo":{"dataChange":"false"}}"#)]
fn ambiguous_claim_is_blocked_instead_of_selecting_a_value(#[case] info: &str) {
    // GIVEN: conflicting or unreadable claims accompany a true file action.
    let input = format!("{info}\n{{\"add\":{{\"path\":\"a\",\"dataChange\":true}}}}\n");
    // WHEN: content checks inspect the original occurrences.
    let report = lint::inspect_commits(&[RawCommit::new(0, input)], 0, &config()).unwrap();
    // THEN: neither first nor last wins; ambiguity remains a gap with original witnesses.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|finding| finding.rule == RULE)
        .collect();
    assert!(
        findings
            .iter()
            .any(|finding| finding.kind == DiagnosticKind::Blocked),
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
}

#[test]
fn alternative_sources_cannot_form_one_synthetic_commit_claim() {
    // GIVEN: two alternatives are each internally consistent and identify the same version.
    let commits = [
        RawCommit::new(0, "{\"commitInfo\":{\"dataChange\":false}}\n"),
        RawCommit::new(0, "{\"add\":{\"path\":\"a\",\"dataChange\":true}}\n"),
    ];
    // WHEN: the source-qualified cohort remains ambiguous.
    let report = lint::inspect_commits(&commits, 0, &config()).unwrap();
    // THEN: a claim and file from different original alternatives cannot contradict each other.
    assert!(
        !report
            .findings()
            .iter()
            .any(|finding| finding.rule == RULE && finding.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .findings()
            .iter()
            .any(|finding| finding.rule == RULE && finding.kind == DiagnosticKind::Blocked)
    );
}

#[rstest]
#[case::add(r#"{"add":{"path":"a","size":"bad","dataChange":true}}"#)]
#[case::remove(r#"{"remove":{"path":false,"dataChange":true}}"#)]
fn known_file_flag_survives_unrelated_malformed_fields(#[case] action: &str) {
    // GIVEN: a true original flag is independent of another malformed field in that file action.
    let input = format!("{{\"commitInfo\":{{\"dataChange\":false}}}}\n{action}\n");
    // WHEN: content checks prepare the independently consumed Boolean projection.
    let report = lint::inspect_commits(&[RawCommit::new(0, input)], 0, &config()).unwrap();
    // THEN: the known positive witness disproves the summary without certifying other file fields.
    assert!(
        report
            .findings()
            .iter()
            .any(|finding| finding.rule == RULE && finding.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::first_true(
    r#"{"add":{"path":"a","dataChange":true},"add":{"path":"b","dataChange":false}}"#
)]
#[case::last_true(
    r#"{"add":{"path":"a","dataChange":false},"add":{"path":"b","dataChange":true}}"#
)]
fn duplicate_outer_file_actions_do_not_select_one_typed_value(#[case] actions: &str) {
    // GIVEN: the standard reader cannot bind repeated outer fields to separate original payloads.
    let input = format!("{{\"commitInfo\":{{\"dataChange\":false}}}}\n{actions}\n");
    // WHEN: raw occurrences remain owned but the dependent typed population is ambiguous.
    let report = lint::inspect_commits(&[RawCommit::new(0, input)], 0, &config()).unwrap();
    // THEN: a selected Arrow value is never relabeled as either original occurrence.
    assert!(
        !report
            .findings()
            .iter()
            .any(|finding| finding.rule == RULE && finding.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .findings()
            .iter()
            .any(|finding| finding.rule == RULE && finding.kind == DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::null_is_optional("null", "", None)]
#[case::true_empty("true", "", Some(DiagnosticKind::Violation))]
#[case::true_cdc_only(
    "true",
    r#"{"cdc":{"path":"c","partitionValues":{},"size":1,"dataChange":false}}"#,
    Some(DiagnosticKind::Violation)
)]
#[case::remove_true(
    "false",
    r#"{"remove":{"path":"a","dataChange":true}}"#,
    Some(DiagnosticKind::Violation)
)]
#[case::false_flags("false", concat!(
    r#"{"add":{"path":"a","dataChange":false}}"#, "\n",
    r#"{"remove":{"path":"b","dataChange":false}}"#,
), None)]
#[case::mixed_flags("true", concat!(
    r#"{"remove":{"path":"b","dataChange":false}}"#, "\n",
    r#"{"add":{"path":"a","dataChange":true}}"#,
), None)]
#[case::positive_open("false", concat!(
    r#"{"add":{"path":"a","dataChange":true}}"#, "\n42",
), Some(DiagnosticKind::Violation))]
#[case::negative_open("false", "42", Some(DiagnosticKind::Blocked))]
#[case::unknown_flag("true", r#"{"add":{"path":"a"}}"#, Some(DiagnosticKind::Blocked))]
fn explicit_claim_respects_positive_witnesses_and_negative_closure(
    #[case] claim: &str,
    #[case] actions: &str,
    #[case] expected: Option<DiagnosticKind>,
) {
    // GIVEN: the original population can be closed, partial or independently disprove a claim.
    let input = format!("{{\"commitInfo\":{{\"dataChange\":{claim}}}}}\n{actions}\n");
    // WHEN: the same commit's qualified observations are evaluated.
    let report = lint::inspect_commits(&[RawCommit::new(0, input)], 0, &config()).unwrap();
    // THEN: only a closed negative population can establish the absence of a true file action.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|finding| finding.rule == RULE)
        .collect();
    match expected {
        Some(kind) => assert!(
            findings.iter().any(|finding| finding.kind == kind),
            "{}",
            report.to_text()
        ),
        None => assert!(findings.is_empty(), "{}", report.to_text()),
    }
}

#[test]
fn claims_are_not_inherited_from_preceding_commits() {
    // GIVEN: a preceding commit claims false and the selected one adds data with no summary.
    let commits = [
        RawCommit::new(0, "{\"commitInfo\":{\"dataChange\":false}}\n"),
        RawCommit::new(1, "{\"add\":{\"path\":\"a\",\"dataChange\":true}}\n"),
    ];
    // WHEN: only version one is selected.
    let report = lint::inspect_commits(&commits, 1, &config()).unwrap();
    // THEN: the absent optional claim is inapplicable and no previous intent is attached.
    assert!(!report.findings().iter().any(|finding| finding.rule == RULE));
    assert!(report.coverage().iter().any(|entry| {
        entry.rule == RULE && entry.disposition == lint::Disposition::Inapplicable
    }));
}

#[test]
fn claim_selection_and_owned_evidence_are_consistent_across_raw_local_and_cli() {
    // GIVEN: the false summary and true original flag have separate exact source locations.
    let input = concat!(
        r#"{"commitInfo":{"operation":"WRITE","dataChange":false,"client":{"free":[1,{}]}}}"#,
        "\n",
        r#"{"add":{"path":"a","partitionValues":{},"size":1,"modificationTime":1,"#,
        r#""dataChange":true}}"#,
        "\n",
    );
    let table = tempfile::tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), input).unwrap();
    // WHEN: each approved public seam observes the same source and content selection.
    let raw = lint::inspect_commits(&[RawCommit::new(0, input)], 0, &config()).unwrap();
    let local = lint::inspect_local(table.path().to_str().unwrap(), 0, &config()).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_delta-integrity"))
        .arg(table.path())
        .args([
            "--version",
            "0",
            "--no-metadata",
            "--content",
            "--format",
            "json",
        ])
        .output()
        .unwrap();
    // THEN: each reports a consistency violation whose original claim and witness are owned.
    for report in [&raw, &local] {
        let finding = report
            .findings()
            .iter()
            .find(|finding| finding.rule == RULE && finding.kind == DiagnosticKind::Violation)
            .unwrap();
        assert_eq!(
            finding.primary.as_ref().unwrap().path,
            vec![
                lint::PathSegment::Key("commitInfo".into()),
                lint::PathSegment::Key("dataChange".into())
            ]
        );
        assert_eq!(finding.primary.as_ref().unwrap().source.first_line, 1);
        assert!(
            finding
                .related
                .iter()
                .any(|origin| origin.source.first_line == 2)
        );
        for origin in finding.primary.iter().chain(&finding.related) {
            let source = report
                .sources()
                .iter()
                .find(|source| source.id == origin.source)
                .unwrap();
            assert!(!source.bytes.is_empty());
        }
    }
    let cli: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stderr.is_empty());
    assert!(
        cli["findings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|finding| finding["rule"] == RULE
                && finding["kind"] == "violation"
                && finding["basis"] == "consistency")
    );
    let default =
        lint::inspect_commits(&[RawCommit::new(0, input)], 0, &Config::default()).unwrap();
    assert!(
        !default
            .findings()
            .iter()
            .any(|finding| finding.rule == RULE)
    );
    assert!(!default.coverage().iter().any(|entry| entry.rule == RULE));
    assert!(default.exclusions().iter().any(|entry| entry.rule == RULE));
}
