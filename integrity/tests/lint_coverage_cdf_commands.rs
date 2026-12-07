pub mod common;

use std::io::Cursor;
use std::sync::Arc;

use delta_kernel::actions::get_all_actions_schema;
use delta_kernel::arrow::datatypes::{DataType, Schema};
use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;

use delta_integrity::lint::{self, Config, DiagnosticKind, PathSegment, RawCommit};
use rstest::rstest;
use serde_json::{Value, json};

const FEATURE: &str = "content.cdc.feature";
const CDC: &str =
    r#"{"cdc":{"path":"_change_data/c","partitionValues":{},"size":1,"dataChange":false}}"#;

fn metadata(active: Option<&str>) -> Value {
    let mut value: Value =
        serde_json::from_slice(common::VALID_COMMIT.split(|b| *b == b'\n').nth(1).unwrap())
            .unwrap();
    if let Some(active) = active {
        value["metaData"]["configuration"]["delta.enableChangeDataFeed"] = active.into();
    }
    value
}

fn inspect(input: String) -> lint::Report {
    let commit = RawCommit::new(0, input);
    inspect_commits(&[commit])
}

fn inspect_commits(commits: &[RawCommit]) -> lint::Report {
    let report = lint::inspect_commits(commits, 0, &config()).unwrap();
    for source in report.sources() {
        let commit = commits
            .iter()
            .find(|commit| commit.version == source.id.version && commit.source == source.id.source)
            .unwrap();
        let start = source.id.byte_offset;
        assert_eq!(
            source.bytes,
            commit.bytes[start..start + source.bytes.len()]
        );
    }
    for finding in report.findings() {
        for origin in finding.primary.iter().chain(&finding.related) {
            assert!(
                report
                    .sources()
                    .iter()
                    .any(|source| source.id == origin.source)
            );
        }
    }
    report
}

#[rstest]
#[case::valid(false)]
#[case::unrelated_bad_partition_list(true)]
fn disabled_cdf_survives_an_unrelated_metadata_provider_failure(#[case] malformed: bool) {
    // GIVEN: supported CDF is disabled independently of the partition-list type.
    let mut metadata = metadata(Some("false"));
    if malformed {
        metadata["metaData"]["partitionColumns"] = json!({"bad":true});
    }
    let input = format!(
        "{}\n{metadata}\n{CDC}\n",
        json!({"protocol":{"minReaderVersion":1,"minWriterVersion":4}})
    );
    // WHEN: public inspection prepares the original metadata and CDC action.
    let report = inspect(input);
    // THEN: the known disabled property independently contradicts CDC presence.
    assert!(
        report
            .findings()
            .iter()
            .any(|finding| finding.rule == FEATURE
                && finding.kind == DiagnosticKind::Violation
                && finding.expected == "CDF enablement"),
        "{}",
        report.to_text()
    );
    assert_governing_origin(&report, "CDF enablement", "delta.enableChangeDataFeed");
    if malformed {
        assert!(report.findings().iter().any(|finding| {
            finding.rule == "metadata.fields" && finding.kind == DiagnosticKind::Violation
        }));
    }
}

#[test]
fn unsupported_writer_remains_known_beside_unrelated_bad_reader_version() {
    // GIVEN: a known writer cannot support CDF and the reader field is malformed.
    let input = format!(
        "{}\n{}\n{CDC}\n",
        json!({"protocol":{"minReaderVersion":{},"minWriterVersion":3}}),
        metadata(Some("true"))
    );
    // WHEN: the full protocol action projection fails.
    let report = inspect(input);
    // THEN: its independently readable writer still disproves protocol support.
    assert!(
        report
            .findings()
            .iter()
            .any(|finding| finding.rule == FEATURE
                && finding.kind == DiagnosticKind::Violation
                && finding.expected == "CDF protocol support"),
        "{}",
        report.to_text()
    );
    assert_governing_origin(&report, "CDF protocol support", "minWriterVersion");
    assert!(report.findings().iter().any(|finding| {
        finding.rule == "metadata.protocol.fields" && finding.kind == DiagnosticKind::Violation
    }));
}

fn assert_governing_origin(report: &lint::Report, requirement: &str, key: &str) {
    let finding = report
        .findings()
        .iter()
        .find(|finding| {
            finding.rule == FEATURE
                && finding.kind == DiagnosticKind::Violation
                && finding.expected == requirement
        })
        .unwrap();
    assert!(
        finding
            .primary
            .iter()
            .chain(&finding.related)
            .any(|origin| {
                origin.path.last() == Some(&PathSegment::Key(key.into()))
                    && origin.unique
                    && origin.source.version == 0
            })
    );
}

fn config() -> Config {
    Config {
        metadata: true,
        content: true,
        warnings_as_errors: false,
    }
}

fn finding(report: &lint::Report, requirement: &str, kind: DiagnosticKind) -> bool {
    report.findings().iter().any(|finding| {
        finding.rule == FEATURE && finding.expected == requirement && finding.kind == kind
    })
}

fn has_kind(report: &lint::Report, kind: DiagnosticKind) -> bool {
    report
        .findings()
        .iter()
        .any(|finding| finding.rule == FEATURE && finding.kind == kind)
}

fn bad_partition_metadata(configuration: &str) -> String {
    let mut metadata = metadata(None);
    metadata["metaData"]["partitionColumns"] = json!({"bad":true});
    metadata.to_string().replacen(
        "\"configuration\":{}",
        &format!("\"configuration\":{configuration}"),
        1,
    )
}

#[rstest]
#[case::false_value(r#"{"delta.enableChangeDataFeed":"false"}"#, true, false)]
#[case::true_value(r#"{"delta.enableChangeDataFeed":"true"}"#, false, false)]
#[case::mixed_case(r#"{"delta.enableChangeDataFeed":"FaLsE"}"#, true, false)]
#[case::missing_property("{}", true, false)]
#[case::unknown_text(r#"{"delta.enableChangeDataFeed":"unknown"}"#, false, true)]
#[case::null_value(r#"{"delta.enableChangeDataFeed":null}"#, false, true)]
#[case::boolean_value(r#"{"delta.enableChangeDataFeed":false}"#, false, true)]
#[case::null_configuration("null", false, true)]
#[case::bad_configuration("[]", false, true)]
#[case::unreadable_other_property(r#"{"other":{}}"#, false, true)]
#[case::unreadable_sibling(r#"{"delta.enableChangeDataFeed":"true","other":{}}"#, false, true)]
#[case::duplicate_property(
    r#"{"delta.enableChangeDataFeed":"false","delta.enableChangeDataFeed":"true"}"#,
    false,
    true
)]
fn recovered_configuration_preserves_property_qualification(
    #[case] configuration: &str,
    #[case] violation: bool,
    #[case] gap: bool,
) {
    // GIVEN: only the configuration projection can establish activation beside bad partitions.
    let input = format!(
        "{}\n{}\n{CDC}\n",
        json!({"protocol":{"minReaderVersion":1,"minWriterVersion":4}}),
        bad_partition_metadata(configuration)
    );
    // WHEN: the full metadata projection fails and independent fields are prepared.
    let report = inspect(input);
    // THEN: invalid, missing and duplicated inputs keep their distinct meanings.
    assert_eq!(
        finding(&report, "CDF enablement", DiagnosticKind::Violation),
        violation,
        "{}",
        report.to_text()
    );
    assert_eq!(
        has_kind(&report, DiagnosticKind::Blocked),
        gap,
        "{}",
        report.to_text()
    );
    assert!(report.findings().iter().any(|finding| {
        finding.rule == "metadata.fields" && finding.kind == DiagnosticKind::Violation
    }));
}

#[rstest]
#[case::unsupported("3", "", true, false)]
#[case::supported("4", "", false, false)]
#[case::missing_capability("7", r#", "writerFeatures":[]"#, true, false)]
#[case::present_capability("7", r#", "writerFeatures":["changeDataFeed"]"#, false, false)]
#[case::unknown_features("7", r#", "writerFeatures":{}"#, false, true)]
#[case::duplicate_features(
    "7",
    r#", "writerFeatures":["changeDataFeed","changeDataFeed"]"#,
    false,
    true
)]
#[case::null_writer("null", "", false, true)]
#[case::string_writer(r#""3""#, "", false, true)]
#[case::fractional_writer("3.5", "", false, true)]
#[case::duplicate_writer("3", r#", "minWriterVersion":4"#, false, true)]
fn recovered_protocol_preserves_writer_qualification(
    #[case] writer: &str,
    #[case] features: &str,
    #[case] violation: bool,
    #[case] gap: bool,
) {
    // GIVEN: the malformed reader field is independent of writer support and features.
    let protocol = format!("{{\"minReaderVersion\":{{}},\"minWriterVersion\":{writer}{features}}}");
    let input = format!(
        "{{\"protocol\":{protocol}}}\n{}\n{CDC}\n",
        metadata(Some("true"))
    );
    // WHEN: only standard Arrow projections accepted by source qualification remain usable.
    let report = inspect(input);
    // THEN: no incompatible or repeated writer field supplies a support decision.
    assert_eq!(
        finding(&report, "CDF protocol support", DiagnosticKind::Violation),
        violation,
        "{}",
        report.to_text()
    );
    assert_eq!(
        has_kind(&report, DiagnosticKind::Blocked),
        gap,
        "{}",
        report.to_text()
    );
    assert!(report.findings().iter().any(|finding| {
        finding.rule == "metadata.protocol.fields" && finding.kind == DiagnosticKind::Violation
    }));
}

#[rstest]
#[case::metadata_parent("metaData")]
#[case::protocol_parent("protocol")]
fn duplicated_action_parents_never_supply_recovered_values(
    #[case] name: &str,
    #[values(false, true)] reverse: bool,
) {
    // GIVEN: conflicting duplicate parents are retained in both source orders.
    let mut first = metadata(Some("false"));
    first["metaData"]["partitionColumns"] = json!({});
    let (first, second, other) = if name == "metaData" {
        (
            first["metaData"].to_string(),
            metadata(Some("true"))["metaData"].to_string(),
            json!({"protocol":{"minReaderVersion":1,"minWriterVersion":4}}).to_string(),
        )
    } else {
        (
            r#"{"minReaderVersion":{},"minWriterVersion":3}"#.into(),
            r#"{"minReaderVersion":1,"minWriterVersion":4}"#.into(),
            metadata(Some("true")).to_string(),
        )
    };
    let (first, second) = if reverse {
        (second, first)
    } else {
        (first, second)
    };
    let input = format!("{other}\n{{\"{name}\":{first},\"{name}\":{second}}}\n{CDC}\n");
    // WHEN: a standard reader could otherwise choose either physical occurrence.
    let report = inspect(input);
    // THEN: governing parent ambiguity blocks the dependent check without a guessed value.
    assert!(
        !has_kind(&report, DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(
        has_kind(&report, DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
    assert!(report.findings().iter().any(|finding| {
        finding.kind == DiagnosticKind::Blocked
            && finding.rule == FEATURE
            && finding
                .primary
                .iter()
                .chain(&finding.related)
                .any(|origin| !origin.unique)
    }));
}

#[test]
fn alternative_sources_do_not_supply_a_selected_metadata_value() {
    // GIVEN: alternative original sources disagree on CDF activation at the same version.
    let first = format!(
        "{}\n{}\n{CDC}\n",
        json!({"protocol":{"minReaderVersion":1,"minWriterVersion":4}}),
        bad_partition_metadata(r#"{"delta.enableChangeDataFeed":"false"}"#)
    );
    let second = format!("{}\n{CDC}\n", metadata(Some("true")));
    // WHEN: inspection retains both source cohorts.
    let mut first = RawCommit::new(0, first);
    first.source = "first.json".into();
    let mut second = RawCommit::new(0, second);
    second.source = "second.json".into();
    let report = inspect_commits(&[first, second]);
    // THEN: no alternative metadata is chosen as the governing false flag.
    assert!(
        !has_kind(&report, DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(
        has_kind(&report, DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::disabled_metadata("metaData", "partitionColumns", "false", 4, true)]
#[case::enabled_metadata("metaData", "partitionColumns", "true", 4, false)]
#[case::unsupported_protocol("protocol", "minReaderVersion", "true", 3, true)]
#[case::supported_protocol("protocol", "minReaderVersion", "true", 4, false)]
fn native_inputs_preserve_independent_feature_facts(
    #[case] name: &str,
    #[case] child: &str,
    #[case] active: &str,
    #[case] writer: i32,
    #[case] violation: bool,
) {
    // GIVEN: native Arrow declares a malformed sibling and well-typed governing operands.
    let mut metadata = metadata(Some(active));
    let mut protocol = json!({"protocol":{"minReaderVersion":1,"minWriterVersion":writer}});
    if name == "metaData" {
        metadata[name][child] = json!("bad");
    } else {
        protocol[name][child] = json!("bad");
    }
    let canonical: Schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
    let fields: Vec<_> = canonical
        .fields()
        .iter()
        .map(|field| {
            if field.name() != name {
                return field.clone();
            }
            let DataType::Struct(children) = field.data_type() else {
                panic!("action struct")
            };
            let children: Vec<_> = children
                .iter()
                .map(|field| {
                    if field.name() == child {
                        Arc::new(field.as_ref().clone().with_data_type(DataType::Utf8))
                    } else {
                        field.clone()
                    }
                })
                .collect();
            Arc::new(
                field
                    .as_ref()
                    .clone()
                    .with_data_type(DataType::Struct(children.into())),
            )
        })
        .collect();
    let input = format!("{protocol}\n{metadata}\n{CDC}\n");
    let batches = ReaderBuilder::new(Arc::new(Schema::new(fields)))
        .with_batch_size(1)
        .build(Cursor::new(input))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    // WHEN: the public native seam inspects the existing typed columns without JSON recovery.
    let report = lint::inspect_arrow(&batches, 4, &config());
    // THEN: the independent known support/activation result is preserved without invented spans.
    assert_eq!(
        has_kind(&report, DiagnosticKind::Violation),
        violation,
        "{}",
        report.to_text()
    );
    assert!(
        !has_kind(&report, DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .findings()
            .iter()
            .flat_map(|finding| { finding.primary.iter().chain(&finding.related) })
            .all(|origin| origin.span.is_none())
    );
    assert!(report.sources().is_empty());
}

#[rstest]
#[case::false_claim_with_true(json!(false), json!(true), true, false)]
#[case::true_claim_with_false(json!(true), json!(false), true, false)]
#[case::false_claim_with_unknown(json!(false), Value::Null, false, true)]
#[case::no_claim_with_true(Value::Null, json!(true), false, false)]
fn recovered_feature_inputs_do_not_change_summary_and_optimize_checks(
    #[case] claim: Value,
    #[case] flag: Value,
    #[case] summary_violation: bool,
    #[case] summary_gap: bool,
    #[values(false, true)] reverse: bool,
) {
    // GIVEN: malformed metadata coexists with command, summary and independent CDC flags.
    let metadata = bad_partition_metadata(r#"{"delta.enableChangeDataFeed":"false"}"#);
    let actions = format!(
        "{}\n{}\n{CDC}\n",
        json!({"commitInfo":{"operation":"OPTIMIZE","dataChange":claim}}),
        json!({"add":{"path":"a","partitionValues":{},"size":1,
            "modificationTime":1,"dataChange":flag}})
    );
    let protocol = json!({"protocol":{"minReaderVersion":1,"minWriterVersion":4}});
    let input = if reverse {
        format!("{actions}{metadata}\n{protocol}\n")
    } else {
        format!("{protocol}\n{metadata}\n{actions}")
    };
    // WHEN: effective whole-commit P&M is prepared before ordinary named rule callbacks.
    let report = inspect(input);
    // THEN: recovered activation and existing command/summary decisions remain independent.
    assert!(finding(
        &report,
        "CDF enablement",
        DiagnosticKind::Violation
    ));
    for (kind, expected) in [
        (DiagnosticKind::Violation, summary_violation),
        (DiagnosticKind::Blocked, summary_gap),
    ] {
        assert_eq!(
            report.findings().iter().any(|finding| {
                finding.rule == "content.commitInfo.data-change" && finding.kind == kind
            }),
            expected,
            "{}",
            report.to_text()
        );
    }
    assert!(report.findings().iter().any(|finding| {
        finding.rule == "content.operation.optimize" && finding.kind == DiagnosticKind::Violation
    }));
    assert!(!report.findings().iter().any(|finding| {
        finding.rule == "content.data-change" && finding.kind == DiagnosticKind::Violation
    }));
}
