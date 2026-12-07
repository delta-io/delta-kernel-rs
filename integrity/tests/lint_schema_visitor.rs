pub mod common;

use std::io::Cursor;
use std::sync::Arc;

use common::RuleObservations;
use delta_integrity::lint::{self, Config, DiagnosticKind, PathSegment, RawCommit};
use delta_kernel::actions::get_all_actions_schema;
use delta_kernel::arrow::datatypes::Schema;
use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use rstest::rstest;
use serde_json::{Value, json};

const RULE: &str = "metadata.schema.partitions";

fn metadata(fields: Value, partitions: Value) -> Value {
    json!({"metaData": {
        "id": "a641224f-837f-49d5-8fa9-c623083f9b9d",
        "format": {"provider": "parquet", "options": {}},
        "schemaString": json!({"type": "struct", "fields": fields}).to_string(),
        "partitionColumns": partitions,
        "configuration": {}
    }})
}

fn field(name: &str, data_type: Value) -> Value {
    json!({"name": name, "type": data_type, "nullable": true, "metadata": {}})
}

fn inspect(metadata: Value) -> RuleObservations {
    let input = format!(
        "{}\n{metadata}",
        json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}})
    );
    RuleObservations::new(
        lint::inspect_commits(&[RawCommit::new(0, input)], 0, &Config::default()).unwrap(),
        &[RULE],
    )
}

#[rstest]
#[case::atomic(json!("long"), json!(["p"]), 0)]
#[case::mismatched_case(json!("long"), json!(["P"]), 1)]
#[case::literal_dot(json!("long"), json!(["p.name"]), 0)]
#[case::missing(json!("long"), json!(["missing"]), 1)]
#[case::duplicate(json!("long"), json!(["p.name", "p.name"]), 1)]
#[case::case_folded_duplicate(json!("long"), json!(["p.name", "P.NAME"]), 2)]
#[case::array(json!({"type":"array", "elementType":"long", "containsNull":true}),
    json!(["p.name"]), 1)]
#[case::void(json!("void"), json!(["p.name"]), 1)]
fn registered_partition_family_keeps_literal_names_and_canonical_types(
    #[case] data_type: Value,
    #[case] partitions: Value,
    #[case] violations: usize,
) {
    // GIVEN: the raw inspection seam has no table URL or validated TableConfiguration.
    let fields = json!([field("p.name", data_type), field("p", json!("long"))]);
    // WHEN: the registered metadata family resolves each table-authored partition reference.
    let report = inspect(metadata(fields, partitions));
    // THEN: independent requirements retain their own original partition-column locations.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|finding| finding.kind == DiagnosticKind::Violation)
        .collect();
    assert_eq!(findings.len(), violations, "{report:#?}");
    assert!(report.is_complete(), "{report:#?}");
    for finding in findings {
        let primary = finding.primary.as_ref().unwrap();
        assert!(
            primary
                .path
                .contains(&PathSegment::Key("partitionColumns".into()))
        );
        assert!(
            report
                .sources()
                .iter()
                .any(|source| source.id == primary.source)
        );
    }
}

#[rstest]
fn original_recovery_preserves_literal_partition_names(
    #[values(false, true)] unknown_sibling: bool,
    #[values("p", "P")] reference: &str,
) {
    // GIVEN: a named field and optionally an unknown sibling that prevents canonical construction.
    let mut fields = vec![field("p", json!("long"))];
    if unknown_sibling {
        fields.push(field("future", json!("future_type")));
    }
    // WHEN: persisted metadata uses either the literal name or a differently cased identifier.
    let report = inspect(metadata(json!(fields), json!([reference])));
    // THEN: only the literal name resolves, independently of whole-schema construction success.
    assert_eq!(
        report
            .findings()
            .iter()
            .filter(|f| f.kind == DiagnosticKind::Violation)
            .count(),
        usize::from(reference != "p"),
        "{report:#?}"
    );
    assert!(report.is_complete(), "{report:#?}");
}

#[test]
fn malformed_sibling_keeps_independent_partition_contradictions() {
    // GIVEN: canonical whole-schema construction cannot interpret one unrelated type.
    let fields = json!([
        field("unavailable", json!("future_type")),
        field(
            "bad",
            json!({"type":"array", "elementType":"long", "containsNull":true})
        )
    ]);
    // WHEN: one reference names the known array and another needs the unknown type.
    let report = inspect(metadata(fields, json!(["bad", "unavailable"])));
    // THEN: the positive contradiction survives beside its sibling's localized gap.
    assert!(
        report.findings().iter().any(|finding| {
            finding.kind == DiagnosticKind::Violation
                && finding
                    .primary
                    .as_ref()
                    .is_some_and(|origin| origin.path.last() == Some(&PathSegment::Index(0)))
        }),
        "{report:#?}"
    );
    assert!(
        report
            .findings()
            .iter()
            .any(|finding| finding.kind == DiagnosticKind::Blocked)
    );
}

#[rstest]
fn native_partition_names_resolve_literally_without_table_configuration(
    #[values("p", "P")] reference: &str,
) {
    // GIVEN: native action batches contain only protocol and metadata, without a table URL.
    let metadata = metadata(json!([field("p", json!("long"))]), json!([reference]));
    let input = format!(
        "{}\n{metadata}",
        json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}})
    );
    let schema: Schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
    let batches = ReaderBuilder::new(Arc::new(schema))
        .build(Cursor::new(input))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    // WHEN: public native inspection runs the same registered metadata family.
    let report = RuleObservations::new(
        lint::inspect_arrow(&batches, 0, &Config::default()),
        &[RULE],
    );
    // THEN: only the literal name resolves, with native locations rather than fabricated spans.
    assert_eq!(
        report
            .findings()
            .iter()
            .filter(|f| f.kind == DiagnosticKind::Violation)
            .count(),
        usize::from(reference != "p"),
        "{report:#?}"
    );
    assert!(report.is_complete(), "{report:#?}");
    assert!(report.findings().iter().all(|finding| {
        finding
            .primary
            .as_ref()
            .is_some_and(|origin| origin.span.is_none())
    }));
}

#[test]
fn duplicate_original_fields_keep_both_witnesses_beside_a_known_partition_contradiction() {
    // GIVEN: duplicate names prevent canonical construction, while another field is a known array.
    let fields = json!([
        field("p", json!("long")),
        field("p", json!("string")),
        field(
            "bad",
            json!({"type":"array", "elementType":"long", "containsNull":true})
        )
    ]);
    // WHEN: one partition queries the ambiguous column and another queries the known bad type.
    let report = inspect(metadata(fields, json!(["p", "bad"])));
    // THEN: no duplicate is selected, both witnesses survive, and independent corruption remains.
    let blocked = report
        .findings()
        .iter()
        .find(|f| f.kind == DiagnosticKind::Blocked)
        .unwrap();
    let origins: Vec<_> = blocked.primary.iter().chain(&blocked.related).collect();
    for index in [0, 1] {
        assert!(
            origins
                .iter()
                .any(|origin| { origin.path.last() == Some(&PathSegment::Index(index)) }),
            "{report:#?}"
        );
    }
    assert!(
        report.findings().iter().any(|finding| {
            finding.kind == DiagnosticKind::Violation
                && finding
                    .primary
                    .as_ref()
                    .is_some_and(|origin| origin.path.last() == Some(&PathSegment::Index(1)))
        }),
        "{report:#?}"
    );
    assert!(!report.is_complete());
}
