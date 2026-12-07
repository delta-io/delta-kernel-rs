pub mod common;

use delta_integrity::lint::{self, Config, DiagnosticKind, RawCommit};
use rstest::rstest;
use serde_json::{Value, json};

fn commit(dtype: Value, changes: Value, iceberg: bool) -> RawCommit {
    let schema = json!({"type":"struct","fields":[{
        "name":"x","type":dtype,"nullable":true,"metadata":{"delta.typeChanges":changes}
    }]});
    let mut writers = vec!["typeWidening"];
    if iceberg {
        writers.push("icebergCompatV2");
    }
    let protocol = json!({"protocol":{"minReaderVersion":3,"minWriterVersion":7,
        "readerFeatures":["typeWidening"],"writerFeatures":writers}});
    let metadata = json!({"metaData":{
        "id":"12345678-1234-1234-1234-123456789abc",
        "format":{"provider":"parquet","options":{}},"schemaString":schema.to_string(),
        "partitionColumns":[],"configuration":{"delta.enableIcebergCompatV2":"false"}
    }});
    RawCommit::new(0, format!("{protocol}\n{metadata}\n"))
}

#[rstest]
#[case::supported_endpoints("integer", "long")]
#[case::unsupported_endpoint("future_type", "long")]
fn invalid_collection_path_has_its_own_diagnostic_despite_endpoint_gaps(
    #[case] from: &str,
    #[case] to: &str,
) {
    // GIVEN: an array change naming a map child, independently of endpoint support.
    let raw = commit(
        json!({"type":"array","elementType":"long","containsNull":true}),
        json!([{"fromType":from,"toType":to,"fieldPath":"value"}]),
        false,
    );
    // WHEN: the default public metadata pipeline runs all selected checks.
    let report = lint::inspect_commits(&[raw], 0, &Config::default()).unwrap();
    // THEN: the path contradiction survives even when widening cannot be decided.
    assert!(
        report.findings().iter().any(|finding| {
            finding.rule == "metadata.schema.typeChangePath"
                && finding.kind == DiagnosticKind::Violation
        }),
        "{}",
        report.to_text()
    );
    assert!(
        !report.findings().iter().any(|finding| {
            finding.rule == "metadata.schema.typeChanges"
                && finding.kind == DiagnosticKind::Violation
        }),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::both_accept("integer", "long", true, false, false)]
#[case::delta_only("integer", "double", true, false, true)]
#[case::both_reject("long", "integer", true, true, true)]
#[case::no_iceberg_support("integer", "double", false, false, false)]
#[case::decimal_scale("decimal(10,2)", "decimal(12,3)", true, false, true)]
fn widening_rules_have_independent_compatibility_and_applicability(
    #[case] from: &str,
    #[case] to: &str,
    #[case] iceberg: bool,
    #[case] delta_violation: bool,
    #[case] iceberg_violation: bool,
) {
    // GIVEN: one recorded pair and support independent of inactive Iceberg properties.
    let raw = commit(json!(to), json!([{"fromType":from,"toType":to}]), iceberg);
    // WHEN: all metadata rules execute before either observation is selected.
    let report = lint::inspect_commits(&[raw], 0, &Config::default()).unwrap();
    // THEN: each widening rule applies its own matrix; path validity has its own success.
    for (rule, violation) in [
        ("metadata.schema.typeChanges", delta_violation),
        ("metadata.iceberg.widening", iceberg_violation),
        ("metadata.schema.typeChangePath", false),
    ] {
        let observed = common::RuleObservations::new(report.clone(), &[rule]);
        assert_eq!(
            observed.has_violations(),
            violation,
            "{rule}: {}",
            report.to_text()
        );
        assert!(observed.is_complete(), "{rule}: {}", report.to_text());
    }
}

#[rstest]
#[case::missing_endpoint(json!({"toType":"long","fieldPath":"value"}))]
#[case::wrong_kind(json!({"fromType":false,"toType":"long","fieldPath":"value"}))]
#[case::unsupported(json!({"fromType":"future_type","toType":"long","fieldPath":"value"}))]
fn endpoint_gaps_do_not_hide_path_or_other_record_contradictions(#[case] change: Value) {
    // GIVEN: one unusable endpoint and a separate known narrowing in the same array.
    let raw = commit(
        json!({"type":"array","elementType":"long","containsNull":true}),
        json!([change, {"fromType":"long","toType":"integer","fieldPath":"element"}]),
        true,
    );
    // WHEN: the public inspector prepares every occurrence before running the three checks.
    let report = lint::inspect_commits(&[raw], 0, &Config::default()).unwrap();
    // THEN: each widening retains both its gap and independent violation; the path is invalid.
    for rule in ["metadata.schema.typeChanges", "metadata.iceberg.widening"] {
        for kind in [DiagnosticKind::Blocked, DiagnosticKind::Violation] {
            assert!(
                report
                    .findings()
                    .iter()
                    .any(|d| d.rule == rule && d.kind == kind),
                "{rule} {kind:?}: {}",
                report.to_text()
            );
        }
    }
    assert!(
        report.findings().iter().any(|d| {
            d.rule == "metadata.schema.typeChangePath" && d.kind == DiagnosticKind::Violation
        }),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::inherited(1)]
fn path_diagnostics_keep_the_original_embedded_witness(#[case] selected: u64) {
    // GIVEN: the selected version inherits a bad path from an earlier original metadata action.
    let raw = commit(
        json!({"type":"array","elementType":"long","containsNull":true}),
        json!([{"fromType":"integer","toType":"long","fieldPath":"value"}]),
        false,
    );
    let original = raw.bytes.clone();
    let later = RawCommit::new(selected, "{\"commitInfo\":{\"operation\":\"WRITE\"}}\n");
    // WHEN: inspecting a selected version uses earlier evidence without relocating it.
    let report = lint::inspect_commits(&[raw, later], selected, &Config::default()).unwrap();
    // THEN: the owned original source and embedded fieldPath identify the contradiction.
    let finding = report
        .findings()
        .iter()
        .find(|d| d.rule == "metadata.schema.typeChangePath" && d.kind == DiagnosticKind::Violation)
        .unwrap();
    assert_eq!(finding.target, selected);
    let origin = finding.primary.as_ref().unwrap();
    assert_eq!(origin.source.version, 0);
    assert!(origin.path.contains(&lint::PathSegment::Embedded));
    assert_eq!(
        origin.path.last(),
        Some(&lint::PathSegment::Key("fieldPath".into()))
    );
    let source = report
        .sources()
        .iter()
        .find(|s| s.id == origin.source)
        .unwrap();
    assert_eq!(
        source.bytes,
        original[source.id.byte_offset..source.id.byte_offset + source.bytes.len()]
    );
}

#[rstest]
#[case::duplicate_endpoints(
    r#"{"fromType":"integer","fromType":"double","toType":"long","fieldPath":"value"}"#
)]
#[case::duplicate_paths(
    r#"{"fromType":"integer","toType":"long","fieldPath":"element","fieldPath":"value"}"#
)]
fn ambiguous_members_preserve_source_occurrences_and_block_only_dependent_rules(
    #[case] record: &str,
) {
    // GIVEN: duplicate members inside a schema annotation are retained in the original string.
    let mut raw = commit(
        json!({"type":"array","elementType":"long","containsNull":true}),
        json!([]),
        true,
    );
    let lines = String::from_utf8(raw.bytes).unwrap();
    let escaped = serde_json::to_string(record).unwrap();
    raw.bytes = lines
        .replace(
            "\\\"delta.typeChanges\\\":[]",
            &format!(
                "\\\"delta.typeChanges\\\":[{}]",
                &escaped[1..escaped.len() - 1]
            ),
        )
        .into_bytes();
    assert_ne!(raw.bytes, lines.as_bytes());
    let original = raw.bytes.clone();
    // WHEN: all rules inspect the unmodified embedded source rather than a last-wins object.
    let report = lint::inspect_commits(&[raw], 0, &Config::default()).unwrap();
    // THEN: duplicates remain visible and no normalized endpoint/path can certify completeness.
    let rule = if record.contains("fromType\":\"double") {
        "metadata.schema.typeChanges"
    } else {
        "metadata.schema.typeChangePath"
    };
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == rule && d.kind == DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
    let source = report
        .sources()
        .iter()
        .find(|s| s.id.first_line == 2)
        .unwrap();
    assert_eq!(source.bytes, original[source.id.byte_offset..]);
}

#[test]
fn native_arrow_runs_the_same_three_type_change_rules() {
    // GIVEN: canonical native action arrays contain a pair with a bad collection path.
    let raw = commit(
        json!({"type":"array","elementType":"long","containsNull":true}),
        json!([{"fromType":"integer","toType":"double","fieldPath":"value"}]),
        true,
    );
    let schema: delta_kernel::arrow::datatypes::Schema =
        delta_kernel::engine::arrow_conversion::TryIntoArrow::try_into_arrow(
            delta_kernel::actions::get_all_actions_schema().as_ref(),
        )
        .unwrap();
    let batches = delta_kernel::arrow::json::ReaderBuilder::new(std::sync::Arc::new(schema))
        .build(std::io::Cursor::new(&raw.bytes))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    // WHEN: both public backends run the full default metadata group.
    let native = lint::inspect_arrow(&batches, 0, &Config::default());
    let bytes = lint::inspect_commits(&[raw], 0, &Config::default()).unwrap();
    // THEN: the same pair/path contradictions occur with native or original source provenance.
    for report in [&native, &bytes] {
        for (rule, violation) in [
            ("metadata.schema.typeChanges", false),
            ("metadata.iceberg.widening", true),
            ("metadata.schema.typeChangePath", true),
        ] {
            assert_eq!(
                report
                    .findings()
                    .iter()
                    .any(|d| d.rule == rule && d.kind == DiagnosticKind::Violation),
                violation,
                "{}",
                report.to_text()
            );
        }
    }
}

#[test]
fn unclassified_sources_still_block_direct_advanced_callbacks() {
    // GIVEN: valid metadata is accompanied by an unclassified original record.
    let mut raw = commit(json!("long"), json!([]), false);
    raw.bytes.extend_from_slice(b"{broken\n");
    // WHEN: metadata dispatch invokes the registry's named callbacks.
    let report = lint::inspect_commits(&[raw], 0, &Config::default()).unwrap();
    // THEN: the shared cohort gap applies even to otherwise inapplicable advanced rules.
    for rule in [
        "metadata.schema.typeChanges",
        "metadata.iceberg.widening",
        "metadata.schema.typeChangePath",
        "metadata.schema.evolution",
    ] {
        assert!(
            report.findings().iter().any(|d| d.rule == rule
                && d.kind == DiagnosticKind::Blocked
                && d.observed
                    .contains("unclassified or conflicting source records")),
            "{rule}: {}",
            report.to_text()
        );
    }
}

#[test]
fn missing_history_cannot_certify_an_inherited_path() {
    // GIVEN: an earlier malformed path and an unobserved intervening commit.
    let raw = commit(
        json!({"type":"array","elementType":"long","containsNull":true}),
        json!([{"fromType":"integer","toType":"long","fieldPath":"value"}]),
        false,
    );
    // WHEN: only version two is inspected with the missing version-one boundary.
    let report =
        lint::inspect_commits(&[raw, RawCommit::new(2, "{}\n")], 2, &Config::default()).unwrap();
    // THEN: the path rule retains a gap and does not assume stale metadata still governs.
    let path = common::RuleObservations::new(report, &["metadata.schema.typeChangePath"]);
    assert!(!path.has_violations(), "{}", path.to_text());
    assert!(!path.is_complete(), "{}", path.to_text());
    assert!(
        path.findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Blocked)
    );
}
