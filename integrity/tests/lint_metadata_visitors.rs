pub mod common;

use common::RuleObservations;
use delta_integrity::lint::{self, Config, DiagnosticKind, RawCommit};

#[test]
fn invalid_protocol_and_property_remain_independent_without_configuration() {
    // GIVEN: neither the protocol nor the schema can construct a table configuration.
    let bytes = concat!(
        r#"{"protocol":{"minReaderVersion":3,"minWriterVersion":6}}"#,
        "\n",
        r#"{"metaData":{"schemaString":"{","configuration":{"delta.appendOnly":"truthy"}}}"#,
        "\n",
    );
    // WHEN: the selected raw frame runs without a table URL.
    let report = RuleObservations::new(
        lint::inspect_commits(&[RawCommit::new(0, bytes)], 0, &Config::default()).unwrap(),
        &[
            "metadata.protocol.compatibility",
            "metadata.property.syntax",
        ],
    );
    // THEN: each independently established contradiction keeps its original witness.
    for (id, line) in [
        ("metadata.protocol.compatibility", 1),
        ("metadata.property.syntax", 2),
    ] {
        let finding = report
            .findings()
            .iter()
            .find(|d| d.rule == id && d.kind == DiagnosticKind::Violation)
            .unwrap_or_else(|| panic!("missing {id}: {report:#?}"));
        let origin = finding.primary.as_ref().unwrap();
        assert_eq!(origin.source.first_line, line);
        assert!(report.sources().iter().any(|s| s.id == origin.source));
    }
}

#[rstest::rstest]
#[case::opaque("not json")]
#[case::unfinished("{")]
#[case::empty("")]
#[case::json_but_user_owned(r#"{"rowIdHighWaterMark":"opaque"}"#)]
fn user_domain_payload_remains_opaque_without_configuration(#[case] payload: &str) {
    // GIVEN: a canonical user-domain action requires neither a schema nor JSON payload semantics.
    let raw = format!(
        "{}\n{}\n",
        serde_json::json!({"protocol":{"minReaderVersion":1,"minWriterVersion":7,
            "writerFeatures":["domainMetadata"]}}),
        serde_json::json!({"domainMetadata":{
            "domain":"app.state","configuration":payload,"removed":false
        }}),
    );
    // WHEN: the selected metadata-only raw frame has no table URL or metadata action.
    let report = RuleObservations::new(
        lint::inspect_commits(&[RawCommit::new(0, raw)], 0, &Config::default()).unwrap(),
        &[
            "metadata.domain.fields",
            "metadata.domain.json",
            "metadata.domain.unknown",
            "metadata.domain.dependency",
        ],
    );
    // THEN: opaque user text is accepted without invoking a system-domain parser.
    assert!(report.findings().is_empty(), "{report:#?}");
    assert!(report.is_complete(), "{report:#?}");
}

#[test]
fn current_domain_removal_uses_qualified_before_protocol_support() {
    // GIVEN: a removal accompanies dropping support that was present in the preceding protocol.
    let commits = [
        RawCommit::new(
            0,
            concat!(
                concat!(
                    r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":7,"#,
                    r#""writerFeatures":["domainMetadata"]}}"#
                ),
                "\n",
                concat!(
                    r#"{"domainMetadata":{"domain":"app.state","#,
                    r#""configuration":"opaque","removed":false}}"#
                ),
            ),
        ),
        RawCommit::new(
            1,
            concat!(
                r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":7,"writerFeatures":[]}}"#,
                "\n",
                concat!(
                    r#"{"domainMetadata":{"domain":"app.state","#,
                    r#""configuration":"opaque","removed":true}}"#
                ),
            ),
        ),
    ];
    // WHEN: only the selected removal's feature dependency is observed.
    let report = RuleObservations::new(
        lint::inspect_commits(&commits, 1, &Config::default()).unwrap(),
        &["metadata.domain.dependency"],
    );
    // THEN: current support is not silently substituted for the qualified preceding support.
    assert!(report.findings().is_empty(), "{report:#?}");
    assert!(report.is_complete(), "{report:#?}");
}

#[test]
fn invalid_domain_constructor_preserves_independent_field_and_feature_failures() {
    // GIVEN: a bad configuration field does not erase the observed domain action's feature use.
    let bytes = concat!(
        r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#,
        "\n",
        r#"{"domainMetadata":{"domain":"app.state","configuration":false,"removed":false}}"#,
        "\n",
    );
    // WHEN: full DomainMetadata construction is unavailable but independent observations remain.
    let report = RuleObservations::new(
        lint::inspect_commits(&[RawCommit::new(0, bytes)], 0, &Config::default()).unwrap(),
        &["metadata.domain.fields", "metadata.domain.dependency"],
    );
    // THEN: both contradictions retain the same actual original record.
    for id in ["metadata.domain.fields", "metadata.domain.dependency"] {
        let finding = report
            .findings()
            .iter()
            .find(|d| d.rule == id && d.kind == DiagnosticKind::Violation)
            .unwrap_or_else(|| panic!("missing {id}: {report:#?}"));
        assert_eq!(finding.primary.as_ref().unwrap().source.first_line, 2);
    }
}

#[test]
fn repaired_selected_protocol_does_not_recheck_prior_invalid_operands() {
    // GIVEN: the selected version repairs an independently invalid earlier protocol.
    let commits = [
        RawCommit::new(
            0,
            r#"{"protocol":{"minReaderVersion":3,"minWriterVersion":6}}"#,
        ),
        RawCommit::new(
            1,
            r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#,
        ),
    ];
    // WHEN: point compatibility inspects the selected frame rather than the historical transition.
    let report = RuleObservations::new(
        lint::inspect_commits(&commits, 1, &Config::default()).unwrap(),
        &["metadata.protocol.compatibility"],
    );
    // THEN: only the selected compatible operands are in this point rule's evaluation scope.
    assert!(report.findings().is_empty(), "{report:#?}");
    assert!(report.is_complete(), "{report:#?}");
}

#[rstest::rstest]
#[case::inherited_live(false)]
#[case::older_tombstone(true)]
fn inherited_domain_scope_retains_live_records_and_skips_older_tombstones(#[case] removed: bool) {
    // GIVEN: the selected version has no own domains and no longer declares domain support.
    let original = format!(
        "{}\n{}",
        serde_json::json!({"protocol":{
            "minReaderVersion":1,"minWriterVersion":7,"writerFeatures":["domainMetadata"]
        }}),
        serde_json::json!({"domainMetadata":{
            "domain":"app.state","configuration":"opaque","removed":removed
        }})
    );
    let commits = [
        RawCommit::new(0, original),
        RawCommit::new(
            1,
            r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":7,"writerFeatures":[]}}"#,
        ),
    ];
    // WHEN: point dependencies inspect the selected reconciled domain state.
    let report = RuleObservations::new(
        lint::inspect_commits(&commits, 1, &Config::default()).unwrap(),
        &["metadata.domain.dependency"],
    );
    // THEN: a live record retains its original witness; an older tombstone is not rechecked.
    let violations: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| f.kind == DiagnosticKind::Violation)
        .collect();
    assert_eq!(violations.len(), usize::from(!removed), "{report:#?}");
    if let Some(finding) = violations.first() {
        assert_eq!(finding.primary.as_ref().unwrap().source.version, 0);
    }
    assert!(report.is_complete(), "{report:#?}");
}

#[rstest::rstest]
#[case::catalog("catalogManaged", Some("ownership and ratification"))]
#[case::adaptive("adaptiveMetadata-preview", Some("roots, manifests and checkpoint"))]
#[case::unknown("aFutureFeature", Some("coverage contract is unavailable"))]
#[case::known("appendOnly", None)]
#[case::legacy("legacy", None)]
#[case::missing_modern("missing", Some("required feature declarations are unavailable"))]
#[case::reader_only("reader-only", None)]
fn feature_coverage_policy_uses_writer_declarations_and_keeps_their_sources(
    #[case] feature: &str,
    #[case] gap: Option<&str>,
) {
    // GIVEN: coverage has its own writer-side applicability, independent of protocol construction.
    let protocol = match feature {
        "legacy" => serde_json::json!({"minReaderVersion":1,"minWriterVersion":2}),
        "missing" => serde_json::json!({"minReaderVersion":1,"minWriterVersion":7}),
        "reader-only" => serde_json::json!({"minReaderVersion":3,"minWriterVersion":2,
            "readerFeatures":["catalogManaged"]}),
        name => serde_json::json!({"minReaderVersion":1,"minWriterVersion":7,
            "writerFeatures":[name]}),
    };
    let raw = serde_json::json!({"protocol":protocol}).to_string();
    // WHEN: the registered canonical-root rule inspects the selected protocol observations.
    let report = RuleObservations::new(
        lint::inspect_commits(&[RawCommit::new(0, raw.clone())], 0, &Config::default()).unwrap(),
        &["metadata.feature.coverage"],
    );
    // THEN: policy gaps retain their original record; reader-only declarations do not fire.
    if let Some(reason) = gap {
        assert!(
            report
                .findings()
                .iter()
                .any(|f| f.kind == DiagnosticKind::Blocked && f.observed.contains(reason)),
            "{report:#?}"
        );
        for finding in report.findings() {
            let origin = finding.primary.as_ref().unwrap();
            assert_eq!(origin.source.first_line, 1);
            let source = report
                .sources()
                .iter()
                .find(|s| s.id == origin.source)
                .unwrap();
            assert_eq!(source.bytes.as_slice(), raw.as_bytes());
        }
        assert!(!report.is_complete(), "{report:#?}");
    } else {
        assert!(report.findings().is_empty(), "{report:#?}");
        assert!(report.is_complete(), "{report:#?}");
    }
}
