pub mod common;
use common::RuleObservations;
use delta_integrity::lint::{
    self, Basis, Config, DiagnosticKind, Group, PathSegment, RawCommit, Severity, Subject,
};

fn config(content_only: bool) -> Config {
    Config {
        metadata: !content_only,
        content: content_only,
        ..Default::default()
    }
}

fn inspect(raw: &str, content_only: bool, ids: &[&str]) -> RuleObservations {
    let report =
        lint::inspect_commits(&[RawCommit::new(0, raw)], 0, &config(content_only)).unwrap();
    RuleObservations::new(report, ids)
}

#[rstest::rstest]
#[case::null("null", true)]
#[case::boolean("true", true)]
#[case::number("42", true)]
#[case::string(r#""text""#, true)]
#[case::array("[]", true)]
#[case::object("{}", false)]
fn known_action_payload_kinds_are_checked_without_metadata(
    #[case] payload: &str,
    #[case] invalid: bool,
    #[values(
        "protocol",
        "metaData",
        "add",
        "remove",
        "cdc",
        "txn",
        "domainMetadata",
        "sidecar",
        "checkpointMetadata"
    )]
    action: &str,
    #[values(false, true)] content_only: bool,
) {
    let report = inspect(
        &format!(r#"{{"{action}":{payload}}}"#),
        content_only,
        &["LOG.ACTION"],
    );
    assert_eq!(
        report.findings().len(),
        usize::from(invalid),
        "{}",
        report.to_text()
    );
    if invalid {
        assert_eq!(report.findings()[0].kind, DiagnosticKind::Violation);
        assert_eq!(report.findings()[0].rule, "LOG.ACTION");
    }
    assert!(report.is_complete(), "{}", report.to_text());
}

#[rstest::rstest]
#[case::null("null")]
#[case::boolean("true")]
#[case::number("42")]
#[case::string(r#""text""#)]
#[case::array("[]")]
#[case::object(r#"{"timestamp":"client metadata","operation":false}"#)]
fn commit_info_payload_is_free_json(
    #[case] payload: &str,
    #[values(false, true)] content_only: bool,
) {
    let report = inspect(
        &format!(r#"{{"commitInfo":{payload}}}"#),
        content_only,
        &["LOG.ACTION"],
    );
    assert!(report.findings().is_empty(), "{}", report.to_text());
    assert!(report.is_complete(), "{}", report.to_text());
}

#[rstest::rstest]
#[case::malformed("{", "LOG.JSON")]
#[case::trailing(r#"{"txn":{}} trailing"#, "LOG.JSON")]
#[case::empty("{}", "LOG.ACTION")]
#[case::array("[]", "LOG.ACTION")]
#[case::scalar("1", "LOG.ACTION")]
#[case::multiple(r#"{"protocol":{},"metaData":{}}"#, "LOG.ACTION")]
fn json_syntax_and_envelope_shape_are_distinct(
    #[case] raw: &str,
    #[case] rule: &str,
    #[values(false, true)] content_only: bool,
) {
    // GIVEN: an original line that is either invalid JSON or an invalid action envelope.
    // WHEN: the shared JSON and action observations are inspected, without usable metadata.
    let report = inspect(raw, content_only, &["LOG.JSON", "LOG.ACTION"]);
    // THEN: the established contradiction has the corresponding rule and original line.
    let violations: Vec<_> = report
        .findings()
        .iter()
        .filter(|d| d.kind == DiagnosticKind::Violation)
        .collect();
    assert_eq!(violations.len(), 1, "{}", report.to_text());
    assert_eq!(violations[0].rule, rule);
    assert_eq!(violations[0].primary.as_ref().unwrap().source.first_line, 1);
    assert_eq!(report.sources()[0].bytes, raw.as_bytes());
}

#[rstest::rstest]
fn duplicate_keys_retain_each_occurrence_path_ordinal_and_original_bytes(
    #[values(false, true)] content_only: bool,
) {
    // GIVEN: root duplicates and escaped aliases under a literal map key and an array element.
    let raw = r#"{"commitInfo":{"a.b/x":[{"k":1,"\u006b":2,"k":3}]},"commitInfo":{}}"#;
    // WHEN: the shared duplicate check runs independently of metadata interpretation.
    let report = inspect(raw, content_only, &["LOG.DUPLICATE_KEY"]);
    // THEN: every repeated occurrence has a distinct identity at the original nonunique path.
    assert_eq!(report.findings().len(), 5, "{}", report.to_text());
    let nested_path = vec![
        PathSegment::Key("commitInfo".into()),
        PathSegment::Key("a.b/x".into()),
        PathSegment::Index(0),
        PathSegment::Key("k".into()),
    ];
    let mut nested_ordinals = Vec::new();
    let mut root_ordinals = Vec::new();
    for finding in report.findings() {
        assert_eq!(finding.kind, DiagnosticKind::Blocked);
        let Subject::Occurrence(evidence) = &finding.subject else {
            panic!("{finding:?}")
        };
        assert!(!evidence.origin.unique);
        assert!(evidence.origin.span.is_none());
        assert_eq!(finding.primary.as_ref(), Some(&evidence.origin));
        assert!(!finding.related.is_empty());
        if evidence.origin.path == nested_path {
            nested_ordinals.push(evidence.ordinals.clone());
        } else {
            assert_eq!(
                evidence.origin.path,
                [PathSegment::Key("commitInfo".into())]
            );
            root_ordinals.push(evidence.ordinals.clone());
        }
    }
    nested_ordinals.sort();
    root_ordinals.sort();
    assert_eq!(
        nested_ordinals,
        [vec![0, 0, 0], vec![0, 0, 1], vec![0, 0, 2]]
    );
    assert_eq!(root_ordinals, [vec![0], vec![1]]);
    assert_eq!(report.sources()[0].bytes, raw.as_bytes());
    assert!(!report.has_violations());
    assert!(!report.is_complete());
}

#[rstest::rstest]
#[case::protocol(
    r#"{"protocol":{"minReaderVersion":null,"minreaderVersion":1}}"#,
    &["protocol", "minreaderVersion"]
)]
#[case::metadata(
    r#"{"metaData":{"id":false,"future.field/x":1}}"#,
    &["metaData", "future.field/x"]
)]
#[case::format(
    r#"{"metaData":{"format":{"provider":null,"futureField":1}}}"#,
    &["metaData", "format", "futureField"]
)]
#[case::domain(
    r#"{"domainMetadata":{"removed":null,"futureField":1}}"#,
    &["domainMetadata", "futureField"]
)]
#[case::txn(r#"{"txn":{"version":null,"futureField":1}}"#, &["txn", "futureField"])]
#[case::add(r#"{"add":{"path":null,"futureField":1}}"#, &["add", "futureField"])]
#[case::remove(r#"{"remove":{"path":null,"futureField":1}}"#, &["remove", "futureField"])]
#[case::cdc(r#"{"cdc":{"path":null,"futureField":1}}"#, &["cdc", "futureField"])]
#[case::add_dv(
    r#"{"add":{"deletionVector":{"offset":null,"futureField":1}}}"#,
    &["add", "deletionVector", "futureField"]
)]
#[case::remove_dv(
    r#"{"remove":{"deletionVector":{"offset":null,"futureField":1}}}"#,
    &["remove", "deletionVector", "futureField"]
)]
#[case::sidecar(r#"{"sidecar":{"path":null,"futureField":1}}"#, &["sidecar", "futureField"])]
#[case::checkpoint(
    r#"{"checkpointMetadata":{"version":null,"futureField":1}}"#,
    &["checkpointMetadata", "futureField"]
)]
fn unknown_fields_are_located_advice_despite_malformed_known_siblings(
    #[case] raw: &str,
    #[case] path: &[&str],
    #[values(false, true)] content_only: bool,
) {
    // GIVEN: a forward-compatible field beside an independently malformed known value.
    // WHEN: shared unexpected-field observations are inspected.
    let report = inspect(raw, content_only, &["LOG.UNKNOWN_FIELD"]);
    // THEN: the unknown field is advice at its literal original path, without a protocol violation.
    assert_eq!(report.findings().len(), 1, "{}", report.to_text());
    let finding = &report.findings()[0];
    assert_eq!(finding.kind, DiagnosticKind::Advice);
    assert_eq!(finding.basis, Basis::Recommendation);
    assert_eq!(
        finding.primary.as_ref().unwrap().path,
        path.iter()
            .map(|key| PathSegment::Key((*key).into()))
            .collect::<Vec<_>>()
    );
    assert_eq!(report.sources()[0].bytes, raw.as_bytes());
    assert!(!report.has_violations());
    assert!(report.is_complete());
}

#[rstest::rstest]
fn known_feature_fields_and_open_client_data_are_not_unexpected(
    #[values(false, true)] content_only: bool,
) {
    // GIVEN: every known field, feature fields, open maps, client metadata, and an opaque domain.
    let actions = serde_json::json!([
        {"protocol":{"minReaderVersion":3,"minWriterVersion":7,
            "readerFeatures":[],"writerFeatures":[]}},
        {"metaData":{"id":"id","name":"n","description":"d",
            "format":{"provider":"parquet","options":{"futureOption":"value"}},
            "schemaString":"opaque","partitionColumns":[],"createdTime":0,
            "configuration":{"my.future.property":"value"}}},
        {"add":{"path":"p","partitionValues":{"literal.field/x":"value"},"size":0,
            "modificationTime":0,"dataChange":true,"stats":"opaque",
            "tags":{"client.tag":"value"},"deletionVector":{"storageType":"i",
                "pathOrInlineDv":"","offset":null,"sizeInBytes":0,"cardinality":0},
            "baseRowId":0,"defaultRowCommitVersion":0,"clusteringProvider":"client",
            "backReference":{"manifest":"m","pos":0},"stats_parsed":{"futureColumn":1},
            "partitionValues_parsed":{"futureColumn":"v"}}},
        {"remove":{"path":"p","deletionTimestamp":0,"dataChange":true,
            "extendedFileMetadata":true,"partitionValues":{"client.partition":"v"},"size":0,
            "stats":"opaque","tags":{"client.tag":"v"},"deletionVector":{"storageType":"i",
                "pathOrInlineDv":"","offset":null,"sizeInBytes":0,"cardinality":0},
            "baseRowId":0,"defaultRowCommitVersion":0,"backReference":{"manifest":"m","pos":0}}},
        {"cdc":{"path":"p","partitionValues":{"client.partition":"v"},"size":0,
            "dataChange":false,"tags":{"client.tag":"v"}}},
        {"txn":{"appId":"app","version":0,"lastUpdated":0}},
        {"domainMetadata":{"domain":"client.domain",
            "configuration":"{not arbitrary JSON","removed":false}},
        {"sidecar":{"path":"p","sizeInBytes":0,"modificationTime":0,"tags":{"client.tag":"v"}}},
        {"checkpointMetadata":{"version":0,"tags":{"client.tag":"v"}}},
        {"commitInfo":{"arbitraryClientMetadata":{"futureField":[{"anotherField":0}]},
            "operationParameters":{"clientParameter":"v"}}}
    ]);
    let raw = actions
        .as_array()
        .unwrap()
        .iter()
        .map(serde_json::Value::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    // WHEN: only unexpected-field advice is enabled.
    let report = inspect(&raw, content_only, &["LOG.UNKNOWN_FIELD"]);
    // THEN: field recognition does not depend on feature activation or interpreting user data.
    assert!(report.findings().is_empty(), "{}", report.to_text());
    assert!(report.is_complete());
}

#[rstest::rstest]
#[case::add(
    r#"{"add":{"backReference":{"manifest":"m","pos":0,"futureField":1}}}"#,
    "add"
)]
#[case::remove(
    r#"{"remove":{"backReference":{"manifest":"m","pos":0,"futureField":1}}}"#,
    "remove"
)]
fn back_reference_is_a_structured_feature_field(#[case] raw: &str, #[case] action: &str) {
    let report = inspect(raw, false, &["LOG.UNKNOWN_FIELD"]);
    assert_eq!(report.findings().len(), 1, "{}", report.to_text());
    assert_eq!(
        report.findings()[0].primary.as_ref().unwrap().path,
        [
            PathSegment::Key(action.into()),
            PathSegment::Key("backReference".into()),
            PathSegment::Key("futureField".into())
        ]
    );
}

#[rstest::rstest]
fn duplicates_in_invalid_array_envelopes_are_retained(#[values(false, true)] content_only: bool) {
    let report = inspect(
        r#"[{"key":1,"key":2}]"#,
        content_only,
        &["LOG.DUPLICATE_KEY"],
    );
    assert_eq!(report.findings().len(), 2, "{}", report.to_text());
    for finding in report.findings() {
        assert_eq!(finding.kind, DiagnosticKind::Blocked);
        assert_eq!(
            finding.primary.as_ref().unwrap().path,
            [PathSegment::Index(0), PathSegment::Key("key".into())]
        );
    }
}

#[rstest::rstest]
fn independent_raw_findings_survive_malformed_json_and_ambiguous_metadata(
    #[values(false, true)] content_only: bool,
) {
    // GIVEN: unparseable input, invalid P&M, a duplicate in an open map, and an unknown field.
    let raw = concat!(
        "{\n",
        "{\"protocol\":null,\"metaData\":[]}\n",
        "{\"add\":{\"futureField\":1,\"tags\":{\"tag\":1,\"tag\":2}}}\n",
    );
    // WHEN: all common raw syntax checks run under either independent checking group.
    let report = inspect(
        raw,
        content_only,
        &[
            "LOG.JSON",
            "LOG.ACTION",
            "LOG.DUPLICATE_KEY",
            "LOG.UNKNOWN_FIELD",
        ],
    );
    // THEN: each independent malformed source contributes its own finding and provenance.
    for (rule, kind, line) in [
        ("LOG.JSON", DiagnosticKind::Violation, 1),
        ("LOG.ACTION", DiagnosticKind::Violation, 2),
        ("LOG.DUPLICATE_KEY", DiagnosticKind::Blocked, 3),
        ("LOG.UNKNOWN_FIELD", DiagnosticKind::Advice, 3),
    ] {
        assert!(
            report.findings().iter().any(|d| d.rule == rule
                && d.kind == kind
                && d.primary
                    .as_ref()
                    .is_some_and(|p| p.source.first_line == line)),
            "{}",
            report.to_text()
        );
    }
    assert_eq!(report.sources().len(), 3);
}

#[test]
fn duplicate_diagnostics_do_not_restore_metadata_certainty() {
    // GIVEN: two original decoded occurrences of a required protocol field.
    let raw = r#"{"protocol":{"minReaderVersion":1,"minReaderVersion":2,"minWriterVersion":7}}"#;
    // WHEN: the full pipeline runs and both owning rules are inspected.
    let report = inspect(
        raw,
        false,
        &["metadata.protocol.fields", "LOG.DUPLICATE_KEY"],
    );
    // THEN: reporting the raw duplicate does not turn ambiguous metadata into a usable fact.
    for rule in ["metadata.protocol.fields", "LOG.DUPLICATE_KEY"] {
        assert!(
            report
                .findings()
                .iter()
                .any(|finding| finding.rule == rule && finding.kind == DiagnosticKind::Blocked)
        );
    }
    assert!(!report.is_complete());
}

#[rstest::rstest]
fn unknown_field_warning_promotion_preserves_advice_basis(
    #[values(false, true)] content_only: bool,
    #[values(false, true)] promote: bool,
) {
    // GIVEN: the default recommendation level and caller-controlled warning promotion.
    let descriptor = lint::inventory()
        .into_iter()
        .find(|d| d.id == "LOG.UNKNOWN_FIELD")
        .unwrap();
    assert_eq!(descriptor.group, Group::Log);
    assert_eq!(descriptor.severity, Severity::Warning);
    assert_eq!(descriptor.basis, Basis::Recommendation);
    let config = Config {
        warnings_as_errors: promote,
        ..config(content_only)
    };
    let full = lint::inspect_commits(
        &[RawCommit::new(0, r#"{"txn":{"futureField":0}}"#)],
        0,
        &config,
    )
    .unwrap();
    let report = RuleObservations::new(full, &["LOG.UNKNOWN_FIELD"]);
    // THEN: warning promotion changes severity without changing coverage or meaning.
    let finding = &report.findings()[0];
    assert_eq!(
        finding.severity,
        if promote {
            Severity::Error
        } else {
            Severity::Warning
        }
    );
    assert_eq!(finding.kind, DiagnosticKind::Advice);
    assert_eq!(finding.basis, Basis::Recommendation);
    assert_eq!(report.is_success(), !promote);
    assert!(report.is_complete());
    assert!(!report.has_violations());
}

#[test]
fn disabled_groups_exclude_common_syntax_without_requesting_a_target() {
    let config = Config {
        metadata: false,
        content: false,
        ..Default::default()
    };
    let report = lint::inspect_commits(&[], 0, &config).unwrap();
    assert!(report.is_success());
    assert!(report.findings().is_empty());
    assert!(report.sources().is_empty());
    assert!(report.coverage().is_empty());
    assert!(report.scope().resolved_targets.is_empty());
    for rule in [
        "LOG.JSON",
        "LOG.ACTION",
        "LOG.DUPLICATE_KEY",
        "LOG.UNKNOWN_FIELD",
    ] {
        assert!(report.exclusions().iter().any(|e| e.rule == rule));
    }
}

#[rstest::rstest]
fn unknown_actions_keep_semantic_gaps_and_independent_known_shapes(
    #[values(false, true)] content_only: bool,
) {
    let report = inspect(
        r#"{"futureAction":null,"txn":false}"#,
        content_only,
        &["LOG.ACTION"],
    );
    assert_eq!(report.findings().len(), 2, "{}", report.to_text());
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Blocked
                && d.primary.as_ref().unwrap().path == [PathSegment::Key("futureAction".into())])
    );
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Violation
                && d.primary.as_ref().unwrap().path == [PathSegment::Key("txn".into())])
    );
}

#[rstest::rstest]
fn duplicate_walking_includes_every_action_payload(
    #[values(
        "protocol",
        "metaData",
        "commitInfo",
        "add",
        "remove",
        "cdc",
        "txn",
        "domainMetadata",
        "sidecar",
        "checkpointMetadata"
    )]
    action: &str,
    #[values(false, true)] content_only: bool,
) {
    let raw = format!(r#"{{"{action}":{{"literal.map/x":[{{"key":1,"key":2}}]}}}}"#);
    let report = inspect(&raw, content_only, &["LOG.DUPLICATE_KEY"]);
    assert_eq!(report.findings().len(), 2, "{}", report.to_text());
    assert!(
        report
            .findings()
            .iter()
            .all(|d| d.kind == DiagnosticKind::Blocked
                && d.primary.as_ref().unwrap().path
                    == [
                        PathSegment::Key(action.into()),
                        PathSegment::Key("literal.map/x".into()),
                        PathSegment::Index(0),
                        PathSegment::Key("key".into())
                    ])
    );
}

#[rstest::rstest]
#[case::domain(r#"{"domainMetadata":{"configuration":"{\"key\":1,\"key\":2}"}}"#)]
#[case::schema(r#"{"metaData":{"schemaString":"{\"key\":1,\"key\":2}"}}"#)]
#[case::statistics(r#"{"add":{"stats":"{\"key\":1,\"key\":2}"}}"#)]
fn common_syntax_does_not_reparse_embedded_or_opaque_strings(#[case] raw: &str) {
    let report = inspect(raw, false, &["LOG.DUPLICATE_KEY", "LOG.UNKNOWN_FIELD"]);
    assert!(report.findings().is_empty(), "{}", report.to_text());
    assert!(report.is_complete());
}

#[test]
fn escaped_unknown_field_duplicates_remain_distinct_advice_occurrences() {
    let report = inspect(
        r#"{"protocol":{"future":1,"\u0066uture":2}}"#,
        false,
        &["LOG.UNKNOWN_FIELD"],
    );
    assert_eq!(report.findings().len(), 2, "{}", report.to_text());
    let mut ordinals = Vec::new();
    for finding in report.findings() {
        assert_eq!(finding.kind, DiagnosticKind::Advice);
        let Subject::Occurrence(evidence) = &finding.subject else {
            panic!("{finding:?}")
        };
        assert_eq!(
            evidence.origin.path,
            [
                PathSegment::Key("protocol".into()),
                PathSegment::Key("future".into())
            ]
        );
        assert!(!evidence.origin.unique);
        ordinals.push(evidence.ordinals.clone());
    }
    assert_eq!(ordinals, [vec![0, 0], vec![0, 1]]);
}

#[test]
fn duplicate_errors_remain_errors_without_warning_promotion() {
    let config = Config {
        warnings_as_errors: false,
        ..Default::default()
    };
    let full = lint::inspect_commits(&[RawCommit::new(0, r#"{"txn":{"x":1,"x":2}}"#)], 0, &config)
        .unwrap();
    let report = RuleObservations::new(full, &["LOG.DUPLICATE_KEY"]);
    assert!(!report.is_success());
    assert!(!report.is_complete());
    assert!(!report.has_violations());
    assert_eq!(report.findings().len(), 2);
    assert!(
        report
            .findings()
            .iter()
            .all(|finding| finding.kind == DiagnosticKind::Blocked
                && finding.severity == Severity::Error)
    );
}
