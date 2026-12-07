pub mod common;
use common::RuleObservations;
use delta_integrity::lint::{self, Config, RawCommit};

fn inspect(commits: &[RawCommit], version: u64) -> RuleObservations {
    let full = lint::inspect_commits(commits, version, &Config::default()).unwrap();
    RuleObservations::new(
        full,
        &[
            "metadata.protocol.fields",
            "metadata.protocol.version",
            "log.commitInfo.presence",
        ],
    )
}

#[test]
fn valid_legacy_protocol_has_complete_protocol_observations() {
    // GIVEN: original valid version-zero log evidence with optional provenance.
    let commits = [RawCommit::new(
        0,
        br#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}
{"metaData":{"id":"table"}}
{"commitInfo":{"operation":"CREATE TABLE"}}
"#
        .to_vec(),
    )];
    // WHEN: the full pipeline runs and the protocol observations are inspected.
    let report = inspect(&commits, 0);
    // THEN: execution succeeds and enabled coverage closes, with exclusions retained.
    assert!(report.is_success());
    assert!(report.is_complete());
    assert!(!report.exclusions().is_empty());
    assert_eq!(report.exit_code(), 0);
}

#[test]
fn ambiguous_protocol_keeps_observed_contradictions_and_blocked_coverage() {
    // GIVEN: two protocol updates make the governing value ambiguous; one has a negative version.
    let commits = [RawCommit::new(
        0,
        br#"{"protocol":{"minReaderVersion":-1,"minWriterVersion":2}}
{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}
{"commitInfo":{}}
"#
        .to_vec(),
    )];
    // WHEN: raw version checking runs independently of effective-state certainty.
    let report = inspect(&commits, 0);
    // THEN: the observed contradiction survives alongside a blocked governing-state obligation.
    assert!(report.findings().iter().any(
        |f| f.rule == "metadata.protocol.version" && f.kind == lint::DiagnosticKind::Violation
    ));
    assert!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "metadata.protocol.version"
                && f.kind == lint::DiagnosticKind::Blocked)
    );
    assert!(!report.is_complete());
}

#[rstest::rstest]
#[case::zero("0", lint::DiagnosticKind::Violation)]
#[case::negative("-2", lint::DiagnosticKind::Violation)]
#[case::null("null", lint::DiagnosticKind::Blocked)]
#[case::float("1.5", lint::DiagnosticKind::Blocked)]
#[case::integer_float("1.0", lint::DiagnosticKind::Blocked)]
#[case::string("\"1\"", lint::DiagnosticKind::Blocked)]
#[case::boolean("true", lint::DiagnosticKind::Blocked)]
#[case::object("{}", lint::DiagnosticKind::Blocked)]
fn protocol_versions_do_not_coerce_original_value_kinds(
    #[case] reader: &str,
    #[case] expected: lint::DiagnosticKind,
) {
    // GIVEN: a raw reader version whose spelling and JSON type are independently controlled.
    let commit = RawCommit::new(
        0,
        format!(
            "{{\"protocol\":{{\"minReaderVersion\":{reader},\"minWriterVersion\":2}}}}\n\
             {{\"commitInfo\":{{}}}}\n"
        ),
    );
    // WHEN: the version lint assesses the original fields without writer normalization.
    let report = inspect(&[commit], 0);
    // THEN: numeric contradictions remain distinct from unavailable typed comparisons.
    assert!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "metadata.protocol.version" && f.kind == expected)
    );
    assert_eq!(report.exit_code(), 1);
    assert_eq!(
        report.is_complete(),
        expected == lint::DiagnosticKind::Violation
    );
}

#[test]
fn missing_required_input_keeps_dependent_severity_and_independent_contradiction() {
    // GIVEN: the reader version is missing while the writer version is observably negative.
    let commits = [RawCommit::new(
        0,
        b"{\"protocol\":{\"minWriterVersion\":-1}}\n{\"commitInfo\":{}}\n".to_vec(),
    )];
    // WHEN: the full pipeline runs and the version observations are inspected independently.
    let full = lint::inspect_commits(&commits, 0, &Config::default()).unwrap();
    let report = RuleObservations::new(full, &["metadata.protocol.version"]);
    // THEN: fixed Error severity applies to blocked reader and negative writer observations.
    assert!(
        report
            .findings()
            .iter()
            .all(|f| f.rule == "metadata.protocol.version" && f.severity == lint::Severity::Error)
    );
    assert!(report.has_violations());
    let blocked = report
        .findings()
        .iter()
        .find(|f| f.kind == lint::DiagnosticKind::Blocked)
        .unwrap();
    assert!(!blocked.causes.is_empty());
    assert!(
        blocked
            .causes
            .iter()
            .all(|id| report.causes().iter().any(|c| &c.id == id))
    );
    assert!(!report.is_complete());
}

#[test]
fn selected_version_uses_whole_commit_protocol_and_preserves_witness_origin() {
    // GIVEN: the target replaces the protocol after another action; the earlier witness is invalid.
    let witness = RawCommit::new(
        0,
        b"{\"protocol\":{\"minReaderVersion\":-1,\"minWriterVersion\":2}}\n".to_vec(),
    );
    let target = RawCommit::new(
        1,
        b"{\"commitInfo\":{}}\n{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n"
            .to_vec(),
    );
    // WHEN: only the explicitly selected resulting state receives assertions.
    let report = inspect(&[target, witness.clone()], 1);
    // THEN: the replaced historical defect is not claimed as a target-version contradiction.
    assert!(report.is_success());
    assert_eq!(report.scope().resolved_targets, [1]);
    assert_eq!(report.scope().prerequisite_versions, [0]);
    let inherited = RawCommit::new(1, b"{\"commitInfo\":{}}\n".to_vec());
    let inherited_report = inspect(&[witness, inherited], 1);
    let contradiction = inherited_report
        .findings()
        .iter()
        .find(|f| f.kind == lint::DiagnosticKind::Violation)
        .unwrap();
    assert_eq!(contradiction.target, 1);
    assert_eq!(contradiction.primary.as_ref().unwrap().source.version, 0);
}

#[test]
fn input_order_and_irrelevant_future_versions_cannot_move_the_selected_target() {
    // GIVEN: the same prefix arrives in either order, with an irrelevant malformed future commit.
    let zero = RawCommit::new(
        0,
        b"{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n".to_vec(),
    );
    let one = RawCommit::new(1, b"{\"commitInfo\":{}}\n".to_vec());
    let future = RawCommit::new(2, b"not JSON".to_vec());
    // WHEN: inspection pins version one independently of traversal order.
    let first = inspect(&[zero.clone(), one.clone(), future], 1);
    let second = inspect(&[one, zero], 1);
    // THEN: text and JSON describe the same targets, configuration, and outcomes.
    assert_eq!(first.to_json().unwrap(), second.to_json().unwrap());
    assert_eq!(first.to_text(), second.to_text());
}

#[test]
fn an_independently_selected_content_group_retains_unmigrated_obligations() {
    // GIVEN: content is selected and metadata is not selected.
    let config = Config {
        metadata: false,
        content: true,
        ..Default::default()
    };
    let commits = [RawCommit::new(
        0,
        b"{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n{\"commitInfo\":{}}\n"
            .to_vec(),
    )];
    // WHEN: the content group runs without borrowing metadata assertion coverage.
    let report = lint::inspect_commits(&commits, 0, &config).unwrap();
    // THEN: its known unmigrated obligations remain explicit, and metadata is unrequested.
    assert!(report.coverage().iter().any(
        |c| c.rule.starts_with("content.") && c.disposition == lint::Disposition::Unimplemented
    ));
    assert!(
        !report
            .coverage()
            .iter()
            .any(|c| c.rule.starts_with("metadata."))
    );
    assert!(!report.is_complete());
    assert_eq!(report.exit_code(), 1);
}

#[test]
fn report_owns_original_crlf_bytes_once_after_inputs_drop() {
    // GIVEN: an invalid protocol line with an escaped literal extension key and CRLF terminator.
    let original = concat!(
        "{\"protocol\":{\"minReaderVersion\":0,\"minWriterVersion\":-1,",
        "\"literal.dot/slash\":\"a\\tb\"}}\r\n"
    )
    .as_bytes();
    let report = {
        let commit = RawCommit::new(0, original.to_vec());
        // WHEN: the report finalizes while several diagnostics reference the same original line.
        inspect(&[commit], 0)
    };
    // THEN: the input can drop and the one retained source remains byte-for-byte lossless.
    assert_eq!(report.sources().len(), 1);
    assert_eq!(report.sources()[0].bytes, original);
    assert_eq!(report.sources()[0].id.byte_offset, 0);
    let json: serde_json::Value = serde_json::from_str(&report.to_json().unwrap()).unwrap();
    assert_eq!(json["schema_version"], 2);
    assert_eq!(
        json["config"],
        serde_json::to_value(Config::default()).unwrap()
    );
    assert!(json.get("policy").is_none());
    assert!(lint::inventory().iter().any(|rule| !rule.implemented));
    for finding in report.findings() {
        if let Some(location) = &finding.primary {
            let span = location.span.as_ref().unwrap();
            assert!(span.start <= span.end && span.end <= report.sources()[0].bytes.len());
        }
    }
}

#[test]
fn fixed_error_gaps_remain_errors_without_warning_promotion() {
    // GIVEN: original evidence lacks required metadata, and warnings are not promoted.
    let config = Config {
        warnings_as_errors: false,
        ..Default::default()
    };
    // WHEN: every metadata and shared Log obligation executes.
    let report = lint::inspect_commits(
        &[RawCommit::new(0, b"{\"commitInfo\":{}}\n".to_vec())],
        0,
        &config,
    )
    .unwrap();
    // THEN: disabling warning promotion cannot downgrade missing required facts.
    assert!(!report.is_success());
    assert!(!report.is_complete());
    assert!(report.findings().iter().any(|d| d.kind == lint::DiagnosticKind::Blocked
        && d.severity == lint::Severity::Error));
    assert_eq!(report.exit_code(), 1);
}

#[test]
fn conflicting_duplicate_sources_retain_each_original_block() {
    // GIVEN: duplicate caller-supplied source identities carry different raw protocol bytes.
    let first = RawCommit::new(
        0,
        b"{\"protocol\":{\"minReaderVersion\":-1,\"minWriterVersion\":2}}\n".to_vec(),
    );
    let second = RawCommit::new(
        0,
        b"{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n".to_vec(),
    );
    let expected = [first.bytes.clone(), second.bytes.clone()];
    // WHEN: the selected state is ambiguous and the report finalizes its source registry.
    let report = inspect(&[first, second], 0);
    // THEN: no last-wins or source-ID collision can discard either original observation.
    assert!(
        expected
            .iter()
            .all(|bytes| report.sources().iter().any(|source| &source.bytes == bytes))
    );
    assert!(!report.is_complete());
}

#[test]
fn evaluated_coverage_references_owned_sources_even_without_findings() {
    // GIVEN: a valid protocol produces located coverage subjects and no diagnostics.
    let commit = RawCommit::new(
        0,
        b"{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n{\"commitInfo\":{}}\n"
            .to_vec(),
    );
    let report = inspect(&[commit], 0);
    // WHEN: input buffers have dropped and callers follow locations retained by coverage.
    let coverage_origins: Vec<_> = report
        .coverage()
        .iter()
        .filter_map(|entry| match &entry.subject {
            lint::Subject::ProtocolOccurrence { origin, .. } => Some(origin),
            _ => None,
        })
        .collect();
    // THEN: every original reference resolves through the same lossless report source registry.
    assert!(report.findings().is_empty());
    assert!(!coverage_origins.is_empty());
    assert!(coverage_origins.iter().all(|origin| {
        report
            .sources()
            .iter()
            .any(|source| source.id == origin.source)
    }));
}

#[rstest::rstest]
#[case::actions(concat!(
    r#"{"protocol":{"minReaderVersion":-1,"minWriterVersion":2},"#,
    r#""protocol":{"minReaderVersion":-2,"minWriterVersion":2}}"#
), &["-1", "-2"])]
#[case::fields(concat!(
    r#"{"protocol":{"minReaderVersion":-1,"minReaderVersion":-2,"#,
    r#""minWriterVersion":2}}"#
), &["-1", "-2"])]
#[case::actions_and_fields(concat!(
    r#"{"protocol":{"minReaderVersion":-1,"minReaderVersion":-2,"minWriterVersion":2},"#,
    r#""protocol":{"minReaderVersion":-3,"minReaderVersion":-4,"minWriterVersion":2}}"#
), &["-1", "-2", "-3", "-4"])]
fn same_line_duplicate_protocol_values_keep_distinct_observed_contradictions(
    #[case] line: &str,
    #[case] expected: &[&str],
) {
    // GIVEN: duplicate action or field members carry distinct negative reader versions.
    let commits = [RawCommit::new(
        0,
        format!("{line}\n{{\"commitInfo\":{{}}}}\n"),
    )];
    // WHEN: each original occurrence is checked despite ambiguous governing state.
    let report = inspect(&commits, 0);
    // THEN: action and field identities preserve each observation sharing the same parent path.
    let contradictions: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| {
            f.rule == "metadata.protocol.version" && f.kind == lint::DiagnosticKind::Violation
        })
        .collect();
    let observed: Vec<_> = contradictions.iter().map(|f| f.observed.as_str()).collect();
    assert_eq!(observed, expected);
    // Other obligations can refer to a unique containing object despite its repeated children.
    assert!(
        contradictions
            .iter()
            .filter_map(|f| f.primary.as_ref())
            .all(|origin| !origin.unique && origin.source.first_line == 1)
    );
}

#[rstest::rstest]
#[case::ambiguous("{\"protocol\":{}}\n{\"protocol\":{}}\n", 0)]
#[case::malformed("{\"protocol\":null}\n", 0)]
#[case::missing_history("{\"commitInfo\":{}}\n", 1)]
fn local_protocol_replacement_recovers_only_the_selected_state(
    #[case] witness: &str,
    #[case] witness_version: u64,
) {
    // GIVEN: an uncertain witness and a later complete protocol replacement with storage clocks.
    let mut witness = RawCommit::new(witness_version, witness);
    witness.last_modified = Some(40);
    let mut target = RawCommit::new(
        witness_version + 1,
        b"{\"commitInfo\":{}}\n{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n",
    );
    target.last_modified = Some(30);
    // WHEN: the selected state is checked without auditing its witnesses or their clock ordering.
    let report = inspect(&[target, witness], witness_version + 1);
    // THEN: local facts recover; retained witnesses and clocks do not introduce new assertions.
    assert!(report.is_success());
    assert!(report.is_complete());
    assert_eq!(report.scope().prerequisite_versions, [witness_version]);
    assert!(report.findings().is_empty());
}
