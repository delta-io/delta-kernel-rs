use delta_integrity::lint::{self, Config};
pub mod common;

#[test]
fn disabled_groups_leave_the_requested_target_unresolved() {
    // GIVEN: neither checking group is requested, with no evidence for the requested version.
    let config = Config {
        metadata: false,
        content: false,
        warnings_as_errors: true,
    };
    // WHEN: the public inspection entry point receives the zero-check request.
    let report = lint::inspect_commits(&[], 42, &config).unwrap();
    // THEN: execution succeeds with visible exclusions and no table-state certification.
    assert!(report.is_success());
    assert!(!report.is_complete());
    assert!(report.coverage().is_empty());
    assert_eq!(report.exclusions().len(), lint::inventory().len());
    assert_eq!(report.scope().selected_version, 42);
    assert!(report.scope().resolved_targets.is_empty());
    assert!(!report.scope().evidence_enumeration_closed);
}

#[test]
fn defaults_select_metadata_and_promote_warnings() {
    let config = Config::default();
    assert_eq!(
        serde_json::to_value(config).unwrap(),
        serde_json::json!({
            "metadata":true,"content":false,"warnings_as_errors":true
        })
    );
    let report =
        lint::inspect_commits(&[lint::RawCommit::new(0, common::VALID_COMMIT)], 0, &config)
            .unwrap();
    assert!(report.is_success(), "{}", report.to_text());
    assert!(report.is_complete());
    assert!(
        report
            .coverage()
            .iter()
            .all(|entry| !entry.rule.starts_with("content."))
    );
}

#[rstest::rstest]
fn catalog_warnings_are_promoted_without_changing_their_basis(
    #[values(false, true)] promote: bool,
) {
    // GIVEN: complete metadata with the optional provenance record absent.
    let bytes = common::VALID_COMMIT
        .strip_suffix(b"{\"commitInfo\":{}}\n")
        .unwrap();
    let config = Config {
        warnings_as_errors: promote,
        ..Default::default()
    };
    // WHEN: every metadata and shared Log lint executes.
    let report = lint::inspect_commits(&[lint::RawCommit::new(0, bytes)], 0, &config).unwrap();
    // THEN: only the recommendation changes effective severity; coverage and basis are stable.
    assert_eq!(report.is_success(), !promote, "{}", report.to_text());
    assert!(report.is_complete());
    assert_eq!(report.findings().len(), 1);
    let finding = &report.findings()[0];
    assert_eq!(finding.rule, "log.commitInfo.presence");
    assert_eq!(finding.basis, lint::Basis::Recommendation);
    assert_eq!(
        finding.severity,
        if promote {
            lint::Severity::Error
        } else {
            lint::Severity::Warning
        }
    );
    let json = serde_json::to_value(&report).unwrap();
    assert_eq!(json["schema_version"], 2);
    assert_eq!(json["config"], serde_json::to_value(config).unwrap());
    assert!(json.get("policy").is_none());
    assert!(json["findings"][0].get("configured_level").is_none());
}

#[rstest::rstest]
#[case(false, true)]
#[case(true, true)]
fn content_selection_adds_its_fixed_obligations(#[case] metadata: bool, #[case] content: bool) {
    let config = Config {
        metadata,
        content,
        warnings_as_errors: false,
    };
    let report =
        lint::inspect_commits(&[lint::RawCommit::new(0, common::VALID_COMMIT)], 0, &config)
            .unwrap();
    assert!(!report.is_complete());
    assert!(!report.is_success());
    assert_eq!(
        report
            .coverage()
            .iter()
            .any(|c| c.rule.starts_with("metadata.")),
        metadata
    );
    assert!(
        report
            .coverage()
            .iter()
            .any(|c| c.rule.starts_with("content."))
    );
    assert!(report.coverage().iter().any(|c| c.rule == "LOG.JSON"));
}

#[test]
fn catalog_has_unique_ids_and_fixed_timestamp_recommendation() {
    let inventory = lint::inventory();
    assert!(inventory.windows(2).all(|pair| pair[0].id < pair[1].id));
    let timestamp = inventory
        .iter()
        .find(|r| r.id == "content.expectation.timestamp")
        .unwrap();
    assert_eq!(timestamp.group, lint::Group::Content);
    assert_eq!(timestamp.severity, lint::Severity::Warning);
    assert_eq!(timestamp.basis, lint::Basis::Recommendation);
}

#[rstest::rstest]
#[case(r#"{"rules":{"LOG.JSON":"allow"}}"#)]
#[case(r#"{"groups":{"metadata":"warn"}}"#)]
#[case(r#"{"metadata_options":{}}"#)]
fn removed_settings_are_not_hidden_configuration_aliases(#[case] json: &str) {
    assert!(serde_json::from_str::<Config>(json).is_err());
}
