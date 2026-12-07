pub mod common;
use common::RuleObservations;

use delta_integrity::lint::{self, Config, DiagnosticKind, RawCommit};
use serde_json::json;

fn metadata() -> serde_json::Value {
    json!({
        "id":"12345678-1234-1234-1234-123456789abc",
        "format":{"provider":"parquet","options":{}},
        "schemaString": concat!(
            r#"{"type":"struct","fields":["#,
            r#"{"name":"x","type":"long","nullable":true,"metadata":{}}]}"#,
        ),
        "configuration":{},"partitionColumns":[]
    })
}

fn inspect(commits: &[RawCommit], version: u64, rules: &[&str]) -> RuleObservations {
    let report = lint::inspect_commits(commits, version, &Config::default()).unwrap();
    RuleObservations::new(report, rules)
}

#[test]
fn independent_metadata_shape_survives_ambiguous_protocol() {
    // GIVEN: conflicting P&M support and an independently malformed metadata name.
    let mut m = metadata();
    m["name"] = json!(false);
    let commit = RawCommit::new(
        0,
        format!("{{\"protocol\":{{}}}}\n{{\"protocol\":{{}}}}\n{{\"metaData\":{m}}}\n"),
    );
    // WHEN: the metadata field observations are inspected.
    let report = inspect(&[commit], 0, &["metadata.fields"]);
    // THEN: a raw contradiction is evaluated without waiting for protocol semantics.
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == "metadata.fields" && d.kind == DiagnosticKind::Violation)
    );
    assert!(report.is_complete());
}

#[test]
fn surviving_malformed_transaction_is_checked_at_its_original_location() {
    // GIVEN: malformed transaction state inherited by a later selected commit.
    let m = metadata();
    let commits = [
        RawCommit::new(
            0,
            format!(
                "{{\"protocol\":{{\"minReaderVersion\":1,\"minWriterVersion\":2}}}}\n\
                 {{\"metaData\":{m}}}\n{{\"txn\":{{\"appId\":\"a\",\"version\":\"bad\"}}}}\n"
            ),
        ),
        RawCommit::new(1, b"{\"commitInfo\":{}}\n".to_vec()),
    ];
    // WHEN: the new configurable transaction field lint inspects the resulting state.
    let report = inspect(&commits, 1, &["metadata.txn.fields"]);
    // THEN: its contradiction retains the witness version independently of the target.
    let finding = report
        .findings()
        .iter()
        .find(|d| d.kind == DiagnosticKind::Violation)
        .unwrap();
    assert_eq!(finding.target, 1);
    assert_eq!(finding.primary.as_ref().unwrap().source.version, 0);
    assert!(report.is_complete());
}

#[test]
fn row_tracking_domain_payload_is_checked_before_schema_certainty() {
    // GIVEN: an unusable table schema and a known domain with a malformed high-water mark.
    let mut m = metadata();
    m["schemaString"] = json!("{");
    let commit = RawCommit::new(
        0,
        format!(
            "{{\"protocol\":{{\"minReaderVersion\":1,\"minWriterVersion\":7,\
             \"writerFeatures\":[\"domainMetadata\",\"rowTracking\"]}}}}\n{{\"metaData\":{m}}}\n\
             {{\"domainMetadata\":{{\"domain\":\"delta.rowTracking\",\"removed\":false,\
             \"configuration\":\"{{\\\"rowIdHighWaterMark\\\":\\\"bad\\\"}}\"}}}}\n"
        ),
    );
    // WHEN: only the domain's independent local contract runs.
    let report = inspect(&[commit], 0, &["metadata.domain.rowTracking"]);
    // THEN: the domain contradiction is observed without depending on schema parsing.
    assert!(report.has_violations());
    assert!(report.findings().iter().any(|d| {
        d.primary
            .as_ref()
            .is_some_and(|p| p.path.contains(&lint::PathSegment::Embedded))
    }));
}

#[rstest::rstest]
#[case::increase(100, 101, true, false)]
#[case::equal(100, 100, true, true)]
#[case::decrease(100, 99, true, true)]
#[case::enable_after_storage_clock(100, 101, false, false)]
#[case::enable_at_storage_clock(100, 100, false, true)]
fn timestamp_order_uses_immediate_predecessor_clock(
    #[case] previous: i64,
    #[case] current: i64,
    #[case] already_enabled: bool,
    #[case] violation: bool,
) {
    // GIVEN: complete history, with either preceding ICT or the storage clock at enablement.
    let mut before = metadata();
    let mut after = metadata();
    before["configuration"]["delta.enableInCommitTimestamps"] = json!(already_enabled.to_string());
    after["configuration"]["delta.enableInCommitTimestamps"] = json!("true");
    after["configuration"]["delta.inCommitTimestampEnablementVersion"] = json!("1");
    after["configuration"]["delta.inCommitTimestampEnablementTimestamp"] =
        json!(current.to_string());
    let mut first = RawCommit::new(
        0,
        format!(
            "{{\"commitInfo\":{{\"inCommitTimestamp\":{previous}}}}}\n\
             {{\"protocol\":{{\"minReaderVersion\":1,\"minWriterVersion\":7,\
             \"writerFeatures\":[\"inCommitTimestamp\"]}}}}\n{{\"metaData\":{before}}}\n"
        ),
    );
    first.last_modified = Some(previous);
    let second = RawCommit::new(
        1,
        format!(
            "{{\"commitInfo\":{{\"inCommitTimestamp\":{current}}}}}\n{{\"metaData\":{after}}}\n"
        ),
    );
    // WHEN: only the ordering obligation runs, using the governing metadata for the whole commit.
    let report = inspect(&[first, second], 1, &["metadata.timestamp.history"]);
    // THEN: equal/decreasing clocks contradict the contract; all observed comparisons close.
    assert_eq!(report.has_violations(), violation);
    assert!(report.is_complete());
}

#[rstest::rstest]
#[case::equal(10, 10, false)]
#[case::advance(10, 11, false)]
#[case::regress(10, 9, true)]
fn domain_high_water_transition_uses_preceding_state(
    #[case] old: i64,
    #[case] new: i64,
    #[case] violation: bool,
) {
    // GIVEN: a known table identity with row-tracking domain updates across commits.
    let m = metadata();
    let domain = |mark| {
        json!({"domainMetadata":{
            "domain":"delta.rowTracking",
            "configuration":json!({"rowIdHighWaterMark":mark}).to_string(),
            "removed":false
        }})
        .to_string()
    };
    let first = RawCommit::new(
        0,
        format!(
            "{{\"protocol\":{{\"minReaderVersion\":1,\"minWriterVersion\":7,\
             \"writerFeatures\":[\"domainMetadata\",\"rowTracking\"]}}}}\n\
             {{\"metaData\":{m}}}\n{}\n",
            domain(old)
        ),
    );
    let second = RawCommit::new(1, domain(new));
    // WHEN: the selected transition runs independently of the raw-domain lints.
    let report = inspect(&[first, second], 1, &["metadata.domain.transition"]);
    // THEN: only a decreasing mark contradicts the established allocation invariant.
    assert_eq!(report.has_violations(), violation);
    assert!(report.is_complete());
    if violation {
        assert!(
            report
                .findings()
                .iter()
                .any(|d| d.related.iter().any(|p| p.source.version == 0))
        );
    }
}

#[test]
fn duplicate_keyed_domain_recovers_after_unique_replacement() {
    // GIVEN: ambiguous domain state followed by one complete local replacement.
    let duplicate = concat!(
        r#"{"domainMetadata":{"domain":"delta.rowTracking","removed":false,"#,
        r#""configuration":"{\"rowIdHighWaterMark\":10}"}}"#,
    );
    let m = metadata();
    let first = RawCommit::new(
        0,
        format!(
            "{{\"protocol\":{{\"minReaderVersion\":1,\"minWriterVersion\":7,\
             \"writerFeatures\":[\"domainMetadata\",\"rowTracking\"]}}}}\n\
             {{\"metaData\":{m}}}\n{duplicate}\n{duplicate}\n"
        ),
    );
    let replacement = RawCommit::new(
        1,
        concat!(
            r#"{"domainMetadata":{"domain":"delta.rowTracking","removed":false,"#,
            r#""configuration":"{\"rowIdHighWaterMark\":11}"}}"#,
        ),
    );
    // WHEN: the resulting domain-shape observations are inspected.
    let report = inspect(&[first, replacement], 1, &["metadata.domain.fields"]);
    // THEN: the repaired fact is certain without auditing the previous duplicate as a target.
    assert!(report.is_success());
    assert!(report.is_complete());
    assert!(
        report
            .coverage()
            .iter()
            .filter_map(|entry| match &entry.subject {
                lint::Subject::Occurrence(evidence) => Some(&evidence.origin),
                _ => None,
            })
            .all(|origin| origin.source.version == 1)
    );
    assert!(report.sources().iter().any(|source| source.id.version == 1));
}

#[test]
fn each_raw_duplicate_configuration_preserves_independent_invalid_values() {
    // GIVEN: a duplicated configuration member containing an independently invalid map value.
    let mut text = json!({"metaData":metadata()}).to_string();
    text = text.replacen(
        "\"configuration\":{}",
        "\"configuration\":{\"user.a/b\":false},\"configuration\":{}",
        1,
    );
    // WHEN: the raw map observations are inspected, with no usable governing configuration.
    let report = inspect(&[RawCommit::new(0, text)], 0, &["metadata.map"]);
    // THEN: both ambiguity and the observed wrong value survive at literal locations.
    assert!(report.has_violations());
    assert!(!report.is_complete());
    assert!(report.findings().iter().any(|d| {
        d.kind == DiagnosticKind::Violation
            && d.primary
                .as_ref()
                .is_some_and(|p| p.path.last() == Some(&lint::PathSegment::Key("user.a/b".into())))
    }));
}

#[test]
fn default_metadata_inventory_completes_without_dispatching_content() {
    // GIVEN: a fully observed bootstrap with ordinary schema, protocol and optional provenance.
    let m = metadata();
    let commit = RawCommit::new(
        0,
        format!(
            "{{\"commitInfo\":{{}}}}\n\
             {{\"protocol\":{{\"minReaderVersion\":1,\"minWriterVersion\":2}}}}\n\
             {{\"metaData\":{m}}}\n"
        ),
    );
    let config = Config::default();
    // WHEN: the complete default catalog executes through the public core.
    let report = lint::inspect_commits(&[commit], 0, &config).unwrap();
    // THEN: supported metadata and shared log coverage closes with no claims about content.
    assert!(report.is_success(), "{:?}", report.findings());
    assert!(report.is_complete(), "{:?}", report.findings());
    assert!(
        !report
            .coverage()
            .iter()
            .any(|c| c.rule.starts_with("content."))
    );
    assert!(
        lint::inventory()
            .iter()
            .filter(|r| r.group == lint::Group::Metadata)
            .all(|r| r.implemented)
    );
}

#[test]
fn missing_protocol_and_metadata_remain_distinct_state_obligations() {
    // GIVEN: a closed bootstrap containing no required state actions.
    let report = inspect(
        &[RawCommit::new(0, "{\"commitInfo\":{}}\n")],
        0,
        &["metadata.state"],
    );
    // WHEN/THEN: both independently missing actions keep their own contradiction and subject.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|d| d.kind == DiagnosticKind::Violation)
        .collect();
    assert_eq!(findings.len(), 2);
    assert_ne!(findings[0].subject, findings[1].subject);
    assert!(report.is_complete());
}

#[rstest::rstest]
#[case::uncertain_target(1, false)]
#[case::uncertain_predecessor(2, false)]
#[case::known_local_replacement(3, true)]
fn ambiguous_domain_key_does_not_leave_stale_preceding_watermark(
    #[case] target: u64,
    #[case] violation: bool,
) {
    // GIVEN: an update may replace the row-tracking domain, then unique updates restore it.
    let domain = |mark| {
        json!({"domainMetadata":{
            "domain":"delta.rowTracking","removed":false,
            "configuration":json!({"rowIdHighWaterMark":mark}).to_string()
        }})
        .to_string()
    };
    let m = metadata();
    let commits = [
        RawCommit::new(0, format!("{{\"metaData\":{m}}}\n{}", domain(10))),
        RawCommit::new(
            1,
            concat!(
                "{\"domainMetadata\":{\"domain\":\"delta.rowTracking\",\"domain\":\"user.alt\",",
                "\"removed\":false,\"configuration\":\"{\\\"rowIdHighWaterMark\\\":5}\"}}"
            ),
        ),
        RawCommit::new(2, domain(9)),
        RawCommit::new(3, domain(8)),
    ];
    // WHEN: only the selected transition is assessed; prior malformed evidence is a witness.
    let report = inspect(&commits, target, &["metadata.domain.transition"]);
    // THEN: an uncertain predecessor blocks comparison; its local replacement can restore it.
    assert_eq!(report.has_violations(), violation);
    assert_eq!(report.is_complete(), violation);
    if !violation {
        assert!(
            report
                .findings()
                .iter()
                .any(|d| d.kind == DiagnosticKind::Blocked)
        );
    }
}

#[test]
fn uncertain_transaction_key_preserves_unrelated_observed_marker() {
    // GIVEN: a malformed marker for a, and an update whose only possible keys are b and c.
    let commits = [
        RawCommit::new(0, r#"{"txn":{"appId":"a","version":"bad"}}"#),
        RawCommit::new(1, r#"{"txn":{"appId":"b","appId":"c","version":1}}"#),
    ];
    // WHEN: surviving transaction fields run despite the open key cohort.
    let report = inspect(&commits, 1, &["metadata.txn.fields"]);
    // THEN: ambiguity blocks its affected facts while the independent a contradiction survives.
    assert!(report.has_violations());
    assert!(!report.is_complete());
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Violation
                && d.primary.as_ref().is_some_and(|p| p.source.version == 0))
    );
}

#[test]
fn missing_metadata_fields_have_logical_subjects_anchored_to_observed_parents() {
    // GIVEN: separate original metadata actions each lack their required table identifier.
    let report = inspect(
        &[RawCommit::new(0, "{\"metaData\":{}}\n{\"metaData\":{}}\n")],
        0,
        &["metadata.fields"],
    );
    let json: serde_json::Value = serde_json::from_str(&report.to_json().unwrap()).unwrap();
    // WHEN: original evidence is dropped and the owned field diagnostics are inspected.
    let fields: Vec<_> = json["findings"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|finding| {
            finding["rule"] == "metadata.fields"
                && finding["subject"]["name"]["path"]
                    .as_array()
                    .is_some_and(|path| path.last() == Some(&json!({"kind":"key","value":"id"})))
        })
        .collect();
    // THEN: missing fields have logical paths while every evidence origin names an actual parent.
    assert_eq!(fields.len(), 2);
    for finding in &fields {
        assert_eq!(finding["subject"]["kind"], "action_field");
        assert_eq!(
            finding["primary"]["path"],
            json!([{"kind":"key","value":"metaData"}])
        );
        assert_eq!(
            finding["subject"]["name"]["action"]["origin"]["path"],
            json!([{"kind":"key","value":"metaData"}])
        );
    }
    assert_ne!(fields[0]["subject"], fields[1]["subject"]);
}

#[test]
fn ambiguous_current_domain_updates_do_not_choose_a_transition_value() {
    // GIVEN: two alternative row-tracking updates straddle the known preceding watermark.
    let m = metadata();
    let domain = |mark| {
        json!({"domainMetadata":{
            "domain":"delta.rowTracking","removed":false,
            "configuration":json!({"rowIdHighWaterMark":mark}).to_string()
        }})
        .to_string()
    };
    let commits = [
        RawCommit::new(0, format!("{{\"metaData\":{m}}}\n{}", domain(10))),
        RawCommit::new(1, format!("{}\n{}", domain(5), domain(12))),
    ];
    // WHEN: the semantic transition is enabled without the raw duplicate-action lint.
    let report = inspect(&commits, 1, &["metadata.domain.transition"]);
    // THEN: unresolved effective state blocks comparison instead of choosing an alternative.
    assert!(!report.has_violations());
    assert!(!report.is_complete());
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Blocked)
    );
}

fn tracking_commit(schema: serde_json::Value, mode: Option<serde_json::Value>) -> RawCommit {
    let mut m = metadata();
    m["schemaString"] = json!(schema.to_string());
    m["configuration"] = json!({
        "delta.enableRowTracking":"true",
        "delta.rowTracking.materializedRowIdColumnName":"_rowid",
        "delta.rowTracking.materializedRowCommitVersionColumnName":"_rowversion"
    });
    if let Some(mode) = mode {
        m["configuration"]["delta.columnMapping.mode"] = mode;
    }
    RawCommit::new(0, json!({"metaData":m}).to_string())
}

#[rstest::rstest]
#[case::null(json!(null))]
#[case::boolean(json!(false))]
#[case::missing_name(json!({"type":"long","metadata":{}}))]
#[case::null_name(json!({"name":null,"type":"long","metadata":{}}))]
#[case::wrong_name(json!({"name":12,"type":"long","metadata":{}}))]
fn tracking_collisions_block_unusable_logical_columns(
    #[case] field: serde_json::Value,
    #[values(false, true)] mapping: bool,
) {
    // GIVEN: row tracking is enabled, but one table field cannot supply a logical column name.
    let commit = tracking_commit(
        json!({"type":"struct","fields":[field]}),
        mapping.then(|| json!("name")),
    );
    // WHEN: collision observations are inspected alongside structural schema checks.
    let report = inspect(&[commit], 0, &["metadata.domain.rowTracking"]);
    // THEN: it cannot establish non-collision from a missing or malformed field/name.
    assert!(!report.is_complete());
    assert!(!report.is_success());
    assert!(!report.has_violations());
}

#[rstest::rstest]
#[case::missing_metadata(json!({"name":"x","type":"long"}), false)]
#[case::wrong_metadata(json!({"name":"x","type":"long","metadata":false}), true)]
#[case::missing_physical(json!({"name":"x","type":"long","metadata":{}}), true)]
#[case::wrong_physical(json!({"name":"x","type":"long",
    "metadata":{"delta.columnMapping.physicalName":12}}), true)]
fn tracking_collisions_qualify_only_applicable_physical_names(
    #[case] field: serde_json::Value,
    #[case] schema_reader_rejects: bool,
    #[values(false, true)] mapping: bool,
) {
    // GIVEN: the logical name is usable; physical-name evidence is unavailable or malformed.
    let commit = tracking_commit(
        json!({"type":"struct","fields":[field]}),
        mapping.then(|| json!("name")),
    );
    // WHEN: only row-tracking collision obligations execute.
    let report = inspect(&[commit], 0, &["metadata.domain.rowTracking"]);
    // THEN: mapping needs physical names, while rejected schemas cannot supply a typed column view.
    assert_eq!(report.is_complete(), !mapping && !schema_reader_rejects);
    assert_eq!(report.is_success(), !mapping && !schema_reader_rejects);
    if schema_reader_rejects {
        assert!(
            report
                .causes()
                .iter()
                .any(|cause| { cause.message.contains("canonical Kernel schema reader") })
        );
    }
    assert!(!report.has_violations());
}

#[rstest::rstest]
#[case::missing_type(json!({"fields":[]}))]
#[case::wrong_type(json!({"type":false,"fields":[]}))]
#[case::non_struct(json!({"type":"array","fields":[]}))]
fn tracking_collisions_require_table_column_enumeration(#[case] schema: serde_json::Value) {
    // GIVEN: an apparent fields array without a qualified table-schema root.
    let report = inspect(
        &[tracking_commit(schema, None)],
        0,
        &["metadata.domain.rowTracking"],
    );
    // WHEN/THEN: disabling schema validation cannot certify the collision obligation.
    assert!(!report.is_complete());
    assert!(!report.has_violations());
}

#[test]
fn tracking_collisions_block_when_the_canonical_schema_reader_rejects_a_field() {
    // GIVEN: an unusable field and an independent observed column matching a hidden name.
    let schema = json!({"type":"struct","fields":[null,{
        "name":"_rowid","type":"long","metadata":{}
    }]});
    // WHEN: the dependent collision lint runs independently of structural validation.
    let report = inspect(
        &[tracking_commit(schema, None)],
        0,
        &["metadata.domain.rowTracking"],
    );
    // THEN: the rejected schema remains an explicit prerequisite instead of a partial typed schema.
    assert!(!report.has_violations());
    assert!(!report.is_complete());
    assert!(
        report
            .causes()
            .iter()
            .any(|cause| { cause.message.contains("canonical Kernel schema reader") })
    );
    assert!(report.full.findings().iter().any(|finding| {
        finding.rule == "metadata.schema.serialization" && finding.kind == DiagnosticKind::Violation
    }));
}

#[rstest::rstest]
#[case::number(json!(12))]
#[case::null(json!(null))]
#[case::object(json!({}))]
fn catalog_uniqueness_requires_interpretable_preceding_identifiers(
    #[case] old_id: serde_json::Value,
) {
    // GIVEN: catalog support with malformed preceding identifier evidence and a valid current id.
    let mut m = metadata();
    m["configuration"]["delta.enableInCommitTimestamps"] = json!("true");
    let protocol = json!({"protocol":{"minReaderVersion":3,"minWriterVersion":7,
        "readerFeatures":["catalogManaged"],
        "writerFeatures":["catalogManaged","inCommitTimestamp"]}});
    let before = json!({"commitInfo":{"inCommitTimestamp":10,"txnId":old_id}});
    let after = json!({"commitInfo":{"inCommitTimestamp":11,"txnId":"fresh"}});
    let commits = [
        RawCommit::new(0, format!("{before}\n{protocol}\n{{\"metaData\":{m}}}")),
        RawCommit::new(1, after.to_string()),
    ];
    // WHEN: the selected catalog commit observations are inspected.
    let report = inspect(&commits, 1, &["metadata.commitInfo"]);
    // THEN: an invalid witness cannot certify uniqueness or become a current contradiction.
    assert!(!report.is_complete());
    assert!(!report.has_violations());
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Blocked)
    );
}

#[rstest::rstest]
#[case::row_tracking("delta.rowTracking")]
#[case::clustering("delta.clustering")]
fn domain_json_checks_each_duplicate_configuration(#[case] domain: &str) {
    // GIVEN: two original configurations, one malformed and one structurally valid JSON object.
    let domain = serde_json::to_string(domain).unwrap();
    let commit = RawCommit::new(
        0,
        format!(
            "{{\"domainMetadata\":{{\"domain\":{domain},\"removed\":false,\
         \"configuration\":\"{{\",\"configuration\":\"{{}}\"}}}}"
        ),
    );
    // WHEN: the embedded JSON lint runs with generic checks also running.
    let report = inspect(&[commit], 0, &["metadata.domain.json"]);
    // THEN: qualification ambiguity cannot hide the malformed original document.
    assert!(report.has_violations());
    assert!(!report.is_complete());
}

#[rstest::rstest]
#[case::watermark(
    "delta.rowTracking",
    r#"{"rowIdHighWaterMark":"bad","rowIdHighWaterMark":1}"#,
    "metadata.domain.rowTracking"
)]
#[case::clustering(
    "delta.clustering",
    r#"{"clusteringColumns":false,"clusteringColumns":[]}"#,
    "metadata.domain.clustering"
)]
fn domain_shapes_check_each_ambiguous_embedded_member(
    #[case] domain: &str,
    #[case] configuration: &str,
    #[case] rule: &str,
) {
    // GIVEN: a known system domain whose duplicated required member has one observed wrong kind.
    let commit = RawCommit::new(
        0,
        json!({"domainMetadata": {
            "domain":domain,"configuration":configuration,"removed":false
        }})
        .to_string(),
    );
    // WHEN: its local field contract executes independently of schema/protocol prerequisites.
    let report = inspect(&[commit], 0, &[rule]);
    // THEN: the original malformed occurrence survives beside the blocked qualified value.
    assert!(report.has_violations());
    assert!(!report.is_complete());
}

#[rstest::rstest]
#[case::metadata_absent(None)]
#[case::configuration_absent(Some("absent"))]
#[case::configuration_null(Some("null"))]
#[case::configuration_wrong_kind(Some("false"))]
fn required_metadata_containers_do_not_default_optional_activation(
    #[case] configuration: Option<&str>,
    #[values(
        "metadata.domain.rowTracking",
        "metadata.timestamp.history",
        "metadata.commitInfo"
    )]
    rule: &str,
) {
    // GIVEN: protocol is known, while a required metadata/configuration container is not usable.
    let mut m = metadata();
    let mut first = "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n".to_owned();
    if let Some(configuration) = configuration {
        if configuration == "absent" {
            m.as_object_mut().unwrap().remove("configuration");
        } else {
            m["configuration"] = serde_json::from_str(configuration).unwrap();
        }
        first.push_str(&json!({"metaData":m}).to_string());
    }
    let commits = [
        RawCommit::new(0, first),
        RawCommit::new(1, "{\"commitInfo\":{}}"),
    ];
    // WHEN: a consumer decides applicability with structural prerequisite checks also running.
    let report = inspect(&commits, 1, &[rule]);
    // THEN: absence of required containers cannot establish a false optional activation value.
    assert!(!report.is_complete());
    assert!(!report.has_violations());
}

#[rstest::rstest]
#[case("metadata.fields")]
#[case("metadata.map")]
#[case("metadata.id")]
#[case("metadata.format")]
#[case("metadata.action.unique")]
#[case("metadata.action.context")]
#[case("metadata.schema.json")]
fn open_action_cohorts_keep_the_owning_metadata_lint_severity(#[case] rule: &str) {
    // GIVEN: one valid observed metadata action and one unclassified original line.
    let m = metadata();
    let commit = RawCommit::new(0, format!("{{\"metaData\":{m}}}\n{{malformed"));
    // WHEN: the metadata lint's own diagnostics are inspected alongside Log checks.
    let report = inspect(&[commit], 0, &[rule]);
    // THEN: unenumerated obligations retain an error diagnostic at their own enabled level.
    assert!(!report.is_complete());
    assert!(!report.is_success());
    assert!(report.findings().iter().any(|d| {
        d.rule == rule
            && d.kind == DiagnosticKind::Blocked
            && d.severity == lint::Severity::Error
            && d.primary
                .as_ref()
                .is_some_and(|origin| origin.source.first_line == 2)
    }));
}

#[test]
fn bootstrap_timestamp_history_needs_no_preceding_activation_evidence() {
    // GIVEN: version zero has no predecessor, independently of unavailable metadata facts.
    let report = inspect(
        &[RawCommit::new(0, "{\"commitInfo\":{}}\n{malformed")],
        0,
        &["metadata.timestamp.history"],
    );
    // WHEN/THEN: a timestamp ordering relation cannot apply at a known bootstrap.
    assert!(report.is_complete());
    assert!(report.is_success());
}

#[rstest::rstest]
#[case::absent(None)]
#[case::null(Some(json!(null)))]
#[case::wrong_kind(Some(json!(false)))]
fn clustering_name_interpretation_requires_a_configuration_map(
    #[case] configuration: Option<serde_json::Value>,
    #[values(false, true)] malformed_sibling: bool,
) {
    // GIVEN: a physical path with an unknown mapping mode and optional independent invalid path.
    let mut m = metadata();
    m["schemaString"] = json!({"type":"struct","fields":[{
        "name":"x","type":"long","nullable":true,
        "metadata":{"delta.columnMapping.physicalName":"p"}
    }]})
    .to_string()
    .into();
    if let Some(configuration) = configuration {
        m["configuration"] = configuration;
    } else {
        m.as_object_mut().unwrap().remove("configuration");
    }
    let columns = if malformed_sibling {
        json!([["p"], []])
    } else {
        json!([["p"]])
    };
    let domain = json!({"domainMetadata":{
        "domain":"delta.clustering","removed":false,
        "configuration":json!({"clusteringColumns":columns}).to_string()
    }});
    let commit = RawCommit::new(
        0,
        format!(
            "{{\"protocol\":{{\"minReaderVersion\":1,\"minWriterVersion\":7,\
         \"writerFeatures\":[\"clustering\",\"domainMetadata\"]}}}}\n\
         {{\"metaData\":{m}}}\n{domain}"
        ),
    );
    // WHEN: clustering executes with structural prerequisite checks also running.
    let report = inspect(&[commit], 0, &["metadata.domain.clustering"]);
    // THEN: unknown mapping blocks resolution without fabricating an unresolved-column violation.
    assert!(!report.is_complete());
    assert_eq!(report.has_violations(), malformed_sibling);
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Blocked)
    );
}

#[rstest::rstest]
#[case::absent(None)]
#[case::null(Some(json!(null)))]
#[case::wrong_kind(Some(json!(false)))]
fn maximum_id_transition_requires_both_configuration_maps(
    #[case] configuration: Option<serde_json::Value>,
    #[values(false, true)] preceding: bool,
) {
    // GIVEN: a continuing table identity with one uninterpretable required configuration map.
    let mut before = metadata();
    before["configuration"]["delta.columnMapping.maxColumnId"] = json!("5");
    let mut after = before.clone();
    after["configuration"]["delta.columnMapping.maxColumnId"] = json!("6");
    let unknown = if preceding { &mut before } else { &mut after };
    if let Some(configuration) = configuration {
        unknown["configuration"] = configuration;
    } else {
        unknown.as_object_mut().unwrap().remove("configuration");
    }
    let commits = [
        RawCommit::new(0, format!("{{\"metaData\":{before}}}")),
        RawCommit::new(1, format!("{{\"metaData\":{after}}}")),
    ];
    // WHEN: the maximum-ID transition observations are inspected.
    let report = inspect(&commits, 1, &["metadata.transition"]);
    // THEN: a missing required container cannot establish optional-property absence.
    assert!(!report.is_complete());
    assert!(!report.has_violations());
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Blocked)
    );
}

#[rstest::rstest]
#[case::timestamp("inCommitTimestamp", "10", r#""txnId":"fresh""#)]
#[case::transaction_id("txnId", r#""fresh""#, r#""inCommitTimestamp":10"#)]
fn commit_requirements_check_original_members_despite_ambiguity(
    #[case] key: &str,
    #[case] valid: &str,
    #[case] companion: &str,
    #[values("false", "null", "{}", "[]")] malformed: &str,
    #[values(false, true)] malformed_first: bool,
    #[values(false, true)] duplicate_action: bool,
) {
    // GIVEN: an active requirement with ambiguous field or action containers and one wrong kind.
    let mut m = metadata();
    m["configuration"]["delta.enableInCommitTimestamps"] = json!("true");
    let (first, second) = if malformed_first {
        (malformed, valid)
    } else {
        (valid, malformed)
    };
    let info = if duplicate_action {
        format!(
            "{{\"commitInfo\":{{\"{key}\":{first},{companion}}}}}\n\
             {{\"commitInfo\":{{\"{key}\":{second},{companion}}}}}"
        )
    } else {
        format!("{{\"commitInfo\":{{\"{key}\":{first},\"{key}\":{second},{companion}}}}}")
    };
    let commit = RawCommit::new(
        0,
        format!(
            "{info}\n{{\"protocol\":{{\"minReaderVersion\":3,\"minWriterVersion\":7,\
         \"readerFeatures\":[\"catalogManaged\"],\
         \"writerFeatures\":[\"catalogManaged\",\"inCommitTimestamp\"]}}}}\n\
         {{\"metaData\":{m}}}"
        ),
    );
    // WHEN: commit requirements run independently of generic duplicate and action-shape lints.
    let report = inspect(&[commit], 0, &["metadata.commitInfo"]);
    // THEN: the original wrong-kind field is diagnosed while qualified comparisons remain blocked.
    let violations: Vec<_> = report
        .findings()
        .iter()
        .filter(|d| d.kind == DiagnosticKind::Violation)
        .collect();
    assert_eq!(violations.len(), 1, "{violations:?}");
    let primary = violations[0].primary.as_ref().unwrap();
    assert_eq!(
        primary.path.last(),
        Some(&lint::PathSegment::Key(key.into()))
    );
    assert_eq!(primary.unique, duplicate_action);
    assert!(!report.is_complete());
}

#[rstest::rstest]
fn feature_use_requires_domain_enumeration_despite_complete_pm_replacement(
    #[values(false, true)] complete_history: bool,
) {
    // GIVEN: current P&M is fully replaced but prior domain actions may be unavailable.
    let m = metadata();
    let actions = format!(
        "{{\"protocol\":{{\"minReaderVersion\":1,\"minWriterVersion\":2}}}}\n\
         {{\"metaData\":{m}}}"
    );
    let mut commits = Vec::new();
    if complete_history {
        commits.push(RawCommit::new(0, actions.clone()));
    }
    commits.push(RawCommit::new(1, actions));
    // WHEN: feature use is enabled alongside domain and generic history lints.
    let report = inspect(&commits, 1, &["metadata.feature.use"]);
    // THEN: only closed history establishes that no surviving domains require feature support.
    assert_eq!(report.is_complete(), complete_history);
    assert!(!report.has_violations());
    assert_eq!(report.is_success(), complete_history);
    if !complete_history {
        assert!(
            report
                .findings()
                .iter()
                .any(|d| { d.rule == "metadata.feature.use" && d.kind == DiagnosticKind::Blocked })
        );
    }
}

#[rstest::rstest]
#[case::schema("metadata.schema.json", "metaData", "schemaString", None)]
#[case::row_tracking(
    "metadata.domain.rowTracking",
    "domainMetadata",
    "configuration",
    Some("delta.rowTracking")
)]
#[case::clustering(
    "metadata.domain.clustering",
    "domainMetadata",
    "configuration",
    Some("delta.clustering")
)]
fn non_string_documents_retain_actual_parent_locations(
    #[case] rule: &str,
    #[case] action: &str,
    #[case] field: &str,
    #[case] domain: Option<&str>,
    #[values("false", "null", "7", "{}", "[]")] value: &str,
    #[values(false, true)] duplicate: bool,
) {
    // GIVEN: serialized-document members contain non-string originals, possibly repeated.
    let members = if duplicate {
        format!("\"{field}\":{value},\"{field}\":{value}")
    } else {
        format!("\"{field}\":{value}")
    };
    let extra = domain.map_or(String::new(), |domain| {
        format!("\"domain\":\"{domain}\",\"removed\":false,")
    });
    let raw = format!("{{\"{action}\":{{{extra}{members}}}}}");
    // WHEN: document observations are inspected alongside generic shape checks.
    let report = inspect(&[RawCommit::new(0, raw)], 0, &[rule]);
    // THEN: decoding gaps retain real evidence and intended paths have logical identity.
    let gaps: Vec<_> = report
        .findings()
        .iter()
        .filter(|finding| {
            matches!(&finding.subject, lint::Subject::ActionField { path, .. }
            if path == &[lint::PathSegment::Embedded])
        })
        .collect();
    assert_eq!(gaps.len(), if duplicate { 2 } else { 1 }, "{report:#?}");
    let mut ordinals = std::collections::BTreeSet::new();
    for gap in gaps {
        let lint::Subject::ActionField { action: anchor, .. } = &gap.subject else {
            unreachable!()
        };
        let expected_path = vec![
            lint::PathSegment::Key(action.into()),
            lint::PathSegment::Key(field.into()),
        ];
        let primary = gap.primary.as_ref().unwrap();
        assert_eq!(primary.path, expected_path);
        assert_eq!(anchor.origin, *primary);
        assert!(!primary.path.contains(&lint::PathSegment::Embedded));
        assert_eq!(primary.unique, !duplicate);
        assert!(ordinals.insert(anchor.ordinals.clone()));
    }
    assert!(!report.is_complete());
    assert!(!report.has_violations());
}
