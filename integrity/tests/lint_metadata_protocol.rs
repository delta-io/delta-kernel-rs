pub mod common;
use common::RuleObservations;

use delta_integrity::lint::{self, Config, DiagnosticKind, RawCommit};

fn inspect(protocol: &str, configuration: &str, ids: &[&str]) -> RuleObservations {
    let schema = serde_json::to_string(r#"{"type":"struct","fields":[]}"#).unwrap();
    inspect_raw(
        &format!(
            "{{\"protocol\":{protocol}}}\n\
             {{\"metaData\":{{\"schemaString\":{schema},\"configuration\":{configuration}}}}}\n"
        ),
        ids,
    )
}

fn inspect_raw(raw: &str, ids: &[&str]) -> RuleObservations {
    let report = lint::inspect_commits(&[RawCommit::new(0, raw)], 0, &Config::default()).unwrap();
    RuleObservations::new(report, ids)
}

#[rstest::rstest]
#[case::zero("0", DiagnosticKind::Violation)]
#[case::negative("-1", DiagnosticKind::Violation)]
#[case::overflow("2147483648", DiagnosticKind::Violation)]
#[case::unsigned_overflow("18446744073709551615", DiagnosticKind::Violation)]
#[case::future("4", DiagnosticKind::Blocked)]
fn protocol_version_preserves_positive_i32_bounds_and_future_semantics(
    #[case] reader: &str,
    #[case] kind: DiagnosticKind,
) {
    let report = inspect(
        &format!("{{\"minReaderVersion\":{reader},\"minWriterVersion\":2}}"),
        "{}",
        &["metadata.protocol.version"],
    );
    assert!(
        report.findings().iter().any(|f| f.kind == kind),
        "{}",
        report.to_text()
    );
    assert_eq!(report.is_complete(), kind == DiagnosticKind::Violation);
}

#[rstest::rstest]
#[case::boolean("delta.enableDeletionVectors", "truthy", DiagnosticKind::Violation)]
#[case::positive("delta.checkpointInterval", "0", DiagnosticKind::Violation)]
#[case::nonnegative(
    "delta.requireCheckpointProtectionBeforeVersion",
    "-1",
    DiagnosticKind::Violation
)]
#[case::enum_value("delta.columnMapping.mode", "other", DiagnosticKind::Violation)]
#[case::empty_constraint_name("delta.constraints.", "id > 0", DiagnosticKind::Violation)]
#[case::column_list(
    "delta.dataSkippingStatsColumns",
    "`unterminated",
    DiagnosticKind::Violation
)]
#[case::unrecognized_codec(
    "delta.parquet.compression.codec",
    "futureCodec",
    DiagnosticKind::Blocked
)]
#[case::composite_interval(
    "delta.logRetentionDuration",
    "interval 1 day 2 hours",
    DiagnosticKind::Blocked
)]
fn known_property_syntax_retains_violations_and_targeted_limits(
    #[case] key: &str,
    #[case] value: &str,
    #[case] kind: DiagnosticKind,
) {
    let report = inspect(
        r#"{"minReaderVersion":1,"minWriterVersion":2}"#,
        &serde_json::json!({key: value}).to_string(),
        &["metadata.property.syntax"],
    );
    assert!(
        report.findings().iter().any(|f| f.kind == kind),
        "{}",
        report.to_text()
    );
    assert_eq!(report.is_complete(), kind == DiagnosticKind::Violation);
}

#[rstest::rstest]
#[case::active_without_support(
    r#"{"minReaderVersion":1,"minWriterVersion":2}"#,
    r#"{"delta.enableDeletionVectors":"true"}"#,
    "metadata.feature.use",
    Some(DiagnosticKind::Violation)
)]
#[case::inactive_without_support(
    r#"{"minReaderVersion":1,"minWriterVersion":2}"#,
    r#"{"delta.enableDeletionVectors":"false"}"#,
    "metadata.feature.use",
    None
)]
#[case::declared_inactive(
    concat!(
        r#"{"minReaderVersion":3,"minWriterVersion":7,"#,
        r#""readerFeatures":["deletionVectors"],"writerFeatures":["deletionVectors"]}"#,
    ),
    "{}", "metadata.feature.use", None
)]
#[case::presence_requires_support(
    r#"{"minReaderVersion":1,"minWriterVersion":2}"#,
    r#"{"delta.requireCheckpointProtectionBeforeVersion":"0"}"#,
    "metadata.feature.use",
    Some(DiagnosticKind::Violation)
)]
#[case::false_constraint_still_uses_feature(
    r#"{"minReaderVersion":1,"minWriterVersion":2}"#,
    r#"{"delta.constraints.no_rows":"false"}"#,
    "metadata.feature.use",
    Some(DiagnosticKind::Violation)
)]
#[case::future_is_gap(
    r#"{"minReaderVersion":4,"minWriterVersion":8}"#,
    r#"{"delta.enableDeletionVectors":"true"}"#,
    "metadata.feature.use",
    Some(DiagnosticKind::Blocked)
)]
#[case::malformed_array_is_gap(
    r#"{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":[],"writerFeatures":null}"#,
    r#"{"delta.enableDeletionVectors":"true"}"#,
    "metadata.feature.use",
    Some(DiagnosticKind::Blocked)
)]
#[case::duplicate_array_is_gap(
    concat!(
        r#"{"minReaderVersion":3,"minWriterVersion":7,"#,
        r#""readerFeatures":["deletionVectors"],"writerFeatures":["deletionVectors","#,
        r#""deletionVectors"]}"#,
    ),
    r#"{"delta.enableDeletionVectors":"true"}"#,
    "metadata.feature.use", Some(DiagnosticKind::Blocked)
)]
#[case::duplicate_activation_is_gap(
    r#"{"minReaderVersion":1,"minWriterVersion":2}"#,
    r#"{"delta.enableDeletionVectors":"false","delta.enableDeletionVectors":"true"}"#,
    "metadata.feature.use",
    Some(DiagnosticKind::Blocked)
)]
#[case::unknown_reserved(
    r#"{"minReaderVersion":1,"minWriterVersion":2}"#,
    r#"{"delta.futureSetting":"enabled"}"#,
    "metadata.property.unknown",
    Some(DiagnosticKind::Blocked)
)]
#[case::user_property(
    r#"{"minReaderVersion":1,"minWriterVersion":2}"#,
    r#"{"company.setting":"opaque"}"#,
    "metadata.property.unknown",
    None
)]
fn property_presence_activation_and_feature_support_are_distinct(
    #[case] protocol: &str,
    #[case] configuration: &str,
    #[case] id: &str,
    #[case] kind: Option<DiagnosticKind>,
) {
    let report = inspect(protocol, configuration, &[id]);
    if let Some(kind) = kind {
        assert!(
            report
                .findings()
                .iter()
                .any(|f| f.rule == id && f.kind == kind),
            "{}",
            report.to_text()
        );
        if id == "metadata.feature.use" && kind == DiagnosticKind::Violation {
            let finding = report.findings().iter().find(|f| f.kind == kind).unwrap();
            assert_eq!(finding.primary.as_ref().unwrap().source.first_line, 2);
            assert!(
                finding
                    .related
                    .iter()
                    .any(|origin| origin.source.first_line == 1)
            );
        }
    } else {
        assert!(report.findings().is_empty(), "{}", report.to_text());
        assert!(report.is_complete());
    }
}

#[rstest::rstest]
#[case::iceberg_v1_supported_dv(
    &["deletionVectors"], &["deletionVectors", "icebergCompatV1"],
    concat!(
        r#"{"delta.enableIcebergCompatV1":"true","delta.columnMapping.mode":"name","#,
        r#""delta.enableDeletionVectors":"false"}"#,
    ),
    "metadata.property.feature", Some(DiagnosticKind::Violation)
)]
#[case::iceberg_v2_inactive_dv(
    &["deletionVectors"], &["deletionVectors", "icebergCompatV2"],
    concat!(
        r#"{"delta.enableIcebergCompatV2":"true","delta.columnMapping.mode":"name","#,
        r#""delta.enableDeletionVectors":"false"}"#,
    ),
    "metadata.property.feature", None
)]
#[case::iceberg_v2_active_dv(
    &["deletionVectors"], &["deletionVectors", "icebergCompatV2"],
    concat!(
        r#"{"delta.enableIcebergCompatV2":"true","delta.columnMapping.mode":"name","#,
        r#""delta.enableDeletionVectors":"true"}"#,
    ),
    "metadata.property.feature", Some(DiagnosticKind::Violation)
)]
#[case::iceberg_v3_needs_tracking(
    &[], &["icebergCompatV3"],
    r#"{"delta.enableIcebergCompatV3":"true","delta.columnMapping.mode":"id"}"#,
    "metadata.property.feature", Some(DiagnosticKind::Violation)
)]
#[case::iceberg_active_missing_allocation_watermark(
    &[], &["icebergCompatV2"], r#"{"delta.enableIcebergCompatV2":"true"}"#,
    "metadata.iceberg.ids", Some(DiagnosticKind::Blocked)
)]
#[case::iceberg_inactive_complete(
    &[], &["icebergCompatV2"], "{}", "metadata.feature.coverage", None
)]
#[case::catalog_requires_active_ict(
    &["catalogManaged"], &["catalogManaged", "inCommitTimestamp"], "{}",
    "metadata.property.feature", Some(DiagnosticKind::Violation)
)]
#[case::catalog_has_ict(
    &["catalogManaged"], &["catalogManaged", "inCommitTimestamp"],
    r#"{"delta.enableInCommitTimestamps":"true"}"#,
    "metadata.property.feature", None
)]
#[case::adaptive_requires_id_mode(
    &["adaptiveMetadata-preview"], &["adaptiveMetadata-preview"],
    concat!(
        r#"{"delta.columnMapping.mode":"name","delta.enableRowTracking":"true","#,
        r#""delta.enableDeletionVectors":"true","#,
        r#""delta.enableInCommitTimestamps":"true"}"#,
    ),
    "metadata.property.feature", Some(DiagnosticKind::Violation)
)]
#[case::native_conflicts_append_only(
    &[], &["icebergNativeV4-preview"],
    r#"{"delta.enableIcebergNativeV4":"true","delta.appendOnly":"true"}"#,
    "metadata.property.feature", Some(DiagnosticKind::Violation)
)]
fn feature_contracts_distinguish_support_activation_and_partial_coverage(
    #[case] readers: &[&str],
    #[case] writers: &[&str],
    #[case] configuration: &str,
    #[case] id: &str,
    #[case] kind: Option<DiagnosticKind>,
) {
    let protocol = serde_json::json!({"minReaderVersion":3, "minWriterVersion":7,
        "readerFeatures":readers, "writerFeatures":writers})
    .to_string();
    let report = inspect(&protocol, configuration, &[id]);
    if let Some(kind) = kind {
        assert!(
            report.findings().iter().any(|f| f.kind == kind),
            "{}",
            report.to_text()
        );
    } else {
        assert!(report.findings().is_empty(), "{}", report.to_text());
        assert!(report.is_complete());
    }
}

#[rstest::rstest]
#[case::missing_modern_arrays(
    r#"{"minReaderVersion":3,"minWriterVersion":7}"#,
    "metadata.protocol.features",
    Some(DiagnosticKind::Violation)
)]
#[case::legacy_null_arrays(
    r#"{"minReaderVersion":1,"minWriterVersion":2,"readerFeatures":null,"writerFeatures":null}"#,
    "metadata.protocol.features",
    None
)]
#[case::legacy_present_array(
    r#"{"minReaderVersion":1,"minWriterVersion":2,"readerFeatures":[]}"#,
    "metadata.protocol.features",
    Some(DiagnosticKind::Violation)
)]
#[case::future_null_array_needs_applicability(
    r#"{"minReaderVersion":4,"minWriterVersion":2,"readerFeatures":null}"#,
    "metadata.protocol.features",
    Some(DiagnosticKind::Blocked)
)]
#[case::unknown_version_null_array_needs_applicability(
    r#"{"minReaderVersion":null,"minWriterVersion":2,"readerFeatures":null}"#,
    "metadata.protocol.features",
    Some(DiagnosticKind::Blocked)
)]
#[case::reader_requires_writer7(
    r#"{"minReaderVersion":3,"minWriterVersion":6}"#,
    "metadata.protocol.compatibility",
    Some(DiagnosticKind::Violation)
)]
#[case::mapping_reader_requires_writer5(
    r#"{"minReaderVersion":2,"minWriterVersion":4}"#,
    "metadata.protocol.compatibility",
    Some(DiagnosticKind::Violation)
)]
#[case::writer_only_in_reader(
    concat!(
        r#"{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":["appendOnly"],"#,
        r#""writerFeatures":["appendOnly"]}"#,
    ),
    "metadata.feature.classification", Some(DiagnosticKind::Violation)
)]
#[case::missing_writer_copy(
    concat!(
        r#"{"minReaderVersion":3,"minWriterVersion":7,"#,
        r#""readerFeatures":["timestampNtz"],"writerFeatures":[]}"#,
    ),
    "metadata.feature.classification", Some(DiagnosticKind::Violation)
)]
#[case::missing_reader_copy(
    concat!(
        r#"{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":[],"#,
        r#""writerFeatures":["timestampNtz"]}"#,
    ),
    "metadata.feature.classification", Some(DiagnosticKind::Violation)
)]
#[case::kernel_unsupported_writer_is_valid(
    concat!(
        r#"{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":[],"#,
        r#""writerFeatures":["checkConstraints"]}"#,
    ),
    "metadata.feature.classification", None
)]
#[case::unknown_feature(
    concat!(
        r#"{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":[],"#,
        r#""writerFeatures":["futureFeature"]}"#,
    ),
    "metadata.feature.unknown", Some(DiagnosticKind::Blocked)
)]
#[case::noncanonical_alias(
    concat!(
        r#"{"minReaderVersion":3,"minWriterVersion":7,"#,
        r#""readerFeatures":["timestampWithoutTimezone"],"#,
        r#""writerFeatures":["timestampWithoutTimezone"]}"#,
    ),
    "metadata.feature.unknown", Some(DiagnosticKind::Blocked)
)]
#[case::dependency_missing(
    concat!(
        r#"{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":[],"#,
        r#""writerFeatures":["rowTracking"]}"#,
    ),
    "metadata.feature.dependencies", Some(DiagnosticKind::Violation)
)]
#[case::dependency_present(
    concat!(
        r#"{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":[],"#,
        r#""writerFeatures":["rowTracking","domainMetadata"]}"#,
    ),
    "metadata.feature.dependencies", None
)]
fn protocol_feature_contracts_run_without_kernel_capability_validation(
    #[case] protocol: &str,
    #[case] id: &str,
    #[case] kind: Option<DiagnosticKind>,
) {
    let report = inspect(protocol, "{}", &[id]);
    if let Some(kind) = kind {
        assert!(
            report.findings().iter().any(|f| f.kind == kind),
            "{}",
            report.to_text()
        );
    } else {
        assert!(report.findings().is_empty(), "{}", report.to_text());
        assert!(report.is_complete());
    }
}

#[test]
fn malformed_and_duplicate_feature_entries_survive_unusable_protocol_and_metadata() {
    // GIVEN: conflicting protocols and metadata cannot suppress either feature array's raw kinds.
    let raw = concat!(
        concat!(
            r#"{"protocol":{"minReaderVersion":null,"readerFeatures":[null,true,"#,
            r#""appendOnly","appendOnly"],"writerFeatures":[1,"appendOnly","appendOnly"]}}"#,
        ),
        "\n",
        r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#,
        "\n",
        r#"{"metaData":null}"#,
        "\n"
    );
    // WHEN: the raw feature-array lint runs independently of those semantic prerequisites.
    let report = inspect_raw(raw, &["metadata.protocol.features"]);
    // THEN: all original malformed and repeated entries survive alongside blocked applicability.
    let violations: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| f.kind == DiagnosticKind::Violation)
        .collect();
    assert_eq!(violations.len(), 5, "{}", report.to_text());
    assert!(
        report
            .findings()
            .iter()
            .any(|f| f.kind == DiagnosticKind::Blocked)
    );
    assert!(
        violations
            .iter()
            .all(|f| f.primary.as_ref().unwrap().source.first_line == 1)
    );
    assert!(!report.is_complete());
}

#[test]
fn duplicate_escaped_array_members_preserve_each_raw_entry_and_source_bytes() {
    // GIVEN: two spellings of one reader-array key retain their distinct arrays and occurrences.
    let raw = concat!(
        concat!(
            r#"{"protocol":{"minReaderVersion":3,"minWriterVersion":7,"#,
            r#""readerFeatures":[null],"reader\u0046eatures":[false],"writerFeatures":[]}}"#,
        ),
        "\r\n"
    );
    // WHEN: the duplicate member prevents a unique semantic array interpretation.
    let report = inspect_raw(raw, &["metadata.protocol.features"]);
    // THEN: raw kind findings keep both nonunique occurrences without losing the escaped key bytes.
    let violations: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| f.kind == DiagnosticKind::Violation)
        .collect();
    assert_eq!(violations.len(), 2, "{}", report.to_text());
    assert_ne!(violations[0].subject, violations[1].subject);
    assert!(
        violations
            .iter()
            .all(|f| !f.primary.as_ref().unwrap().unique)
    );
    assert!(
        report
            .sources()
            .iter()
            .any(|source| source.bytes == raw.as_bytes())
    );
    assert!(!report.is_complete());
}

#[test]
fn raw_property_kinds_and_values_survive_ambiguous_metadata() {
    // GIVEN: raw configuration members remain observable even though metadata is ambiguous.
    let raw = concat!(
        concat!(
            r#"{"metaData":{"configuration":{"delta.appendOnly":null,"#,
            r#""delta.appendOnly":false,"delta.checkpointInterval":"0","#,
            r#""delta.checkpointInterval":"-1"}}}"#,
        ),
        "\n",
        r#"{"metaData":{"configuration":{}}}"#,
        "\n",
        r#"{"protocol":null}"#,
        "\n"
    );
    // WHEN: property-syntax observations are inspected alongside the other lints.
    let report = inspect_raw(raw, &["metadata.map", "metadata.property.syntax"]);
    // THEN: schema-owned kinds and property-owned scalar values each retain their contradictions.
    for rule in ["metadata.map", "metadata.property.syntax"] {
        assert_eq!(
            report
                .findings()
                .iter()
                .filter(|finding| {
                    finding.rule == rule && finding.kind == DiagnosticKind::Violation
                })
                .count(),
            2,
            "{}",
            report.to_text()
        );
    }
    assert_eq!(
        report
            .findings()
            .iter()
            .filter(|f| f.kind == DiagnosticKind::Violation)
            .count(),
        4,
        "{}",
        report.to_text()
    );
    assert!(
        report
            .findings()
            .iter()
            .any(|f| f.kind == DiagnosticKind::Blocked)
    );
    assert!(!report.is_complete());
}

#[test]
fn noncanonical_timestamp_alias_blocks_feature_use_without_asserting_missing_support() {
    // GIVEN: schema use of timestamp_ntz with the protocol's unresolved noncanonical alias.
    let schema = serde_json::json!({"type":"struct", "fields":[{
        "name":"time", "type":"timestamp_ntz", "nullable":true,"metadata":{}
    }]})
    .to_string();
    let metadata = serde_json::json!({"metaData":{"schemaString":schema,"configuration":{}}});
    let raw = format!(
        "{}\n{metadata}\n",
        concat!(concat!(
            r#"{"protocol":{"minReaderVersion":3,"minWriterVersion":7,"#,
            r#""readerFeatures":["timestampWithoutTimezone"],"#,
            r#""writerFeatures":["timestampWithoutTimezone"]}}"#,
        ))
    );
    // WHEN: feature-use observations are inspected alongside unknown-feature checks.
    let report = inspect_raw(&raw, &["metadata.feature.use"]);
    // THEN: unresolved compatibility retains a gap rather than certifying feature absence.
    assert!(
        report
            .findings()
            .iter()
            .any(|f| f.kind == DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(!report.is_complete());
    let gap = report
        .findings()
        .iter()
        .find(|f| f.kind == DiagnosticKind::Blocked)
        .unwrap();
    assert_eq!(gap.primary.as_ref().unwrap().source.first_line, 2);
    assert!(
        gap.related
            .iter()
            .any(|origin| origin.source.first_line == 1)
    );
}

#[rstest::rstest]
#[case::reader("readerFeatures")]
#[case::writer("writerFeatures")]
fn duplicate_feature_diagnostic_keeps_repeated_primary_and_first_related(#[case] key: &str) {
    // GIVEN: either feature array repeats one string at two distinct original indexes.
    let mut protocol = serde_json::json!({
        "minReaderVersion":3,"minWriterVersion":7,"readerFeatures":[],"writerFeatures":[]
    });
    protocol[key] = serde_json::json!(["appendOnly", "appendOnly"]);
    // WHEN: the public lint checks feature-array uniqueness.
    let report = inspect(&protocol.to_string(), "{}", &["metadata.protocol.features"]);
    // THEN: the repeated entry is primary and the first occurrence remains related evidence.
    assert_eq!(report.findings().len(), 1, "{}", report.to_text());
    let finding = &report.findings()[0];
    assert_eq!(finding.kind, DiagnosticKind::Violation);
    let primary = finding.primary.as_ref().unwrap();
    assert_eq!(primary.path.last(), Some(&lint::PathSegment::Index(1)));
    assert_eq!(finding.related.len(), 1, "{}", report.to_text());
    assert_eq!(finding.related[0].source, primary.source);
    let mut first_path = primary.path.clone();
    *first_path.last_mut().unwrap() = lint::PathSegment::Index(0);
    assert_eq!(finding.related[0].path, first_path);
}

#[test]
fn feature_coverage_owns_the_unknown_required_catalog_gap() {
    // GIVEN: only coverage is selected for an unfamiliar required writer feature.
    let report = inspect(
        concat!(
            r#"{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":[],"#,
            r#""writerFeatures":["futureFeature"]}"#,
        ),
        "{}",
        &["metadata.feature.coverage"],
    );
    // WHEN: the coverage callback cannot obtain that feature's semantic contract.
    let gap = report
        .findings()
        .iter()
        .find(|f| f.kind == DiagnosticKind::Blocked);
    // THEN: its own coverage obligation retains a distinct blocked diagnostic.
    assert!(gap.is_some(), "{}", report.to_text());
    assert!(!report.is_complete());
    assert!(!report.has_violations());
    assert!(
        report
            .findings()
            .iter()
            .all(|f| f.rule == "metadata.feature.coverage")
    );
}

#[rstest::rstest]
#[case::v1_v2("V1", "V2")]
#[case::v1_v3("V1", "V3")]
#[case::v2_v3("V2", "V3")]
fn iceberg_version_relationships_survive_independent_deletion_vector_conflicts(
    #[case] first: &str,
    #[case] second: &str,
    #[values(false, true)] deletion_vectors: bool,
) {
    // GIVEN: two active Iceberg versions, optionally alongside supported and active DVs.
    let first_key = format!("delta.enableIcebergCompat{first}");
    let second_key = format!("delta.enableIcebergCompat{second}");
    let mut configuration = serde_json::json!({
        "delta.columnMapping.mode":"name", "delta.enableRowTracking":"true",
        "delta.enableDeletionVectors":deletion_vectors.to_string()
    });
    configuration[&first_key] = "true".into();
    configuration[&second_key] = "true".into();
    let feature_names: &[&str] = if deletion_vectors {
        &["deletionVectors"]
    } else {
        &[]
    };
    let mut writer_features = vec![
        "icebergCompatV1",
        "icebergCompatV2",
        "icebergCompatV3",
        "rowTracking",
        "domainMetadata",
    ];
    writer_features.extend_from_slice(feature_names);
    let protocol = serde_json::json!({
        "minReaderVersion":3, "minWriterVersion":7,
        "readerFeatures":feature_names, "writerFeatures":writer_features
    });
    // WHEN: the property lint finalizes independently established version and DV relationships.
    let report = inspect(
        &protocol.to_string(),
        &configuration.to_string(),
        &["metadata.property.feature"],
    );
    // THEN: version relationships retain actual endpoints beside independent DV conflicts.
    let relationships: Vec<_> = report
        .findings()
        .iter()
        .filter(|finding| matches!(finding.subject, lint::Subject::Relation { .. }))
        .collect();
    assert_eq!(relationships.len(), 2, "{}", report.to_text());
    let dv_conflicts = if deletion_vectors {
        [first, second]
            .iter()
            .filter(|version| **version != "V3")
            .count()
    } else {
        0
    };
    assert_eq!(report.findings().len(), relationships.len() + dv_conflicts);
    for finding in relationships {
        let lint::Subject::Relation { left, right } = &finding.subject else {
            unreachable!()
        };
        assert_eq!(finding.kind, DiagnosticKind::Violation);
        assert_eq!(finding.primary.as_ref(), Some(&left.origin));
        assert_eq!(
            finding.related.as_slice(),
            std::slice::from_ref(&right.origin)
        );
        assert_eq!(left.origin.source.first_line, 2);
        assert_eq!(right.origin.source.first_line, 2);
        let endpoints = [
            left.origin.path.last().unwrap(),
            right.origin.path.last().unwrap(),
        ];
        assert!(endpoints.contains(&&lint::PathSegment::Key(first_key.clone())));
        assert!(endpoints.contains(&&lint::PathSegment::Key(second_key.clone())));
        assert_ne!(left, right);
    }
    assert!(report.is_complete());
}

#[rstest::rstest]
#[case::adaptive_dependencies(
    concat!(
        r#"{"minReaderVersion":3,"minWriterVersion":7,"#,
        r#""readerFeatures":["adaptiveMetadata-preview"],"#,
        r#""writerFeatures":["adaptiveMetadata-preview"]}"#,
    ),
    "{}",
    "metadata.feature.dependencies",
    &["columnMapping", "rowTracking", "domainMetadata", "deletionVectors", "inCommitTimestamp"]
)]
#[case::native_v4_requirements(
    r#"{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":[],"writerFeatures":[]}"#,
    r#"{"delta.enableIcebergNativeV4":"true"}"#,
    "metadata.feature.use",
    &["icebergNativeV4-preview", "adaptiveMetadata-preview"]
)]
fn distinct_feature_requirements_survive_report_finalization(
    #[case] protocol: &str,
    #[case] configuration: &str,
    #[case] id: &str,
    #[case] required: &[&str],
) {
    // GIVEN: one feature occurrence or property requires several independently absent features.
    // WHEN: the public lint report finalizes all missing requirements for that same subject.
    let report = inspect(protocol, configuration, &[id]);
    // THEN: every named requirement survives without duplicate or unexpected diagnostics.
    for name in required {
        assert!(
            report.findings().iter().any(|finding| {
                finding.rule == id
                    && finding.kind == DiagnosticKind::Violation
                    && finding.expected.contains(&format!("{name:?}"))
            }),
            "missing requirement {name}: {}",
            report.to_text()
        );
    }
    assert_eq!(
        report.findings().len(),
        required.len(),
        "{}",
        report.to_text()
    );
    assert!(report.is_complete());
}

#[rstest::rstest]
#[case::absent("{}")]
#[case::inactive(r#"{"delta.enableInCommitTimestamps":"false"}"#)]
fn identical_active_timestamp_requirement_is_deduplicated_across_feature_triggers(
    #[case] configuration: &str,
) {
    // GIVEN: catalog and adaptive features independently require the same inactive ICT property.
    let protocol = concat!(
        r#"{"minReaderVersion":3,"minWriterVersion":7,"#,
        r#""readerFeatures":["catalogManaged","adaptiveMetadata-preview"],"#,
        r#""writerFeatures":["catalogManaged","adaptiveMetadata-preview"]}"#,
    );
    // WHEN: the property lint finalizes their shared ICT and distinct activation requirements.
    let report = inspect(protocol, configuration, &["metadata.property.feature"]);
    // THEN: one ICT diagnostic remains beside every other unmet property requirement.
    let required = [
        "delta.columnMapping.mode",
        "delta.enableRowTracking",
        "delta.enableDeletionVectors",
        "delta.enableInCommitTimestamps",
    ];
    assert_eq!(
        report.findings().len(),
        required.len(),
        "{}",
        report.to_text()
    );
    for key in required {
        let count = report
            .findings()
            .iter()
            .filter(|finding| {
                let path = match &finding.subject {
                    lint::Subject::ActionField { path, .. } => path,
                    lint::Subject::Occurrence(reference) => &reference.origin.path,
                    _ => return false,
                };
                finding.kind == DiagnosticKind::Violation
                    && path.last() == Some(&lint::PathSegment::Key(key.into()))
            })
            .count();
        assert_eq!(
            count,
            1,
            "missing or repeated requirement {key}: {}",
            report.to_text()
        );
    }
    assert!(report.is_complete());
}
