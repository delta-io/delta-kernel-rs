pub mod common;
use common::RuleObservations;
use delta_integrity::lint::{self, Config, DiagnosticKind, RawCommit};
use delta_kernel::actions::get_all_actions_schema;
use delta_kernel::arrow::datatypes::Schema;
use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use serde_json::json;
use std::fs;
use std::io::Cursor;
use std::sync::Arc;
use tempfile::tempdir;

fn metadata(maximum: i64) -> serde_json::Value {
    json!({"id":"12345678-1234-1234-1234-123456789abc",
        "format":{"provider":"parquet","options":{}},
        "schemaString":r#"{"type":"struct","fields":[]}"#,
        "partitionColumns":[],"configuration":{
            "delta.columnMapping.maxColumnId":maximum.to_string()}})
}

#[rstest::rstest]
#[case::increase(12, false)]
#[case::decrease(8, true)]
fn mapping_maximum_uses_adjacent_metadata(#[case] maximum: i64, #[case] violation: bool) {
    // GIVEN: the same table changes its mapping maximum after an empty original commit.
    let mut commits = vec![
        RawCommit::new(
            0,
            format!(
                "{{\"protocol\":{{\"minReaderVersion\":1,\"minWriterVersio\
                    n\":2}}}}\n{{\"metaData\":{}}}",
                metadata(10)
            ),
        ),
        RawCommit::new(1, "{\"commitInfo\":{}}"),
        RawCommit::new(2, format!("{{\"metaData\":{}}}", metadata(maximum))),
    ];
    commits[0].last_modified = Some(100);
    commits[1].last_modified = Some(200);
    commits[2].last_modified = Some(300);
    // WHEN: the registered historical terminal inspects the selected original.
    let report = lint::inspect_commits(&commits, 2, &Config::default()).unwrap();
    let observed = RuleObservations::new(report, &["metadata.transition"]);
    // THEN: the maximum is compared with the adjacent table, retaining both real sources.
    let finding = observed
        .findings()
        .iter()
        .find(|d| d.kind == DiagnosticKind::Violation);
    assert_eq!(finding.is_some(), violation, "{:?}", observed.findings());
    if let Some(finding) = finding {
        assert_eq!(finding.primary.as_ref().unwrap().source.version, 2);
        assert!(finding.related.iter().any(|p| p.source.version == 0));
    }
    assert!(observed.is_complete(), "{:?}", observed.findings());
}

#[test]
fn mapping_maximum_does_not_cross_a_missing_adjacent_original() {
    // GIVEN: a known older maximum, but no original at the immediately preceding version.
    let commits = [
        RawCommit::new(
            0,
            format!(
                "{{\"protocol\":{{\"minReaderVersion\":1,\"minWriterVersio\
                    n\":2}}}}\n{{\"metaData\":{}}}",
                metadata(10)
            ),
        ),
        RawCommit::new(2, format!("{{\"metaData\":{}}}", metadata(8))),
    ];
    // WHEN: the selected historical metadata terminal asks for adjacent BEFORE.
    let report = lint::inspect_commits(&commits, 2, &Config::default()).unwrap();
    let observed = RuleObservations::new(report, &["metadata.transition"]);
    // THEN: an unavailable adjacent table is a gap, not a comparison to the stale maximum.
    assert!(
        observed
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Blocked)
    );
    assert!(!observed.has_violations());
}

#[rstest::rstest]
#[case::bootstrap(0, false)]
#[case::missing_before(2, true)]
fn native_mapping_maximum_keeps_history_qualification(#[case] version: u64, #[case] blocked: bool) {
    // GIVEN: canonical native metadata with no supplied original prefix or source clock.
    let input = format!(
        "{{\"protocol\":{{\"minReaderVersion\":1,\"minWriterVersion\":2}}}}\n{{\"metaData\":{}}}",
        metadata(8)
    );
    let schema: Schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
    let batches = ReaderBuilder::new(Arc::new(schema))
        .build(Cursor::new(input))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    // WHEN: native inspection invokes the same registered finished historical terminal.
    let report = lint::inspect_arrow(&batches, version, &Config::default());
    let observed = RuleObservations::new(report, &["metadata.transition"]);
    // THEN: bootstrap is inapplicable; later native metadata cannot prove its prior maximum.
    assert_eq!(
        observed
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Blocked),
        blocked
    );
    assert!(!observed.has_violations());
    assert_eq!(observed.is_complete(), !blocked);
}

#[rstest::rstest]
#[case::checkpoint(false)]
#[case::crc(true)]
fn mapping_maximum_borrows_the_actual_root_before_state(#[case] crc: bool) {
    // GIVEN: a qualified materialized root disagrees with the original prefix's mapping maximum.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    let protocol = json!({"minReaderVersion":1,"minWriterVersion":2});
    fs::write(
        log.join("00000000000000000000.json"),
        format!(
            "{{\"protocol\":{protocol}}}\n{{\"metaData\":{}}}",
            metadata(10)
        ),
    )
    .unwrap();
    fs::write(log.join("00000000000000000001.json"), "{\"commitInfo\":{}}").unwrap();
    fs::write(
        log.join("00000000000000000002.json"),
        format!("{{\"metaData\":{}}}", metadata(12)),
    )
    .unwrap();
    if crc {
        fs::write(
            log.join("00000000000000000000.crc"),
            json!({"protocol":protocol,"metadata":metadata(20)}).to_string(),
        )
        .unwrap();
    } else {
        fs::write(
            log.join(concat!(
                "00000000000000000000.checkpoint.",
                "12345678-1234-1234-1234-123456789abc.json"
            )),
            format!(
                "{{\"checkpointMetadata\":{{\"version\":0}}}}\n{{\"protocol\":{pr\
                otocol}}}\n{{\"metaData\":{}}}",
                metadata(20)
            ),
        )
        .unwrap();
    }
    // WHEN: an empty original inherits root P&M before the selected original changes metadata.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 2, &Config::default()).unwrap();
    let observed = RuleObservations::new(report, &["metadata.transition"]);
    // THEN: the root branch compares 20 -> 12, rather than borrowing the original prefix's 10.
    let finding = observed
        .findings()
        .iter()
        .find(|d| d.kind == DiagnosticKind::Violation)
        .unwrap();
    assert_eq!(finding.primary.as_ref().unwrap().source.version, 2);
    assert!(finding.related.iter().any(|origin| {
        origin
            .source
            .source
            .ends_with(if crc { ".crc" } else { ".json" })
            && origin
                .source
                .source
                .contains(if crc { ".crc" } else { ".checkpoint." })
    }));
}

#[rstest::rstest]
#[case::checkpoint(false)]
#[case::partial_crc(true)]
fn timestamp_boundary_uses_candidate_inherited_metadata_after_an_empty_original(#[case] crc: bool) {
    // GIVEN: originals keep ICT active, while a materialized candidate has it disabled.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    let protocol = json!({"minReaderVersion":1,"minWriterVersion":7,
        "writerFeatures":["inCommitTimestamp"]});
    let mut active = metadata(10);
    active["configuration"]["delta.enableInCommitTimestamps"] = json!("true");
    active["configuration"]["delta.inCommitTimestampEnablementVersion"] = json!("0");
    active["configuration"]["delta.inCommitTimestampEnablementTimestamp"] = json!("100");
    let mut inactive = metadata(10);
    inactive["configuration"]["delta.enableInCommitTimestamps"] = json!("false");
    fs::write(
        log.join("00000000000000000000.json"),
        format!(
            "{{\"commitInfo\":{{\"inCommitTimestamp\":100}}}}\n{{\"protocol\":{protoco\
            l}}}\n{{\"metaData\":{active}}}"
        ),
    )
    .unwrap();
    fs::write(log.join("00000000000000000001.json"), "{\"commitInfo\":{}}").unwrap();
    fs::write(
        log.join("00000000000000000002.json"),
        format!("{{\"commitInfo\":{{\"inCommitTimestamp\":300}}}}\n{{\"metaData\":{active}}}"),
    )
    .unwrap();
    if crc {
        fs::write(
            log.join("00000000000000000000.crc"),
            json!({"protocol":protocol,"metadata":inactive}).to_string(),
        )
        .unwrap();
    } else {
        fs::write(
            log.join(concat!(
                "00000000000000000000.checkpoint.",
                "12345678-1234-1234-1234-123456789abc.json"
            )),
            format!(
                "{{\"checkpointMetadata\":{{\"version\":0}}}}\n{{\"protocol\":{protoc\
                    ol}}}\n{{\"metaData\":{inactive}}}"
            ),
        )
        .unwrap();
    }
    // WHEN: the candidate inherits its own disabled metadata across the single-source original.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 2, &Config::default()).unwrap();
    let observed = RuleObservations::new(report, &["metadata.timestamp.markers"]);
    // THEN: enabling now requires version2's marker, not the original prefix's version0 marker.
    assert!(observed.has_violations(), "{:?}", observed.findings());
    assert!(
        observed
            .findings()
            .iter()
            .filter(|d| d.kind == DiagnosticKind::Violation)
            .any(|d| {
                d.primary
                    .as_ref()
                    .is_some_and(|origin| origin.source.version == 2)
                    && d.observed.contains("0 != 2")
            })
    );
}

#[test]
fn selected_historical_metadata_requires_its_original_even_with_a_readable_prefix() {
    // GIVEN: an available earlier table cannot supply the selected original event.
    let commits = [RawCommit::new(
        0,
        format!(
            "{{\"protocol\":{{\"minReaderVersion\":1,\"minWriterVersio\
                n\":2}}}}\n{{\"metaData\":{}}}",
            metadata(10)
        ),
    )];
    // WHEN: selected metadata requests original version2 with a read-only bootstrap prefix.
    let failure = lint::inspect_commits(&commits, 2, &Config::default()).unwrap_err();
    let observed = RuleObservations::new(
        failure.partial_report().clone(),
        &["metadata.transition", "metadata.domain.predecessor"],
    );
    // THEN: the public target error retains both missing obligations in its owned partial report.
    assert_eq!(observed.full.exit_code(), 2);
    for rule in ["metadata.transition", "metadata.domain.predecessor"] {
        assert!(
            observed
                .findings()
                .iter()
                .any(|d| d.rule == rule && d.kind == DiagnosticKind::Blocked)
        );
    }
    assert!(!observed.is_complete());
}

#[rstest::rstest]
#[case::absent_summary(None, true, false)]
#[case::empty_summary(Some("{}"), true, false)]
#[case::own_replacement(Some(r#"{"operation":"REPLACE TABLE"}"#), false, false)]
#[case::known_change_beside_bad_schema(Some(r#"{"operation":"SET TBLPROPERTIES"}"#), false, true)]
fn mapping_mode_uses_current_operation_without_a_full_schema_gate(
    #[case] info: Option<&str>,
    #[case] blocked: bool,
    #[case] bad_schema: bool,
) {
    // GIVEN: an earlier command must not authorize this original's different mapping transition.
    let mut before = metadata(0);
    before["configuration"]["delta.columnMapping.mode"] = json!("name");
    let mut after = metadata(0);
    after["configuration"]["delta.columnMapping.mode"] = json!("id");
    if bad_schema {
        after["schemaString"] = json!(false);
    }
    let first = RawCommit::new(
        0,
        format!(
            "{{\"protocol\":{{\"minReaderVersion\":2,\"minWriterVersio\
                n\":5}}}}\n{{\"metaData\":{before}}}\n{{\"commitInfo\":{{\"operatio\
                    n\":\"SET TBLPROPERTIES\"}}}}"
        ),
    );
    let mut second = format!("{{\"metaData\":{after}}}");
    if let Some(info) = info {
        second.push_str(&format!("\n{{\"commitInfo\":{info}}}"));
    }
    // WHEN: the selected typed predicate reads independently qualified mode and own-operation
    // facts.
    let report =
        lint::inspect_commits(&[first, RawCommit::new(1, second)], 1, &Config::default()).unwrap();
    let observed = RuleObservations::new(report, &["metadata.columnMapping.modeTransition"]);
    // THEN: absent/empty own CI is a gap, while a known forbidden change survives bad schema.
    assert_eq!(
        observed
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Blocked),
        blocked,
        "{:?}",
        observed.findings()
    );
    assert_eq!(
        observed.has_violations(),
        bad_schema,
        "{:?}",
        observed.findings()
    );
    assert_eq!(
        observed.is_complete(),
        !blocked,
        "{:?}",
        observed.findings()
    );
}

#[rstest::rstest]
fn disabled_metadata_history_has_no_findings_or_coverage(
    #[values("raw", "local", "native")] frontend: &str,
    #[values(false, true)] enabled: bool,
) {
    // GIVEN: a selected metadata change has no qualified preceding original.
    let input = format!("{{\"metaData\":{}}}", metadata(8));
    let config = Config {
        metadata: enabled,
        content: true,
        warnings_as_errors: false,
    };
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000001.json"), &input).unwrap();
    // WHEN: each public frontend uses the same descriptor group selection.
    let report = match frontend {
        "raw" => lint::inspect_commits(&[RawCommit::new(1, input)], 1, &config).unwrap(),
        "local" => lint::inspect_local(table.path().to_str().unwrap(), 1, &config).unwrap(),
        "native" => {
            let schema: Schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
            let batches = ReaderBuilder::new(Arc::new(schema))
                .build(Cursor::new(input))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            lint::inspect_arrow(&batches, 1, &config)
        }
        _ => unreachable!(),
    };
    // THEN: enabled history blocks; exclusions contribute neither findings nor coverage.
    if enabled {
        assert!(
            report
                .findings()
                .iter()
                .any(|d| d.rule == "metadata.transition" && d.kind == DiagnosticKind::Blocked),
            "{}",
            report.to_text()
        );
    } else {
        assert!(
            report
                .exclusions()
                .iter()
                .any(|e| e.rule == "metadata.transition")
        );
        for excluded in report.exclusions() {
            assert!(!report.findings().iter().any(|d| d.rule == excluded.rule));
            assert!(
                !report.coverage().iter().any(|c| c.rule == excluded.rule),
                "excluded rule {} has coverage",
                excluded.rule
            );
        }
    }
}

#[rstest::rstest]
fn protocol_use_before_a_gap_remains_a_positive_original_witness(
    #[values(false, true)] used: bool,
    #[values(false, true)] bad_schema: bool,
) {
    // GIVEN: a known original use immediately precedes a gap, followed by a legacy endpoint.
    let mut first = metadata(0);
    first["configuration"]["delta.enableChangeDataFeed"] = json!(used.to_string());
    let mut after = metadata(0);
    after["configuration"]["delta.enableChangeDataFeed"] = json!("false");
    if bad_schema {
        after["schemaString"] = json!(false);
    }
    let commits = [
        RawCommit::new(
            0,
            format!(
                "{{\"protocol\":{{\"minReaderVersion\":1,\"minWriterVersio\
                    n\":4}}}}\n{{\"metaData\":{first}}}"
            ),
        ),
        RawCommit::new(
            2,
            "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":4}}",
        ),
        RawCommit::new(
            3,
            format!(
                "{{\"protocol\":{{\"minReaderVersion\":1,\"minWriterVersion\":7,\"wri\
                    terFeatures\":[]}}}}\n{{\"metaData\":{after}}}"
            ),
        ),
    ];
    // WHEN: explicit-feature upgrade queries historical use through the shared analysis.
    let report = lint::inspect_commits(&commits, 3, &Config::default()).unwrap();
    let observed = RuleObservations::new(report, &["metadata.protocol.upgrade"]);
    // THEN: positive use survives; incomplete non-use never becomes an invented contradiction.
    assert_eq!(observed.has_violations(), used, "{:?}", observed.findings());
    if used {
        let finding = observed
            .findings()
            .iter()
            .find(|d| d.kind == DiagnosticKind::Violation)
            .unwrap();
        assert!(
            finding
                .related
                .iter()
                .any(|origin| origin.source.version == 0)
        );
        assert_eq!(finding.primary.as_ref().unwrap().source.version, 3);
    }
    assert!(
        observed
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Blocked)
    );
}

#[rstest::rstest]
fn catalog_ids_before_a_gap_remain_positive_without_proving_negative_history(
    #[values(false, true)] repeated: bool,
) {
    // GIVEN: an original transaction ID immediately precedes missing history.
    let p = json!({"minReaderVersion":3,"minWriterVersion":7,
        "readerFeatures":["catalogManaged"],"writerFeatures":["catalogManaged"]});
    let m = metadata(0);
    let current = if repeated { "seen" } else { "fresh" };
    let commits = [
        RawCommit::new(
            0,
            format!(
                "{{\"commitInfo\":{{\"txnId\":\"seen\"}}}}\n{{\"protoco\
                    l\":{p}}}\n{{\"metaData\":{m}}}"
            ),
        ),
        RawCommit::new(2, format!("{{\"protocol\":{p}}}\n{{\"metaData\":{m}}}")),
        RawCommit::new(3, format!("{{\"commitInfo\":{{\"txnId\":\"{current}\"}}}}")),
    ];
    // WHEN: the selected original checks the shared catalog index after the gap.
    let report = lint::inspect_commits(&commits, 3, &Config::default()).unwrap();
    let observed = RuleObservations::new(report, &["metadata.commitInfo"]);
    // THEN: repeated IDs contradict known evidence; neither case proves complete uniqueness.
    assert_eq!(
        observed.has_violations(),
        repeated,
        "{:?}",
        observed.findings()
    );
    assert!(!observed.is_complete());
    if repeated {
        let finding = observed
            .findings()
            .iter()
            .find(|d| d.kind == DiagnosticKind::Violation)
            .unwrap();
        assert!(
            finding
                .related
                .iter()
                .any(|origin| origin.source.version == 0)
        );
    }
}

#[test]
fn a_fresh_crc_root_does_not_inherit_original_catalog_transactions() {
    // GIVEN: a CRC supplies P&M while only the independent original prefix recorded an ID.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    let p = json!({"minReaderVersion":3,"minWriterVersion":7,
        "readerFeatures":["catalogManaged"],"writerFeatures":["catalogManaged"]});
    let m = metadata(0);
    fs::write(
        log.join("00000000000000000000.json"),
        format!(
            "{{\"commitInfo\":{{\"txnId\":\"seen\"}}}}\n{{\"protocol\":{p}}}\n{{\"metaData\":{m}}}"
        ),
    )
    .unwrap();
    fs::write(
        log.join("00000000000000000000.crc"),
        json!({"protocol":p,"metadata":m}).to_string(),
    )
    .unwrap();
    fs::write(
        log.join("00000000000000000001.json"),
        "{\"commitInfo\":{\"txnId\":\"seen\"}}",
    )
    .unwrap();
    // WHEN: original and fresh-root branches inspect the same selected transaction.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 1, &Config::default()).unwrap();
    let observed = RuleObservations::new(report, &["metadata.commitInfo"]);
    // THEN: only the original branch proves repetition; the CRC branch retains its history gap.
    assert!(observed.has_violations(), "{:?}", observed.findings());
    assert!(observed.findings().iter().any(|d| {
        d.kind == DiagnosticKind::Blocked
            && d.related
                .iter()
                .any(|origin| origin.source.source.ends_with(".crc"))
    }));
    assert!(!observed.findings().iter().any(|d| {
        d.kind == DiagnosticKind::Violation
            && d.related
                .iter()
                .any(|origin| origin.source.source.ends_with(".crc"))
    }));
}

#[rstest::rstest]
#[case::inactive_with_bad_prior("bad", "false", false, true, true)]
#[case::inactive_with_bad_sibling("bad", "false", true, true, true)]
#[case::active_with_bad_prior("bad", "true", false, false, true)]
#[case::unknown_current("false", "bad", false, false, true)]
#[case::legal_creation("creation", "true", false, false, false)]
fn support_introduction_survives_an_unavailable_prior_activation(
    #[case] prior: &str,
    #[case] current: &str,
    #[case] bad_schema: bool,
    #[case] violation: bool,
    #[case] blocked: bool,
) {
    // GIVEN: native support is introduced with separately qualified current activation.
    let mut before = metadata(0);
    before["configuration"]["delta.enableIcebergNativeV4"] = json!(prior);
    let mut after = metadata(0);
    after["configuration"]["delta.enableIcebergNativeV4"] = json!(current);
    if bad_schema {
        after["schemaString"] = json!(false);
    }
    let native = json!({"minReaderVersion":3,"minWriterVersion":7,
        "readerFeatures":["icebergNativeV4-preview"],
        "writerFeatures":["icebergNativeV4-preview"]});
    let mut commits = Vec::new();
    if prior != "creation" {
        commits.push(RawCommit::new(
            0,
            format!(
                "{{\"protocol\":{{\"minReaderVersion\":1,\"minWriterVersion\":2}}}}\n\
            {{\"metaData\":{before}}}"
            ),
        ));
    }
    let version = commits.len() as u64;
    commits.push(RawCommit::new(
        version,
        format!("{{\"protocol\":{native}}}\n{{\"metaData\":{after}}}"),
    ));
    // WHEN: the ordinary registered transition checks the selected original.
    let report = lint::inspect_commits(&commits, version, &Config::default()).unwrap();
    let observed = RuleObservations::new(report, &["metadata.iceberg.nativeTransition"]);
    // THEN: support-introduction contradictions survive prior-activation and sibling gaps.
    assert_eq!(
        observed.has_violations(),
        violation,
        "{:?}",
        observed.findings()
    );
    assert_eq!(
        observed
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Blocked),
        blocked,
        "{:?}",
        observed.findings()
    );
    if violation {
        let finding = observed
            .findings()
            .iter()
            .find(|d| d.kind == DiagnosticKind::Violation)
            .unwrap();
        assert_eq!(finding.primary.as_ref().unwrap().source.version, version);
        assert!(
            finding
                .expected
                .contains("activated when support is introduced")
        );
    }
}

#[rstest::rstest]
#[case::required_absent_unknown_clock("absent", false, true, false, true)]
#[case::required_absent_unknown_clock_bad_sibling("absent", false, true, true, true)]
#[case::required_absent_known_clock("absent", true, true, false, false)]
#[case::present_unknown_clock("100", false, false, false, true)]
#[case::present_known_clock("100", true, false, false, false)]
#[case::malformed_marker("bad", false, false, false, true)]
fn required_timestamp_marker_absence_survives_an_unavailable_enablement_clock(
    #[case] marker: &str,
    #[case] known_clock: bool,
    #[case] violation: bool,
    #[case] bad_schema: bool,
    #[case] blocked: bool,
) {
    // GIVEN: ICT activates after creation; only the enablement version is always retained.
    let mut before = metadata(0);
    before["configuration"]["delta.enableInCommitTimestamps"] = json!("false");
    let mut enabled = metadata(0);
    enabled["configuration"]["delta.enableInCommitTimestamps"] = json!("true");
    enabled["configuration"]["delta.inCommitTimestampEnablementVersion"] = json!("1");
    let mut after = enabled.clone();
    if marker != "absent" {
        after["configuration"]["delta.inCommitTimestampEnablementTimestamp"] = json!(marker);
    }
    if bad_schema {
        after["schemaString"] = json!(false);
    }
    let clock = if known_clock { json!(100) } else { json!(null) };
    let commits = [
        RawCommit::new(
            0,
            format!(
                "{{\"protocol\":{{\"minReaderVersion\":1,\"minWriterVersion\":7,\
            \"writerFeatures\":[\"inCommitTimestamp\"]}}}}\n{{\"metaData\":{before}}}"
            ),
        ),
        RawCommit::new(
            1,
            format!(
                "{{\"commitInfo\":{{\"inCommitTimestamp\":{clock}}}}}\n{{\"metaData\":{enabled}}}"
            ),
        ),
        RawCommit::new(
            2,
            format!("{{\"commitInfo\":{{\"inCommitTimestamp\":200}}}}\n{{\"metaData\":{after}}}"),
        ),
    ];
    // WHEN: selected v2 checks the persistent markers through the finished history recipe.
    let report = lint::inspect_commits(&commits, 2, &Config::default()).unwrap();
    let observed = RuleObservations::new(report, &["metadata.timestamp.markers"]);
    // THEN: required absence is independent; missing expected clock still blocks comparison.
    assert_eq!(
        observed.has_violations(),
        violation,
        "{:?}",
        observed.findings()
    );
    assert_eq!(
        observed
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Blocked),
        blocked,
        "{:?}",
        observed.findings()
    );
    if violation {
        let finding = observed
            .findings()
            .iter()
            .find(|d| d.kind == DiagnosticKind::Violation)
            .unwrap();
        assert_eq!(finding.primary.as_ref().unwrap().source.version, 2);
        assert!(finding.observed.contains("Timestamp is absent"));
    }
}

#[rstest::rstest]
fn historical_metadata_counts_and_statistics_keep_independent_group_selection(
    #[values(false, true)] metadata_enabled: bool,
) {
    // GIVEN: the selected original lowers a known maximum and has independent negative counts.
    let mut commits = vec![
        RawCommit::new(
            0,
            format!(
                "{{\"protocol\":{{\"minReaderVersion\":1,\"minWriterVersion\":2}}}}\n\
                 {{\"metaData\":{}}}",
                metadata(10)
            ),
        ),
        RawCommit::new(1, "{\"commitInfo\":{}}"),
        RawCommit::new(
            2,
            format!(
                "{{\"metaData\":{}}}\n{}\n{}",
                metadata(8),
                json!({"add":{"stats":r#"{"numRecords":-1}"#}}),
                json!({"add":{"stats":r#"{"numRecords":2,"nullCount":{"p":-1}}"#}}),
            ),
        ),
    ];
    commits[0].last_modified = Some(100);
    commits[1].last_modified = Some(200);
    commits[2].last_modified = Some(300);
    let config = Config {
        metadata: metadata_enabled,
        content: true,
        warnings_as_errors: false,
    };

    // WHEN: the public pipeline checks both groups or excludes only metadata.
    let report = lint::inspect_commits(&commits, 2, &config).unwrap();
    let observed = RuleObservations::new(
        report,
        &[
            "metadata.transition",
            "content.stats.counts",
            "content.stats.null-count",
        ],
    );

    // THEN: both numeric failures survive group selection and enabled metadata also violates.
    let counts: Vec<_> = observed
        .findings()
        .iter()
        .filter(|d| d.rule == "content.stats.counts" && d.kind == DiagnosticKind::Violation)
        .collect();
    assert_eq!(counts.len(), 1, "{}", observed.to_text());
    assert_eq!(counts[0].primary.as_ref().unwrap().source.version, 2);
    assert!(
        !observed
            .findings()
            .iter()
            .any(|d| { d.rule == "content.stats.counts" && d.kind == DiagnosticKind::Blocked })
    );
    let null_count = observed
        .findings()
        .iter()
        .find(|d| d.rule == "content.stats.null-count" && d.kind == DiagnosticKind::Violation)
        .unwrap();
    assert_eq!(null_count.primary.as_ref().unwrap().source.version, 2);
    if metadata_enabled {
        let failure = observed
            .findings()
            .iter()
            .find(|d| d.rule == "metadata.transition" && d.kind == DiagnosticKind::Violation)
            .unwrap();
        assert_eq!(failure.primary.as_ref().unwrap().source.version, 2);
        assert!(
            failure
                .related
                .iter()
                .any(|origin| origin.source.version == 0)
        );
    } else {
        assert!(
            observed
                .exclusions()
                .iter()
                .any(|e| e.rule == "metadata.transition")
        );
        assert!(
            !observed
                .findings()
                .iter()
                .any(|d| d.rule == "metadata.transition")
        );
        assert!(
            !observed
                .coverage()
                .iter()
                .any(|entry| entry.rule == "metadata.transition")
        );
    }
}
