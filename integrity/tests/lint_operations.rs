use std::fs;
use std::io::Cursor;
use std::process::Command;
use std::sync::Arc;

use delta_integrity::lint::{
    self, Basis, Config, DiagnosticKind, Disposition, RawCommit, Severity,
};
use delta_kernel::actions::get_all_actions_schema;
use delta_kernel::arrow::array::RecordBatch;
use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use rstest::rstest;

fn config() -> Config {
    Config {
        metadata: false,
        content: true,
        warnings_as_errors: false,
    }
}

fn add(flag: &str) -> String {
    format!(
        concat!(
            r#"{{"add":{{"path":"a","partitionValues":{{}},"size":1,"modificationTime":1,"#,
            r#""dataChange":{flag}}}}}"#
        ),
        flag = flag
    )
}

fn remove(flag: &str) -> String {
    format!(r#"{{"remove":{{"path":"b","deletionTimestamp":1,"dataChange":{flag}}}}}"#)
}

fn cdc(flag: &str) -> String {
    format!(r#"{{"cdc":{{"path":"c","partitionValues":{{}},"size":1,"dataChange":{flag}}}}}"#)
}

fn inspect(input: impl Into<String>) -> lint::Report {
    lint::inspect_commits(&[RawCommit::new(0, input.into())], 0, &config()).unwrap()
}

fn kinds(report: &lint::Report, rule: &str) -> Vec<DiagnosticKind> {
    report
        .findings()
        .iter()
        .filter(|f| f.rule == rule)
        .map(|f| f.kind)
        .collect()
}

#[rstest]
#[case("true", "false", true)]
#[case("false", "true", true)]
#[case("true", "true", false)]
#[case("false", "false", false)]
fn add_remove_flags_are_uniform_and_cdc_is_independent(
    #[case] first: &str,
    #[case] second: &str,
    #[case] violation: bool,
) {
    let report = inspect(format!(
        "{}\n{}\n{}\n",
        add(first),
        remove(second),
        cdc("false")
    ));
    assert_eq!(
        kinds(&report, "content.data-change").contains(&DiagnosticKind::Violation),
        violation,
        "{}",
        report.to_text()
    );
    assert!(!kinds(&report, "content.data-change").contains(&DiagnosticKind::Blocked));
}

#[rstest]
#[case("true", Some(DiagnosticKind::Violation))]
#[case("false", None)]
#[case("null", Some(DiagnosticKind::Blocked))]
#[case(r#""bad""#, Some(DiagnosticKind::Blocked))]
fn cdc_owns_its_false_flag(#[case] flag: &str, #[case] expected: Option<DiagnosticKind>) {
    let report = inspect(cdc(flag));
    let findings = kinds(&report, "content.cdc.data-change");
    if let Some(expected) = expected {
        assert!(findings.contains(&expected), "{}", report.to_text());
    } else {
        assert!(findings.is_empty(), "{}", report.to_text());
    }
}

#[test]
fn known_mixed_flags_survive_an_unusable_member() {
    let report = inspect(format!(
        "{}\n{}\n{}\n",
        add("true"),
        remove("false"),
        add("null")
    ));
    let findings = kinds(&report, "content.data-change");
    assert!(
        findings.contains(&DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(findings.contains(&DiagnosticKind::Blocked));
}

#[rstest]
#[case(4, "", "true", false)]
#[case(3, "", "true", true)]
#[case(7, r#","writerFeatures":["changeDataFeed"]"#, "TRUE", false)]
#[case(7, r#","writerFeatures":[]"#, "true", true)]
#[case(4, "", "false", true)]
fn cdc_needs_own_version_enablement_and_support(
    #[case] writer: u32,
    #[case] features: &str,
    #[case] enabled: &str,
    #[case] violation: bool,
) {
    // GIVEN: metadata may follow CDC; its whole-commit property still governs that action.
    let input = format!(
        "{}\n{{\"protocol\":{{\"minReaderVersion\":1,\"minWriterVersion\":\
         {writer}{features}}}}}\n{}\n",
        cdc("false"),
        metadata(enabled)
    );
    let report = inspect(input);
    assert_eq!(
        kinds(&report, "content.cdc.feature").contains(&DiagnosticKind::Violation),
        violation,
        "{}",
        report.to_text()
    );
    assert!(
        !kinds(&report, "content.cdc.feature").contains(&DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
}

fn metadata(enabled: &str) -> String {
    serde_json::json!({"metaData":{
        "id":"00000000-0000-0000-0000-000000000001", "format":{"provider":"parquet","options":{}},
        "schemaString":r#"{"type":"struct","fields":[]}"#, "partitionColumns":[],
        "configuration":{"delta.enableChangeDataFeed":enabled}
    }})
    .to_string()
}

#[rstest]
#[case("true", false, true)]
#[case("false", false, false)]
#[case("false", true, true)]
fn optimize_only_rearranges_without_cdc(
    #[case] flag: &str,
    #[case] has_cdc: bool,
    #[case] violation: bool,
) {
    let input = format!(
        "{{\"commitInfo\":{{\"operation\":\"OPTIMIZE\"}}}}\n{}\n{}\n",
        add(flag),
        if has_cdc { cdc("false") } else { String::new() }
    );
    let report = inspect(input);
    assert_eq!(
        kinds(&report, "content.operation.optimize").contains(&DiagnosticKind::Violation),
        violation,
        "{}",
        report.to_text()
    );
    assert!(!kinds(&report, "content.operation.optimize").contains(&DiagnosticKind::Blocked));
}

#[rstest]
#[case("false", true)]
#[case("true", false)]
fn closed_nonchanging_cohort_cannot_have_cdc(#[case] flag: &str, #[case] violation: bool) {
    let report = inspect(format!("{}\n{}\n", add(flag), cdc("false")));
    assert_eq!(
        kinds(&report, "content.cdc.rearrangement").contains(&DiagnosticKind::Violation),
        violation,
        "{}",
        report.to_text()
    );
    assert!(!kinds(&report, "content.cdc.rearrangement").contains(&DiagnosticKind::Blocked));
}

#[rstest]
#[case("Append", "true", true)]
#[case("Append", "false", false)]
#[case("Overwrite", "true", false)]
#[case("aPpEnD", "true", true)]
fn write_mode_only_constrains_its_own_data_changing_removes(
    #[case] mode: &str,
    #[case] flag: &str,
    #[case] violation: bool,
) {
    // GIVEN: free parameters and unrelated malformed claims must not reject the literal mode.
    let info = serde_json::json!({"commitInfo": {"operation":"WRITE", "dataChange":[],
        "operationParameters":{"mode":mode,"free":{"array":[1,null]}}, "timestamp":{}}});
    let report = inspect(format!("{}\n{}\n", remove(flag), info));
    assert_eq!(
        kinds(&report, "content.operation.write").contains(&DiagnosticKind::Violation),
        violation,
        "{}",
        report.to_text()
    );
    assert!(
        !kinds(&report, "content.operation.write").contains(&DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
}

#[test]
fn malformed_cdc_sibling_does_not_hide_its_true_flag() {
    let report = inspect(r#"{"cdc":{"path":7,"partitionValues":{},"size":1,"dataChange":true}}"#);
    assert!(
        kinds(&report, "content.cdc.data-change").contains(&DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case("UPDATE", false, true)]
#[case("DELETE", false, true)]
#[case("UPDATE", true, false)]
fn update_delete_cannot_create_a_new_path_without_a_remove(
    #[case] operation: &str,
    #[case] prior_path: bool,
    #[case] violation: bool,
) {
    // GIVEN: preceding active membership is established independently from the selected commit.
    let before = if prior_path {
        add("true")
    } else {
        String::new()
    };
    let target = format!(
        "{{\"commitInfo\":{{\"operation\":\"{operation}\"}}}}\n{}\n",
        add("true")
    );
    // WHEN: one shared cursor supplies the immediately preceding state.
    let report = lint::inspect_commits(
        &[RawCommit::new(0, before), RawCommit::new(1, target)],
        1,
        &config(),
    )
    .unwrap();
    // THEN: the new-path contradiction requires closed preceding absence and no removes.
    assert_eq!(
        kinds(&report, "content.operation.actions").contains(&DiagnosticKind::Violation),
        violation,
        "{}",
        report.to_text()
    );
    assert!(
        !kinds(&report, "content.operation.actions").contains(&DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
}

#[test]
fn before_gap_never_uses_stale_closed_state() {
    // GIVEN: version one is missing between the preceding source and the UPDATE.
    let target = format!(
        "{{\"commitInfo\":{{\"operation\":\"UPDATE\"}}}}\n{}\n",
        add("true")
    );
    // WHEN: the selected UPDATE adds a path without a remove.
    let report = lint::inspect_commits(
        &[RawCommit::new(0, "{}\n"), RawCommit::new(2, target)],
        2,
        &config(),
    )
    .unwrap();
    // THEN: stale preceding absence cannot prove a new-path violation.
    let findings = kinds(&report, "content.operation.actions");
    assert!(
        !findings.contains(&DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(findings.contains(&DiagnosticKind::Blocked));
}

#[rstest]
#[case("REPLACE TABLE", false, true)]
#[case("CREATE OR REPLACE TABLE", false, true)]
#[case("REPLACE TABLE", true, false)]
fn direct_replace_removes_preceding_active_files_even_without_new_rows(
    #[case] operation: &str,
    #[case] removed: bool,
    #[case] violation: bool,
) {
    // GIVEN: a preceding live file must not survive a direct no-query replacement.
    let old = add("true");
    let removal = old.replace("\"add\"", "\"remove\"");
    let target = format!(
        "{{\"commitInfo\":{{\"operation\":\"{operation}\"}}}}\n{}\n",
        if removed { removal } else { String::new() }
    );
    let report = lint::inspect_commits(
        &[RawCommit::new(0, old), RawCommit::new(1, target)],
        1,
        &config(),
    )
    .unwrap();
    assert_eq!(
        kinds(&report, "content.operation.replace").contains(&DiagnosticKind::Violation),
        violation,
        "{}",
        report.to_text()
    );
    assert!(!kinds(&report, "content.operation.replace").contains(&DiagnosticKind::Blocked));
}

#[test]
fn creating_or_replacing_a_new_table_has_no_old_removal_obligation() {
    let report = inspect(r#"{"commitInfo":{"operation":"CREATE OR REPLACE TABLE"}}"#);
    assert!(
        kinds(&report, "content.operation.replace").is_empty(),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case("UPDATE", true, false, true)]
#[case("MERGE", true, false, true)]
#[case("UPDATE", false, false, false)]
#[case("WRITE", true, false, false)]
#[case("DELETE", true, false, false)]
#[case("UPDATE", true, true, false)]
fn required_cdc_never_infers_nonempty_updates_from_names_or_weak_metrics(
    #[case] operation: &str,
    #[case] changing: bool,
    #[case] has_cdc: bool,
    #[case] blocked: bool,
) {
    // GIVEN: decimal metric claims are not an independently established updated-row population.
    let info = serde_json::json!({"commitInfo":{"operation":operation,
        "operationMetrics":{"numUpdatedRows":"100","numTargetRowsUpdated":"100"}}});
    let input = format!(
        "{{\"protocol\":{{\"minReaderVersion\":1,\"minWriterVersion\":4}}}}\n{}\n{info}\n{}\n{}\n",
        metadata("true"),
        if !changing {
            String::new()
        } else if operation == "DELETE" {
            remove("true")
        } else {
            add("true")
        },
        if has_cdc { cdc("false") } else { String::new() }
    );
    // WHEN: only original log evidence is available at the public seam.
    let report = inspect(input);
    // THEN: no required-CDC corruption is invented; unresolved real update obligations stay open.
    assert_eq!(
        kinds(&report, "content.cdc.required").contains(&DiagnosticKind::Blocked),
        blocked,
        "{}",
        report.to_text()
    );
    assert!(!kinds(&report, "content.cdc.required").contains(&DiagnosticKind::Violation));
    assert!(
        report
            .coverage()
            .iter()
            .any(|e| e.rule == "content.cdc.required")
    );
}

#[rstest]
#[case("custom future command", "content.operation", true)]
#[case("ANALYZE", "content.operation.convention", true)]
#[case("RESTORE", "content.operation.restore", true)]
#[case("MERGE", "content.operation.merge", true)]
#[case("WRITE", "content.operation", false)]
fn unsupported_command_proofs_stay_local_without_invented_action_bans(
    #[case] operation: &str,
    #[case] rule: &str,
    #[case] blocked: bool,
) {
    let input = serde_json::json!({"commitInfo":{"operation":operation,
        "operationParameters":{"mode":"Overwrite","version":"0"},
        "operationMetrics":{"numOutputRows":"999","numTargetRowsUpdated":"1"}}});
    let report = inspect(format!("{input}\n{}\n", add("true")));
    assert_eq!(
        kinds(&report, rule).contains(&DiagnosticKind::Blocked),
        blocked,
        "{}",
        report.to_text()
    );
    assert!(!kinds(&report, rule).contains(&DiagnosticKind::Violation));
    assert!(report.coverage().iter().any(|e| e.rule == rule));
}

#[rstest]
#[case(
    "content.operation.optimize",
    r#"{"commitInfo":{"operation":"OPTIMIZE"}}"#
)]
#[case(
    "content.cdc.feature",
    r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":1}}"#
)]
fn null_cdc_payload_blocks_consumers_instead_of_inventing_a_valid_cdc_action(
    #[case] rule: &str,
    #[case] context: &str,
) {
    let report = inspect(format!("{context}\n{{\"cdc\":null}}\n"));
    let findings = kinds(&report, rule);
    assert!(
        findings.contains(&DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
    assert!(!findings.contains(&DiagnosticKind::Violation));
}

#[rstest]
#[case(
    r#"{"commitInfo":{"operation":"OPTIMIZE","operation":"WRITE"}}"#,
    "content.operation.optimize"
)]
#[case(concat!(r#"{"commitInfo":{"operation":"OPTIMIZE"}}"#, "\n",
    r#"{"commitInfo":{"operation":"WRITE"}}"#), "content.operation.optimize")]
#[case(concat!(r#"{"commitInfo":{"operation":"WRITE","operationParameters":{"mode":"Append","#,
    r#""mode":"Overwrite"}}}"#),
    "content.operation.write")]
fn duplicate_intent_is_not_selected(#[case] info: &str, #[case] rule: &str) {
    let report = inspect(format!("{info}\n{}\n", remove("true")));
    assert!(
        kinds(&report, rule).contains(&DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
    assert!(!kinds(&report, rule).contains(&DiagnosticKind::Violation));
}

#[test]
fn alternative_original_sources_do_not_create_cross_cohort_contradictions() {
    let first = format!(
        "{{\"commitInfo\":{{\"operation\":\"OPTIMIZE\"}}}}\n{}\n",
        add("false")
    );
    let second = add("true");
    let report = lint::inspect_commits(
        &[RawCommit::new(0, first), RawCommit::new(0, second)],
        0,
        &config(),
    )
    .unwrap();
    for rule in ["content.data-change", "content.operation.optimize"] {
        assert!(
            !kinds(&report, rule).contains(&DiagnosticKind::Violation),
            "{}",
            report.to_text()
        );
        assert!(kinds(&report, rule).contains(&DiagnosticKind::Blocked));
    }
}

#[rstest]
#[case(r#"{"remove":null}"#)]
#[case(r#"{"remove":{"path":null,"dataChange":true}}"#)]
fn unusable_remove_cannot_certify_a_delete_update_new_path(#[case] removal: &str) {
    let target = format!(
        "{{\"commitInfo\":{{\"operation\":\"UPDATE\"}}}}\n{}\n{removal}\n",
        add("true")
    );
    let report = lint::inspect_commits(
        &[RawCommit::new(0, ""), RawCommit::new(1, target)],
        1,
        &config(),
    )
    .unwrap();
    assert!(
        kinds(&report, "content.operation.actions").contains(&DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
    assert!(!kinds(&report, "content.operation.actions").contains(&DiagnosticKind::Violation));
}

fn native(input: &str) -> RecordBatch {
    let schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
    ReaderBuilder::new(Arc::new(schema))
        .build(Cursor::new(input.as_bytes()))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
}

#[rstest]
#[case(0, DiagnosticKind::Violation)]
#[case(1, DiagnosticKind::Blocked)]
fn native_before_uses_bootstrap_only_at_version_zero(
    #[case] version: u64,
    #[case] expected: DiagnosticKind,
) {
    let input = format!(
        "{{\"commitInfo\":{{\"operation\":\"UPDATE\"}}}}\n{}\n",
        add("true")
    );
    let report = lint::inspect_arrow(&[native(&input)], version, &config());
    assert!(
        kinds(&report, "content.operation.actions").contains(&expected),
        "{}",
        report.to_text()
    );
    if version != 0 {
        assert!(!kinds(&report, "content.operation.actions").contains(&DiagnosticKind::Violation));
    }
}

#[test]
fn native_multiple_batches_share_the_same_flag_predicate() {
    let report = lint::inspect_arrow(
        &[native(&add("true")), native(&remove("false"))],
        0,
        &config(),
    );
    assert!(
        kinds(&report, "content.data-change").contains(&DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case(false)]
#[case(true)]
fn source_order_does_not_change_whole_commit_cdf_eligibility(#[case] reverse: bool) {
    let mut lines = [
        r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":4}}"#.to_owned(),
        metadata("true"),
        cdc("false"),
        add("true"),
    ];
    if reverse {
        lines.reverse();
    }
    let input = lines.join("\n");
    let raw = inspect(&input);
    let arrow = lint::inspect_arrow(&[native(&input)], 0, &config());
    for report in [&raw, &arrow] {
        for rule in [
            "content.cdc.feature",
            "content.cdc.data-change",
            "content.data-change",
        ] {
            assert!(kinds(report, rule).is_empty(), "{}", report.to_text());
        }
    }
}

#[test]
fn append_contradiction_has_exact_owned_provenance_at_raw_local_and_cli_seams() {
    // GIVEN: Append mode and its contradictory remove have different original JSONL locations.
    let input = format!(
        "{{\"commitInfo\":{{\"operation\":\"WRITE\",\"operationParameters\":\
         {{\"mode\":\"Append\"}}}}}}\r\n{}\r\n",
        remove("true")
    );
    let directory = tempfile::tempdir().unwrap();
    let log = directory.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), &input).unwrap();
    // WHEN: all public source-backed seams inspect content, independently of metadata assertions.
    let raw = inspect(&input);
    let local = lint::inspect_local(directory.path().to_str().unwrap(), 0, &config()).unwrap();
    let cli = Command::new(env!("CARGO_BIN_EXE_delta-integrity"))
        .arg(directory.path())
        .args([
            "--version",
            "0",
            "--no-metadata",
            "--content",
            "--format",
            "json",
        ])
        .output()
        .unwrap();
    // THEN: the error retains both literal witnesses, fixed severity/basis and owned source bytes.
    for report in [&raw, &local] {
        let finding = report
            .findings()
            .iter()
            .find(|f| f.rule == "content.operation.write" && f.kind == DiagnosticKind::Violation)
            .unwrap();
        assert_eq!(finding.basis, Basis::Consistency);
        assert_eq!(finding.severity, Severity::Error);
        let origin = finding.primary.as_ref().unwrap();
        assert_eq!(origin.source.first_line, 2);
        assert_eq!(
            origin.path,
            vec![
                lint::PathSegment::Key("remove".into()),
                lint::PathSegment::Key("dataChange".into())
            ]
        );
        assert!(finding.related.iter().any(|o| o.source.first_line == 1));
        for origin in finding.primary.iter().chain(&finding.related) {
            let source = report
                .sources()
                .iter()
                .find(|s| s.id == origin.source)
                .unwrap();
            assert_eq!(origin.span, None);
            assert!(source.bytes.ends_with(b"\r\n"));
            if origin.source.first_line == 2 {
                assert_eq!(source.bytes, format!("{}\r\n", remove("true")).as_bytes());
            } else {
                assert!(
                    std::str::from_utf8(&source.bytes)
                        .unwrap()
                        .contains("Append")
                );
            }
        }
        assert!(
            !report
                .findings()
                .iter()
                .any(|f| f.rule.starts_with("metadata."))
        );
    }
    assert_eq!(cli.status.code(), Some(1));
    assert!(cli.stderr.is_empty());
    let report: serde_json::Value = serde_json::from_slice(&cli.stdout).unwrap();
    assert!(
        report["findings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f["rule"] == "content.operation.write" && f["kind"] == "violation")
    );
    let default =
        lint::inspect_commits(&[RawCommit::new(0, input)], 0, &Config::default()).unwrap();
    assert!(
        !default
            .coverage()
            .iter()
            .any(|e| e.rule.starts_with("content.operation"))
    );
}

#[rstest]
#[case("null", true)]
#[case("true", false)]
fn unknown_file_flags_do_not_prove_a_closed_rearrangement(
    #[case] flag: &str,
    #[case] blocked: bool,
) {
    let report = inspect(format!(
        "{}\n{}\n{}\n",
        add("false"),
        remove(flag),
        cdc("false")
    ));
    let findings = kinds(&report, "content.cdc.rearrangement");
    assert!(!findings.contains(&DiagnosticKind::Violation));
    assert_eq!(
        findings.contains(&DiagnosticKind::Blocked),
        blocked,
        "{}",
        report.to_text()
    );
}

#[test]
fn disabled_cdf_is_still_a_contradiction_when_protocol_is_unavailable() {
    let report = inspect(format!("{}\n{}\n", metadata("false"), cdc("false")));
    let findings = kinds(&report, "content.cdc.feature");
    assert!(
        findings.contains(&DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(findings.contains(&DiagnosticKind::Blocked));
}

#[test]
fn missing_selected_intent_never_inherits_an_earlier_optimize() {
    let report = lint::inspect_commits(
        &[
            RawCommit::new(0, r#"{"commitInfo":{"operation":"OPTIMIZE"}}"#),
            RawCommit::new(1, add("true")),
        ],
        1,
        &config(),
    )
    .unwrap();
    for rule in [
        "content.operation.optimize",
        "content.operation.write",
        "content.operation.actions",
    ] {
        assert!(kinds(&report, rule).is_empty(), "{}", report.to_text());
    }
}

#[test]
fn replace_checks_active_membership_instead_of_every_historical_add() {
    // GIVEN: the file has already left the table before the replacement commit.
    let old = add("true");
    let removed = old.replace("\"add\"", "\"remove\"");
    let report = lint::inspect_commits(
        &[
            RawCommit::new(0, old),
            RawCommit::new(1, removed),
            RawCommit::new(2, r#"{"commitInfo":{"operation":"REPLACE TABLE"}}"#),
        ],
        2,
        &config(),
    )
    .unwrap();
    // THEN: no redundant remove is required for the historical-only file.
    assert!(
        kinds(&report, "content.operation.replace").is_empty(),
        "{}",
        report.to_text()
    );
}

#[test]
fn known_unremoved_replace_member_survives_partial_preceding_enumeration() {
    // GIVEN: a gap prevents proving the whole population, but a later original add is known live.
    let report = lint::inspect_commits(
        &[
            RawCommit::new(0, ""),
            RawCommit::new(2, add("true")),
            RawCommit::new(3, r#"{"commitInfo":{"operation":"REPLACE TABLE"}}"#),
        ],
        3,
        &config(),
    )
    .unwrap();
    // THEN: its definite omission and the unclosed population remain independent.
    let findings = kinds(&report, "content.operation.replace");
    assert!(
        findings.contains(&DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(findings.contains(&DiagnosticKind::Blocked));
    let finding = report
        .findings()
        .iter()
        .find(|f| f.rule == "content.operation.replace" && f.kind == DiagnosticKind::Violation)
        .unwrap();
    assert_eq!(finding.target, 3);
    assert_eq!(finding.primary.as_ref().unwrap().source.version, 2);
}

#[rstest]
#[case(false, true)]
#[case(true, false)]
fn replacement_removals_match_the_whole_dv_identity(
    #[case] same_dv: bool,
    #[case] violation: bool,
) {
    // GIVEN: changing only the DV offset leaves the preceding live identity unremoved.
    let mut old: serde_json::Value = serde_json::from_str(&add("true")).unwrap();
    old["add"]["deletionVector"] = serde_json::json!({"storageType":"u","pathOrInlineDv":"test",
        "offset":0,"sizeInBytes":10,"cardinality":1});
    let mut removed = old["add"].clone();
    if !same_dv {
        removed["deletionVector"]["offset"] = 1.into();
    }
    let target = format!(
        "{{\"commitInfo\":{{\"operation\":\"REPLACE TABLE\"}}}}\n{}\n",
        serde_json::json!({"remove":removed})
    );
    // WHEN: the replacement removes either the exact identity or the different DV offset.
    let report = lint::inspect_commits(
        &[
            RawCommit::new(0, old.to_string()),
            RawCommit::new(1, target),
        ],
        1,
        &config(),
    )
    .unwrap();
    // THEN: only the exact path and DV identity satisfies the required removal.
    assert_eq!(
        kinds(&report, "content.operation.replace").contains(&DiagnosticKind::Violation),
        violation,
        "{}",
        report.to_text()
    );
}

#[test]
fn delete_rewrites_do_not_certify_implicit_whole_file_cdf() {
    let input = format!(
        "{{\"protocol\":{{\"minReaderVersion\":1,\"minWriterVersion\":4}}}}\n{}\n\
         {{\"commitInfo\":{{\"operation\":\"DELETE\"}}}}\n{}\n{}\n",
        metadata("true"),
        add("true"),
        remove("true")
    );
    let report = inspect(input);
    assert!(
        kinds(&report, "content.cdc.required").contains(&DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
    assert!(!kinds(&report, "content.cdc.required").contains(&DiagnosticKind::Violation));
}

#[rstest]
#[case(false, true)]
#[case(true, true)]
#[case(true, false)]
fn content_cursor_keeps_absent_artifact_checks_inapplicable(
    #[case] metadata: bool,
    #[case] content: bool,
) {
    // GIVEN: original commits contain no hint or CRC, and a replacement omits a live file.
    let old = add("true");
    let target = r#"{"commitInfo":{"operation":"REPLACE TABLE"}}"#;
    let directory = tempfile::tempdir().unwrap();
    let log = directory.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), &old).unwrap();
    fs::write(log.join("00000000000000000001.json"), target).unwrap();
    let config = Config {
        metadata,
        content,
        warnings_as_errors: false,
    };
    // WHEN: public raw and directory inspection advance the selected content cursor.
    let raw = lint::inspect_commits(
        &[RawCommit::new(0, old), RawCommit::new(1, target)],
        1,
        &config,
    )
    .unwrap();
    let local = lint::inspect_local(directory.path().to_str().unwrap(), 1, &config).unwrap();
    // THEN: absent artifact obligations stay inapplicable while BEFORE checks still run.
    for report in [&raw, &local] {
        for rule in [
            "checkpoint.hint.reference",
            "crc.state",
            "crc.histogram",
            "crc.collections",
        ] {
            let entries: Vec<_> = report
                .coverage()
                .iter()
                .filter(|e| e.rule == rule)
                .collect();
            assert_eq!(entries.len(), 1, "{rule}: {}", report.to_text());
            assert_eq!(entries[0].disposition, Disposition::Inapplicable, "{rule}");
        }
        assert_eq!(
            kinds(report, "content.operation.replace").contains(&DiagnosticKind::Violation),
            content,
            "{}",
            report.to_text()
        );
    }
}

#[rstest]
#[case("false", false)]
#[case(r#""bad""#, true)]
#[case("null", true)]
#[case("1", true)]
#[case("[]", true)]
fn unusable_cdc_flag_preserves_independent_presence_witnesses(
    #[case] flag: &str,
    #[case] blocked: bool,
) {
    // GIVEN: CDF is unsupported and disabled, OPTIMIZE is claimed, and CDC is an object.
    let payload = cdc(flag);
    let prefix = format!(
        "{{\"protocol\":{{\"minReaderVersion\":1,\"minWriterVersion\":1}}}}\r\n{}\r\n\
         {{\"commitInfo\":{{\"operation\":\"OPTIMIZE\"}}}}\r\n",
        metadata("false")
    );
    let input = format!("{prefix}{payload}\r\n");
    let directory = tempfile::tempdir().unwrap();
    let log = directory.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), &input).unwrap();
    // WHEN: raw and local inspection read the original malformed or valid Boolean.
    let raw = inspect(&input);
    let local = lint::inspect_local(directory.path().to_str().unwrap(), 0, &config()).unwrap();
    // THEN: object-presence contradictions retain exact witnesses independently of the flag.
    for report in [&raw, &local] {
        for (rule, count) in [
            ("content.cdc.feature", 2),
            ("content.operation.optimize", 1),
        ] {
            let findings: Vec<_> = report
                .findings()
                .iter()
                .filter(|f| f.rule == rule && f.kind == DiagnosticKind::Violation)
                .collect();
            assert_eq!(findings.len(), count, "{rule}: {}", report.to_text());
            for finding in findings {
                let primary = finding.primary.as_ref().unwrap();
                assert_eq!(primary.source.version, 0);
                assert_eq!(primary.source.first_line, 4);
                assert_eq!(primary.source.byte_offset, prefix.len());
                assert_eq!(primary.path, vec![lint::PathSegment::Key("cdc".into())]);
                let source = report
                    .sources()
                    .iter()
                    .find(|s| s.id == primary.source)
                    .unwrap();
                assert_eq!(source.bytes, format!("{payload}\r\n").as_bytes());
                assert!(finding.related.iter().any(|origin| {
                    origin.source.first_line
                        == if rule == "content.cdc.feature" {
                            if finding.expected == "CDF protocol support" {
                                1
                            } else {
                                2
                            }
                        } else {
                            3
                        }
                }));
            }
        }
        assert_eq!(
            kinds(report, "content.cdc.data-change").contains(&DiagnosticKind::Blocked),
            blocked
        );
        assert_eq!(
            kinds(report, "LOG.STRUCTURE").contains(&DiagnosticKind::Violation),
            blocked
        );
    }
}

#[rstest]
#[case("null")]
#[case(concat!(r#"{"path":"c","dataChange":"bad"},"cdc":"#,
    r#"{"path":"c","dataChange":"bad"}"#))]
fn unqualified_cdc_presence_does_not_prove_independent_contradictions(#[case] payload: &str) {
    // GIVEN: a null or repeated outer CDC does not establish a qualified object occurrence.
    let input = format!(
        "{{\"protocol\":{{\"minReaderVersion\":1,\"minWriterVersion\":1}}}}\n{}\n\
         {{\"commitInfo\":{{\"operation\":\"OPTIMIZE\"}}}}\n{{\"cdc\":{payload}}}\n",
        metadata("false")
    );
    // WHEN: the malformed action is inspected through the public source-backed API.
    let report = inspect(input);
    // THEN: neither governing contradictions nor the command prohibition invent presence.
    for rule in ["content.cdc.feature", "content.operation.optimize"] {
        assert!(!kinds(&report, rule).contains(&DiagnosticKind::Violation));
        assert!(kinds(&report, rule).contains(&DiagnosticKind::Blocked));
    }
}

#[test]
fn alternative_sources_do_not_join_cdc_presence_to_another_sources_governing_state() {
    // GIVEN: the intent and governing state belong to a different source alternative than CDC.
    let context = format!(
        "{{\"protocol\":{{\"minReaderVersion\":1,\"minWriterVersion\":1}}}}\n{}\n\
         {{\"commitInfo\":{{\"operation\":\"OPTIMIZE\"}}}}\n",
        metadata("false")
    );
    // WHEN: inspection retains both alternatives, without choosing a single commit cohort.
    let report = lint::inspect_commits(
        &[
            RawCommit::new(0, context),
            RawCommit::new(0, cdc(r#""bad""#)),
        ],
        0,
        &config(),
    )
    .unwrap();
    // THEN: CDC presence cannot create a contradiction using another alternative's claims.
    for rule in ["content.cdc.feature", "content.operation.optimize"] {
        assert!(!kinds(&report, rule).contains(&DiagnosticKind::Violation));
        assert!(kinds(&report, rule).contains(&DiagnosticKind::Blocked));
    }
}
