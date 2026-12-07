use std::fs;
use std::io::Cursor;
use std::process::Command;
use std::sync::Arc;

use delta_integrity::lint::{self, Config, DiagnosticKind, RawCommit};
use delta_kernel::actions::get_all_actions_schema;
use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use rstest::rstest;
use serde_json::{Value, json};

fn config() -> Config {
    Config {
        metadata: false,
        content: true,
        warnings_as_errors: false,
    }
}

fn tracked(path: &str, base: i64, records: i64, version: i64) -> Value {
    json!({"add":{"path":path,"partitionValues":{},"size":10,"modificationTime":1,
        "dataChange":true,"baseRowId":base,"defaultRowCommitVersion":version,
        "stats":json!({"numRecords":records}).to_string()}})
}

fn bootstrap(actions: Vec<Value>, properties: Value) -> String {
    let mut rows = vec![
        json!({"protocol":{"minReaderVersion":1,"minWriterVersion":7,
        "writerFeatures":["rowTracking","domainMetadata"]}}),
        json!({"metaData":{"id":"table","format":{"provider":"parquet","options":{}},
        "schemaString":r#"{"type":"struct","fields":[]}"#,"partitionColumns":[],
        "configuration":properties}}),
    ];
    rows.extend(actions);
    rows.iter()
        .map(Value::to_string)
        .collect::<Vec<_>>()
        .join("\n")
}

fn has(report: &lint::Report, rule: &str, kind: DiagnosticKind) -> bool {
    report
        .findings()
        .iter()
        .any(|f| f.rule == rule && f.kind == kind)
}

#[rstest]
#[case(1, true)]
#[case(2, false)]
fn known_row_id_overlap_survives_an_unavailable_sibling(
    #[case] second_base: i64,
    #[case] invalid: bool,
) {
    // GIVEN: two known physical ranges and an unrelated file with no record count.
    let mut unknown = tracked("unknown", 40, 2, 0);
    unknown["add"].as_object_mut().unwrap().remove("stats");
    let input = bootstrap(
        vec![
            tracked("a", 0, 2, 0),
            tracked("b", second_base, 2, 0),
            unknown,
        ],
        json!({}),
    );
    // WHEN: the selected active population is checked.
    let report = lint::inspect_commits(&[RawCommit::new(0, input)], 0, &config()).unwrap();
    // THEN: known contradictions survive the independent range gap.
    assert_eq!(
        has(
            &report,
            "content.row-tracking.overlap",
            DiagnosticKind::Violation
        ),
        invalid,
        "{}",
        report.to_text()
    );
    assert!(
        has(
            &report,
            "content.row-tracking.overlap",
            DiagnosticKind::Blocked
        ),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case(-1, true)]
#[case(0, true)]
#[case(1, false)]
#[case(5, false)]
fn high_water_covers_the_whole_physical_range(#[case] mark: i64, #[case] invalid: bool) {
    let domain = json!({"domainMetadata":{"domain":"delta.rowTracking", "removed":false,
        "configuration":json!({"rowIdHighWaterMark":mark}).to_string()}});
    let report = lint::inspect_commits(
        &[RawCommit::new(
            0,
            bootstrap(vec![tracked("a", 0, 2, 0), domain], json!({})),
        )],
        0,
        &config(),
    )
    .unwrap();
    assert_eq!(
        has(
            &report,
            "content.row-tracking.high-water",
            DiagnosticKind::Violation
        ),
        invalid,
        "{}",
        report.to_text()
    );
    assert!(
        !has(
            &report,
            "content.row-tracking.high-water",
            DiagnosticKind::Blocked
        ),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case(false)]
#[case(true)]
fn later_remove_does_not_resurrect_a_pre_duplicate_row_default(#[case] duplicate: bool) {
    // GIVEN: a path has defaults, then an intervening update destroys its unique latest add.
    let zero = bootstrap(vec![tracked("a", 0, 2, 0)], json!({}));
    let one = if duplicate {
        format!("{}\n{}", tracked("a", 2, 2, 0), tracked("a", 4, 2, 0))
    } else {
        let mut unknown = tracked("other", 4, 2, 0);
        unknown["add"]["path"] = Value::Null;
        unknown.to_string()
    };
    let removal = json!({"remove":{"path":"a","dataChange":true,
        "baseRowId":8,"defaultRowCommitVersion":0}})
    .to_string();
    // WHEN: a later commit removes the path with another base value.
    let report = lint::inspect_commits(
        &[
            RawCommit::new(0, zero),
            RawCommit::new(1, one),
            RawCommit::new(2, removal),
        ],
        2,
        &config(),
    )
    .unwrap();
    // THEN: the barrier remains; the stale first add cannot establish a contradiction.
    assert!(
        has(
            &report,
            "content.row-tracking.preservation",
            DiagnosticKind::Blocked
        ),
        "{}",
        report.to_text()
    );
    assert!(
        !has(
            &report,
            "content.row-tracking.preservation",
            DiagnosticKind::Violation
        ),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case(false, false)]
#[case(true, false)]
#[case(false, true)]
#[case(true, true)]
fn row_defaults_follow_the_latest_add_even_after_removal(
    #[case] removed: bool,
    #[case] corrupt: bool,
) {
    // GIVEN: the last add established defaults at version zero, possibly followed by removal.
    let initial = bootstrap(vec![tracked("a", 0, 2, 0)], json!({}));
    let tombstone = json!({"remove":{"path":"a","dataChange":true,
        "baseRowId":0,"defaultRowCommitVersion":0}})
    .to_string();
    let last = json!({"remove":{"path":"a","dataChange":true,
        "baseRowId":if corrupt {4} else {0},"defaultRowCommitVersion":0}})
    .to_string();
    let mut commits = vec![RawCommit::new(0, initial)];
    if removed {
        commits.push(RawCommit::new(1, tombstone));
    }
    let version = if removed { 2 } else { 1 };
    commits.push(RawCommit::new(version, last));
    // WHEN: checking the selected remove independently of current live membership.
    let report = lint::inspect_commits(&commits, version, &config()).unwrap();
    // THEN: preservation uses the latest add, including when it is no longer active.
    assert_eq!(
        has(
            &report,
            "content.row-tracking.preservation",
            DiagnosticKind::Violation
        ),
        corrupt,
        "{}",
        report.to_text()
    );
    assert!(
        !has(
            &report,
            "content.row-tracking.preservation",
            DiagnosticKind::Blocked
        ),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case(1, false)]
#[case(0, true)]
fn fresh_default_commit_version_is_the_containing_version(
    #[case] value: i64,
    #[case] invalid: bool,
) {
    let report = lint::inspect_commits(
        &[
            RawCommit::new(0, bootstrap(vec![], json!({}))),
            RawCommit::new(1, tracked("new", 20, 2, value).to_string()),
        ],
        1,
        &config(),
    )
    .unwrap();
    assert_eq!(
        has(
            &report,
            "content.row-tracking.fresh",
            DiagnosticKind::Violation
        ),
        invalid,
        "{}",
        report.to_text()
    );
    assert!(
        !has(
            &report,
            "content.row-tracking.fresh",
            DiagnosticKind::Blocked
        ),
        "{}",
        report.to_text()
    );
}

#[test]
fn suspended_new_assignments_are_warning_advice() {
    let report = lint::inspect_commits(
        &[RawCommit::new(
            0,
            bootstrap(
                vec![tracked("a", 0, 2, 0)],
                json!({"delta.rowTrackingSuspended":"true"}),
            ),
        )],
        0,
        &config(),
    )
    .unwrap();
    let finding = report
        .findings()
        .iter()
        .find(|f| f.rule == "content.row-tracking.suspended" && f.kind == DiagnosticKind::Advice)
        .unwrap_or_else(|| panic!("{}", report.to_text()));
    assert_eq!(finding.severity, lint::Severity::Warning);
    assert_eq!(finding.basis, lint::Basis::Recommendation);
}

#[rstest]
#[case(-1, 2, 0, true)]
#[case(0, 2, -1, true)]
#[case(0, 2, 1, true)]
#[case(i64::MAX - 1, 3, 0, true)]
#[case(i64::MAX, 1, 0, false)]
#[case(0, 0, 0, false)]
fn row_default_scalar_and_checked_range_contracts(
    #[case] base: i64,
    #[case] records: i64,
    #[case] version: i64,
    #[case] invalid: bool,
) {
    let report = lint::inspect_commits(
        &[RawCommit::new(
            0,
            bootstrap(vec![tracked("a", base, records, version)], json!({})),
        )],
        0,
        &config(),
    )
    .unwrap();
    assert_eq!(
        has(
            &report,
            "content.row-tracking.ranges",
            DiagnosticKind::Violation
        ),
        invalid,
        "{}",
        report.to_text()
    );
    assert!(
        !has(
            &report,
            "content.row-tracking.ranges",
            DiagnosticKind::Blocked
        ),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case(json!({}), true)]
#[case(json!({"delta.rowTrackingSuspended":"true"}), false)]
fn required_defaults_respect_suspension(#[case] properties: Value, #[case] required: bool) {
    let mut file = tracked("a", 0, 2, 0);
    file["add"].as_object_mut().unwrap().remove("baseRowId");
    let report = lint::inspect_commits(
        &[RawCommit::new(0, bootstrap(vec![file], properties))],
        0,
        &config(),
    )
    .unwrap();
    assert_eq!(
        has(
            &report,
            "content.row-tracking.required",
            DiagnosticKind::Violation
        ),
        required,
        "{}",
        report.to_text()
    );
    assert!(
        !has(
            &report,
            "content.row-tracking.required",
            DiagnosticKind::Blocked
        ),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case(2, true)]
#[case(11, false)]
fn fresh_bases_below_a_prior_mark_need_reservation_proof(#[case] base: i64, #[case] gap: bool) {
    // GIVEN: an earlier commit reserves IDs, without recording reservation ownership.
    let mark = |value| {
        json!({"domainMetadata":{"domain":"delta.rowTracking","removed":false,
        "configuration":json!({"rowIdHighWaterMark":value}).to_string()}})
    };
    let initial = bootstrap(vec![mark(10)], json!({}));
    let selected = format!("{}\n{}", tracked("fresh", base, 1, 1), mark(11));
    // WHEN: the fresh range is committed below or above that earlier high-water mark.
    let report = lint::inspect_commits(
        &[RawCommit::new(0, initial), RawCommit::new(1, selected)],
        1,
        &config(),
    )
    .unwrap();
    // THEN: unproved reservations remain a gap, never an invented reuse violation.
    assert_eq!(
        has(
            &report,
            "content.row-tracking.reservation",
            DiagnosticKind::Blocked
        ),
        gap,
        "{}",
        report.to_text()
    );
    assert!(
        !has(
            &report,
            "content.row-tracking.reservation",
            DiagnosticKind::Violation
        ),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case(false, false)]
#[case(true, false)]
#[case(false, true)]
#[case(true, true)]
fn latest_path_barriers_cover_distinct_dvs_and_recover_only_from_a_new_add(
    #[case] unknown_path: bool,
    #[case] recovered: bool,
) {
    // GIVEN: the latest event is unknown or has duplicate paths with different DVs.
    let initial = bootstrap(vec![tracked("a", 0, 2, 0)], json!({}));
    let mut left = tracked("a", 4, 2, 0);
    left["add"]["deletionVector"] = json!({"storageType":"p","pathOrInlineDv":"file:///dv-a",
        "offset":1,"sizeInBytes":8,"cardinality":1});
    let mut right = left.clone();
    right["add"]["deletionVector"]["pathOrInlineDv"] = "file:///dv-b".into();
    right["add"]["baseRowId"] = 8.into();
    let tainted = if unknown_path {
        right["add"]["path"] = Value::Null;
        right.to_string()
    } else {
        format!("{left}\n{right}")
    };
    let mut commits = vec![RawCommit::new(0, initial), RawCommit::new(1, tainted)];
    if recovered {
        commits.push(RawCommit::new(2, tracked("a", 12, 2, 0).to_string()));
    }
    let target = if recovered { 3 } else { 2 };
    let removal = json!({"remove":{"path":"a","dataChange":true,
        "baseRowId":16,"defaultRowCommitVersion":0}})
    .to_string();
    commits.push(RawCommit::new(target, removal));
    // WHEN: a later remove supplies a conflicting base, possibly after a new singleton add.
    let report = lint::inspect_commits(&commits, target, &config()).unwrap();
    // THEN: only that new qualified add can restore positive predecessor evidence.
    assert_eq!(
        has(
            &report,
            "content.row-tracking.preservation",
            DiagnosticKind::Violation
        ),
        recovered,
        "{}",
        report.to_text()
    );
    assert_eq!(
        has(
            &report,
            "content.row-tracking.preservation",
            DiagnosticKind::Blocked
        ),
        !recovered,
        "{}",
        report.to_text()
    );
    if !unknown_path && !recovered {
        let finding = report
            .findings()
            .iter()
            .find(|f| {
                f.rule == "content.row-tracking.preservation" && f.kind == DiagnosticKind::Blocked
            })
            .unwrap();
        assert!(
            finding
                .related
                .iter()
                .any(|location| location.source.version == 1 && location.source.first_line == 1)
        );
        assert!(
            finding
                .related
                .iter()
                .any(|location| location.source.version == 1 && location.source.first_line == 2)
        );
    }
}

#[rstest]
#[case(false)]
#[case(true)]
fn legal_add_remove_pairs_preserve_lifespan_and_latest_defaults(#[case] corrupt: bool) {
    // GIVEN: the path is removed and added in one commit, then removed again.
    let initial = bootstrap(vec![tracked("a", 0, 2, 0)], json!({}));
    let removal = json!({"remove":{"path":"a","dataChange":true,
        "baseRowId":0,"defaultRowCommitVersion":0}});
    let pair = format!("{}\n{removal}", tracked("a", 0, 2, 0));
    let mut selected = removal;
    selected["remove"]["baseRowId"] = if corrupt { 4 } else { 0 }.into();
    // WHEN: checking preservation after the same-commit cancellation and retention.
    let report = lint::inspect_commits(
        &[
            RawCommit::new(0, initial),
            RawCommit::new(1, pair),
            RawCommit::new(2, selected.to_string()),
        ],
        2,
        &config(),
    )
    .unwrap();
    // THEN: the legal pair did not erase the latest add or invent a fresh allocation.
    assert_eq!(
        has(
            &report,
            "content.row-tracking.preservation",
            DiagnosticKind::Violation
        ),
        corrupt,
        "{}",
        report.to_text()
    );
    assert!(
        !has(
            &report,
            "content.row-tracking.preservation",
            DiagnosticKind::Blocked
        ),
        "{}",
        report.to_text()
    );
    assert!(
        !has(&report, "content.file.identity", DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case(4, true)]
#[case(5, false)]
#[case(6, false)]
fn high_water_never_decreases_without_relying_on_an_add(#[case] value: i64, #[case] invalid: bool) {
    let mark = |n| {
        json!({"domainMetadata":{"domain":"delta.rowTracking","removed":false,
        "configuration":json!({"rowIdHighWaterMark":n}).to_string()}})
    };
    let report = lint::inspect_commits(
        &[
            RawCommit::new(0, bootstrap(vec![mark(5)], json!({}))),
            RawCommit::new(1, mark(value).to_string()),
        ],
        1,
        &config(),
    )
    .unwrap();
    assert_eq!(
        has(
            &report,
            "content.row-tracking.high-water",
            DiagnosticKind::Violation
        ),
        invalid,
        "{}",
        report.to_text()
    );
    assert!(
        !has(
            &report,
            "content.row-tracking.high-water",
            DiagnosticKind::Blocked
        ),
        "{}",
        report.to_text()
    );
}

#[test]
fn native_row_ranges_use_logical_locations_without_inventing_source_spans() {
    // GIVEN: the canonical Arrow reader carries a negative base and two overlapping valid ranges.
    let input = bootstrap(
        vec![
            tracked("bad", -1, 2, 0),
            tracked("a", 0, 2, 0),
            tracked("b", 1, 2, 0),
        ],
        json!({}),
    );
    let schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
    let batches = ReaderBuilder::new(Arc::new(schema))
        .build(Cursor::new(input))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    // WHEN: native actions run through the same named predicates.
    let report = lint::inspect_arrow(&batches, 0, &config());
    // THEN: independent scalar and overlap contradictions remain typed logical observations.
    for rule in [
        "content.row-tracking.ranges",
        "content.row-tracking.overlap",
    ] {
        let finding = report
            .findings()
            .iter()
            .find(|f| f.rule == rule && f.kind == DiagnosticKind::Violation)
            .unwrap_or_else(|| panic!("{}", report.to_text()));
        assert!(finding.primary.as_ref().unwrap().span.is_none());
        assert!(
            finding
                .primary
                .as_ref()
                .unwrap()
                .source
                .source
                .contains("native-arrow")
        );
    }
}

#[test]
fn cli_preservation_keeps_original_versions_and_bytes() {
    // GIVEN: a local history changes the last add's base in a selected remove.
    let table = tempfile::tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    let initial = bootstrap(vec![tracked("a", 0, 2, 0)], json!({}));
    let removal = json!({"remove":{"path":"a","dataChange":true,
        "baseRowId":4,"defaultRowCommitVersion":0}})
    .to_string();
    fs::write(log.join("00000000000000000000.json"), initial).unwrap();
    fs::write(log.join("00000000000000000001.json"), removal.as_bytes()).unwrap();
    // WHEN: the actual CLI inspects only the selected commit with prerequisite history.
    let output = Command::new(env!("CARGO_BIN_EXE_delta-integrity"))
        .arg(table.path())
        .args([
            "--content",
            "--no-metadata",
            "--version",
            "1",
            "--format",
            "json",
        ])
        .output()
        .unwrap();
    // THEN: the target remains version one, with the version-zero default as a related witness.
    assert_eq!(output.status.code(), Some(1));
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    let finding = report["findings"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["rule"] == "content.row-tracking.preservation" && f["kind"] == "violation")
        .unwrap();
    assert_eq!(finding["target"], 1);
    assert_eq!(finding["primary"]["source"]["version"], 1);
    assert!(
        finding["related"]
            .as_array()
            .unwrap()
            .iter()
            .any(|o| o["source"]["version"] == 0)
    );
    assert!(
        report["sources"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s["id"] == finding["primary"]["source"]
                && s["bytes"] == serde_json::to_value(removal.as_bytes()).unwrap())
    );
}

#[test]
fn warning_promotion_preserves_suspension_advice_kind_and_basis() {
    let mut promoted = config();
    promoted.warnings_as_errors = true;
    let report = lint::inspect_commits(
        &[RawCommit::new(
            0,
            bootstrap(
                vec![tracked("a", 0, 2, 0)],
                json!({"delta.rowTrackingSuspended":"true"}),
            ),
        )],
        0,
        &promoted,
    )
    .unwrap();
    let finding = report
        .findings()
        .iter()
        .find(|f| f.rule == "content.row-tracking.suspended" && f.kind == DiagnosticKind::Advice)
        .unwrap();
    assert_eq!(finding.severity, lint::Severity::Error);
    assert_eq!(finding.basis, lint::Basis::Recommendation);
    assert!(!has(
        &report,
        "content.row-tracking.suspended",
        DiagnosticKind::Violation
    ));
}

#[rstest]
#[case::future_writer(
    r#"{"minReaderVersion":1,"minWriterVersion":8,"writerFeatures":["rowTracking"]}"#,
    "minWriterVersion",
    true,
    false
)]
#[case::malformed_features(
    r#"{"minReaderVersion":1,"minWriterVersion":7,"writerFeatures":[false]}"#,
    "protocol",
    true,
    false
)]
#[case::ambiguous_features(
    r#"{"minReaderVersion":1,"minWriterVersion":7,"writerFeatures":["rowTracking","rowTracking"]}"#,
    "writerFeatures",
    true,
    false
)]
#[case::known_false(
    r#"{"minReaderVersion":1,"minWriterVersion":7,"writerFeatures":[]}"#,
    "writerFeatures",
    false,
    false
)]
#[case::known_true(
    concat!(
        r#"{"minReaderVersion":1,"minWriterVersion":7,"#,
        r#""writerFeatures":["rowTracking","domainMetadata"]}"#,
    ),
    "writerFeatures",
    false,
    true
)]
fn suspension_advice_requires_qualified_support(
    #[case] protocol: &str,
    #[case] governing_field: &str,
    #[case] gap: bool,
    #[case] advice: bool,
) {
    // GIVEN: defaults are assigned under a known suspension flag and varied support evidence.
    let template = bootstrap(
        vec![tracked("a", 0, 2, 0)],
        json!({"delta.rowTrackingSuspended":"true"}),
    );
    let (_, rest) = template.split_once('\n').unwrap();
    let first = format!("{{\"protocol\":{protocol}}}");
    let input = format!("{first}\n{rest}");
    // WHEN: the public pipeline checks this original protocol with its assigned defaults.
    let report = lint::inspect_commits(&[RawCommit::new(0, input)], 0, &config()).unwrap();
    let rule = "content.row-tracking.suspended";
    // THEN: only qualified false support is inapplicable; unknown support retains its witnesses.
    assert_eq!(
        has(&report, rule, DiagnosticKind::Blocked),
        gap,
        "{}",
        report.to_text()
    );
    assert_eq!(
        has(&report, rule, DiagnosticKind::Advice),
        advice,
        "{}",
        report.to_text()
    );
    assert!(!has(&report, rule, DiagnosticKind::Violation));
    if gap {
        let finding = report
            .findings()
            .iter()
            .find(|f| f.rule == rule && f.kind == DiagnosticKind::Blocked)
            .unwrap();
        assert_eq!(finding.severity, lint::Severity::Warning);
        assert_eq!(finding.basis, lint::Basis::Recommendation);
        let origins: Vec<_> = finding.primary.iter().chain(&finding.related).collect();
        let origin = origins
            .iter()
            .find(|o| {
                o.path
                    .contains(&lint::PathSegment::Key(governing_field.into()))
            })
            .unwrap();
        assert_eq!(origin.source.version, 0);
        let source = report
            .sources()
            .iter()
            .find(|s| s.id == origin.source)
            .unwrap();
        assert_eq!(source.bytes, format!("{first}\n").as_bytes());
    } else if !advice {
        assert!(
            report
                .coverage()
                .iter()
                .filter(|c| c.rule == rule)
                .all(|c| c.disposition == lint::Disposition::Inapplicable && c.enumeration_closed)
        );
    } else {
        let finding = report
            .findings()
            .iter()
            .find(|f| f.rule == rule && f.kind == DiagnosticKind::Advice)
            .unwrap();
        assert_eq!(finding.severity, lint::Severity::Warning);
        assert_eq!(finding.basis, lint::Basis::Recommendation);
    }
}

#[rstest]
#[case::same_commit(false)]
#[case::historical_add_and_mark(true)]
fn interval_diagnostics_retain_original_count_operands(
    #[case] historical: bool,
    #[values("content.row-tracking.overlap", "content.row-tracking.high-water")] rule: &str,
) {
    // GIVEN: [0,1] and [1,2] overlap, and mark zero fails to cover the second range.
    let domain = json!({"domainMetadata":{"domain":"delta.rowTracking","removed":false,
        "configuration":json!({"rowIdHighWaterMark":0}).to_string()}});
    let domain_bytes = domain.to_string().into_bytes();
    let first = tracked("a", 0, 2, 0);
    let selected_version = u64::from(historical);
    let second = tracked("b", 1, 2, selected_version as i64);
    let commits = if historical {
        vec![
            RawCommit::new(0, bootstrap(vec![first.clone(), domain], json!({}))),
            RawCommit::new(1, second.to_string()),
        ]
    } else {
        vec![RawCommit::new(
            0,
            bootstrap(vec![first.clone(), second.clone(), domain], json!({})),
        )]
    };
    // WHEN: the shared active population and high-water checks derive physical intervals.
    let report = lint::inspect_commits(&commits, selected_version, &config()).unwrap();
    // THEN: diagnostics retain every base/count operand and the original governing mark.
    let finding = report
        .findings()
        .iter()
        .find(|f| {
            f.rule == rule
                && f.kind == DiagnosticKind::Violation
                && (rule == "content.row-tracking.overlap"
                    || f.related.iter().any(|o| {
                        o.source.version == selected_version
                            && o.source.first_line == if historical { 1 } else { 4 }
                    }))
        })
        .unwrap();
    assert_eq!(finding.target, selected_version);
    let origins: Vec<_> = finding.primary.iter().chain(&finding.related).collect();
    let add_witnesses = if rule == "content.row-tracking.overlap" {
        vec![(0, &first), (selected_version, &second)]
    } else {
        vec![(selected_version, &second)]
    };
    for (version, action) in add_witnesses {
        for path in [
            vec![
                lint::PathSegment::Key("add".into()),
                lint::PathSegment::Key("baseRowId".into()),
            ],
            vec![
                lint::PathSegment::Key("add".into()),
                lint::PathSegment::Key("stats".into()),
                lint::PathSegment::Embedded,
                lint::PathSegment::Key("numRecords".into()),
            ],
        ] {
            let origin = origins
                .iter()
                .find(|origin| {
                    if origin.source.version != version || origin.path != path {
                        return false;
                    }
                    let source = report
                        .sources()
                        .iter()
                        .find(|s| s.id == origin.source)
                        .unwrap();
                    let mut bytes = action.to_string().into_bytes();
                    if source.bytes.last() == Some(&b'\n') {
                        bytes.push(b'\n');
                    }
                    source.bytes == bytes
                })
                .unwrap_or_else(|| {
                    panic!("missing original operand {version}:{path:?}: {finding:?}")
                });
            assert!(origin.unique);
            if path.contains(&lint::PathSegment::Embedded) {
                assert!(origin.span.is_none());
            }
        }
    }
    if rule == "content.row-tracking.high-water" {
        let mark = origins
            .iter()
            .find(|origin| {
                origin.source.version == 0
                    && origin.path
                        == vec![
                            lint::PathSegment::Key("domainMetadata".into()),
                            lint::PathSegment::Key("configuration".into()),
                            lint::PathSegment::Embedded,
                            lint::PathSegment::Key("rowIdHighWaterMark".into()),
                        ]
            })
            .unwrap();
        let source = report
            .sources()
            .iter()
            .find(|s| s.id == mark.source)
            .unwrap();
        assert_eq!(source.bytes, domain_bytes);
        assert!(mark.span.is_none());
    }
}
