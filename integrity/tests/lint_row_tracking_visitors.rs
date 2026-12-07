use std::io::Cursor;
use std::sync::Arc;

use delta_integrity::lint::{self, Config, DiagnosticKind, RawCommit};
use delta_kernel::actions::get_all_actions_schema;
use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use rstest::rstest;
use serde_json::json;

#[rstest]
#[case::negative(-1, true)]
#[case::valid(0, false)]
fn ranges_use_independent_physical_defaults(#[case] base: i64, #[case] violation: bool) {
    // GIVEN: one complete Add has a known physical population and varied base.
    let add = json!({"add":{"path":"a","partitionValues":{},"size":1,
        "modificationTime":0,"dataChange":true,"baseRowId":base,
        "defaultRowCommitVersion":0,"stats":"{\"numRecords\":1}"}});
    // WHEN: the public original-commit pipeline inspects the assigned defaults.
    let report =
        lint::inspect_commits(&[RawCommit::new(0, add.to_string())], 0, &config()).unwrap();
    // THEN: the original base alone establishes its scalar contradiction.
    assert_eq!(
        has(&report, "ranges", DiagnosticKind::Violation),
        violation,
        "{}",
        report.to_text()
    );
}

fn config() -> Config {
    Config {
        metadata: false,
        content: true,
        ..Config::default()
    }
}

fn has(report: &lint::Report, suffix: &str, kind: DiagnosticKind) -> bool {
    report
        .findings()
        .iter()
        .any(|f| f.rule == format!("content.row-tracking.{suffix}") && f.kind == kind)
}

#[rstest]
#[case::missing_path("path", serde_json::Value::Null)]
#[case::bad_flag("dataChange", json!("bad"))]
#[case::bad_stats("stats", json!(false))]
fn negative_base_survives_unrelated_unavailable_fields(
    #[case] field: &str,
    #[case] value: serde_json::Value,
) {
    // GIVEN: an independent negative default remains readable beside a rejected sibling.
    let mut add = tracked("a", -1, 1, 0);
    add["add"][field] = value;
    // WHEN: the public pipeline qualifies the original fields independently.
    let report =
        lint::inspect_commits(&[RawCommit::new(0, add.to_string())], 0, &config()).unwrap();
    // THEN: complete canonical Add construction is unnecessary for the contradiction.
    assert!(
        has(&report, "ranges", DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
}

fn tracked(path: &str, base: i64, count: u64, version: i64) -> serde_json::Value {
    json!({"add":{"path":path,"partitionValues":{},"size":1,"modificationTime":0,
        "dataChange":true,"baseRowId":base,"defaultRowCommitVersion":version,
        "stats":json!({"numRecords":count}).to_string()}})
}

#[rstest]
#[case::negative_base(-1, 1, 0, true)]
#[case::negative_version(0, 1, -1, true)]
#[case::future_version(0, 1, 1, true)]
#[case::last_id(i64::MAX, 1, 0, false)]
#[case::overflow(i64::MAX, 2, 0, true)]
#[case::empty(i64::MAX, 0, 0, false)]
#[case::physical(0, 2, 0, false)]
fn checked_physical_ranges_collect_scalar_failures(
    #[case] base: i64,
    #[case] records: u64,
    #[case] version: i64,
    #[case] violation: bool,
    #[values(false, true)] native: bool,
) {
    // GIVEN: known defaults include boundary values for physical inclusive ranges.
    let input = tracked("a", base, records, version).to_string();
    // WHEN: the same observations arrive through raw JSON or native Arrow.
    let report = if native {
        native_report(&input)
    } else {
        inspect(&[(0, input)], 0)
    };
    // THEN: checked arithmetic and own-version constraints agree across both public seams.
    assert_eq!(
        has(&report, "ranges", DiagnosticKind::Violation),
        violation,
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::null(json!(null), false)]
#[case::string(json!("-1"), true)]
#[case::boolean(json!(false), true)]
#[case::fraction(json!(-1.5), true)]
fn unqualified_defaults_never_become_scalar_contradictions(
    #[case] value: serde_json::Value,
    #[case] blocked: bool,
) {
    // GIVEN: the original default is optional NULL or has an incompatible source kind.
    let mut add = tracked("a", 0, 1, 0);
    add["add"]["baseRowId"] = value;
    // WHEN: the public pipeline retains original source qualification.
    let report = inspect(&[(0, add.to_string())], 0);
    // THEN: invalid source values cannot be silently coerced into semantic violations.
    assert!(
        !has(&report, "ranges", DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert_eq!(
        has(&report, "ranges", DiagnosticKind::Blocked),
        blocked,
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::leaf(r#"{"add":{"path":"a","baseRowId":-1,"baseRowId":0}}"#)]
#[case::parent(r#"{"add":{"baseRowId":-1},"add":{"baseRowId":0}}"#)]
fn ambiguous_defaults_keep_all_original_bytes_without_selecting_a_value(#[case] input: &str) {
    // GIVEN: repeated original occurrences disagree on a default or its parent action.
    // WHEN: inspection runs over the original bytes.
    let report = inspect(&[(0, input.into())], 0);
    // THEN: ambiguity is a gap, not a chosen negative value.
    assert!(
        !has(&report, "ranges", DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(
        has(&report, "ranges", DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
    assert!(report.sources().iter().any(|s| s.bytes == input.as_bytes()));
}

#[rstest]
#[case::active(false)]
#[case::suspended(true)]
fn required_defaults_use_independent_activation(#[case] suspended: bool) {
    // GIVEN: the Add is partial but support and suspension are independently qualified.
    let input = bootstrap(vec![json!({"add":{"path":"a"}})], suspended);
    // WHEN: requiredness runs independently of complete Add/configuration construction.
    let report = inspect(&[(0, input)], 0);
    // THEN: only supported nonsuspended writers require both defaults.
    assert_eq!(
        has(&report, "required", DiagnosticKind::Violation),
        !suspended,
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::retained(0, false)]
#[case::changed(7, true)]
fn exact_external_identity_reuse_precedes_uri_uncertainty(
    #[case] base: i64,
    #[case] corrupt: bool,
) {
    // GIVEN: a matching external DV/path identity was originally added and subsequently removed.
    let mut add = tracked("file:///data/a", 0, 2, 0);
    add["add"]["deletionVector"] = json!({"storageType":"u","pathOrInlineDv":"external-id",
        "offset":0,"sizeInBytes":8,"cardinality":1});
    let remove = json!({"remove":{"path":"file:///data/a","dataChange":true,
        "deletionVector":add["add"]["deletionVector"],"baseRowId":0,"defaultRowCommitVersion":0}});
    let mut restored = add.clone();
    restored["add"]["baseRowId"] = json!(base);
    let inputs = [
        (0, bootstrap(vec![add], false)),
        (1, remove.to_string()),
        (2, restored.to_string()),
    ];
    // WHEN: the exact original logical identity reappears after removal.
    let report = inspect(&inputs, 2);
    // THEN: positive identity evidence proves preservation even without URI normalization.
    assert_eq!(
        has(&report, "preservation", DiagnosticKind::Violation),
        corrupt,
        "{}",
        report.to_text()
    );
    assert!(
        !has(&report, "preservation", DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
    assert!(
        !has(&report, "fresh", DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(
        !has(&report, "reservation", DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
    if corrupt {
        let f = report
            .findings()
            .iter()
            .find(|f| {
                f.rule == "content.row-tracking.preservation" && f.kind == DiagnosticKind::Violation
            })
            .unwrap();
        assert!(f.related.iter().any(|o| o.source.version == 0));
        assert_eq!(f.primary.as_ref().unwrap().source.version, 2);
    }
}

#[rstest]
#[case::alias("%61")]
#[case::gap("a")]
fn negative_lineage_requires_closed_supported_history(#[case] old_path: &str) {
    // GIVEN: an alias or missing original prevents proving a distinct new identity absent.
    let target = if old_path == "a" { 2 } else { 1 };
    let inputs = [
        (0, bootstrap(vec![tracked(old_path, 0, 1, 0)], false)),
        (target, tracked("new", 2, 1, 0).to_string()),
    ];
    // WHEN: freshness and reservation need negative predecessor evidence.
    let report = inspect(&inputs, target);
    // THEN: unknown lineage stays a gap and cannot invent a freshness contradiction.
    for rule in ["fresh", "reservation", "preservation"] {
        assert!(
            has(&report, rule, DiagnosticKind::Blocked),
            "{}",
            report.to_text()
        );
        assert!(
            !has(&report, rule, DiagnosticKind::Violation),
            "{}",
            report.to_text()
        );
    }
    if old_path != "a" {
        let f = report
            .findings()
            .iter()
            .find(|f| f.rule == "content.row-tracking.fresh" && f.kind == DiagnosticKind::Blocked)
            .unwrap();
        assert!(
            f.primary
                .iter()
                .chain(&f.related)
                .any(|o| o.source.version == 0)
        );
    }
}

#[rstest]
#[case::before(-1, true)]
#[case::at(1, true)]
#[case::above(2, false)]
fn prior_reservations_are_not_inferred(#[case] base: i64, #[case] gap: bool) {
    // GIVEN: a prior domain reserves IDs through one, without ownership metadata.
    let initial = bootstrap(vec![domain(1)], false);
    // WHEN: a new file has a fresh base around that boundary.
    let report = inspect(
        &[(0, initial), (1, tracked("new", base, 1, 1).to_string())],
        1,
    );
    // THEN: at/below-mark bases are gaps, never a blanket allocation violation.
    assert_eq!(
        has(&report, "reservation", DiagnosticKind::Blocked),
        gap,
        "{}",
        report.to_text()
    );
    assert!(!has(&report, "reservation", DiagnosticKind::Violation));
}

#[rstest]
#[case::decrease(3, true)]
#[case::same(4, false)]
#[case::increase(5, false)]
fn marks_use_historical_domains_without_requiring_current_adds(
    #[case] mark: i64,
    #[case] bad: bool,
) {
    // GIVEN: the previous live row-tracking domain had mark four.
    let inputs = [
        (0, bootstrap(vec![domain(4)], false)),
        (1, domain(mark).to_string()),
    ];
    // WHEN: an original updates only the domain.
    let report = inspect(&inputs, 1);
    // THEN: monotonicity remains independent of the Add population.
    assert_eq!(
        has(&report, "high-water", DiagnosticKind::Violation),
        bad,
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::bad_sibling(json!({"add":{"path":"unknown","baseRowId":null}}))]
#[case::bad_count(json!({"add":{"path":"unknown","baseRowId":50,"stats":"bad"}}))]
fn known_intersections_survive_unavailable_siblings(#[case] sibling: serde_json::Value) {
    // GIVEN: two physical ranges overlap beside an unusable third population.
    let input = bootstrap(
        vec![tracked("a", 0, 2, 0), tracked("b", 1, 2, 0), sibling],
        false,
    );
    // WHEN: the scoped population query retains independently known ranges.
    let report = inspect(&[(0, input)], 0);
    // THEN: the intersection and incomplete population are both reported.
    assert!(
        has(&report, "overlap", DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(
        has(&report, "overlap", DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::retained(false, false)]
#[case::changed(true, true)]
fn suspension_advice_distinguishes_exact_retained_defaults(
    #[case] changed: bool,
    #[case] advice: bool,
) {
    // GIVEN: an existing identity is recommitted after suspension is enabled.
    let initial = bootstrap(vec![tracked("a", 0, 2, 0)], false);
    let input = bootstrap(vec![tracked("a", if changed { 1 } else { 0 }, 2, 0)], true);
    // WHEN: the selected original is checked with promotion disabled.
    let report = inspect(&[(0, initial), (1, input)], 1);
    // THEN: only an assignment lacking exact preservation warrants recommendation advice.
    assert_eq!(
        has(&report, "suspended", DiagnosticKind::Advice),
        advice,
        "{}",
        report.to_text()
    );
    assert!(!has(&report, "suspended", DiagnosticKind::Violation));
}

fn domain(mark: i64) -> serde_json::Value {
    json!({"domainMetadata":{"domain":"delta.rowTracking","removed":false,
        "configuration":json!({"rowIdHighWaterMark":mark}).to_string()}})
}

fn bootstrap(actions: Vec<serde_json::Value>, suspended: bool) -> String {
    let mut rows = vec![
        json!({"protocol":{"minReaderVersion":1,"minWriterVersion":7,
        "writerFeatures":["rowTracking","domainMetadata"]}}),
        json!({"metaData":{"id":"table","format":{"provider":"parquet","options":{}},
            "schemaString":r#"{"type":"struct","fields":[]}"#,"partitionColumns":[],
            "configuration":{"delta.rowTrackingSuspended":suspended.to_string()}}}),
    ];
    rows.extend(actions);
    rows.iter()
        .map(serde_json::Value::to_string)
        .collect::<Vec<_>>()
        .join("\n")
}

fn inspect(inputs: &[(u64, String)], target: u64) -> lint::Report {
    let commits: Vec<_> = inputs
        .iter()
        .map(|(v, text)| RawCommit::new(*v, text.as_bytes()))
        .collect();
    lint::inspect_commits(
        &commits,
        target,
        &Config {
            warnings_as_errors: false,
            ..config()
        },
    )
    .unwrap()
}

fn native_report(input: &str) -> lint::Report {
    let schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
    let batches = ReaderBuilder::new(Arc::new(schema))
        .build(Cursor::new(input))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    lint::inspect_arrow(
        &batches,
        0,
        &Config {
            warnings_as_errors: false,
            ..config()
        },
    )
}

const PATH_ROOT: &str = concat!(
    "{\"protocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,\"readerFeatures\":[\"deletio",
    "nVectors\"],\"writerFeatures\":[\"rowTracking\",\"domainMetadata\",\"deletionVectors\"]}}",
    "\n{\"metaData\":{\"id\":\"00000000-0000-0000-0000-000000000000\",\"name\":null,\"descripti",
    "on\":null,\"format\":{\"provider\":\"parquet\",\"options\":{}},\"schemaString\":\"{\\\"typ",
    "e\\\": \\\"struct\\\", \\\"fields\\\": []}\",\"partitionColumns\":[],\"configuration\":{\"",
    "delta.rowTrackingSuspended\":\"false\"},\"createdTime\":0}}\n{\"domainMetadata\":{\"domain",
    "\":\"delta.rowTracking\",\"configuration\":\"{\\\"rowIdHighWaterMark\\\": 0}\",\"removed\"",
    ":false}}\n{\"add\":{\"path\":\"a\",\"partitionValues\":{},\"size\":1,\"modificationTime\":",
    "0,\"dataChange\":false,\"baseRowId\":0,\"defaultRowCommitVersion\":0,\"stats\":\"{\\\"numR",
    "ecords\\\": 1}\",\"deletionVector\":{\"storageType\":\"i\",\"pathOrInlineDv\":\"aaaa\",\"s",
    "izeInBytes\":0,\"cardinality\":0}}}\n",
);
const PATH_RETAINED: &str = concat!(
    "{\"remove\":{\"path\":\"a\",\"dataChange\":false,\"deletionTimestamp\":1,\"extendedFileMet",
    "adata\":true,\"size\":1,\"partitionValues\":{},\"baseRowId\":0,\"defaultRowCommitVersion\"",
    ":0,\"deletionVector\":{\"storageType\":\"i\",\"pathOrInlineDv\":\"aaaa\",\"sizeInBytes\":0",
    ",\"cardinality\":0}}}\n{\"add\":{\"path\":\"a\",\"partitionValues\":{},\"size\":1,\"modifi",
    "cationTime\":0,\"dataChange\":false,\"baseRowId\":0,\"defaultRowCommitVersion\":0,\"stats",
    "\":\"{\\\"numRecords\\\": 1}\",\"deletionVector\":{\"storageType\":\"i\",\"pathOrInlineDv",
    "\":\"bbbb\",\"sizeInBytes\":0,\"cardinality\":0}}}\n",
);
const PATH_CORRUPT: &str = concat!(
    "{\"remove\":{\"path\":\"a\",\"dataChange\":false,\"deletionTimestamp\":1,\"extendedFileMet",
    "adata\":true,\"size\":1,\"partitionValues\":{},\"baseRowId\":0,\"defaultRowCommitVersion\"",
    ":0,\"deletionVector\":{\"storageType\":\"i\",\"pathOrInlineDv\":\"aaaa\",\"sizeInBytes\":0",
    ",\"cardinality\":0}}}\n{\"add\":{\"path\":\"a\",\"partitionValues\":{},\"size\":1,\"modifi",
    "cationTime\":0,\"dataChange\":false,\"baseRowId\":9,\"defaultRowCommitVersion\":1,\"stats",
    "\":\"{\\\"numRecords\\\": 1}\",\"deletionVector\":{\"storageType\":\"i\",\"pathOrInlineDv",
    "\":\"bbbb\",\"sizeInBytes\":0,\"cardinality\":0}}}\n{\"domainMetadata\":{\"domain\":\"delt",
    "a.rowTracking\",\"configuration\":\"{\\\"rowIdHighWaterMark\\\": 9}\",\"removed\":false}}",
    "\n",
);

#[rstest]
#[case::retained(PATH_RETAINED, false)]
#[case::corrupt(PATH_CORRUPT, true)]
fn changed_dv_preserves_the_last_path_defaults(#[case] tail: &str, #[case] corrupt: bool) {
    // GIVEN: the exact public probe changes only DV identity and optionally both row defaults.
    let inputs = [(0, PATH_ROOT.to_owned()), (1, tail.to_owned())];
    // WHEN: original commits establish the last Add with the same path.
    let report = inspect(&inputs, 1);
    // THEN: retained defaults are not fresh, and changed defaults violate path preservation.
    assert_eq!(
        has(&report, "preservation", DiagnosticKind::Violation),
        corrupt,
        "{}",
        report.to_text()
    );
    assert!(
        !has(&report, "fresh", DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    for suffix in ["preservation", "fresh", "reservation"] {
        assert!(
            !has(&report, suffix, DiagnosticKind::Blocked),
            "{}",
            report.to_text()
        );
    }
    if corrupt {
        let findings: Vec<_> = report
            .findings()
            .iter()
            .filter(|f| {
                f.rule == "content.row-tracking.preservation" && f.kind == DiagnosticKind::Violation
            })
            .collect();
        assert_eq!(findings.len(), 2, "{}", report.to_text());
        for f in findings {
            assert_eq!(f.primary.as_ref().unwrap().source.version, 1);
            assert!(f.related.iter().any(|o| o.source.version == 0));
        }
    }
}

#[rstest]
#[case::latest(false)]
#[case::stale_key(true)]
fn recurring_file_key_uses_latest_path_defaults(
    #[case] stale: bool,
    #[values(false, true)] removed: bool,
) {
    // GIVEN: a newer same-path Add changed the DV and defaults; its old key later recurs.
    let initial = bootstrap(vec![path_add("a", "aaaa", 0, 0)], false);
    let newer = path_add("a", "bbbb", 7, 1);
    let mut inputs = vec![(0, initial), (1, newer.to_string())];
    let target = if removed {
        inputs.push((2, path_remove(&newer).to_string()));
        3
    } else {
        2
    };
    let (base, version) = if stale { (0, 0) } else { (7, 1) };
    inputs.push((target, path_add("a", "aaaa", base, version).to_string()));
    // WHEN: the selected Add recurs with either the latest or stale identity's defaults.
    let report = inspect(&inputs, target);
    // THEN: only the latest path witness governs, even when that file is inactive.
    assert_eq!(
        has(&report, "preservation", DiagnosticKind::Violation),
        stale,
        "{}",
        report.to_text()
    );
    for suffix in ["fresh", "reservation", "preservation"] {
        assert!(
            !has(&report, suffix, DiagnosticKind::Blocked),
            "{}",
            report.to_text()
        );
    }
    assert!(
        !has(&report, "fresh", DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    if stale {
        let violations: Vec<_> = report
            .findings()
            .iter()
            .filter(|f| {
                f.rule == "content.row-tracking.preservation" && f.kind == DiagnosticKind::Violation
            })
            .collect();
        assert_eq!(violations.len(), 2, "{}", report.to_text());
        for finding in violations {
            assert_eq!(finding.primary.as_ref().unwrap().source.version, target);
            assert!(finding.related.iter().any(|o| o.source.version == 1));
            assert!(!finding.related.iter().any(|o| o.source.version == 0));
        }
    }
}

#[rstest]
#[case::retained(false)]
#[case::changed(true)]
fn suspension_advice_uses_latest_path_across_dv_changes(#[case] changed: bool) {
    // GIVEN: the latest Add uses a different DV from the older identity that will recur.
    let inputs = [
        (0, bootstrap(vec![path_add("a", "aaaa", 0, 0)], false)),
        (1, path_add("a", "bbbb", 7, 1).to_string()),
        (
            2,
            bootstrap(
                vec![path_add(
                    "a",
                    "aaaa",
                    if changed { 0 } else { 7 },
                    if changed { 0 } else { 1 },
                )],
                true,
            ),
        ),
    ];
    // WHEN: suspension advice checks the original same-path default assignments.
    let report = inspect(&inputs, 2);
    // THEN: changing DV alone adds no advice; stale assignments are not retained defaults.
    assert_eq!(
        has(&report, "suspended", DiagnosticKind::Advice),
        changed,
        "{}",
        report.to_text()
    );
    assert!(!has(&report, "suspended", DiagnosticKind::Violation));
}

#[rstest]
#[case::current_bad_dv(false)]
#[case::prior_bad_dv(true)]
fn independently_unreadable_dv_does_not_erase_path_defaults(
    #[case] prior_bad: bool,
    #[values(false, true)] changed: bool,
) {
    // GIVEN: independently qualified path/defaults coexist with an unreadable DV descriptor.
    let mut prior = path_add("a", "aaaa", 0, 0);
    let mut current = path_add(
        "a",
        "bbbb",
        if changed { 9 } else { 0 },
        if changed { 1 } else { 0 },
    );
    let bad = if prior_bad { &mut prior } else { &mut current };
    bad["add"]["deletionVector"]["storageType"] = json!(false);
    // WHEN: original source qualification keeps the known path and row-default operands.
    let report = inspect(
        &[(0, bootstrap(vec![prior], false)), (1, current.to_string())],
        1,
    );
    // THEN: row preservation does not require a complete Add or a qualified exact FileKey.
    assert_eq!(
        has(&report, "preservation", DiagnosticKind::Violation),
        changed,
        "{}",
        report.to_text()
    );
    for suffix in ["preservation", "fresh", "reservation"] {
        assert!(
            !has(&report, suffix, DiagnosticKind::Blocked),
            "{}",
            report.to_text()
        );
    }
    assert!(!has(&report, "fresh", DiagnosticKind::Violation));
}

#[rstest]
#[case::retained(false)]
#[case::changed(true)]
fn partial_remove_compares_known_defaults_by_path(#[case] changed: bool) {
    // GIVEN: the original Add has a DV, while a partial Remove retains only path and defaults.
    let initial = bootstrap(vec![path_add("a", "aaaa", 0, 0)], false);
    let remove = json!({"remove":{"path":"a","baseRowId":if changed {9} else {0},
        "defaultRowCommitVersion":if changed {1} else {0}}});
    // WHEN: the public checker compares independently readable Remove defaults.
    let report = inspect(&[(0, initial), (1, remove.to_string())], 1);
    // THEN: missing DV, flags and other required Remove fields do not erase path preservation.
    assert_eq!(
        has(&report, "preservation", DiagnosticKind::Violation),
        changed,
        "{}",
        report.to_text()
    );
    assert!(
        !has(&report, "preservation", DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::ambiguous_path(0)]
#[case::unknown_path(1)]
#[case::alias_negative(2)]
fn uncertain_path_history_keeps_lineage_gaps(#[case] uncertainty: u8) {
    // GIVEN: ambiguity, an unknown Add, or an alias prevents a qualified path predecessor.
    let initial = match uncertainty {
        0 => bootstrap(
            vec![path_add("a", "aaaa", 0, 0), path_add("a", "bbbb", 7, 0)],
            false,
        ),
        1 => bootstrap(vec![json!({"add":{"path":null,"baseRowId":0}})], false),
        _ => bootstrap(vec![path_add("%61", "aaaa", 0, 0)], false),
    };
    let current = path_add("a", "cccc", 9, 0).to_string();
    // WHEN: preservation, freshness and reservation need a qualified path predecessor.
    let report = inspect(&[(0, initial), (1, current)], 1);
    // THEN: no stale witness or unsupported negative lookup becomes a contradiction.
    for suffix in ["preservation", "fresh", "reservation"] {
        assert!(
            has(&report, suffix, DiagnosticKind::Blocked),
            "{}",
            report.to_text()
        );
        assert!(
            !has(&report, suffix, DiagnosticKind::Violation),
            "{}",
            report.to_text()
        );
    }
}

#[rstest]
#[case::external_path("file:///data/a")]
#[case::literal_path("a")]
fn positive_latest_path_survives_unrelated_alias_barriers(#[case] path: &str) {
    // GIVEN: an exact latest path witness is positive despite an unrelated unresolved URI.
    let initial = bootstrap(
        vec![path_add("%62", "cccc", 20, 0), path_add(path, "aaaa", 0, 0)],
        false,
    );
    // WHEN: a different DV reuses its established path/defaults without normalization.
    let report = inspect(
        &[(0, initial), (1, path_add(path, "bbbb", 0, 0).to_string())],
        1,
    );
    // THEN: negative alias barriers never discard independent positive path evidence.
    for suffix in ["preservation", "fresh", "reservation"] {
        assert!(
            !has(&report, suffix, DiagnosticKind::Blocked),
            "{}",
            report.to_text()
        );
        assert!(
            !has(&report, suffix, DiagnosticKind::Violation),
            "{}",
            report.to_text()
        );
    }
}

#[rstest]
#[case::unknown(json!(null))]
#[case::bad_kind(json!(false))]
fn current_unknown_path_does_not_select_history(#[case] path: serde_json::Value) {
    // GIVEN: row defaults remain readable but the current original path is unavailable.
    let mut current = path_add("a", "bbbb", 9, 1);
    current["add"]["path"] = path;
    // WHEN: the selected commit follows a known original Add.
    let report = inspect(
        &[
            (0, bootstrap(vec![path_add("a", "aaaa", 0, 0)], false)),
            (1, current.to_string()),
        ],
        1,
    );
    // THEN: no path value is guessed to establish default preservation or freshness.
    for suffix in ["preservation", "fresh", "reservation"] {
        assert!(
            has(&report, suffix, DiagnosticKind::Blocked),
            "{}",
            report.to_text()
        );
        assert!(
            !has(&report, suffix, DiagnosticKind::Violation),
            "{}",
            report.to_text()
        );
    }
}

#[rstest]
#[case::known_dv(false)]
#[case::unreadable_dv(true)]
fn native_defaults_require_original_preceding_history(#[case] bad_dv: bool) {
    // GIVEN: the native API supplies one commit, without preceding original history.
    let input = bootstrap(vec![path_add("a", "aaaa", 9, 0)], false);
    let schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
    let mut batches = ReaderBuilder::new(Arc::new(schema))
        .build(Cursor::new(input))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    if bad_dv {
        // A wrongly declared DV parent remains independent of known row-default columns.
        let batch = &batches[0];
        let index = batch.schema().index_of("add").unwrap();
        let add = batch
            .column(index)
            .as_any()
            .downcast_ref::<delta_kernel::arrow::array::StructArray>()
            .unwrap();
        let dv = add
            .fields()
            .iter()
            .position(|f| f.name() == "deletionVector")
            .unwrap();
        let mut add_fields = add.fields().to_vec();
        add_fields[dv] = Arc::new(delta_kernel::arrow::datatypes::Field::new(
            "deletionVector",
            delta_kernel::arrow::datatypes::DataType::Boolean,
            true,
        ));
        let mut add_columns = add.columns().to_vec();
        add_columns[dv] = Arc::new(delta_kernel::arrow::array::BooleanArray::from(vec![
            Some(
                false
            );
            batch
                .num_rows(
                )
        ]));
        let changed = delta_kernel::arrow::array::StructArray::new(
            add_fields.into(),
            add_columns,
            delta_kernel::arrow::array::Array::nulls(add).cloned(),
        );
        let mut fields = batch.schema().fields().to_vec();
        fields[index] = Arc::new(delta_kernel::arrow::datatypes::Field::new(
            "add",
            delta_kernel::arrow::datatypes::DataType::Struct(changed.fields().clone()),
            true,
        ));
        let mut columns = batch.columns().to_vec();
        columns[index] = Arc::new(changed);
        batches[0] = delta_kernel::arrow::record_batch::RecordBatch::try_new(
            Arc::new(delta_kernel::arrow::datatypes::Schema::new(fields)),
            columns,
        )
        .unwrap();
    }
    // WHEN: the single-commit native seam inspects version one.
    let report = lint::inspect_arrow(
        &batches,
        1,
        &Config {
            warnings_as_errors: false,
            ..config()
        },
    );
    // THEN: native declarations cannot fabricate a predecessor or a freshness violation.
    for suffix in ["preservation", "fresh", "reservation"] {
        assert!(
            has(&report, suffix, DiagnosticKind::Blocked),
            "{}",
            report.to_text()
        );
        assert!(
            !has(&report, suffix, DiagnosticKind::Violation),
            "{}",
            report.to_text()
        );
    }
}

fn path_add(path: &str, dv: &str, base: i64, version: i64) -> serde_json::Value {
    let mut add = tracked(path, base, 1, version);
    add["add"]["dataChange"] = json!(false);
    add["add"]["deletionVector"] = json!({"storageType":"i","pathOrInlineDv":dv,
        "sizeInBytes":0,"cardinality":0});
    add
}

fn path_remove(add: &serde_json::Value) -> serde_json::Value {
    json!({"remove":{"path":add["add"]["path"],"dataChange":false,
        "deletionVector":add["add"]["deletionVector"],"baseRowId":add["add"]["baseRowId"],
        "defaultRowCommitVersion":add["add"]["defaultRowCommitVersion"]}})
}

#[rstest]
#[case::retained_version(0, false)]
#[case::future_version(1, true)]
fn fresh_path_defaults_do_not_require_dv_object_identity(
    #[case] version: i64,
    #[case] corrupt: bool,
    #[values(false, true)] native: bool,
) {
    // GIVEN: bootstrap proves path absence independently of an external DV object's identity.
    let mut add = tracked("a", 0, 2, version);
    add["add"]["deletionVector"] = json!({"storageType":"u","pathOrInlineDv":"external-id",
        "offset":0,"sizeInBytes":8,"cardinality":1});
    let input = bootstrap(vec![add, domain(1)], false);
    // WHEN: raw or native original actions expose independently qualified defaults and path.
    let report = if native {
        native_report(&input)
    } else {
        inspect(&[(0, input)], 0)
    };
    // THEN: freshness is checked without guessing a DV object's generation or contents.
    assert_eq!(
        has(&report, "fresh", DiagnosticKind::Violation),
        corrupt,
        "{}",
        report.to_text()
    );
    for suffix in ["preservation", "fresh", "reservation"] {
        assert!(
            !has(&report, suffix, DiagnosticKind::Blocked),
            "{}",
            report.to_text()
        );
    }
}
