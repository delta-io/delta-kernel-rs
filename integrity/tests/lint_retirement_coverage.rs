use std::io::Cursor;
use std::sync::Arc;

use delta_integrity::lint::{self, Config, DiagnosticKind, Disposition, RawCommit, Report};
use delta_kernel::arrow::datatypes::Schema;
use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use rstest::rstest;
use serde_json::{Value, json};

fn config() -> Config {
    Config {
        content: true,
        warnings_as_errors: false,
        ..Default::default()
    }
}

fn metadata(kind: &str, configuration: Value) -> Value {
    json!({"metaData":{"id":"c6d33876-4a0c-4d36-a722-132fe8cf0013",
        "format":{"provider":"parquet","options":{}},
        "schemaString":json!({"type":"struct","fields":[
            {"name":"id","type":kind,"nullable":true,"metadata":{}}
        ]}).to_string(),"partitionColumns":[],"configuration":configuration}})
}

fn protocol() -> Value {
    json!({"protocol":{"minReaderVersion":3,"minWriterVersion":7,
        "readerFeatures":["deletionVectors"],
        "writerFeatures":["deletionVectors","rowTracking","domainMetadata"]}})
}

fn file(stats: Value) -> Value {
    json!({"add":{"path":"a","size":10,"partitionValues":{},
        "modificationTime":0,"dataChange":true,"stats":stats.to_string()}})
}

fn dv(cardinality: Value) -> Value {
    json!({"storageType":"p","pathOrInlineDv":"s3://bucket/dv.bin",
        "sizeInBytes":4,"offset":0,"cardinality":cardinality})
}

fn commit(version: u64, actions: Vec<Value>) -> RawCommit {
    RawCommit::new(
        version,
        actions
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n"),
    )
}

fn inspect(commits: &[RawCommit], version: u64) -> Report {
    lint::inspect_commits(commits, version, &config()).unwrap()
}

fn has(report: &Report, rule: &str, kind: DiagnosticKind) -> bool {
    report
        .findings()
        .iter()
        .any(|finding| finding.rule == rule && finding.kind == kind)
}

fn assert_owned(report: &Report, commits: &[RawCommit], rule: &str) {
    for finding in report.findings().iter().filter(|f| f.rule == rule) {
        for location in finding.primary.iter().chain(&finding.related) {
            let source = report
                .sources()
                .iter()
                .find(|source| source.id == location.source)
                .unwrap();
            assert!(!source.bytes.is_empty());
            assert!(
                commits.iter().any(|commit| commit
                    .bytes
                    .windows(source.bytes.len())
                    .any(|bytes| bytes == source.bytes)),
                "unowned source for {rule}"
            );
        }
    }
}

#[rstest]
#[case::wide_non_null(json!({"numRecords":10,"tightBounds":false,"nullCount":{"id":0},
    "minValues":{"id":2},"maxValues":{"id":1}}), true, false)]
#[case::ordered_unknown_population(json!({"minValues":{"id":1},"maxValues":{"id":2}}),
    false, false)]
#[case::reversed_unknown_population(json!({"minValues":{"id":2},"maxValues":{"id":1}}),
    false, true)]
#[case::wide_uninformative(json!({"numRecords":10,"tightBounds":false,
    "nullCount":{"id":99}}), false, false)]
fn scalar_statistics_keep_independent_population_proofs(
    #[case] stats: Value,
    #[case] violation: bool,
    #[case] gap: bool,
    #[values(false, true)] native: bool,
) {
    // GIVEN: the same canonical values arrive as original JSON or native Arrow.
    let raw = commit(
        0,
        vec![protocol(), metadata("long", json!({})), file(stats)],
    );
    let report = if native {
        let schema: Schema = delta_kernel::actions::get_all_actions_schema()
            .as_ref()
            .try_into_arrow()
            .unwrap();
        let batches = ReaderBuilder::new(Arc::new(schema))
            .build(Cursor::new(raw.bytes.clone()))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        lint::inspect_arrow(&batches, 0, &config())
    } else {
        inspect(std::slice::from_ref(&raw), 0)
    };
    // THEN: ordering is independent of proving a nonempty population when already satisfied.
    assert_eq!(
        has(&report, "content.stats.bounds", DiagnosticKind::Violation),
        violation,
        "{}",
        report.to_text()
    );
    assert_eq!(
        has(&report, "content.stats.bounds", DiagnosticKind::Blocked),
        gap,
        "{}",
        report.to_text()
    );
    assert!(!has(
        &report,
        "content.stats.null-count",
        DiagnosticKind::Violation
    ));
}

#[rstest]
#[case::inherited(false)]
#[case::readded(true)]
fn obsolete_live_bounds_retain_original_types_and_real_witnesses(#[case] readd: bool) {
    // GIVEN: an original LONG column has corrupt bounds before the column is dropped.
    let original = file(json!({"numRecords":1,"nullCount":{"id":0},
        "minValues":{"id":2},"maxValues":{"id":1}}));
    let before = commit(
        0,
        vec![protocol(), metadata("long", json!({})), original.clone()],
    );
    let mut next = metadata("string", json!({}));
    next["metaData"]["schemaString"] = json!({"type":"struct","fields":[
        {"name":"replacement","type":"string","nullable":true,"metadata":{}}
    ]})
    .to_string()
    .into();
    let mut actions = vec![next];
    if readd {
        actions.push(original);
    }
    let commits = [before, commit(1, actions)];
    // WHEN: only the evolved version is selected.
    let report = inspect(&commits, 1);
    // THEN: only a still-bound inherited occurrence retains its independently typed corruption.
    if readd {
        let original = inspect(&commits, 0);
        assert!(has(
            &original,
            "content.stats.bounds",
            DiagnosticKind::Violation
        ));
        assert_owned(&original, &commits, "content.stats.bounds");
        assert!(has(
            &report,
            "content.stats.schema",
            DiagnosticKind::Blocked
        ));
        assert!(!has(
            &report,
            "content.stats.bounds",
            DiagnosticKind::Violation
        ));
    } else {
        let violations: Vec<_> = report
            .findings()
            .iter()
            .filter(|finding| {
                finding.rule == "content.stats.bounds" && finding.kind == DiagnosticKind::Violation
            })
            .collect();
        assert_eq!(violations.len(), 1, "{}", report.to_text());
        assert_eq!(violations[0].primary.as_ref().unwrap().source.version, 0);
    }
    assert_owned(&report, &commits, "content.stats.bounds");
}

#[rstest]
#[case::repaired("repair")]
#[case::changed_dv("dv")]
#[case::unknown_dv_population("unknown_dv")]
#[case::changed_size("size")]
#[case::changed_timestamp("timestamp")]
#[case::recomputed("recompute")]
#[case::recomputed_invalid_schema("recompute_bad_schema")]
#[case::removed("remove")]
fn superseded_or_unqualified_statistics_never_revive_old_corruption(#[case] change: &str) {
    // GIVEN: the original corruption is followed by a real repair or an association barrier.
    let mut original = file(json!({"numRecords":1,"nullCount":{"id":0},
        "minValues":{"id":2},"maxValues":{"id":1}}));
    if change == "unknown_dv" {
        original["add"]["deletionVector"] = dv(Value::Null);
    }
    let before = commit(
        0,
        vec![protocol(), metadata("long", json!({})), original.clone()],
    );
    let mut next_metadata = metadata("string", json!({}));
    next_metadata["metaData"]["schemaString"] = json!({"type":"struct","fields":[
        {"name":"replacement","type":"string","nullable":true,"metadata":{}}
    ]})
    .to_string()
    .into();
    if change == "recompute_bad_schema" {
        next_metadata["metaData"]["schemaString"] = json!("{");
    }
    let mut actions = vec![next_metadata];
    match change {
        "repair" => {
            original["add"]["stats"] = json!(
                json!({"numRecords":1,
            "nullCount":{"id":0},"minValues":{"id":0},"maxValues":{"id":1}})
                .to_string()
            )
        }
        "dv" => {
            actions.push(json!({"remove":{"path":"a","dataChange":true}}));
            original["add"]["deletionVector"] = dv(json!(1));
        }
        "size" => original["add"]["size"] = json!(11),
        "timestamp" => original["add"]["modificationTime"] = json!(1),
        "recompute" | "recompute_bad_schema" => {
            actions.push(json!({"commitInfo":{"operation":"ANALYZE"}}))
        }
        "remove" => actions.push(json!({"remove":{"path":"a","dataChange":true}})),
        "unknown_dv" => {}
        _ => unreachable!(),
    }
    if change != "remove" {
        actions.push(original);
    }
    let report = inspect(&[before, commit(1, actions)], 1);
    // THEN: no old reversed bound is attributed to this current live population.
    assert!(
        !has(&report, "content.stats.bounds", DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::size("size", json!(11))]
#[case::partition("partitionValues", json!({"p":"changed"}))]
fn historical_attributes_survive_removal_without_requiring_a_complete_action(
    #[case] field: &str,
    #[case] value: Value,
    #[values("add", "remove")] kind: &str,
) {
    // GIVEN: a known physical file has left the active set.
    let commits = [
        commit(
            0,
            vec![protocol(), metadata("long", json!({})), file(json!({}))],
        ),
        commit(1, vec![json!({"remove":{"path":"a","dataChange":true}})]),
        commit(2, vec![json!({kind:{"path":"a",field:value}})]),
    ];
    // WHEN: a partial Add or Remove contradicts one independently established path attribute.
    let report = inspect(&commits, 2);
    let finding = report
        .findings()
        .iter()
        .find(|f| f.rule == "content.file.identity" && f.kind == DiagnosticKind::Violation)
        .unwrap();
    // THEN: the current field is primary and the original field is retained as related evidence.
    assert_eq!(finding.primary.as_ref().unwrap().source.version, 2);
    assert!(
        finding
            .related
            .iter()
            .any(|origin| origin.source.version == 0)
    );
    assert_owned(&report, &commits, "content.file.identity");
}

#[rstest]
#[case::unchanged(false)]
#[case::ambiguous(true)]
fn historical_attribute_controls_do_not_guess_from_uncertain_predecessors(#[case] ambiguous: bool) {
    let mut actions = vec![protocol(), metadata("long", json!({})), file(json!({}))];
    if ambiguous {
        actions.push(file(json!({})));
    }
    let report = inspect(&[commit(0, actions), commit(1, vec![file(json!({}))])], 1);
    assert!(
        !has(&report, "content.file.identity", DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert_eq!(
        has(&report, "content.file.identity", DiagnosticKind::Blocked),
        ambiguous,
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::enabled("true", "FALSE", false, true)]
#[case::uppercase("TRUE", "FALSE", false, true)]
#[case::disabled("false", "FALSE", false, false)]
#[case::suspended("true", "true", false, false)]
#[case::removed("true", "FALSE", true, false)]
fn inherited_row_requirements_use_live_files_and_effective_activation(
    #[case] enabled: &str,
    #[case] suspended: &str,
    #[case] removed: bool,
    #[case] violation: bool,
) {
    // GIVEN: a file without row defaults was legal while assignment was suspended.
    let before = commit(
        0,
        vec![
            protocol(),
            metadata("long", json!({"delta.rowTrackingSuspended":"true"})),
            file(json!({})),
        ],
    );
    let mut actions = vec![metadata(
        "long",
        json!({"delta.enableRowTracking":enabled,
        "delta.rowTrackingSuspended":suspended}),
    )];
    if removed {
        actions.push(json!({"remove":{"path":"a","dataChange":true}}));
    }
    // WHEN: a metadata-only transition enables row tracking, possibly removing the old file.
    let commits = [before, commit(1, actions)];
    let report = inspect(&commits, 1);
    // THEN: only inherited live files under known activation require defaults.
    assert_eq!(
        has(
            &report,
            "content.row-tracking.required",
            DiagnosticKind::Violation
        ),
        violation,
        "{}",
        report.to_text()
    );
    assert_owned(&report, &commits, "content.row-tracking.required");
}

#[rstest]
fn original_bootstrap_dv_creation_does_not_need_external_uri_equivalence(
    #[values(false, true)] native: bool,
) {
    // GIVEN: an original version-zero Add has an external DV and disabled DV creation.
    let mut add = file(json!({"numRecords":1}));
    add["add"]["deletionVector"] = dv(json!(0));
    let raw = commit(
        0,
        vec![
            protocol(),
            metadata("long", json!({"delta.enableDeletionVectors":"FALSE"})),
            add,
        ],
    );
    // WHEN: the same original actions are inspected as raw JSON or native Arrow.
    let report = if native {
        let schema: Schema = delta_kernel::actions::get_all_actions_schema()
            .as_ref()
            .try_into_arrow()
            .unwrap();
        let batches = ReaderBuilder::new(Arc::new(schema))
            .build(Cursor::new(raw.bytes.clone()))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        lint::inspect_arrow(&batches, 0, &config())
    } else {
        inspect(&[raw], 0)
    };
    // THEN: bootstrap absence proves forbidden creation without URI equivalence assumptions.
    assert!(
        has(&report, "content.dv.creation", DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .coverage()
            .iter()
            .any(|entry| entry.rule == "content.dv.creation"
                && entry.disposition == Disposition::Evaluated)
    );
}

#[test]
fn intervening_stats_repair_is_a_barrier_to_older_corruption() {
    // GIVEN: valid replacement stats supersede an invalid original emission.
    let original = file(json!({"numRecords":1,"nullCount":{"id":0},
        "minValues":{"id":2},"maxValues":{"id":1}}));
    let repaired = file(json!({"numRecords":1,"nullCount":{"id":0},
        "minValues":{"id":0},"maxValues":{"id":1}}));
    let before = commit(
        0,
        vec![protocol(), metadata("long", json!({})), original.clone()],
    );
    let middle = commit(1, vec![repaired]);
    let mut next = metadata("string", json!({}));
    next["metaData"]["schemaString"] = json!({"type":"struct","fields":[]}).to_string().into();
    // WHEN: a changed readd has the old bytes after an intervening different payload.
    let report = inspect(&[before, middle, commit(2, vec![next, original])], 2);
    // THEN: superseded corruption does not revive under the selected emission.
    assert!(
        !has(&report, "content.stats.bounds", DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .coverage()
            .iter()
            .any(|entry| entry.rule == "content.stats.schema"
                && entry.disposition == Disposition::Evaluated)
    );
}

#[test]
fn history_gaps_block_inherited_defaults_but_not_independent_current_corruption() {
    // GIVEN: an omitted original prevents proving the complete inherited live population.
    let before = commit(
        0,
        vec![
            protocol(),
            metadata("long", json!({"delta.rowTrackingSuspended":"true"})),
            file(json!({})),
        ],
    );
    let selected = commit(
        2,
        vec![
            metadata(
                "long",
                json!({"delta.enableRowTracking":"true",
        "delta.rowTrackingSuspended":"false"}),
            ),
            json!({"add":{"path":"independent","stats":"{\"numRecords\":-1}"}}),
        ],
    );
    let report = inspect(&[before, selected], 2);
    // THEN: missing history is not an omission violation on the old file, and count checks run.
    assert!(has(
        &report,
        "content.row-tracking.required",
        DiagnosticKind::Blocked
    ));
    assert!(!report.findings().iter().any(|finding| {
        finding.rule == "content.row-tracking.required"
            && finding.kind == DiagnosticKind::Violation
            && finding
                .primary
                .as_ref()
                .is_some_and(|origin| origin.source.version == 0)
    }));
    assert!(has(
        &report,
        "content.stats.counts",
        DiagnosticKind::Violation
    ));
}

#[test]
fn same_path_size_is_independent_of_dv_identity_replacement() {
    // GIVEN: a Remove/Add pair replaces a file's DV identity and changes its physical size.
    let mut new = file(json!({"numRecords":1}));
    new["add"]["deletionVector"] = json!({"storageType":"i","pathOrInlineDv":"",
        "sizeInBytes":0,"cardinality":0});
    new["add"]["size"] = json!(11);
    let commits = [
        commit(
            0,
            vec![protocol(), metadata("long", json!({})), file(json!({}))],
        ),
        commit(
            1,
            vec![json!({"remove":{"path":"a","dataChange":true}}), new],
        ),
    ];
    // WHEN: inspection checks the replacement against the original file's attributes.
    let report = inspect(&commits, 1);
    // THEN: the size contradiction retains the actual prior witness and owned bytes.
    assert!(
        report
            .findings()
            .iter()
            .any(|finding| finding.rule == "content.file.identity"
                && finding.kind == DiagnosticKind::Violation
                && finding.primary.as_ref().is_some_and(
                    |origin| origin.path.last() == Some(&lint::PathSegment::Key("size".into()))
                )
                && finding
                    .related
                    .iter()
                    .any(|origin| origin.source.version == 0)),
        "{}",
        report.to_text()
    );
    assert_owned(&report, &commits, "content.file.identity");
}

#[test]
fn post_gap_live_add_keeps_required_default_contradictions_alongside_population_gap() {
    // GIVEN: after a missing commit, a closed original establishes one actual live untracked file.
    let commits = [
        commit(0, vec![protocol(), metadata("long", json!({}))]),
        commit(
            2,
            vec![
                protocol(),
                metadata("long", json!({"delta.rowTrackingSuspended":"true"})),
                file(json!({})),
            ],
        ),
        commit(
            3,
            vec![metadata(
                "long",
                json!({"delta.enableRowTracking":"true",
            "delta.rowTrackingSuspended":"false"}),
            )],
        ),
    ];
    // WHEN: a metadata-only transition enables row tracking over that qualified surviving Add.
    let report = inspect(&commits, 3);
    // THEN: the unknown total population cannot hide two independently known missing defaults.
    let violations: Vec<_> = report
        .findings()
        .iter()
        .filter(|finding| {
            finding.rule == "content.row-tracking.required"
                && finding.kind == DiagnosticKind::Violation
        })
        .collect();
    assert_eq!(violations.len(), 2, "{}", report.to_text());
    assert!(violations.iter().all(|finding| {
        finding
            .primary
            .as_ref()
            .is_some_and(|origin| origin.source.version == 2)
    }));
    assert!(has(
        &report,
        "content.row-tracking.required",
        DiagnosticKind::Blocked
    ));
    assert_owned(&report, &commits, "content.row-tracking.required");
}

#[rstest]
#[case::size("size", json!("not an integer"), json!(10))]
#[case::partition_leaf("partitionValues", json!({"p":false}), json!({"p":"known"}))]
#[case::partition_map("partitionValues", json!(false), json!({"p":"known"}))]
fn historical_attribute_blockers_retain_both_real_field_witnesses(
    #[case] field: &str,
    #[case] old_value: Value,
    #[case] new_value: Value,
) {
    // GIVEN: a malformed prior attribute blocks comparison with a readable current field.
    let mut old = file(json!({}));
    old["add"][field] = old_value;
    let commits = [
        commit(0, vec![protocol(), metadata("long", json!({})), old]),
        commit(1, vec![json!({"add":{"path":"a",field:new_value}})]),
    ];
    // WHEN: inspection selects the current partial Add and consults its actual predecessor.
    let report = inspect(&commits, 1);
    // THEN: the blocker owns both field witnesses and retains the current obligation anchor.
    let cause = report.causes().iter().find(|cause| {
        cause.message.starts_with("physical ")
            && cause
                .origins
                .iter()
                .any(|origin| origin.source.version == 0)
            && cause
                .origins
                .iter()
                .any(|origin| origin.source.version == 1)
    });
    assert!(cause.is_some(), "{}", report.to_text());
    let cause = cause.unwrap();
    assert!(report.findings().iter().any(|finding| {
        finding.rule == "content.file.identity"
            && finding.kind == DiagnosticKind::Blocked
            && finding.causes.contains(&cause.id)
            && finding
                .primary
                .as_ref()
                .is_some_and(|origin| origin.source.version == 1)
    }));
    assert_owned(&report, &commits, "content.file.identity");
}

#[rstest]
fn post_gap_bound_live_statistics_retain_independent_corruption_and_population_gap(
    #[values(false, true)] recomputed: bool,
) {
    // GIVEN: a missing prefix leaves ordinary statistics' emission schema unknown.
    // A qualified ANALYZE independently establishes the recomputed variant's binding.
    let mut actions = vec![
        protocol(),
        metadata("long", json!({})),
        file(json!({"numRecords":1,"nullCount":{"id":0},
            "minValues":{"id":2},"maxValues":{"id":1}})),
    ];
    if recomputed {
        actions.push(json!({"commitInfo":{"operation":"ANALYZE"}}));
    }
    let commits = [
        commit(0, vec![protocol(), metadata("long", json!({}))]),
        commit(2, actions),
        commit(3, vec![metadata("long", json!({}))]),
    ];
    // WHEN: a later metadata-only version inspects these inherited live statistics.
    let report = inspect(&commits, 3);
    // THEN: only the bound variant proves corruption; both retain the population Gap.
    assert_eq!(
        has(&report, "content.stats.bounds", DiagnosticKind::Violation),
        recomputed,
        "{}",
        report.to_text()
    );
    assert!(has(
        &report,
        "content.stats.bounds",
        DiagnosticKind::Blocked
    ));
    assert_owned(&report, &commits, "content.stats.bounds");
}
