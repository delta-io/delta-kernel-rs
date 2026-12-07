use rstest::rstest;
use serde_json::{Value, json};

use delta_integrity::lint::{
    Config, DiagnosticKind, Disposition, PathSegment, RawCommit, Report, inspect_commits,
};

fn config() -> Config {
    Config {
        content: true,
        ..Default::default()
    }
}

fn metadata(configuration: Value) -> Value {
    json!({"metaData": {
        "id":"c6d33876-4a0c-4d36-a722-132fe8cf0013", "format":{"provider":"parquet","options":{}},
        "schemaString": json!({"type":"struct","fields":[
            {"name":"id","type":"long","nullable":true,"metadata":{}}
        ]}).to_string(), "partitionColumns":[], "configuration":configuration
    }})
}

fn add(path: &str) -> Value {
    json!({"add":{"path":path,"partitionValues":{},"size":10,
        "modificationTime":0,"dataChange":true}})
}

fn dv(cardinality: i64) -> Value {
    json!({"storageType":"p","pathOrInlineDv":"s3://bucket/dv.bin",
        "offset":0,"sizeInBytes":4,"cardinality":cardinality})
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

fn inspect(actions: Vec<Value>) -> Report {
    inspect_commits(
        &[commit(
            0,
            [
                vec![
                    json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}}),
                    metadata(json!({})),
                ],
                actions,
            ]
            .concat(),
        )],
        0,
        &config(),
    )
    .unwrap()
}

fn has(report: &Report, rule: &str, kind: DiagnosticKind) -> bool {
    report
        .findings()
        .iter()
        .any(|finding| finding.rule == rule && finding.kind == kind)
}

fn no_content_violations(report: &Report) {
    assert!(
        !report
            .findings()
            .iter()
            .any(|finding| finding.rule.starts_with("content.")
                && finding.kind == DiagnosticKind::Violation),
        "{report:#?}"
    );
}

#[rstest]
#[case::size_string("size", json!("10"), "LOG.STRUCTURE")]
#[case::size_float("size", json!(10.0), "LOG.STRUCTURE")]
#[case::size_negative("size", json!(-1), "content.action.ranges")]
#[case::partition_null("partitionValues", Value::Null, "LOG.STRUCTURE")]
#[case::partition_number("partitionValues", json!({"p":1}), "LOG.STRUCTURE")]
#[case::tags_number("tags", json!({"tag":1}), "LOG.STRUCTURE")]
#[case::time_string("modificationTime", json!("1"), "LOG.STRUCTURE")]
#[case::change_null("dataChange", Value::Null, "LOG.STRUCTURE")]
#[case::stats_object("stats", json!({"numRecords":1}), "LOG.STRUCTURE")]
#[case::bad_path("path", json!("a%xx"), "content.action.path")]
fn malformed_raw_add_is_a_located_violation(
    #[case] field: &str,
    #[case] value: Value,
    #[case] rule: &str,
) {
    // GIVEN: a file action whose raw JSON contradicts a field contract.
    let mut action = add("file.parquet");
    action["add"][field] = value;
    // WHEN: the public entry point inspects that commit.
    let report = inspect(vec![action]);
    // THEN: the original field is rejected without schema coercion.
    assert!(has(&report, rule, DiagnosticKind::Violation), "{report:#?}");
    assert!(report.findings().iter().any(|finding| finding.rule == rule
        && finding.primary.as_ref().is_some_and(|origin| {
            origin.path.first() == Some(&PathSegment::Key("add".into()))
        })));
}

#[rstest]
#[case::missing(None, false)]
#[case::physical_zero(Some(json!({"numRecords":0})), false)]
#[case::negative(Some(json!({"numRecords":-1})), true)]
#[case::fraction(Some(json!({"numRecords":1.5})), true)]
#[case::coerced(Some(json!({"numRecords":"1"})), true)]
#[case::null(Some(json!({"numRecords":null})), false)]
fn physical_counts_are_optional_but_exact_when_present(
    #[case] stats: Option<Value>,
    #[case] invalid: bool,
) {
    let unknown_count = stats
        .as_ref()
        .is_some_and(|stats| stats["numRecords"].is_null());
    let mut action = add("a");
    let source_invalid = stats.as_ref().is_some_and(|stats| {
        stats
            .get("numRecords")
            .is_some_and(|count| !count.is_null() && count.as_i64().is_none())
    });
    if let Some(stats) = stats {
        action["add"]["stats"] = Value::String(stats.to_string());
    }
    let report = inspect(vec![action]);
    assert_eq!(
        has(
            &report,
            if source_invalid {
                "content.stats.fields"
            } else {
                "content.stats.counts"
            },
            DiagnosticKind::Violation
        ),
        invalid,
        "{report:#?}"
    );
    if source_invalid {
        assert!(has(
            &report,
            "content.stats.counts",
            DiagnosticKind::Blocked
        ));
    }
    if !invalid {
        no_content_violations(&report);
        assessed(&report, "content.stats.counts");
    }
    if unknown_count {
        assert!(
            report.coverage().iter().any(|entry| {
                entry.rule == "content.stats.counts"
                    && entry.disposition == Disposition::Inapplicable
            }),
            "{}",
            report.to_text()
        );
        assert!(!has(
            &report,
            "content.stats.fields",
            DiagnosticKind::Violation
        ));
    }
}

#[rstest]
#[case::duplicate(
    "{\"numRecords\":1,\"numRecords\":2}",
    "content.stats.counts",
    DiagnosticKind::Blocked
)]
#[case::nested_duplicate(
    "{\"minValues\":{\"id\":1,\"id\":2}}",
    "content.stats.types",
    DiagnosticKind::Blocked
)]
#[case::malformed("{", "content.stats.json", DiagnosticKind::Violation)]
#[case::array("[]", "content.stats.json", DiagnosticKind::Violation)]
fn embedded_stats_preserve_json_ambiguity(
    #[case] raw: &str,
    #[case] rule: &str,
    #[case] kind: DiagnosticKind,
) {
    let mut action = add("a");
    action["add"]["stats"] = json!(raw);
    let report = inspect(vec![action]);
    assert!(has(&report, rule, kind), "{report:#?}");
}

#[rstest]
#[case::tight(true, 8, true)]
#[case::wide(false, 8, false)]
#[case::wide_uninformative(false, 99, false)]
#[case::tight_live(true, 6, false)]
fn dv_null_counts_distinguish_live_and_physical_rows(
    #[case] tight: bool,
    #[case] nulls: i64,
    #[case] invalid: bool,
) {
    // GIVEN: ten physical rows and four DV-invalidated rows.
    let mut action = add("a");
    action["add"]["deletionVector"] = dv(4);
    action["add"]["stats"] =
        json!(json!({"numRecords":10,"tightBounds":tight,"nullCount":{"id":nulls}}).to_string());
    let report = inspect_commits(
        &[commit(
            0,
            vec![
                json!({"protocol":{"minReaderVersion":3,
                            "minWriterVersion":7,
                            "readerFeatures":["deletionVectors"],
                            "writerFeatures":["deletionVectors"]}}),
                metadata(json!({"delta.enableDeletionVectors":"true"})),
                action,
            ],
        )],
        0,
        &config(),
    )
    .unwrap();
    // THEN: tight counts are bounded by six live rows; wide intermediate values carry no
    // information.
    assert_eq!(
        has(
            &report,
            "content.stats.null-count",
            DiagnosticKind::Violation
        ),
        invalid,
        "{report:#?}"
    );
    if !invalid {
        assessed(&report, "content.stats.null-count");
    }
}

#[rstest]
#[case::ordered(json!({"minValues":{"id":1},"maxValues":{"id":2}}), false)]
#[case::reversed(json!({"minValues":{"id":2},"maxValues":{"id":1}}), true)]
#[case::large_exact(json!({"minValues":{"id":9007199254740993i64},
                "maxValues":{"id":9007199254740992i64}}),
         true)]
fn typed_bounds_compare_without_float_coercion(#[case] mut stats: Value, #[case] invalid: bool) {
    stats["numRecords"] = json!(1);
    stats["nullCount"] = json!({"id":0});
    let mut action = add("a");
    action["add"]["stats"] = json!(stats.to_string());
    let report = inspect(vec![action]);
    assert_eq!(
        has(&report, "content.stats.bounds", DiagnosticKind::Violation),
        invalid
    );
    assessed(&report, "content.stats.bounds");
}

#[rstest]
#[case::append("WRITE", json!({"mode":"Append"}), true)]
#[case::overwrite("WRITE", json!({"mode":"Overwrite"}), false)]
#[case::optimize("OPTIMIZE", json!({}), true)]
#[case::merge("MERGE", json!({}), false)]
fn operation_semantics_come_from_commit_info(
    #[case] operation: &str,
    #[case] parameters: Value,
    #[case] invalid: bool,
) {
    let report = inspect(vec![
        json!({"commitInfo":{"operation":operation,"operationParameters":parameters}}),
        json!({"remove":{"path":"old","dataChange":true}}),
    ]);
    assert_eq!(
        has(
            &report,
            if operation == "OPTIMIZE" {
                "content.operation.optimize"
            } else if operation == "MERGE" {
                "content.operation.merge"
            } else {
                "content.operation.write"
            },
            DiagnosticKind::Violation
        ),
        invalid,
        "{report:#?}"
    );
}

#[rstest]
#[case::same_commit(vec![add("a"),add("a")], "content.file.unique")]
#[case::mixed_flags(vec![add("a"),
            json!({"remove":{"path":"b",
                        "dataChange":false}})],
         "content.data-change")]
#[case::duplicate_txn(vec![json!({"txn":{"appId":"app",
                        "version":1}}),
            json!({"txn":{"appId":"app",
                        "version":-1}})],
         "metadata.action.unique")]
fn commit_local_conflicts_are_rejected(#[case] actions: Vec<Value>, #[case] rule: &str) {
    assert!(has(&inspect(actions), rule, DiagnosticKind::Violation));
}

#[test]
fn readds_allow_metadata_updates_and_negative_txn_versions() {
    // GIVEN: an active physical file and an application-specific transaction version.
    let first = commit(
        0,
        vec![
            json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}}),
            metadata(json!({})),
            add("a"),
            json!({"txn":{"appId":"app","version":5}}),
        ],
    );
    let mut readd = add("a");
    readd["add"]["stats"] = json!("{\"numRecords\":3}");
    readd["add"]["tags"] = json!({"updated":"yes","nullable":null});
    // WHEN: the same identity gets richer metadata and the transaction version decreases.
    let report = inspect_commits(
        &[
            first,
            commit(1, vec![readd, json!({"txn":{"appId":"app","version":-10}})]),
        ],
        1,
        &config(),
    )
    .unwrap();
    // THEN: optional statistics, zero timestamps, and arbitrary txn ordering remain legal.
    no_content_violations(&report);
    assessed(&report, "content.file.unique");
    assessed(&report, "metadata.txn.fields");
}

#[test]
fn surviving_old_adds_are_validated_without_reapplying_commit_local_rules() {
    // GIVEN: malformed file metadata survives into a metadata-only commit.
    let mut old = add("a");
    old["add"]["size"] = json!(-1);
    let first = commit(
        0,
        vec![
            json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}}),
            metadata(json!({})),
            old,
        ],
    );
    // WHEN: the selected commit has no file actions.
    let report = inspect_commits(
        &[
            first,
            commit(1, vec![json!({"txn":{"appId":"x","version":0}})]),
        ],
        1,
        &config(),
    )
    .unwrap();
    // THEN: the surviving add is rejected at its original source version.
    assert!(has(
        &report,
        "content.action.ranges",
        DiagnosticKind::Violation
    ));
    assert!(report.findings().iter().any(|finding| {
        finding.rule == "content.action.ranges"
            && finding
                .primary
                .as_ref()
                .is_some_and(|origin| origin.source.version == 0)
    }));
}

fn row_table(files: Vec<Value>, high: i64) -> RawCommit {
    commit(
        0,
        [
            vec![
                json!({"protocol":{"minReaderVersion":1,"minWriterVersion":7,
            "writerFeatures":["rowTracking","domainMetadata"]}}),
                metadata(json!({})),
                json!({"domainMetadata":{"domain":"delta.rowTracking",
            "configuration":json!({"rowIdHighWaterMark":high}).to_string(),"removed":false}}),
            ],
            files,
        ]
        .concat(),
    )
}

fn tracked(path: &str, base: i64, count: i64, version: i64) -> Value {
    let mut action = add(path);
    action["add"]["baseRowId"] = json!(base);
    action["add"]["defaultRowCommitVersion"] = json!(version);
    action["add"]["stats"] = json!(json!({"numRecords":count}).to_string());
    action
}

#[rstest]
#[case::disjoint(2, 3, false)]
#[case::overlap(1, 3, true)]
#[case::adjacent_zero(2, 0, false)]
fn active_physical_row_id_ranges_must_not_overlap(
    #[case] second: i64,
    #[case] count: i64,
    #[case] invalid: bool,
) {
    let report = inspect_commits(
        &[row_table(
            vec![tracked("a", 0, 2, 0), tracked("b", second, count, 0)],
            10,
        )],
        0,
        &config(),
    )
    .unwrap();
    assert_eq!(
        has(
            &report,
            "content.row-tracking.overlap",
            DiagnosticKind::Violation
        ),
        invalid,
        "{report:#?}"
    );
    if !invalid {
        assessed(&report, "content.row-tracking.overlap");
    }
}

#[rstest]
#[case::base("baseRowId", json!(4))]
#[case::version("defaultRowCommitVersion", json!(1))]
#[case::missing_base("baseRowId", Value::Null)]
#[case::missing_version("defaultRowCommitVersion", Value::Null)]
fn readds_preserve_established_row_defaults(#[case] field: &str, #[case] value: Value) {
    // GIVEN: a tracked path has established defaults.
    let before = row_table(vec![tracked("a", 0, 2, 0)], 10);
    let mut readd = tracked("a", 0, 2, 0);
    readd["add"][field] = value;
    // WHEN: the path is recommitted with a changed or missing default.
    let report = inspect_commits(&[before, commit(1, vec![readd])], 1, &config()).unwrap();
    // THEN: the explicit preservation contract is violated.
    assert!(
        has(
            &report,
            "content.row-tracking.preservation",
            DiagnosticKind::Violation
        ),
        "{report:#?}"
    );
}

#[test]
fn row_tracking_backfill_assigns_defaults_without_requiring_a_remove() {
    // GIVEN: support is added to a table with an untracked active file.
    let before = commit(
        0,
        vec![
            json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}}),
            metadata(json!({})),
            add("a"),
        ],
    );
    // WHEN: a metadata re-add backfills both defaults in the feature-enabling commit.
    let backfill = commit(
        1,
        vec![
            json!({"protocol":{"minReaderVersion":1,
                        "minWriterVersion":7,
                        "writerFeatures":["rowTracking",
                            "domainMetadata"]}}),
            json!({"domainMetadata":{"domain":"delta.rowTracking",
                        "configuration":"{\"rowIdHighWaterMark\":1}",
                        "removed":false}}),
            tracked("a", 0, 2, 1),
        ],
    );
    let report = inspect_commits(&[before, backfill], 1, &config()).unwrap();
    // THEN: no stats-only restriction or invented remove requirement rejects the backfill.
    no_content_violations(&report);
    assessed(&report, "content.row-tracking.preservation");
    assessed(&report, "content.row-tracking.required");
}

#[test]
fn high_water_and_row_ranges_use_physical_counts_even_with_dv() {
    let mut action = tracked("a", i64::MAX - 1, 3, 0);
    action["add"]["deletionVector"] = dv(2);
    let report = inspect_commits(&[row_table(vec![action], i64::MAX)], 0, &config()).unwrap();
    assert!(has(
        &report,
        "content.row-tracking.ranges",
        DiagnosticKind::Violation
    ));
}

#[rstest]
#[case::within(1, 1, false)]
#[case::beyond(2, 1, true)]
fn row_id_high_water_covers_the_complete_file_range(
    #[case] base: i64,
    #[case] high: i64,
    #[case] invalid: bool,
) {
    let report = inspect_commits(
        &[row_table(vec![tracked("a", base, 1, 0)], high)],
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
        "{report:#?}"
    );
    if !invalid {
        assessed(&report, "content.row-tracking.high-water");
    }
}

#[test]
fn incomplete_history_does_not_invent_fresh_row_defaults() {
    // GIVEN: only version five is available; an old path may be recommitted there.
    let mut actions = row_table(vec![tracked("a", 0, 2, 0)], 1);
    actions.version = 5;
    // WHEN: the baseline cannot establish a last add for that path.
    let report = inspect_commits(&[actions], 5, &config()).unwrap();
    // THEN: freshness is unknown, rather than a definite version mismatch.
    assert!(has(
        &report,
        "content.row-tracking.fresh",
        DiagnosticKind::Blocked
    ));
    assert!(!has(
        &report,
        "content.row-tracking.fresh",
        DiagnosticKind::Violation
    ));
}

#[rstest]
#[case::same(false, false)]
#[case::different_with_remove(true, true)]
#[case::different_without_remove(true, false)]
fn dv_identity_controls_replacement_not_cardinality_order(
    #[case] changed: bool,
    #[case] remove: bool,
) {
    // GIVEN: an active DV with cardinality four.
    let mut old = add("a");
    old["add"]["deletionVector"] = dv(4);
    old["add"]["stats"] = json!("{\"numRecords\":10}");
    let before = commit(
        0,
        vec![
            json!({"protocol":{"minReaderVersion":3,
                        "minWriterVersion":7,
                        "readerFeatures":["deletionVectors"],
                        "writerFeatures":["deletionVectors"]}}),
            metadata(json!({"delta.enableDeletionVectors":"true"})),
            old.clone(),
        ],
    );
    let mut new = old.clone();
    new["add"]["deletionVector"]["cardinality"] = json!(2);
    if changed {
        new["add"]["deletionVector"]["offset"] = json!(4);
    }
    let mut actions = vec![new];
    if remove {
        actions.push(json!({"remove":{"path":"a",
                        "dataChange":true,
                        "deletionVector":old["add"]["deletionVector"]}}));
    }
    // WHEN: cardinality decreases, with or without a descriptor identity change.
    let report = inspect_commits(&[before, commit(1, actions)], 1, &config()).unwrap();
    // THEN: a different identity alone requires a matching remove; cardinality need not increase.
    assert_eq!(
        has(&report, "content.file.identity", DiagnosticKind::Violation),
        changed && !remove,
        "{report:#?}"
    );
    if !(changed && !remove) {
        assessed(&report, "content.file.identity");
    }
}

#[rstest]
#[case::no_promise(false, false)]
#[case::promise(true, true)]
fn explicit_writer_promises_apply_only_to_selected_actions(
    #[case] promise: bool,
    #[case] invalid: bool,
) {
    // GIVEN: an old writer omitted stats and used a zero creation time.
    let before = commit(
        0,
        vec![
            json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}}),
            metadata(json!({})),
            add("old"),
        ],
    );
    let selected = commit(1, vec![add("new")]);
    // WHEN: the selected writer output is inspected without adding checker options.
    let report = inspect_commits(&[before.clone(), selected.clone()], 1, &config()).unwrap();
    no_content_violations(&report);
    assessed(&report, "content.action.ranges");
    // THEN: stronger promises apply directly to selected actions; inherited omissions are exempt.
    let actions: Vec<Value> = std::str::from_utf8(&selected.bytes)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let missing_stats = actions
        .iter()
        .filter_map(|action| action.get("add"))
        .any(|add| add.get("stats").is_none_or(Value::is_null));
    let nonpositive_timestamp = actions.iter().any(|action| {
        action.get("add").is_some_and(|add| {
            add.get("modificationTime")
                .and_then(Value::as_i64)
                .is_none_or(|time| time <= 0)
        }) || action.get("remove").is_some_and(|remove| {
            remove
                .get("deletionTimestamp")
                .and_then(Value::as_i64)
                .is_none_or(|time| time <= 0)
        })
    });
    assert_eq!(promise && missing_stats, invalid);
    assert_eq!(promise && nonpositive_timestamp, invalid);
    assert!(
        std::str::from_utf8(&before.bytes)
            .unwrap()
            .lines()
            .any(|line| {
                let action: Value = serde_json::from_str(line).unwrap();
                action.get("add").is_some_and(|add| {
                    add["path"] == "old"
                        && add.get("stats").is_none()
                        && add["modificationTime"] == 0
                })
            })
    );
}

#[test]
fn optional_commit_info_and_custom_operations_are_distinct() {
    let plain = inspect(vec![add("a")]);
    no_content_violations(&plain);
    assessed(&plain, "content.operation");
    assessed(&plain, "content.action.ranges");
    let report = inspect(vec![json!({"commitInfo":{"operation":"CUSTOM WRITER OP"}})]);
    assert!(has(&report, "content.operation", DiagnosticKind::Blocked));
}

#[rstest]
#[case::tight_all_null(10, 0, true, Some(10), false, false)]
#[case::wide_all_null(10, 4, false, Some(10), false, false)]
#[case::tight_zero_live(10, 10, true, None, false, false)]
#[case::wide_zero_live(10, 10, false, None, false, false)]
#[case::zero_file(0, 0, true, None, false, false)]
#[case::wide_uninformative(10, 4, false, Some(6), false, true)]
#[case::wide_intermediate(5, 3, false, Some(2), false, true)]
#[case::tight_non_null(10, 4, true, Some(0), true, false)]
#[case::tight_some_nulls(10, 4, true, Some(2), true, false)]
#[case::wide_non_null(10, 4, false, Some(0), true, false)]
#[case::tight_unknown_nulls(10, 4, true, None, false, true)]
#[case::wide_unknown_nulls(10, 4, false, None, false, true)]
fn meaningless_bounds_do_not_reject_all_null_or_empty_populations(
    #[case] count: i64,
    #[case] cardinality: i64,
    #[case] tight: bool,
    #[case] nulls: Option<i64>,
    #[case] invalid: bool,
    #[case] incomplete: bool,
) {
    // GIVEN: reversed stored bounds, optionally accompanied by all-null or zero-live evidence.
    let mut stats =
        json!({"numRecords":count,"tightBounds":tight,"minValues":{"id":9},"maxValues":{"id":1}});
    if let Some(nulls) = nulls {
        stats["nullCount"] = json!({"id":nulls});
    }
    let mut action = add("a");
    action["add"]["stats"] = json!(stats.to_string());
    action["add"]["deletionVector"] = dv(cardinality);
    // WHEN: the log predicates alone establish whether the bounds carry information.
    let report = inspect_commits(
        &[commit(
            0,
            vec![
                json!({"protocol":{"minReaderVersion":3,
                            "minWriterVersion":7,
                            "readerFeatures":["deletionVectors"],
                            "writerFeatures":["deletionVectors"]}}),
                metadata(json!({"delta.enableDeletionVectors":"true"})),
                action,
            ],
        )],
        0,
        &config(),
    )
    .unwrap();
    // THEN: reversed bounds violate only when log metadata proves a non-null live row.
    assert_eq!(
        has(&report, "content.stats.bounds", DiagnosticKind::Violation),
        invalid,
        "{report:#?}"
    );
    assert_eq!(
        has(&report, "content.stats.bounds", DiagnosticKind::Blocked),
        incomplete,
        "{report:#?}"
    );
    if !invalid && !incomplete {
        assessed(&report, "content.stats.bounds");
    }
}

#[rstest]
#[case::nan("double", "NaN")]
#[case::positive_infinity("double", "Infinity")]
#[case::negative_infinity("float", "-Infinity")]
fn nonfinite_statistic_encoding_requires_writer_evidence(
    #[case] data_type: &str,
    #[case] raw: &str,
) {
    let mut schema_metadata = metadata(json!({}));
    schema_metadata["metaData"]["schemaString"] = json!(
        json!({"type":"struct","fields":[
            {"name":"id","type":data_type,"nullable":true,"metadata":{}}
        ]})
        .to_string()
    );
    let mut action = add("a");
    action["add"]["stats"] = json!(json!({"numRecords":1,"minValues":{"id":raw}}).to_string());
    let report = inspect_commits(
        &[commit(
            0,
            vec![
                json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}}),
                schema_metadata,
                action,
            ],
        )],
        0,
        &config(),
    )
    .unwrap();
    assert!(
        report.coverage().iter().any(|entry| {
            entry.rule == "content.stats.types" && entry.disposition == Disposition::Evaluated
        }),
        "{}",
        report.to_text()
    );
    assert!(!has(
        &report,
        "content.stats.types",
        DiagnosticKind::Violation
    ));
}

#[test]
fn physical_partition_names_and_typed_encodings_follow_column_mapping() {
    // GIVEN: the logical partition name differs from its physical identity.
    let schema = json!({"type":"struct","fields":[
        {"name":"logical","type":"integer","nullable":true,"metadata":{
            "delta.columnMapping.id":1,"delta.columnMapping.physicalName":"physical"}}
    ]});
    let mut table_metadata =
        metadata(json!({"delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":"1"}));
    table_metadata["metaData"]["schemaString"] = json!(schema.to_string());
    table_metadata["metaData"]["partitionColumns"] = json!(["logical"]);
    let mut action = add("a");
    action["add"]["partitionValues"] = json!({"physical":"12"});
    action["add"]["stats"] =
        json!("{\"numRecords\":1,\"minValues\":{\"physical\":12},\"maxValues\":{\"physical\":12}}");
    // WHEN: file metadata names and partition strings use the physical schema.
    let report = inspect_commits(
        &[commit(
            0,
            vec![
                json!({"protocol":{"minReaderVersion":2,"minWriterVersion":5}}),
                table_metadata,
                action,
            ],
        )],
        0,
        &config(),
    )
    .unwrap();
    // THEN: the logical name is not incorrectly required in the file action.
    no_content_violations(&report);
    assessed(&report, "content.partition.schema");
    assessed(&report, "content.partition.encoding");
}

#[test]
fn evolved_schema_does_not_invalidate_obsolete_statistics_fields() {
    // GIVEN: active-file statistics refer to a column in an earlier schema.
    let mut action = add("a");
    action["add"]["stats"] =
        json!("{\"numRecords\":2,\"minValues\":{\"id\":1},\"maxValues\":{\"id\":2}}");
    let before = commit(
        0,
        vec![
            json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}}),
            metadata(json!({})),
            action,
        ],
    );
    let mut evolved = metadata(json!({}));
    evolved["metaData"]["schemaString"] = json!(
        "{\"type\":\"struct\",\"fields\":[{\"name\":\"replacement\",\"type\":\"string\",\"\
         nullable\":true,\"metadata\":{}}]}"
    );
    // WHEN: inspection validates the surviving add using its statistics-emission schema.
    let report = inspect_commits(&[before, commit(1, vec![evolved])], 1, &config()).unwrap();
    // THEN: obsolete statistic keys alone do not prove corruption.
    no_content_violations(&report);
    assessed(&report, "content.stats.schema");
}

#[rstest]
#[case::fractional_reversal(
    "decimal(38,20)",
    r#"{"numRecords":1,
        "nullCount":{"id":0},
        "minValues":{"id":1.00000000000000000002},
        "maxValues":{"id":1.00000000000000000001}}"#,
    false,
    true
)]
#[case::arbitrary_size_reversal(
    "decimal(38,0)",
    r#"{"numRecords":1,
        "nullCount":{"id":0},
        "minValues":{"id":10000000000000000000000000000000000002},
        "maxValues":{"id":10000000000000000000000000000000000001}}"#,
    false,
    true
)]
#[case::signed_integer_reversal(
    "decimal(38,20)",
    r#"{"numRecords":1,"nullCount":{"id":0},"minValues":{"id":2},"maxValues":{"id":1}}"#,
    false,
    true
)]
#[case::unsigned_integer_reversal(
    "decimal(38,0)",
    r#"{"numRecords":1,
        "nullCount":{"id":0},
        "minValues":{"id":18446744073709551615},
        "maxValues":{"id":18446744073709551614}}"#,
    false,
    true
)]
#[case::exact_integer_bounds(
    "decimal(38,20)",
    r#"{"numRecords":1,"nullCount":{"id":0},"minValues":{"id":-1},"maxValues":{"id":1}}"#,
    false,
    false
)]
fn decimal_bounds_require_exact_integer_json_numbers(
    #[case] data_type: &str,
    #[case] raw_stats: &str,
    #[case] incomplete: bool,
    #[case] reversed: bool,
) {
    // GIVEN: original decimal tokens whose significant digits may exceed f64 precision.
    let mut table_metadata = metadata(json!({}));
    table_metadata["metaData"]["schemaString"] = json!(
        json!({"type":"struct","fields":[
            {"name":"id","type":data_type,"nullable":true,"metadata":{}}
        ]})
        .to_string()
    );
    let mut action = add("a");
    action["add"]["stats"] = json!(raw_stats);
    // WHEN: inspection parses the embedded statistics through the public entry point.
    let report = inspect_commits(
        &[commit(
            0,
            vec![
                json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}}),
                table_metadata,
                action,
            ],
        )],
        0,
        &config(),
    )
    .unwrap();
    // THEN: exact decimal tokens preserve reversals without floating-point conversion.
    assert_eq!(
        has(&report, "content.stats.types", DiagnosticKind::Blocked),
        incomplete,
        "{report:#?}"
    );
    assert_eq!(
        has(&report, "content.stats.bounds", DiagnosticKind::Violation),
        reversed,
        "{report:#?}"
    );
    assert!(
        !has(&report, "content.stats.types", DiagnosticKind::Violation),
        "{report:#?}"
    );
    if incomplete {
        assert!(!report.is_success());
    }
    if !incomplete && !reversed {
        assessed(&report, "content.stats.bounds");
    }
}

#[rstest]
#[case::data_change("true", true, true)]
#[case::uppercase_data_change("TRUE", true, true)]
#[case::mixed_case_data_change("TrUe", true, true)]
#[case::rearrangement("true", false, false)]
#[case::uppercase_rearrangement("TRUE", false, false)]
#[case::disabled("false", true, false)]
#[case::uppercase_disabled("FALSE", true, false)]
fn append_only_rejects_selected_data_changing_removes_without_provenance(
    #[case] enabled: &str,
    #[case] data_change: bool,
    #[case] invalid: bool,
    #[values(false, true)] modern: bool,
) {
    // GIVEN: an append-only-capable table and an active file, without commitInfo.
    let protocol = if modern {
        json!({"protocol":{"minReaderVersion":1,
                    "minWriterVersion":7,
                    "writerFeatures":["appendOnly"]}})
    } else {
        json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}})
    };
    let before = commit(
        0,
        vec![
            protocol,
            metadata(json!({"delta.appendOnly":enabled})),
            add("old"),
        ],
    );
    let mut rewritten = add("new");
    rewritten["add"]["dataChange"] = json!(data_change);
    // WHEN: the selected commit removes that file and optionally rearranges its rows.
    let report = inspect_commits(
        &[
            before,
            commit(
                1,
                vec![
                    json!({"remove":{"path":"old","dataChange":data_change}}),
                    rewritten,
                ],
            ),
        ],
        1,
        &config(),
    )
    .unwrap();
    // THEN: only data-changing removes while append-only is active violate this contract.
    assert_eq!(
        has(&report, "content.append-only", DiagnosticKind::Violation),
        invalid,
        "{report:#?}"
    );
    if !invalid {
        no_content_violations(&report);
    }
    if !invalid {
        assessed(&report, "content.append-only");
    }
}

#[rstest]
#[case::preserved(None, Value::Null, None)]
#[case::changed_base(Some("baseRowId"), json!(4), Some("content.row-tracking.preservation"))]
#[case::changed_version(Some("defaultRowCommitVersion"),
         json!(2),
         Some("content.row-tracking.preservation"))]
#[case::changed_size(Some("size"), json!(11), Some("content.file.identity"))]
fn restoring_removed_paths_preserves_historical_defaults_and_physical_attributes(
    #[case] field: Option<&str>,
    #[case] value: Value,
    #[case] violation: Option<&str>,
) {
    // GIVEN: a tracked physical file was added at version zero and removed at version one.
    let original = tracked("a", 0, 2, 0);
    let before = row_table(vec![original.clone()], 10);
    let removed = commit(
        1,
        vec![json!({"remove":{"path":"a","dataChange":true,
        "baseRowId":0,"defaultRowCommitVersion":0}})],
    );
    let mut restored = original;
    if let Some(field) = field {
        restored["add"][field] = value;
    }
    // WHEN: RESTORE recommits the path after it has left the active set.
    let report = inspect_commits(
        &[
            before,
            removed,
            commit(
                2,
                vec![json!({"commitInfo":{"operation":"RESTORE"}}), restored],
            ),
        ],
        2,
        &config(),
    )
    .unwrap();
    // THEN: history establishes preservation rather than a fresh allocation at version two.
    assert!(
        !has(
            &report,
            "content.row-tracking.fresh",
            DiagnosticKind::Violation
        ),
        "{report:#?}"
    );
    if let Some(rule) = violation {
        assert!(has(&report, rule, DiagnosticKind::Violation), "{report:#?}");
    } else {
        no_content_violations(&report);
        assessed(&report, "content.row-tracking.preservation");
        assert!(!has(
            &report,
            "content.row-tracking.reservation",
            DiagnosticKind::Blocked
        ));
    }
}

fn metadata_with_type(data_type: &str) -> Value {
    let mut table_metadata = metadata(json!({}));
    table_metadata["metaData"]["schemaString"] = json!(
        json!({"type":"struct","fields":[
            {"name":"id","type":data_type,"nullable":true,"metadata":{}}
        ]})
        .to_string()
    );
    table_metadata
}

#[rstest]
fn inherited_date_statistics_keep_their_original_schema_after_widening(
    #[values("inherited", "readd", "restore")] lifecycle: &str,
) {
    // GIVEN: original DATE statistics whose raw strings do not encode timestamp_ntz values.
    let mut original = add("a");
    original["add"]["stats"] = json!(
        "{\"numRecords\":1,\"minValues\":{\"id\":\"2000-01-01\"},\"maxValues\":{\"id\":\"\
         2001-01-01\"}}"
    );
    let before = commit(
        0,
        vec![
            json!({"protocol":{"minReaderVersion":3,
                        "minWriterVersion":7,
                        "readerFeatures":["timestampNtz",
                            "typeWidening"],
                        "writerFeatures":["timestampNtz",
                            "typeWidening"]}}),
            metadata_with_type("date"),
            original.clone(),
        ],
    );
    let mut commits = vec![before];
    if lifecycle == "restore" {
        commits.push(commit(
            1,
            vec![json!({"remove":{"path":"a","dataChange":true}})],
        ));
    }
    let version = commits.len() as u64;
    let mut selected = vec![metadata_with_type("timestamp_ntz")];
    if lifecycle != "inherited" {
        selected.push(original);
    }
    commits.push(commit(version, selected));
    // WHEN: the file survives or is recommitted with unchanged statistics after widening.
    let report = inspect_commits(&commits, version, &config()).unwrap();
    // THEN: unknown associations do not manufacture encoding errors; counts remain independent.
    no_content_violations(&report);
    if lifecycle == "inherited" {
        assessed(&report, "content.stats.schema");
    } else {
        assert!(has(
            &report,
            "content.stats.schema",
            DiagnosticKind::Blocked
        ));
        assert!(report.coverage().iter().any(|entry| {
            entry.rule == "content.stats.counts" && entry.disposition == Disposition::Evaluated
        }));
    }
}

#[rstest]
fn obsolete_column_bounds_are_still_checked_against_their_emission_schema(
    #[values(false, true)] readd: bool,
) {
    // GIVEN: a surviving file has reversed bounds in an original column.
    let mut original = add("a");
    original["add"]["stats"] = json!(
        "{\"numRecords\":1,\"nullCount\":{\"id\":0},\"minValues\":{\"id\":2},\"maxValues\":{\"id\"\
         :1}}"
    );
    let original_bytes = original.to_string().into_bytes();
    let before = commit(
        0,
        vec![
            json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}}),
            metadata(json!({})),
            original.clone(),
        ],
    );
    let mut evolved = metadata(json!({}));
    evolved["metaData"]["schemaString"] = json!(
        "{\"type\":\"struct\",\"fields\":[{\"name\":\"replacement\",\"type\":\"string\",\"\
         nullable\":true,\"metadata\":{}}]}"
    );
    let mut selected = vec![evolved];
    if readd {
        selected.push(original);
    }
    // WHEN: metadata drops the column, optionally recommitting the same statistics.
    let commits = [before, commit(1, selected)];
    let report = inspect_commits(&commits, 1, &config()).unwrap();
    // THEN: inherited files retain their emission type; a readd under changed metadata is unbound.
    if readd {
        let original = inspect_commits(&commits, 0, &config()).unwrap();
        assert!(
            has(&original, "content.stats.bounds", DiagnosticKind::Violation),
            "{}",
            original.to_text()
        );
        assert!(original.sources().iter().any(|source| {
            source.id.version == 0 && source.id.first_line == 3 && source.bytes == original_bytes
        }));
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
        assert!(
            has(&report, "content.stats.bounds", DiagnosticKind::Violation),
            "{report:#?}"
        );
    }
}

fn clustered_table(table_metadata: Value, paths: Value, files: Vec<Value>) -> RawCommit {
    commit(
        0,
        [
            vec![
                json!({"protocol":{"minReaderVersion":3,"minWriterVersion":7,
            "readerFeatures":["deletionVectors"],
                "writerFeatures":["clustering",
                "domainMetadata",
                "deletionVectors"]}}),
                table_metadata,
                json!({"domainMetadata":{"domain":"delta.clustering",
            "configuration":json!({"clusteringColumns":paths}).to_string(),"removed":false}}),
            ],
            files,
        ]
        .concat(),
    )
}

#[rstest]
#[case::missing_file_stats(None, None, Some("content.stats.clustering"))]
#[case::missing_column_stats(Some(json!({"numRecords":1})), None, Some("content.stats.clustering"))]
#[case::missing_nulls(Some(json!({"numRecords":1,
                    "minValues":{"id":1},
                    "maxValues":{"id":1}})),
         None,
         Some("content.stats.clustering"))]
#[case::missing_min(Some(json!({"numRecords":1,
                    "nullCount":{"id":0},
                    "maxValues":{"id":1}})),
         None,
         Some("content.stats.clustering"))]
#[case::complete(Some(json!({"numRecords":1,
                    "nullCount":{"id":0},
                    "minValues":{"id":1},
                    "maxValues":{"id":1}})),
         None,
         None)]
#[case::all_null(Some(json!({"numRecords":1,"nullCount":{"id":1}})), None, None)]
#[case::empty(Some(json!({"numRecords":0})), None, None)]
#[case::tight_all_null_dv(Some(json!({"numRecords":10,"nullCount":{"id":6}})), Some(4), None)]
#[case::wide_all_null_dv(Some(json!({"numRecords":10,
                    "tightBounds":false,
                    "nullCount":{"id":10}})),
         Some(4),
         None)]
#[case::wide_intermediate_dv(Some(json!({"numRecords":10,
                    "tightBounds":false,
                    "nullCount":{"id":6}})),
         Some(4),
         Some("content.stats.clustering"))]
#[case::zero_live_dv(Some(json!({"numRecords":10})), Some(10), None)]
fn clustering_requires_file_and_column_statistics_for_selected_and_active_adds(
    #[case] stats: Option<Value>,
    #[case] cardinality: Option<i64>,
    #[case] violation: Option<&str>,
    #[values(false, true)] inherited: bool,
) {
    // GIVEN: an add written for a table clustered on id, with optional DV and statistics.
    let mut action = add("a");
    if let Some(stats) = stats {
        action["add"]["stats"] = json!(stats.to_string());
    }
    if let Some(cardinality) = cardinality {
        action["add"]["deletionVector"] = dv(cardinality);
    }
    let mut commits = vec![clustered_table(
        metadata(json!({"delta.enableDeletionVectors":"true"})),
        json!([["id"]]),
        vec![action],
    )];
    if inherited {
        commits.push(commit(1, vec![json!({"txn":{"appId":"x","version":0}})]));
    }
    // WHEN: content inspection reaches either the selected add or its inherited active state.
    let report = inspect_commits(&commits, u64::from(inherited), &config()).unwrap();
    // THEN: per-column coverage is required except where all-null or empty evidence suffices.
    if let Some(rule) = violation {
        assert!(has(&report, rule, DiagnosticKind::Violation), "{report:#?}");
    } else {
        no_content_violations(&report);
        assessed(&report, "content.stats.clustering");
    }
}

#[rstest]
fn adding_clustering_columns_requires_statistics_on_inherited_files(
    #[values(false, true)] backfill: bool,
) {
    // GIVEN: an existing clustered file has statistics only for the original clustering column.
    let mut table_metadata = metadata(json!({"delta.enableDeletionVectors":"true"}));
    table_metadata["metaData"]["schemaString"] = json!(
        json!({"type":"struct","fields":[
            {"name":"id","type":"long","nullable":true,"metadata":{}},
            {"name":"extra","type":"long","nullable":true,"metadata":{}}
        ]})
        .to_string()
    );
    let mut action = add("a");
    action["add"]["stats"] = json!(
        "{\"numRecords\":1,\"nullCount\":{\"id\":0},\"minValues\":{\"id\":1},\"maxValues\":{\"id\"\
         :1}}"
    );
    let before = clustered_table(table_metadata, json!([["id"]]), vec![action.clone()]);
    let mut selected = vec![json!({"domainMetadata":{"domain":"delta.clustering",
        "configuration":"{\"clusteringColumns\":[[\"id\"],[\"extra\"]]}","removed":false}})];
    if backfill {
        action["add"]["stats"] = json!(
            "{\"numRecords\":1,\"nullCount\":{\"id\":0,\"extra\":1},\"minValues\":{\"id\":1},\"\
             maxValues\":{\"id\":1}}"
        );
        selected.push(action);
    }
    // WHEN: an additional column becomes a clustering column, optionally backfilling its stats.
    let report = inspect_commits(&[before, commit(1, selected)], 1, &config()).unwrap();
    // THEN: all active files need coverage; an all-null backfill can omit its uninformative bounds.
    assert_eq!(
        has(
            &report,
            "content.stats.clustering",
            DiagnosticKind::Violation
        ),
        !backfill,
        "{report:#?}"
    );
    if backfill {
        no_content_violations(&report);
        assessed(&report, "content.stats.clustering");
    }
}

#[rstest]
#[case::suspended("true", false)]
#[case::uppercase_suspended("TRUE", false)]
#[case::unsuspended("false", true)]
#[case::uppercase_unsuspended("FALSE", true)]
fn row_tracking_suspension_is_case_insensitive(#[case] suspended: &str, #[case] required: bool) {
    // GIVEN: supported row tracking and a Boolean suspension property in either case.
    let table = commit(
        0,
        vec![
            json!({"protocol":{"minReaderVersion":1,"minWriterVersion":7,
            "writerFeatures":["rowTracking","domainMetadata"]}}),
            metadata(
                json!({"delta.rowTrackingSuspended":suspended,"delta.enableRowTracking":"FALSE"}),
            ),
            json!({"domainMetadata":{"domain":"delta.rowTracking",
                        "configuration":"{\"rowIdHighWaterMark\":-1}",
                        "removed":false}}),
            add("a"),
        ],
    );
    // WHEN: a selected add omits row-tracking defaults.
    let report = inspect_commits(&[table], 0, &config()).unwrap();
    // THEN: defaults are required exactly when assignment is unsuspended, regardless of case.
    assert_eq!(
        has(
            &report,
            "content.row-tracking.required",
            DiagnosticKind::Violation
        ),
        required,
        "{report:#?}"
    );
    if !required {
        no_content_violations(&report);
        assessed(&report, "content.row-tracking.required");
    }
}

#[rstest]
#[case::enabled("true", true)]
#[case::uppercase_enabled("TRUE", true)]
#[case::disabled("false", false)]
#[case::uppercase_disabled("FALSE", false)]
fn row_tracking_enablement_checks_inherited_defaults_case_insensitively(
    #[case] enabled: &str,
    #[case] required: bool,
) {
    // GIVEN: an untracked file was added while row-tracking assignment was suspended.
    let before = commit(
        0,
        vec![
            json!({"protocol":{"minReaderVersion":1,"minWriterVersion":7,
            "writerFeatures":["rowTracking","domainMetadata"]}}),
            metadata(json!({"delta.rowTrackingSuspended":"true"})),
            json!({"domainMetadata":{"domain":"delta.rowTracking",
                        "configuration":"{\"rowIdHighWaterMark\":-1}",
                        "removed":false}}),
            add("a"),
        ],
    );
    let selected = metadata(json!({
        "delta.rowTrackingSuspended":"FALSE", "delta.enableRowTracking":enabled,
        "delta.rowTracking.materializedRowIdColumnName":"row_id",
        "delta.rowTracking.materializedRowCommitVersionColumnName":"row_commit"
    }));
    // WHEN: a metadata-only commit optionally enables row tracking without backfilling the file.
    let report = inspect_commits(&[before, commit(1, vec![selected])], 1, &config()).unwrap();
    // THEN: every enabled spelling requires defaults on inherited files.
    assert_eq!(
        has(
            &report,
            "content.row-tracking.required",
            DiagnosticKind::Violation
        ),
        required,
        "{report:#?}"
    );
    if !required {
        no_content_violations(&report);
        assessed(&report, "content.row-tracking.required");
    }
}

#[rstest]
#[case::enabled("true", false)]
#[case::uppercase_enabled("TRUE", false)]
#[case::disabled("false", true)]
#[case::uppercase_disabled("FALSE", true)]
fn file_feature_enablement_is_case_insensitive(
    #[case] enabled: &str,
    #[case] invalid: bool,
    #[values("dv", "cdf")] feature: &str,
) {
    // GIVEN: protocol support and a Boolean feature property in either case.
    let (key, rule, action) = if feature == "dv" {
        let mut action = add("a");
        action["add"]["deletionVector"] = dv(0);
        action["add"]["stats"] = json!("{\"numRecords\":1}");
        ("delta.enableDeletionVectors", "content.dv.creation", action)
    } else {
        (
            "delta.enableChangeDataFeed",
            "content.cdc.feature",
            json!({"cdc":{"path":"change.parquet",
                        "partitionValues":{},
                        "size":10,
                        "dataChange":false}}),
        )
    };
    let table = commit(
        0,
        vec![
            json!({"protocol":{"minReaderVersion":3,"minWriterVersion":7,
            "readerFeatures":["deletionVectors"],
                "writerFeatures":["deletionVectors",
                "changeDataFeed"]}}),
            metadata(json!({(key):enabled})),
            action,
        ],
    );
    // WHEN: the selected action requires the corresponding feature to be enabled.
    let report = inspect_commits(&[table], 0, &config()).unwrap();
    // THEN: uppercase true does not cause false violations, and uppercase false stays disabled.
    assert_eq!(
        has(&report, rule, DiagnosticKind::Violation),
        invalid,
        "{report:#?}"
    );
    if !invalid {
        assert!(!has(&report, rule, DiagnosticKind::Violation));
        assessed(
            &report,
            if feature == "dv" {
                "content.dv.creation"
            } else {
                rule
            },
        );
    }
    if feature == "cdf" {
        assert!(has(
            &report,
            "content.cdc.rearrangement",
            DiagnosticKind::Violation
        ));
    }
}

#[rstest]
#[case::missing_population(
    json!({"minValues":{"id":2},"maxValues":{"id":1}}), true
)]
#[case::missing_row_count(
    json!({"nullCount":{"id":0},"minValues":{"id":2},"maxValues":{"id":1}}), true
)]
#[case::missing_null_count(
    json!({"numRecords":5,"minValues":{"id":2},"maxValues":{"id":1}}), true
)]
#[case::ordered_without_population(
    json!({"minValues":{"id":1},"maxValues":{"id":2}}), false
)]
fn reversed_bounds_need_population_evidence_to_prove_invalidity(
    #[case] stats: Value,
    #[case] incomplete: bool,
) {
    // GIVEN: optional counts do not prove whether any non-null rows exist.
    let mut action = add("a");
    action["add"]["stats"] = json!(stats.to_string());
    // WHEN: inspection compares typed statistics without assuming a nonempty population.
    let report = inspect(vec![action]);
    // THEN: reversed bounds are a gap, while ordered bounds satisfy the conditional constraint.
    assert_eq!(
        has(&report, "content.stats.bounds", DiagnosticKind::Blocked),
        incomplete,
        "{report:#?}"
    );
    assert!(
        !has(&report, "content.stats.bounds", DiagnosticKind::Violation),
        "{report:#?}"
    );
    if !incomplete {
        assert!(!has(
            &report,
            "content.stats.bounds",
            DiagnosticKind::Violation
        ));
        assessed(&report, "content.stats.bounds");
    }
}

fn assessed(report: &Report, rule: &str) {
    assert!(
        report.coverage().iter().any(|coverage| {
            coverage.rule == rule
                && matches!(
                    coverage.disposition,
                    Disposition::Evaluated | Disposition::Inapplicable
                )
        }),
        "{rule} must be assessed: {}",
        report.to_text()
    );
}
