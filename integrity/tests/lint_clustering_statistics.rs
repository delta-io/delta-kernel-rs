pub mod common;

use std::io::Cursor;
use std::sync::Arc;

use common::RuleObservations;
use delta_integrity::lint::{self, Config, RawCommit as Commit};
use delta_kernel::actions::get_all_actions_schema;
use delta_kernel::arrow::datatypes::Schema;
use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use serde_json::{Value, json};

const RULE: &str = "content.stats.clustering";

#[rstest::rstest]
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
    let report = observe(&[before, commit(1, selected)], 1);
    // THEN: all active files need coverage; an all-null backfill can omit its uninformative bounds.
    assert_eq!(report.has_violations(), !backfill, "{report:#?}");
    if backfill {
        no_content_violations(&report);
    } else {
        assert!(
            report
                .findings()
                .iter()
                .filter(|d| d.kind == lint::DiagnosticKind::Violation)
                .all(|d| {
                    d.primary.as_ref().is_some_and(|p| p.source.version == 0
                && matches!(p.path.first(), Some(lint::PathSegment::Key(key)) if key == "add"))
                }),
            "{}",
            report.to_text()
        );
    }
}

#[rstest::rstest]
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
    let report = observe(&commits, u64::from(inherited));
    // THEN: per-column coverage is required except where all-null or empty evidence suffices.
    if let Some(rule) = violation {
        assert_eq!(rule, RULE);
        assert!(report.has_violations(), "{}", report.to_text());
    } else {
        no_content_violations(&report);
    }
}

#[rstest::rstest]
#[case::missing(None, None, true, false)]
#[case::null(Some(Value::Null), None, true, false)]
#[case::unreadable(Some(json!("[")), None, false, true)]
#[case::object_instead_of_string(Some(json!({})), None, false, true)]
#[case::missing_count(Some(json!("{}")), None, true, true)]
#[case::null_count(Some(json!(r#"{"numRecords":null}"#)), None, true, true)]
#[case::string_count(Some(json!(r#"{"numRecords":"1"}"#)), None, false, true)]
#[case::fraction_count(Some(json!(r#"{"numRecords":1.5}"#)), None, false, true)]
#[case::unknown_dv(
    Some(json!(r#"{"numRecords":10,"nullCount":{"id":0}}"#)),
    Some(json!({})),
    false,
    true,
)]
#[case::null_deleted(
    Some(json!(r#"{"numRecords":10,"nullCount":{"id":0}}"#)),
    Some(json!({"cardinality":null})),
    false,
    true,
)]
#[case::negative_deleted(
    Some(json!(r#"{"numRecords":10,"nullCount":{"id":0}}"#)),
    Some(json!({"cardinality":-1})),
    false,
    true,
)]
#[case::null_dv(
    Some(json!(r#"{"numRecords":1,"nullCount":{"id":0}}"#)),
    Some(Value::Null),
    true,
    false,
)]
fn source_absence_and_unknown_populations_are_distinct(
    #[case] stats: Option<Value>,
    #[case] deletion: Option<Value>,
    #[case] violation: bool,
    #[case] gap: bool,
) {
    // GIVEN: a live clustering file has a known omission or uncertain population evidence.
    let mut action = add("a");
    if let Some(stats) = stats {
        action["add"]["stats"] = stats;
    }
    if let Some(deletion) = deletion {
        action["add"]["deletionVector"] = deletion;
    }
    // WHEN: the complete public pipeline evaluates its resulting live-file obligations.
    let report = observe(&[table(vec![action])], 0);
    // THEN: only proven omissions violate, while unavailable dependent inputs remain gaps.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(!report.is_complete(), gap, "{}", report.to_text());
}

#[rstest::rstest]
#[case::unknown_nulls(
    r#"{"numRecords":1,"nullCount":{"id":"bad"},"maxValues":{"id":1}}"#,
    false
)]
#[case::unknown_min(
    r#"{"numRecords":1,"nullCount":{"id":0},"minValues":{"id":true}}"#,
    true
)]
#[case::duplicate_min(
    r#"{"numRecords":1,"nullCount":{"id":0},"minValues":{"id":1,"id":2}}"#,
    true
)]
#[case::duplicate_min_container(
    r#"{"numRecords":1,"nullCount":{"id":0},"minValues":{"id":1},"minValues":{"id":2}}"#,
    true
)]
#[case::unknown_tightness_but_nonnull(
    r#"{"numRecords":1,"tightBounds":"bad","nullCount":{"id":0}}"#,
    true
)]
#[case::unknown_tightness_allnull_possible(
    r#"{"numRecords":1,"tightBounds":"bad","nullCount":{"id":1}}"#,
    false
)]
fn unknown_leaves_preserve_independent_missing_bounds(
    #[case] stats: &str,
    #[case] violation: bool,
) {
    // GIVEN: one uncertain leaf coexists with an independently absent bound.
    // WHEN: the clustering query visits both bound fields independently.
    let report = observe(&[table(vec![with_stats(json!(stats))])], 0);
    // THEN: uncertainty survives alongside any separately proven missing maximum/minimum.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(
        !report.is_complete(),
        !stats.contains("tightBounds") || !violation,
        "{}",
        report.to_text()
    );
}

#[rstest::rstest]
#[case::missing(Value::Null, true, false)]
#[case::malformed(json!("["), false, true)]
#[case::missing_bounds(json!(r#"{"numRecords":1,"nullCount":{"id":0}}"#), true, false)]
#[case::complete(
    json!(r#"{"numRecords":1,"nullCount":{"id":0},"minValues":{"id":1},"maxValues":{"id":1}}"#),
    false,
    false,
)]
#[case::all_null(json!(r#"{"numRecords":1,"nullCount":{"id":1}}"#), false, false)]
#[case::empty(json!(r#"{"numRecords":0}"#), false, false)]
fn raw_and_native_resulting_files_share_presence_semantics(
    #[case] stats: Value,
    #[case] violation: bool,
    #[case] gap: bool,
    #[values(false, true)] native: bool,
) {
    // GIVEN: both supported frontends receive the same clustering file and governing domain.
    let input = table(vec![with_stats(stats)]);
    // WHEN: the actual adapter advances replay before dispatching the same finished requirement.
    let report = adapter(&input, native);
    // THEN: source uncertainty and population exceptions retain their distinct outcomes.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(!report.is_complete(), gap, "{}", report.to_text());
    if native {
        assert!(
            report
                .findings()
                .iter()
                .flat_map(|d| d.primary.iter().chain(&d.related))
                .all(|origin| origin.span.is_none())
        );
    }
}

#[rstest::rstest]
#[case::nested(
    json!([{"name":"outer","type":{"type":"struct","fields":[
    {"name":"id","type":"long","nullable":true,"metadata":{}}
]},"nullable":true,"metadata":{}}]),
    json!([["outer","id"]]),
    json!({"outer":{"id":0}}),
    json!({"outer":{"id":1}}),
    false,
)]
#[case::literal_dot(
    json!([{"name":"a.b","type":"long","nullable":true,"metadata":{}}]),
    json!([["a.b"]]),
    json!({"a.b":0}),
    json!({"a.b":1}),
    false,
)]
#[case::mapped_dot(json!([{"name":"logical","type":"long","nullable":true,"metadata":{
    "delta.columnMapping.id":1,"delta.columnMapping.physicalName":"p.id"
}}]), json!([["p.id"]]), json!({"p.id":0}), json!({"p.id":1}), true)]
fn clustering_paths_preserve_physical_segments(
    #[case] fields: Value,
    #[case] paths: Value,
    #[case] nulls: Value,
    #[case] values: Value,
    #[case] mapped: bool,
    #[values(false, true)] missing: bool,
) {
    // GIVEN: clustering references distinguish nested segments, literal dots and mapped names.
    let mut md = metadata(json!({"delta.enableDeletionVectors":"true"}));
    md["metaData"]["schemaString"] = json!({"type":"struct","fields":fields}).to_string().into();
    if mapped {
        md["metaData"]["configuration"]["delta.columnMapping.mode"] = json!("name");
    }
    let mut stats = json!({"numRecords":1,"nullCount":nulls});
    if !missing {
        stats["minValues"] = values.clone();
        stats["maxValues"] = values;
    }
    let input = clustered_table(md, paths, vec![with_stats(json!(stats.to_string()))]);
    // WHEN: shared resolution joins physical domain segments to the cached emission schema.
    let report = observe(&[input], 0);
    // THEN: only the missing informative bounds violate; no dot splitting or logical-name fallback.
    assert_eq!(report.has_violations(), missing, "{}", report.to_text());
    assert!(report.is_complete(), "{}", report.to_text());
}

#[rstest::rstest]
#[case::null_part(json!([["id"],[null]]))]
#[case::empty_path(json!([["id"],[]]))]
#[case::duplicate_path(json!([["id"],["id"]]))]
fn unknown_domain_references_do_not_erase_qualified_siblings(
    #[case] paths: Value,
    #[values(false, true)] corrupt: bool,
) {
    // GIVEN: a valid clustering reference sits beside an unqualified/invalid domain reference.
    let mut stats = json!({"numRecords":1,"nullCount":{"id":0}});
    if !corrupt {
        stats["minValues"] = json!({"id":1});
        stats["maxValues"] = json!({"id":1});
    }
    let input = clustered_table(
        metadata(json!({})),
        paths,
        vec![with_stats(json!(stats.to_string()))],
    );
    // WHEN: known paths are checked without treating the unknown domain remainder as empty.
    let report = observe(&[input], 0);
    // THEN: a malformed dependency is a Gap, alongside a separately missing sibling bound.
    assert_eq!(report.has_violations(), corrupt, "{}", report.to_text());
    assert!(!report.is_complete(), "{}", report.to_text());
}

#[rstest::rstest]
#[case::null_columns("null")]
#[case::unreadable("[")]
#[case::wrong_columns(r#"{"clusteringColumns":true}"#)]
fn unknown_domains_do_not_hide_known_missing_file_statistics(
    #[case] configuration: &str,
    #[values(false, true)] missing: bool,
) {
    // GIVEN: only domain interpretation is unavailable; the file statistics source is independent.
    let mut input = table(vec![if missing {
        add("a")
    } else {
        with_stats(json!(r#"{"numRecords":1,"nullCount":{"id":1}}"#))
    }]);
    let text = String::from_utf8(input.bytes).unwrap();
    let mut rows: Vec<Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    rows[2]["domainMetadata"]["configuration"] = json!(configuration);
    input = commit(0, rows);
    // WHEN: the resulting-state query requests only the dependencies of each obligation.
    let report = observe(&[input], 0);
    // THEN: missing file stats remain a contradiction and column interpretation remains Gap.
    assert_eq!(report.has_violations(), missing, "{}", report.to_text());
    assert!(!report.is_complete(), "{}", report.to_text());
}

#[test]
fn removed_files_do_not_acquire_live_clustering_obligations() {
    // GIVEN: an old file with no stats is removed before the selected snapshot.
    let before = table(vec![add("a")]);
    let after = commit(1, vec![json!({"remove":{"path":"a","dataChange":true}})]);
    // WHEN: only the resulting live-file population is selected.
    let report = observe(&[before, after], 1);
    // THEN: retained tombstones never receive live-file requirements.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(report.is_complete(), "{}", report.to_text());
}

#[test]
fn historical_physical_count_does_not_supply_missing_own_num_records() {
    // GIVEN: the immutable physical origin has a count, but a stats re-add omits its own count.
    let before = table(vec![with_stats(json!(
        r#"{"numRecords":1,"nullCount":{"id":1}}"#
    ))]);
    let after = commit(1, vec![with_stats(json!("{}"))]);
    // WHEN: replay preserves physical-origin evidence independently from the new stats document.
    let report = observe(&[before, after], 1);
    // THEN: the new document's omission still violates at its original version-1 field.
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.kind == lint::DiagnosticKind::Violation
                && d.primary.as_ref().is_some_and(|p| p.source.version == 1
                    && p.path
                        .iter()
                        .any(|part| part == &lint::PathSegment::Key("stats".into())))),
        "{}",
        report.to_text()
    );
}

#[test]
fn open_file_enumeration_keeps_known_file_contradictions() {
    // GIVEN: a history gap precedes independently established P&M/domain and a new missing-stats
    // file.
    let before = table(vec![add("old")]);
    let mut after = table(vec![add("new")]);
    after.version = 2;
    after.source = format!("{:020}.json", 2);
    // WHEN: the selected live population is incomplete but contains a known offending file.
    let report = observe(&[before, after], 2);
    // THEN: both the precise file contradiction and incomplete-population Gap survive.
    assert!(report.has_violations(), "{}", report.to_text());
    assert!(!report.is_complete(), "{}", report.to_text());
}

#[test]
fn original_bytes_and_sources_outlive_the_input_commits() {
    // GIVEN: a clustering file lacks a required bound in owned original bytes.
    let input = table(vec![with_stats(json!(
        r#"{"numRecords":1,"nullCount":{"id":0}}"#
    ))]);
    let bytes = input.bytes.clone();
    // WHEN: input handles are dropped after inspection.
    let report = observe(&[input], 0);
    // THEN: every location resolves to retained bytes and the offending Add remains primary.
    assert!(
        report
            .sources()
            .iter()
            .filter(|source| !source.bytes.is_empty())
            .all(|source| {
                bytes
                    .windows(source.bytes.len())
                    .any(|part| part == source.bytes)
            })
    );
    assert!(
        report
            .sources()
            .iter()
            .any(|source| source.bytes.starts_with(b"{\"add\":"))
    );
    assert!(
        report
            .findings()
            .iter()
            .filter(|d| d.kind == lint::DiagnosticKind::Violation)
            .all(|d| d
                .primary
                .as_ref()
                .is_some_and(|p| report.sources().iter().any(|s| s.id == p.source)))
    );
    assert!(
        report
            .full
            .coverage()
            .iter()
            .any(|c| c.rule == "content.stats.required"
                && c.disposition == lint::Disposition::Unimplemented)
    );
}

#[rstest::rstest]
#[case::tight(r#"{"numRecords":1,"nullCount":{"id":2}}"#, true)]
#[case::wide(r#"{"numRecords":1,"tightBounds":false,"nullCount":{"id":2}}"#, false)]
fn invalid_null_populations_cannot_disprove_the_all_null_exception(
    #[case] stats: &str,
    #[case] null_violation: bool,
) {
    // GIVEN: invalid tight counts and uninformative wide counts cannot prove non-null rows.
    // WHEN: missing clustering bounds are evaluated beside the independent count policy.
    let report = observe(&[table(vec![with_stats(json!(stats))])], 0);
    // THEN: clustering retains its Gap; only the tight invalid count is a contradiction.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(!report.is_complete(), "{}", report.to_text());
    assert_eq!(
        report
            .full
            .findings()
            .iter()
            .any(|d| d.rule == "content.stats.null-count"
                && d.kind == lint::DiagnosticKind::Violation),
        null_violation
    );
}

#[rstest::rstest]
fn ambiguous_domains_only_block_dependent_column_requirements(
    #[values(false, true)] missing: bool,
) {
    // GIVEN: two original domain updates disagree while file-statistics presence is independent.
    let input = table(vec![if missing {
        add("a")
    } else {
        with_stats(json!(r#"{"numRecords":1,"nullCount":{"id":1}}"#))
    }]);
    let mut rows: Vec<Value> = String::from_utf8(input.bytes)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    rows.insert(
        3,
        json!({"domainMetadata":{"domain":"delta.clustering",
        "configuration":"{\"clusteringColumns\":[]}","removed":false}}),
    );
    // WHEN: neither duplicate domain is selected as the winner.
    let report = observe(&[commit(0, rows)], 0);
    // THEN: the uncertainty remains alongside any independently missing file statistics.
    assert_eq!(report.has_violations(), missing, "{}", report.to_text());
    assert!(!report.is_complete(), "{}", report.to_text());
}

#[test]
fn duplicate_counts_and_deletion_cardinalities_are_not_resolved_by_selection() {
    // GIVEN: population duplicates coexist with a second known live file missing statistics.
    let mut action = with_stats(json!(
        r#"{"numRecords":10,"numRecords":20,"nullCount":{"id":0}}"#
    ));
    action["add"]["deletionVector"] = dv(4);
    let mut input = table(vec![action, add("b")]);
    input.bytes = String::from_utf8(input.bytes)
        .unwrap()
        .replace("\"cardinality\":4", "\"cardinality\":4,\"cardinality\":5")
        .into_bytes();
    // WHEN: shared qualification retains every duplicate and every independent file.
    let report = observe(&[input], 0);
    // THEN: the second file violates without manufacturing usable counts from the first.
    assert_eq!(
        report
            .findings()
            .iter()
            .filter(|d| d.kind == lint::DiagnosticKind::Violation)
            .count(),
        1,
        "{}",
        report.to_text()
    );
    assert!(!report.is_complete(), "{}", report.to_text());
}

#[rstest::rstest]
#[case::unsupported(json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}}), false)]
#[case::unknown(
    json!({"protocol":{"minReaderVersion":3,"minWriterVersion":null,
        "writerFeatures":["clustering"]}}),
    true,
)]
fn clustering_support_is_a_local_prerequisite(#[case] protocol: Value, #[case] gap: bool) {
    // GIVEN: a missing-stats file is governed by proven absent or unavailable clustering support.
    let input = table(vec![add("a")]);
    let mut rows: Vec<Value> = String::from_utf8(input.bytes)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    rows[0] = protocol;
    // WHEN: applicability is resolved independently from domain/table-configuration construction.
    let report = observe(&[commit(0, rows)], 0);
    // THEN: unknown support is Gap, never a guessed active feature or missing-statistics Violation.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert_eq!(!report.is_complete(), gap, "{}", report.to_text());
}

#[test]
fn unrelated_rejected_metadata_does_not_hide_a_missing_file_statistic() {
    // GIVEN: an unrelated metadata name rejects full construction but P&M projections remain known.
    let mut md = metadata(json!({}));
    md["metaData"]["name"] = json!(false);
    let input = clustered_table(md, json!([["id"]]), vec![add("a")]);
    // WHEN: the resulting-file capability avoids a complete TableConfiguration prerequisite.
    let report = observe(&[input], 0);
    // THEN: independently established feature support still requires file statistics.
    assert!(report.has_violations(), "{}", report.to_text());
}

#[test]
fn file_requirement_keeps_the_governing_support_witness() {
    // GIVEN: a known clustering writer feature requires statistics on a live Add.
    // WHEN: the missing-file-statistics predicate emits its contradiction.
    let report = observe(&[table(vec![add("a")])], 0);
    // THEN: the Add stays primary and governing protocol evidence is related.
    assert!(
        report
            .findings()
            .iter()
            .filter(|d| d.kind == lint::DiagnosticKind::Violation)
            .all(
                |d| d.related.iter().any(|origin| matches!(origin.path.first(),
            Some(lint::PathSegment::Key(key)) if key == "protocol"))
            ),
        "{}",
        report.to_text()
    );
}

#[test]
fn inherited_bound_presence_uses_its_emission_schema_epoch() {
    // GIVEN: an inherited long bound exceeds the unrelated governing byte schema's range.
    let before = table(vec![with_stats(json!(
        r#"{"numRecords":1,"nullCount":{"id":0},"minValues":{"id":1000},"maxValues":{"id":1000}}"#
    ))]);
    let mut md = metadata(json!({"delta.enableDeletionVectors":"true"}));
    md["metaData"]["schemaString"] = json!({"type":"struct","fields":[
        {"name":"id","type":"byte","nullable":true,"metadata":{}}
    ]})
    .to_string()
    .into();
    // WHEN: only metadata changes; the original file/statistics association stays unchanged.
    let report = observe(&[before, commit(1, vec![md])], 1);
    // THEN: presence uses the prepared original long bound, not a substituted current byte cast.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(report.is_complete(), "{}", report.to_text());
}

#[rstest::rstest]
#[case::empty(
    r#"{"numRecords":0,"nullCount":{"id":"bad"},"minValues":{"id":true}}"#,
    None
)]
#[case::zero_live(
    r#"{"numRecords":10,"nullCount":{"id":"bad"},"minValues":{"id":true}}"#,
    Some(10)
)]
#[case::tight_all_null(
    r#"{"numRecords":1,"nullCount":{"id":1},"minValues":{"id":true}}"#,
    None
)]
#[case::wide_all_null(
    r#"{"numRecords":10,"tightBounds":false,"nullCount":{"id":10},"minValues":{"id":true}}"#,
    Some(4)
)]
fn exempt_columns_do_not_require_readable_unused_statistics(
    #[case] stats: &str,
    #[case] deletion: Option<i64>,
) {
    // GIVEN: qualified zero-live or all-null evidence discharges dependent column requirements.
    let mut action = with_stats(json!(stats));
    if let Some(deleted) = deletion {
        action["add"]["deletionVector"] = dv(deleted);
    }
    // WHEN: malformed provided column statistics remain visible to independent source lints.
    let report = observe(&[table(vec![action])], 0);
    // THEN: clustering does not turn irrelevant unreadable leaves into its own coverage gaps.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(report.is_complete(), "{}", report.to_text());
}

#[rstest::rstest]
#[case::empty(0, None)]
#[case::deleted(10, Some(10))]
fn zero_live_files_do_not_require_a_readable_column_inventory(
    #[case] physical: i64,
    #[case] deleted: Option<i64>,
) {
    // GIVEN: independently qualified zero-live rows make every possible column exempt.
    let mut action = with_stats(json!(json!({"numRecords":physical}).to_string()));
    if let Some(deleted) = deleted {
        action["add"]["deletionVector"] = dv(deleted);
    }
    let input = table(vec![action]);
    let mut rows: Vec<Value> = String::from_utf8(input.bytes)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    rows[2]["domainMetadata"]["configuration"] = json!("[");
    // WHEN: only file/count requirements need their independent known operands.
    let report = observe(&[commit(0, rows)], 0);
    // THEN: an unneeded column inventory cannot introduce a dependent clustering gap.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(report.is_complete(), "{}", report.to_text());
}

#[test]
fn known_empty_live_population_needs_no_clustering_support_dependency() {
    // GIVEN: a closed empty live-file population has no per-file statistics obligations.
    let input = table(vec![]);
    let mut rows: Vec<Value> = String::from_utf8(input.bytes)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    rows[0] = json!({"protocol":{}});
    // WHEN: the rule can determine inapplicability without reading unknown support.
    let report = observe(&[commit(0, rows)], 0);
    // THEN: corruption/uncertainty in other rule families does not make this population unknown.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(report.is_complete(), "{}", report.to_text());
}

#[rstest::rstest]
fn wide_all_null_bounds_do_not_depend_on_unknown_deletion_cardinality(
    #[values(false, true)] native: bool,
    #[values(false, true)] ambiguous_deleted: bool,
    #[values(false, true)] unreadable_bounds: bool,
) {
    // GIVEN: every physical row is null, while the DV cardinality remains NULL or ambiguous.
    let mut stats = json!({"numRecords":10,"tightBounds":false,"nullCount":{"id":10}});
    if unreadable_bounds {
        stats["minValues"] = json!({"id":true});
        stats["maxValues"] = json!({"id":{}});
    }
    let mut action = with_stats(json!(stats.to_string()));
    action["add"]["deletionVector"] = dv(4);
    if !ambiguous_deleted && !native {
        action["add"]["deletionVector"]["cardinality"] = Value::Null;
    }
    let mut input = table(vec![action]);
    if ambiguous_deleted && !native {
        input.bytes = String::from_utf8(input.bytes)
            .unwrap()
            .replace("\"cardinality\":4", "\"cardinality\":4,\"cardinality\":5")
            .into_bytes();
    }
    // WHEN: each frontend retains cardinality uncertainty independently of the physical null proof.
    let report = if native {
        observe_with_unknown_native_cardinality(&input, ambiguous_deleted)
    } else {
        adapter(&input, native)
    };
    // THEN: clustering completes without bounds, while the independent DV count stays blocked.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(report.is_complete(), "{report:#?}");
    assert!(
        report.full.findings().iter().any(|finding| {
            finding.rule == "content.stats.counts"
                && finding.kind == lint::DiagnosticKind::Blocked
                && finding.primary.as_ref().is_some_and(|origin| {
                    origin
                        .path
                        .iter()
                        .any(|segment| *segment == lint::PathSegment::Key("deletionVector".into()))
                })
        }),
        "{}",
        report.to_text()
    );
    assert!(
        report.coverage().iter().any(|entry| {
            entry.disposition == lint::Disposition::Inapplicable
                && match &entry.subject {
                    lint::Subject::ActionField { path, .. } => path,
                    lint::Subject::Occurrence(reference) => &reference.origin.path,
                    _ => return false,
                }
                .iter()
                .any(|segment| {
                    matches!(segment, lint::PathSegment::Key(key)
                    if key == "minValues" || key == "maxValues")
                })
        }),
        "{}",
        report.to_text()
    );
}

#[rstest::rstest]
#[case::tight(r#"{"numRecords":10,"tightBounds":true,"nullCount":{"id":10}}"#)]
#[case::default_tight(r#"{"numRecords":10,"nullCount":{"id":10}}"#)]
#[case::wide_intermediate(r#"{"numRecords":10,"tightBounds":false,"nullCount":{"id":6}}"#)]
#[case::unknown_tight(r#"{"numRecords":10,"tightBounds":null,"nullCount":{"id":10}}"#)]
#[case::malformed_tight(r#"{"numRecords":10,"tightBounds":"bad","nullCount":{"id":10}}"#)]
#[case::unknown_physical(r#"{"numRecords":null,"tightBounds":false,"nullCount":{"id":10}}"#)]
#[case::malformed_physical(r#"{"numRecords":"10","tightBounds":false,"nullCount":{"id":10}}"#)]
#[case::negative_physical(r#"{"numRecords":-10,"tightBounds":false,"nullCount":{"id":-10}}"#)]
#[case::duplicate_physical(
    r#"{"numRecords":10,"numRecords":10,"tightBounds":false,"nullCount":{"id":10}}"#
)]
#[case::unknown_nulls(r#"{"numRecords":10,"tightBounds":false,"nullCount":{"id":null}}"#)]
#[case::malformed_nulls(r#"{"numRecords":10,"tightBounds":false,"nullCount":{"id":"10"}}"#)]
#[case::negative_nulls(r#"{"numRecords":10,"tightBounds":false,"nullCount":{"id":-1}}"#)]
#[case::excess_nulls(r#"{"numRecords":10,"tightBounds":false,"nullCount":{"id":11}}"#)]
#[case::duplicate_nulls(r#"{"numRecords":10,"tightBounds":false,"nullCount":{"id":10,"id":10}}"#)]
fn unknown_deletion_cardinality_does_not_certify_other_all_null_claims(
    #[case] stats: &str,
    #[values(false, true)] native: bool,
) {
    // GIVEN: a NULL DV count accompanies tight, partial or unqualified all-null evidence.
    let mut action = with_stats(json!(stats));
    action["add"]["deletionVector"] = dv(4);
    if !native {
        action["add"]["deletionVector"]["cardinality"] = Value::Null;
    }
    let input = table(vec![action]);
    // WHEN: the ordinary query checks the exact prerequisites of the wide physical-null proof.
    let report = if native {
        observe_with_unknown_native_cardinality(&input, false)
    } else {
        observe(&[input], 0)
    };
    // THEN: missing bounds remain unresolved; neither D=0 nor a valid all-null proof is invented.
    assert!(!report.is_complete(), "{}", report.to_text());
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.kind == lint::DiagnosticKind::Blocked)
    );
    assert!(
        report
            .findings()
            .iter()
            .filter(|d| { d.kind == lint::DiagnosticKind::Violation })
            .all(|d| d.primary.as_ref().is_none_or(|origin| {
                !origin.path.iter().any(|segment| {
                    matches!(segment, lint::PathSegment::Key(key)
            if key == "minValues" || key == "maxValues")
                })
            })),
        "{}",
        report.to_text()
    );
}

#[rstest::rstest]
#[case::tight_all_null(
    r#"{"numRecords":10,"tightBounds":true,"nullCount":{"id":6}}"#,
    4,
    false,
    true,
    None
)]
#[case::wide_intermediate(
    r#"{"numRecords":10,"tightBounds":false,"nullCount":{"id":6}}"#,
    4,
    true,
    true,
    None
)]
#[case::tight_excess_nulls(
    r#"{"numRecords":10,"tightBounds":true,"nullCount":{"id":10}}"#,
    4,
    false,
    false,
    Some(("content.stats.null-count", true))
)]
#[case::wide_excess_nulls(
    r#"{"numRecords":10,"tightBounds":false,"nullCount":{"id":11}}"#,
    4,
    false,
    false,
    Some(("content.stats.null-count", false))
)]
#[case::excess_deleted(
    r#"{"numRecords":10,"tightBounds":false,"nullCount":{"id":10}}"#,
    11,
    false,
    true,
    Some(("content.stats.counts", true))
)]
fn known_populations_keep_their_independent_clustering_and_scalar_obligations(
    #[case] stats: &str,
    #[case] deleted: i64,
    #[case] violation: bool,
    #[case] complete: bool,
    #[case] independent: Option<(&str, bool)>,
    #[values(false, true)] native: bool,
) {
    // GIVEN: known populations distinguish tight invalid and uninformative wide counts.
    let mut action = with_stats(json!(stats));
    action["add"]["deletionVector"] = dv(deleted);
    // WHEN: clustering and the independent scalar checks share the original qualified counts.
    let report = adapter(&table(vec![action]), native);
    // THEN: the conditional exception preserves known missing bounds and count contradictions.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(report.is_complete(), complete, "{}", report.to_text());
    if let Some((rule, violation)) = independent {
        assert_eq!(
            report
                .full
                .findings()
                .iter()
                .any(|d| { d.rule == rule && d.kind == lint::DiagnosticKind::Violation }),
            violation,
            "{}",
            report.to_text()
        );
    }
}

fn observe(commits: &[Commit], selected: u64) -> RuleObservations {
    RuleObservations::new(
        lint::inspect_commits(
            commits,
            selected,
            &Config {
                metadata: false,
                content: true,
                warnings_as_errors: false,
            },
        )
        .unwrap(),
        &[RULE],
    )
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

fn commit(version: u64, actions: Vec<Value>) -> Commit {
    Commit::new(
        version,
        actions
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n"),
    )
}

fn clustered_table(table_metadata: Value, paths: Value, files: Vec<Value>) -> Commit {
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

fn no_content_violations(report: &RuleObservations) {
    assert!(
        report.full.findings().iter().all(|finding| {
            !finding.rule.starts_with("content.") || finding.kind != lint::DiagnosticKind::Violation
        }),
        "{}",
        report.to_text()
    );
}

fn with_stats(stats: Value) -> Value {
    let mut action = add("a");
    action["add"]["stats"] = stats;
    action
}

fn table(files: Vec<Value>) -> Commit {
    clustered_table(
        metadata(json!({"delta.enableDeletionVectors":"true"})),
        json!([["id"]]),
        files,
    )
}

fn adapter(input: &Commit, native: bool) -> RuleObservations {
    if !native {
        return observe(std::slice::from_ref(input), input.version);
    }
    let schema: Schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
    let batches = ReaderBuilder::new(Arc::new(schema))
        .with_batch_size(1)
        .build(Cursor::new(&input.bytes))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    RuleObservations::new(
        lint::inspect_arrow(
            &batches,
            input.version,
            &Config {
                metadata: false,
                content: true,
                warnings_as_errors: false,
            },
        ),
        &[RULE],
    )
}

fn observe_with_unknown_native_cardinality(input: &Commit, ambiguous: bool) -> RuleObservations {
    let schema: Schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
    let batches = ReaderBuilder::new(Arc::new(schema))
        .with_batch_size(1)
        .build(Cursor::new(&input.bytes))
        .unwrap()
        .map(|batch| {
            let batch = batch.unwrap();
            let add_index = batch.schema().index_of("add").unwrap();
            let add = batch
                .column(add_index)
                .as_any()
                .downcast_ref::<delta_kernel::arrow::array::StructArray>()
                .unwrap();
            let dv_index = add
                .fields()
                .iter()
                .position(|f| f.name() == "deletionVector")
                .unwrap();
            let deletion = add
                .column(dv_index)
                .as_any()
                .downcast_ref::<delta_kernel::arrow::array::StructArray>()
                .unwrap();
            let card_index = deletion
                .fields()
                .iter()
                .position(|f| f.name() == "cardinality")
                .unwrap();
            let mut fields = deletion.fields().to_vec();
            let mut columns = deletion.columns().to_vec();
            if ambiguous {
                fields.push(fields[card_index].clone());
                columns.push(columns[card_index].clone());
            } else {
                fields[card_index] = Arc::new(delta_kernel::arrow::datatypes::Field::new(
                    "cardinality",
                    delta_kernel::arrow::datatypes::DataType::Int64,
                    true,
                ));
                columns[card_index] = Arc::new(delta_kernel::arrow::array::Int64Array::from(
                    vec![None::<i64>; delta_kernel::arrow::array::Array::len(deletion)],
                ));
            }
            let deletion = delta_kernel::arrow::array::StructArray::new(
                fields.into(),
                columns,
                delta_kernel::arrow::array::Array::nulls(deletion).cloned(),
            );
            let mut fields = add.fields().to_vec();
            let mut columns = add.columns().to_vec();
            fields[dv_index] = Arc::new(delta_kernel::arrow::datatypes::Field::new(
                "deletionVector",
                delta_kernel::arrow::datatypes::DataType::Struct(deletion.fields().clone()),
                true,
            ));
            columns[dv_index] = Arc::new(deletion);
            let add = delta_kernel::arrow::array::StructArray::new(
                fields.into(),
                columns,
                delta_kernel::arrow::array::Array::nulls(add).cloned(),
            );
            let mut fields = batch.schema().fields().to_vec();
            let mut columns = batch.columns().to_vec();
            fields[add_index] = Arc::new(delta_kernel::arrow::datatypes::Field::new(
                "add",
                delta_kernel::arrow::datatypes::DataType::Struct(add.fields().clone()),
                true,
            ));
            columns[add_index] = Arc::new(add);
            delta_kernel::arrow::record_batch::RecordBatch::try_new(
                Arc::new(Schema::new(fields)),
                columns,
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    RuleObservations::new(
        lint::inspect_arrow(
            &batches,
            input.version,
            &Config {
                metadata: false,
                content: true,
                warnings_as_errors: false,
            },
        ),
        &[RULE],
    )
}
