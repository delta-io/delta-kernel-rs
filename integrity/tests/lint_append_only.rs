pub mod common;

use std::io::Cursor;
use std::sync::Arc;

use common::RuleObservations;
use delta_integrity::lint::{self, Config, DiagnosticKind, Disposition, RawCommit};
use delta_kernel::actions::get_all_actions_schema;
use delta_kernel::arrow::datatypes::Schema;
use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use rstest::rstest;
use serde_json::{Value, json};

const RULE: &str = "content.append-only";

#[test]
fn stable_append_only_remove_is_a_violation_without_commit_info() {
    // GIVEN: a stable append-only table and a selected data-changing Remove.
    let before = initial("true", false);
    let after = vec![json!({"remove":{"path":"old","dataChange":true}})];
    // WHEN: public inspection checks the selected original commit.
    let report = inspect(&[(0, lines(&before)), (1, lines(&after))], 1);
    // THEN: append-only permission rejects removal without operation provenance.
    assert!(report.has_violations(), "{}", report.to_text());
}

fn initial(enabled: &str, modern: bool) -> Vec<Value> {
    let mut rows: Vec<Value> = std::str::from_utf8(common::VALID_COMMIT)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    rows[0] = if modern {
        json!({"protocol":{"minReaderVersion":1,"minWriterVersion":7,
            "writerFeatures":["appendOnly"]}})
    } else {
        json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}})
    };
    rows[1]["metaData"]["configuration"] = json!({"delta.appendOnly":enabled});
    rows.retain(|row| row.get("commitInfo").is_none());
    rows.push(json!({"add":{"path":"old","size":1,"modificationTime":0,
        "partitionValues":{},"dataChange":true}}));
    rows
}

fn lines(rows: &[Value]) -> String {
    rows.iter().map(|row| format!("{row}\n")).collect()
}

fn inspect(commits: &[(u64, String)], target: u64) -> RuleObservations {
    let commits: Vec<_> = commits
        .iter()
        .map(|(v, s)| RawCommit::new(*v, s.as_bytes()))
        .collect();
    RuleObservations::new(
        lint::inspect_commits(
            &commits,
            target,
            &Config {
                metadata: true,
                content: true,
                warnings_as_errors: false,
            },
        )
        .unwrap(),
        &[RULE],
    )
}

#[rstest]
#[case::data_change("true", true, true)]
#[case::uppercase_data_change("TRUE", true, true)]
#[case::mixed_case_data_change("TrUe", true, true)]
#[case::rearrangement("true", false, false)]
#[case::uppercase_rearrangement("TRUE", false, false)]
#[case::disabled("false", true, false)]
#[case::uppercase_disabled("FALSE", true, false)]
fn stable_legacy_append_only_combinations(
    #[case] enabled: &str,
    #[case] data_change: bool,
    #[case] invalid: bool,
    #[values(false, true)] modern: bool,
) {
    // GIVEN: the legacy stable activation cases retain the same protocol, property and flags.
    let before = initial(enabled, modern);
    let after = vec![
        json!({"remove":{"path":"old","dataChange":data_change}}),
        json!({"add":{"path":"new","size":10,"modificationTime":0,
            "partitionValues":{},"dataChange":data_change}}),
    ];
    // WHEN: the public lint API checks the selected commit without commitInfo.
    let report = inspect(&[(0, lines(&before)), (1, lines(&after))], 1);
    // THEN: only data-changing removals under an existing restriction violate permission.
    expect(&report, invalid, false);
}

#[rstest]
#[case::disable("true", Some("false"), true)]
#[case::remove_property("true", None, true)]
#[case::enable("false", Some("true"), false)]
#[case::stay_active("true", Some("true"), true)]
#[case::stay_inactive("false", Some("false"), false)]
fn property_toggles_use_before_metadata_independent_of_action_order(
    #[case] before_flag: &str,
    #[case] after_flag: Option<&str>,
    #[case] invalid: bool,
    #[values(false, true)] modern: bool,
    #[values(false, true)] remove_first: bool,
) {
    // GIVEN: the current metadata toggles the permission beside a data-changing Remove.
    let before = initial(before_flag, modern);
    let mut metadata = initial("true", modern)[1].clone();
    metadata["metaData"]["configuration"] =
        after_flag.map_or_else(|| json!({}), |flag| json!({"delta.appendOnly":flag}));
    let mut after = vec![metadata, json!({"remove":{"dataChange":true}})];
    if remove_first {
        after.reverse();
    }
    // WHEN: the whole current commit is represented independently from its prior permission.
    let report = inspect(&[(0, lines(&before)), (1, lines(&after))], 1);
    // THEN: disabling cannot authorize removal, and enabling cannot retroactively forbid it.
    expect(&report, invalid, false);
}

#[rstest]
#[case::writer_one(r#"{"minReaderVersion":1,"minWriterVersion":1}"#, false, false)]
#[case::writer_two(r#"{"minReaderVersion":1,"minWriterVersion":2}"#, true, false)]
#[case::writer_six(r#"{"minReaderVersion":1,"minWriterVersion":6}"#, true, false)]
#[case::modern(
    r#"{"minReaderVersion":1,"minWriterVersion":7,"writerFeatures":["appendOnly"]}"#,
    true,
    false
)]
#[case::modern_unsupported(
    r#"{"minReaderVersion":1,"minWriterVersion":7,"writerFeatures":[]}"#,
    false,
    false
)]
#[case::future(r#"{"minReaderVersion":1,"minWriterVersion":8}"#, false, true)]
#[case::missing(r#"{"minReaderVersion":1}"#, false, true)]
#[case::null(r#"{"minReaderVersion":1,"minWriterVersion":null}"#, false, true)]
#[case::wrong_kind(r#"{"minReaderVersion":1,"minWriterVersion":"2"}"#, false, true)]
#[case::duplicate(r#"{"minWriterVersion":2,"minWriterVersion":7}"#, false, true)]
#[case::unknown_list(r#"{"minWriterVersion":7,"writerFeatures":null}"#, false, true)]
#[case::duplicate_feature(
    r#"{"minWriterVersion":7,"writerFeatures":["appendOnly","appendOnly"]}"#,
    false,
    true
)]
#[case::malformed_feature(
    r#"{"minWriterVersion":7,"writerFeatures":["appendOnly",false]}"#,
    false,
    true
)]
#[case::unrelated_bad_reader(r#"{"minReaderVersion":"bad","minWriterVersion":2}"#, true, false)]
fn protocol_support_is_independent_and_never_defaults_from_unknown(
    #[case] protocol: &str,
    #[case] invalid: bool,
    #[case] gap: bool,
    #[values("true", "false")] property: &str,
) {
    // GIVEN: only the prior protocol is altered, including duplicate and malformed operands.
    let mut before = initial(property, false);
    before.remove(0);
    let before = format!("{{\"protocol\":{protocol}}}\n{}", lines(&before));
    // WHEN: partial Remove permission does not construct a complete protocol or Remove.
    let report = inspect(
        &[
            (0, before),
            (1, "{\"remove\":{\"dataChange\":true}}\n".into()),
        ],
        1,
    );
    // THEN: a known false property short-circuits even unavailable protocol support.
    expect(
        &report,
        invalid && property == "true",
        gap && property == "true",
    );
}

#[rstest]
#[case::true_value(r#"{"delta.appendOnly":"TrUe"}"#, true, false)]
#[case::false_value(r#"{"delta.appendOnly":"FALSE"}"#, false, false)]
#[case::absent(r#"{}"#, false, false)]
#[case::malformed(r#"{"delta.appendOnly":"not-bool"}"#, false, true)]
#[case::null(r#"{"delta.appendOnly":null}"#, false, true)]
#[case::wrong_kind(r#"{"delta.appendOnly":true}"#, false, true)]
#[case::duplicate(
    r#"{"delta.appendOnly":"true","delta.appendOnly":"false"}"#,
    false,
    true
)]
#[case::null_map("null", false, true)]
#[case::bad_map("false", false, true)]
fn qualified_property_and_false_flags_keep_dependent_gaps_local(
    #[case] configuration: &str,
    #[case] invalid: bool,
    #[case] gap: bool,
    #[values(true, false)] data_change: bool,
) {
    // GIVEN: original configuration tokens retain nulls, wrong kinds and duplicate keys.
    let mut before = initial("true", false);
    before[1]["metaData"]["configuration"] = json!("REPLACE_CONFIGURATION");
    let before = lines(&before).replace("\"REPLACE_CONFIGURATION\"", configuration);
    let after = format!("{{\"remove\":{{\"dataChange\":{data_change}}}}}\n");
    // WHEN: the permission query reads one qualified property rather than all metadata.
    let report = inspect(&[(0, before), (1, after)], 1);
    // THEN: false Remove flags need neither activation nor support; unknowns never prove false.
    expect(&report, invalid && data_change, gap && data_change);
}

#[rstest]
#[case::null("null", false, true)]
#[case::wrong_kind("\"true\"", false, true)]
#[case::number("1", false, true)]
#[case::duplicate("true,\"dataChange\":false", false, true)]
#[case::true_value("true", true, false)]
#[case::false_value("false", false, false)]
fn malformed_flag_is_not_a_boolean_and_inactive_permission_is_conclusive(
    #[case] flag: &str,
    #[case] invalid: bool,
    #[case] gap: bool,
    #[values("true", "false")] property: &str,
) {
    // GIVEN: a partial Remove contains only its original flag tokens.
    let before = initial(property, false);
    let after = format!("{{\"remove\":{{\"dataChange\":{flag}}}}}\n");
    // WHEN: typed source qualification checks the operand independently of path and size.
    let report = inspect(&[(0, lines(&before)), (1, after)], 1);
    // THEN: malformed flags remain unknown, except that a known inactive permission needs none.
    expect(
        &report,
        invalid && property == "true",
        gap && property == "true",
    );
}

#[rstest]
#[case::missing(3, false)]
#[case::gap(2, true)]
fn unavailable_prior_history_is_not_current_metadata(
    #[case] target: u64,
    #[case] prefix: bool,
    #[values(true, false)] data_change: bool,
) {
    // GIVEN: a missing adjacent prior snapshot, even when current metadata disables append-only.
    let mut commits = Vec::new();
    if prefix {
        commits.push((0, lines(&initial("true", false))));
    }
    let mut after = initial("false", false);
    after.push(json!({"remove":{"dataChange":data_change}}));
    commits.push((target, lines(&after)));
    // WHEN: public inspection selects the later commit across unavailable original history.
    let report = inspect(&commits, target);
    // THEN: current metadata cannot prove the prior permission; a false flag is still conclusive.
    expect(&report, false, data_change);
}

#[rstest]
fn bootstrap_and_missing_history_agree_in_raw_and_native_inputs(
    #[values(false, true)] native: bool,
    #[values(0, 3)] version: u64,
    #[values(true, false)] data_change: bool,
) {
    // GIVEN: current append-only metadata plus a partial Remove in a single original source.
    let mut rows = initial("true", false);
    rows.push(json!({"remove":{"path":"old","dataChange":data_change}}));
    let input = lines(&rows);
    // WHEN: either public frontend owns the same actual single-version evidence.
    let report = if native {
        let schema: Schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
        let batches = ReaderBuilder::new(Arc::new(schema))
            .with_batch_size(1)
            .build(Cursor::new(&input))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        RuleObservations::new(
            lint::inspect_arrow(
                &batches,
                version,
                &Config {
                    metadata: true,
                    content: true,
                    warnings_as_errors: false,
                },
            ),
            &[RULE],
        )
    } else {
        inspect(&[(version, input)], version)
    };
    // THEN: bootstrap has no preceding restriction; later isolated inputs have no prior proof.
    expect(&report, false, version != 0 && data_change);
}

#[rstest]
fn permission_survives_unrelated_malformed_metadata_and_remove_fields(
    #[values("name", "id", "schemaString", "partitionColumns")] field: &str,
) {
    // GIVEN: unrelated bad metadata and a Remove whose path cannot construct a canonical Remove.
    let mut before = initial("true", false);
    before[1]["metaData"][field] = json!(false);
    let after = "{\"remove\":{\"path\":false,\"dataChange\":true,\"size\":\"bad\"}}\n";
    // WHEN: scoped permission reads the usable property, protocol and Boolean operand only.
    let report = inspect(&[(0, lines(&before)), (1, after.into())], 1);
    // THEN: independent source defects cannot hide the append-only contradiction.
    expect(&report, true, false);
    assert!(
        report
            .full
            .findings()
            .iter()
            .any(|f| f.rule == "LOG.STRUCTURE" && f.kind == DiagnosticKind::Violation)
    );
}

#[test]
fn collect_all_retains_every_remove_and_governing_property_bytes_after_inputs_drop() {
    // GIVEN: three partial Removes, two true flags and one unknown flag.
    let inputs = vec![
        (0, lines(&initial("true", true))),
        (
            1,
            concat!(
                "{\"remove\":{\"dataChange\":true}}\n",
                "{\"remove\":{\"dataChange\":null}}\n",
                "{\"remove\":{\"dataChange\":true}}\n"
            )
            .into(),
        ),
    ];
    // WHEN: the owned report outlives its raw input buffers.
    let report = inspect(&inputs, 1);
    drop(inputs);
    // THEN: both contradictions and the independent gap retain actual prior/current witnesses.
    assert_eq!(
        report
            .findings()
            .iter()
            .filter(|f| f.kind == DiagnosticKind::Violation)
            .count(),
        2
    );
    assert_eq!(
        report
            .findings()
            .iter()
            .filter(|f| f.kind == DiagnosticKind::Blocked)
            .count(),
        1
    );
    for finding in report
        .findings()
        .iter()
        .filter(|f| f.kind == DiagnosticKind::Violation)
    {
        let origins: Vec<_> = finding
            .primary
            .iter()
            .chain(finding.related.iter())
            .collect();
        assert!(origins.iter().any(|o| {
            o.source.version == 1
                && o.path
                    .iter()
                    .any(|p| p == &lint::PathSegment::Key("dataChange".into()))
        }));
        assert!(origins.iter().any(|o| {
            o.source.version == 0
                && o.path
                    .iter()
                    .any(|p| p == &lint::PathSegment::Key("delta.appendOnly".into()))
        }));
        for origin in origins {
            assert!(
                report
                    .sources()
                    .iter()
                    .any(|s| s.id == origin.source && !s.bytes.is_empty())
            );
        }
    }
}

fn expect(report: &RuleObservations, invalid: bool, gap: bool) {
    assert_eq!(report.has_violations(), invalid, "{}", report.to_text());
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|f| f.kind == DiagnosticKind::Blocked),
        gap,
        "{}",
        report.to_text()
    );
    if !gap {
        assert!(report.is_complete(), "{}", report.to_text());
        assert!(
            report.coverage().iter().any(|c| matches!(
                c.disposition,
                Disposition::Evaluated | Disposition::Inapplicable
            )),
            "{}",
            report.to_text()
        );
    }
}

#[rstest]
#[case::missing_flag("{}")]
#[case::null_flag(r#"{"dataChange":null}"#)]
#[case::bad_flag(r#"{"dataChange":"true"}"#)]
fn known_unsupported_protocol_does_not_require_activation_or_remove_flag(#[case] remove: &str) {
    // GIVEN: writer version one cannot enable append-only, and activation/flags are malformed.
    let mut before = initial("not-a-boolean", false);
    before[0]["protocol"]["minWriterVersion"] = json!(1);
    // WHEN: independent known false support is conclusive for this permission check.
    let report = inspect(
        &[
            (0, lines(&before)),
            (1, format!("{{\"remove\":{remove}}}\n")),
        ],
        1,
    );
    // THEN: source defects remain other checks' responsibility; no append-only gap is needed.
    expect(&report, false, false);
}

#[rstest]
#[case::metadata_parent("metadata", true)]
#[case::protocol_parent("protocol", true)]
#[case::configuration_parent("configuration", true)]
#[case::unrelated_metadata_field("name", false)]
#[case::unrelated_protocol_field("minReaderVersion", false)]
fn duplicate_parents_block_only_their_dependent_operands(#[case] field: &str, #[case] gap: bool) {
    // GIVEN: original duplicate tokens affect either the permission operand or an unrelated field.
    let before = initial("true", false);
    let input = match field {
        "metadata" => format!("{}{}\n", lines(&before), before[1]),
        "protocol" => format!("{}{}\n", lines(&before), before[0]),
        "configuration" => lines(&before).replace(
            "\"configuration\":",
            "\"configuration\":{},\"configuration\":",
        ),
        "name" => lines(&before).replace("\"id\":", "\"name\":false,\"name\":false,\"id\":"),
        _ => lines(&before).replace(
            "\"minReaderVersion\":1",
            "\"minReaderVersion\":1,\"minReaderVersion\":2",
        ),
    };
    // WHEN: permission is read from independently qualified prior leaves.
    let report = inspect(
        &[
            (0, input),
            (1, "{\"remove\":{\"dataChange\":true}}\n".into()),
        ],
        1,
    );
    // THEN: ambiguous governing parents are never arbitrary winners; unrelated duplicates localize.
    expect(&report, !gap, gap);
}
