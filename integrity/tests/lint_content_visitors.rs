pub mod common;

use common::RuleObservations;
use delta_integrity::lint::{self, Config, DiagnosticKind, PathSegment, RawCommit};
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use serde_json::{Value, json};

const CDC_FLAG: &str = "content.cdc.data-change";

#[test]
fn cdc_true_flag_survives_an_unrelated_unreadable_path() {
    // GIVEN: the original CDC has a true flag and an independently malformed path.
    let bytes = lines(&[json!({"cdc":{"path":7,"dataChange":true,"size":1,
        "partitionValues":{}}})]);
    // WHEN: the registered content check sees the original bytes through public inspection.
    let report = inspect(&[(0, bytes.clone())], 0, &[CDC_FLAG]);
    // THEN: the independent flag contradiction retains its field and owned source bytes.
    let finding = report
        .findings()
        .iter()
        .find(|d| d.kind == DiagnosticKind::Violation)
        .expect("true CDC flag must be rejected");
    assert!(
        finding
            .primary
            .iter()
            .any(|o| o.path.ends_with(&[PathSegment::Key("dataChange".into())]))
    );
    assert!(report.sources().iter().any(|s| s.bytes == bytes.as_bytes()));
}

fn lines(rows: &[Value]) -> String {
    rows.iter().map(|row| format!("{row}\n")).collect()
}

fn inspect(commits: &[(u64, String)], target: u64, rules: &[&str]) -> RuleObservations {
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
        rules,
    )
}

#[rstest::rstest]
#[case::mixed("content.data-change", vec![json!({"add":{"dataChange":true}}),
    json!({"remove":{"dataChange":false}})])]
#[case::append_write("content.operation.write", vec![
    json!({"commitInfo":{"operation":"WRITE","operationParameters":{"mode":"Append"}}}),
    json!({"remove":{"path":"old","dataChange":true}})])]
#[case::optimize("content.operation.optimize", vec![
    json!({"commitInfo":{"operation":"OPTIMIZE"}}),json!({"add":{"dataChange":true}})])]
#[case::cdc_support("content.cdc.feature", vec![
    json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}}),
    json!({"cdc":{"dataChange":false}})])]
#[case::cdc_rearrangement("content.cdc.rearrangement", vec![
    json!({"add":{"dataChange":false}}),json!({"cdc":{"dataChange":false}})])]
fn independent_content_contradictions(#[case] rule: &str, #[case] rows: Vec<Value>) {
    // GIVEN: a known flag or command contradicts a content invariant beside partial actions.
    let bytes = lines(&rows);
    // WHEN: public registered inspection checks every independent content operand.
    let report = inspect(&[(0, bytes.clone())], 0, &[rule]);
    // THEN: the owning rule locates the contradiction in the unchanged original bytes.
    assert!(report.has_violations(), "{}", report.to_text());
    for finding in report
        .findings()
        .iter()
        .filter(|d| d.kind == DiagnosticKind::Violation)
    {
        let origin = finding.primary.as_ref().unwrap();
        let source = report
            .sources()
            .iter()
            .find(|s| s.id == origin.source)
            .unwrap();
        assert!(!source.bytes.is_empty());
        assert!(
            bytes
                .as_bytes()
                .windows(source.bytes.len())
                .any(|part| part == source.bytes)
        );
    }
}

#[rstest::rstest]
#[case::bad_escape("a%xx")]
#[case::truncated_escape("a%2")]
#[case::space("a b")]
#[case::control("a\u{1}b")]
#[case::empty("")]
fn lexical_add_path_is_rejected(#[case] path: &str) {
    // GIVEN: the path has an independently invalid lexical form.
    let rows = vec![json!({"add":{"path":path,"size":1,"dataChange":true}})];
    // WHEN: public inspection runs the registered lexical path rule.
    let report = inspect(&[(0, lines(&rows))], 0, &["content.action.path"]);
    // THEN: kind-correct paths still receive their independent lexical finding.
    assert!(report.has_violations(), "{}", report.to_text());
}

#[rstest::rstest]
#[case::relative("a%20b")]
#[case::absolute("/a/b")]
#[case::custom("custom://bucket/a")]
#[case::unicode("fichier-é")]
fn lexical_path_preserves_supported_spellings(#[case] path: &str) {
    // GIVEN: a lexical path is supported without scheme or spelling normalization.
    let rows = vec![json!({"add":{"path":path,"size":1,"dataChange":true}})];
    // WHEN: the public checker consumes the exact spelling.
    let report = inspect(&[(0, lines(&rows))], 0, &["content.action.path"]);
    // THEN: no new URI scheme restriction or normalization is imposed.
    assert!(!report.has_violations(), "{}", report.to_text());
}

#[rstest::rstest]
#[case::missing(json!({"extendedFileMetadata":true}),2)]
#[case::null(json!({"extendedFileMetadata":true,"size":null,"partitionValues":null}),2)]
#[case::size_missing(json!({"extendedFileMetadata":true,"partitionValues":{}}),1)]
#[case::map_missing(json!({"extendedFileMetadata":true,"size":1}),1)]
#[case::complete(json!({"extendedFileMetadata":true,"size":1,"partitionValues":{}}),0)]
#[case::not_extended(json!({"extendedFileMetadata":false}),0)]
#[case::unknown(json!({"extendedFileMetadata":"true"}),0)]
fn extended_remove_fields_are_conditional(#[case] payload: Value, #[case] violations: usize) {
    // GIVEN: only a qualified true flag establishes the extended Remove obligations.
    let bytes = lines(&[json!({"remove":payload})]);
    // WHEN: public inspection checks presence independently from unrelated required fields.
    let report = inspect(&[(0, bytes)], 0, &["content.action.fields"]);
    // THEN: each missing non-null extended field has its own finding.
    assert_eq!(
        report
            .findings()
            .iter()
            .filter(|d| d.kind == DiagnosticKind::Violation)
            .count(),
        violations,
        "{}",
        report.to_text()
    );
}

#[rstest::rstest]
#[case::inherited(1, false, true)]
#[case::selected(0, false, true)]
#[case::removed(1, true, false)]
fn resulting_live_ranges_retain_original_location(
    #[case] target: u64,
    #[case] removed: bool,
    #[case] invalid: bool,
) {
    // GIVEN: an original negative size either survives into v1 or is removed there.
    let mut base = initial();
    base.push(json!({"add":{"path":"old","partitionValues":{},"size":-9,
        "modificationTime":0,"dataChange":true}}));
    let next = if removed {
        json!({"remove":{"path":"old","dataChange":true}})
    } else {
        json!({"commitInfo":{"operation":"SET TBLPROPERTIES"}})
    };
    // WHEN: the selected version is inspected using the existing resulting live-file state.
    let report = inspect(
        &[(0, lines(&base)), (1, lines(&[next]))],
        target,
        &["content.action.ranges"],
    );
    // THEN: inherited failures keep v0 provenance and selected failures are not duplicated.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|d| d.kind == DiagnosticKind::Violation)
        .collect();
    assert_eq!(findings.len(), usize::from(invalid), "{}", report.to_text());
    if invalid {
        assert_eq!(findings[0].primary.as_ref().unwrap().source.version, 0);
    }
}

#[rstest::rstest]
#[case::replacement("REPLACE TABLE", false, true, "content.operation.replace")]
#[case::replacement_removed("REPLACE TABLE", true, false, "content.operation.replace")]
#[case::update_new("UPDATE", false, true, "content.operation.actions")]
#[case::update_removed("UPDATE", true, false, "content.operation.actions")]
fn late_before_membership_keeps_original_position(
    #[case] operation: &str,
    #[case] remove: bool,
    #[case] invalid: bool,
    #[case] rule: &str,
) {
    // GIVEN: v0 owns one file, and v1 has a command with independently optional removal context.
    let mut base = initial();
    base.push(json!({"add":{"path":"old","partitionValues":{},"size":1,
        "modificationTime":0,"dataChange":true}}));
    let mut next = vec![
        json!({"commitInfo":{"operation":operation}}),
        json!({"add":{"path":"new","dataChange":true}}),
    ];
    if remove {
        next.push(json!({"remove":{"path":"old","dataChange":true}}));
    }
    // WHEN: the registered late callback uses the same adjacent BEFORE boundary.
    let report = inspect(&[(0, lines(&base)), (1, lines(&next))], 1, &[rule]);
    // THEN: missing membership/removals are rejected without requiring complete ADD decoding.
    assert_eq!(report.has_violations(), invalid, "{}", report.to_text());
}

fn initial() -> Vec<Value> {
    std::str::from_utf8(common::VALID_COMMIT)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .filter(|row: &Value| row.get("commitInfo").is_none())
        .collect()
}

#[rstest::rstest]
#[case::false_flag("false", false, false)]
#[case::true_flag("true", true, false)]
#[case::null_flag("null", false, true)]
#[case::string_flag("\"true\"", false, true)]
#[case::duplicate_flag("false,\"dataChange\":true", false, true)]
fn cdc_flag_qualification_controls(#[case] flag: &str, #[case] invalid: bool, #[case] gap: bool) {
    // GIVEN: a scalar flag is known, unavailable, or ambiguous in the original CDC.
    let bytes =
        format!(r#"{{"cdc":{{"path":"c","size":1,"partitionValues":{{}},"dataChange":{flag}}}}}"#);
    // WHEN: the registered finished callback visits the independently qualified flag.
    let report = inspect(&[(0, bytes)], 0, &[CDC_FLAG]);
    // THEN: uncertainty never manufactures a true or false flag.
    assert_eq!(report.has_violations(), invalid, "{}", report.to_text());
    assert_eq!(
        report
            .coverage()
            .iter()
            .any(|c| c.disposition == lint::Disposition::Blocked),
        gap,
        "{}",
        report.to_text()
    );
}

#[rstest::rstest]
#[case::mixed_flags(
    "content.data-change",
    vec![
        json!({"add":{"dataChange":true}}),
        json!({"remove":{"dataChange":false}})],
)]
#[case::cdc_flag(CDC_FLAG,vec![json!({"cdc":{"dataChange":true}})])]
#[case::optimize(
    "content.operation.optimize",
    vec![
        json!({"commitInfo":{"operation":"OPTIMIZE"}}),
        json!({"cdc":{"dataChange":false}})],
)]
#[case::write(
    "content.operation.write",
    vec![
        json!({"commitInfo":{"operation":"WRITE",
            "operationParameters":{"mode":"Append"}}}),
        json!({"remove":{"dataChange":true}})],
)]
#[case::path("content.action.path",vec![json!({"add":{"path":"a%xx"}})])]
#[case::extended("content.action.fields",vec![json!({"remove":{"extendedFileMetadata":true}})])]
fn native_partial_actions_keep_independent_intrinsic_failures(
    #[case] rule: &str,
    #[case] rows: Vec<Value>,
) {
    // GIVEN: native canonical columns contain valid target operands but incomplete full actions.
    let bytes = lines(&rows);
    let canonical: delta_kernel::arrow::datatypes::Schema =
        delta_kernel::actions::get_all_actions_schema()
            .as_ref()
            .try_into_arrow()
            .unwrap();
    let schema = delta_kernel::arrow::datatypes::Schema::new(
        canonical
            .fields()
            .iter()
            .map(|field| {
                let kind = match field.data_type() {
                    delta_kernel::arrow::datatypes::DataType::Struct(children) => {
                        delta_kernel::arrow::datatypes::DataType::Struct(
                            children
                                .iter()
                                .map(|child| {
                                    std::sync::Arc::new(child.as_ref().clone().with_nullable(true))
                                })
                                .collect(),
                        )
                    }
                    kind => kind.clone(),
                };
                field
                    .as_ref()
                    .clone()
                    .with_data_type(kind)
                    .with_nullable(true)
            })
            .collect::<Vec<_>>(),
    );
    let batches = delta_kernel::arrow::json::ReaderBuilder::new(std::sync::Arc::new(schema))
        .build(std::io::Cursor::new(bytes))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    // WHEN: the public native adapter shares the same registered content policies.
    let report = RuleObservations::new(
        lint::inspect_arrow(
            &batches,
            0,
            &Config {
                metadata: true,
                content: true,
                warnings_as_errors: false,
            },
        ),
        &[rule],
    );
    // THEN: full-action construction is not an unrelated prerequisite for the contradiction.
    assert!(report.has_violations(), "{}", report.to_text());
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.primary.as_ref().is_some_and(|p| p.span.is_none()))
    );
}

#[rstest::rstest]
#[case::merge("MERGE", "content.operation.merge", true)]
#[case::restore("RESTORE", "content.operation.restore", true)]
#[case::custom("MY WRITER", "content.operation", true)]
#[case::known("WRITE", "content.operation", false)]
#[case::metadata_backfill("ROW TRACKING BACKFILL", "content.operation.convention", true)]
#[case::as_select("REPLACE TABLE AS SELECT", "content.operation.replace", true)]
fn operation_gaps_keep_their_declared_evidence_boundary(
    #[case] operation: &str,
    #[case] rule: &str,
    #[case] gap: bool,
) {
    // GIVEN: an operation name supplies intent but does not prove missing row/target semantics.
    let rows = vec![
        json!({"commitInfo":{"operation":operation,"operationMetrics":{"numOutputRows":"8"}}}),
        json!({"add":{"path":"a","size":1,"partitionValues":{},
        "modificationTime":0,"dataChange":true}}),
    ];
    // WHEN: public inspection checks the named operation callback.
    let report = inspect(&[(0, lines(&rows))], 0, &[rule]);
    // THEN: supported names complete, while unsupported proofs remain precise gaps rather
    // than violations.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert_eq!(
        report
            .coverage()
            .iter()
            .any(|c| c.disposition == lint::Disposition::Blocked),
        gap,
        "{}",
        report.to_text()
    );
}

#[rstest::rstest]
#[case::size_negative(
    json!({"storageType":"p","pathOrInlineDv":"file:///dv","sizeInBytes":-1,"cardinality":0}),1,
)]
#[case::count_negative(
    json!({"storageType":"p","pathOrInlineDv":"file:///dv","sizeInBytes":1,"cardinality":-1}),1,
)]
#[case::offset_negative(
    json!({"storageType":"p","pathOrInlineDv":"file:///dv","sizeInBytes":1,
        "cardinality":0,"offset":-1}),1,
)]
#[case::cardinality_wide(
    json!({"storageType":"p","pathOrInlineDv":"file:///dv","sizeInBytes":1,
        "cardinality":2147483648_i64}),0,
)]
#[case::inline_offset(
    json!({"storageType":"i","pathOrInlineDv":"","sizeInBytes":0,"cardinality":0,"offset":0}),1,
)]
#[case::zero(json!({"storageType":"i","pathOrInlineDv":"","sizeInBytes":0,"cardinality":0}),0)]
fn dv_scalar_ranges_keep_distinct_signed_domains(
    #[case] descriptor: Value,
    #[case] violations: usize,
) {
    // GIVEN: only descriptor numeric fields and storage mode determine these intrinsic constraints.
    let rows = vec![json!({"add":{"deletionVector":descriptor}})];
    // WHEN: descriptor fields run without requiring a complete canonical ADD.
    let report = inspect(&[(0, lines(&rows))], 0, &["content.dv.fields"]);
    // THEN: cardinality remains i64 while size/offset remain signed 32-bit, and inline has
    // no offset.
    assert_eq!(
        report
            .findings()
            .iter()
            .filter(|d| d.kind == DiagnosticKind::Violation)
            .count(),
        violations,
        "{}",
        report.to_text()
    );
}

#[rstest::rstest]
#[case::bad_storage(
    json!({"storageType":{},"pathOrInlineDv":"p","sizeInBytes":1,"cardinality":-1}),
)]
#[case::bad_path(json!({"storageType":"p","pathOrInlineDv":{},"sizeInBytes":1,"cardinality":-1}))]
#[case::bad_size(json!({"storageType":"p","pathOrInlineDv":"p","sizeInBytes":{},"cardinality":-1}))]
fn dv_known_negative_survives_rejected_descriptor_sibling(#[case] descriptor: Value) {
    // GIVEN: a canonical integer cardinality is negative beside a rejected descriptor sibling.
    let rows = vec![json!({"add":{"path":"a","deletionVector":descriptor}})];
    // WHEN: public inspection runs independent descriptor field obligations.
    let report = inspect(&[(0, lines(&rows))], 0, &["content.dv.fields"]);
    // THEN: a representation failure does not hide the known intrinsic range contradiction.
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Violation && d.expected == "nonnegative DV field"),
        "{}",
        report.to_text()
    );
}

#[rstest::rstest]
#[case::size("sizeInBytes")]
#[case::offset("offset")]
fn dv_source_width_preserves_unavailable_canonical_int32(#[case] field: &str) {
    // GIVEN: the original integer exceeds the descriptor's canonical Int32 domain.
    let mut descriptor = json!({"storageType":"p","pathOrInlineDv":"file:///dv",
        "sizeInBytes":1,"cardinality":0});
    descriptor[field] = json!(2147483648_i64);
    let bytes = lines(&[json!({"add":{"deletionVector":descriptor}})]);
    // WHEN: the existing source/type analysis checks its exact parsed number and leaf.
    let report = inspect(&[(0, bytes.clone())], 0, &["content.dv.fields"]);
    // THEN: the precise width violation survives, while the typed field is never widened.
    let finding = report
        .full
        .findings()
        .iter()
        .find(|d| {
            d.rule == "LOG.STRUCTURE"
                && d.kind == DiagnosticKind::Violation
                && d.expected == "canonical 32-bit integer value"
                && d.primary
                    .as_ref()
                    .is_some_and(|o| o.path.ends_with(&[PathSegment::Key(field.into())]))
        })
        .expect("exact source width contract must reject the original number");
    let primary = finding.primary.as_ref().unwrap();
    assert!(
        report
            .sources()
            .iter()
            .any(|s| s.id == primary.source && s.bytes == bytes.as_bytes())
    );
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(
        report
            .coverage()
            .iter()
            .any(|c| c.disposition == lint::Disposition::Blocked)
    );
}

#[rstest::rstest]
#[case::null_parent(r#"{"add":{"deletionVector":null}}"#, false)]
#[case::duplicate_parent(
    r#"{"add":{"deletionVector":{"sizeInBytes":-1},"deletionVector":{"sizeInBytes":1}}}"#,
    false
)]
#[case::duplicate_count(
    concat!(
        r#"{"add":{"deletionVector":{"storageType":"p","pathOrInlineDv":"p","#,
        r#""sizeInBytes":-1,"cardinality":-1,"cardinality":0}}}"#
    ),true,
)]
#[case::fraction_count(
    concat!(
        r#"{"add":{"deletionVector":{"storageType":"p","#,
        r#""pathOrInlineDv":{},"sizeInBytes":1,"cardinality":-1.5}}}"#
    ),false,
)]
#[case::string_count(
    concat!(
        r#"{"add":{"deletionVector":{"storageType":"p","#,
        r#""pathOrInlineDv":{},"sizeInBytes":1,"cardinality":"-1"}}}"#
    ),false,
)]
#[case::inline_independent(
    concat!(
        r#"{"add":{"deletionVector":{"storageType":"i","pathOrInlineDv":"","#,
        r#""sizeInBytes":{},"cardinality":0,"offset":0}}}"#
    ),true,
)]
fn recovered_descriptor_leaves_preserve_source_qualification(
    #[case] bytes: &str,
    #[case] invalid: bool,
) {
    // GIVEN: canonical leaf recovery sees null, duplicate or noncanonical original operands.
    // WHEN: the registered field check consumes the original qualified projection.
    let report = inspect(&[(0, bytes.into())], 0, &["content.dv.fields"]);
    // THEN: only independently qualified contradictions run, without coercion or parent selection.
    let numeric = report.findings().iter().any(|d| {
        d.kind == DiagnosticKind::Violation
            && matches!(
                d.expected.as_str(),
                "nonnegative DV field"
                    | "DV integer fits signed 32 bits"
                    | "inline DV has no offset"
            )
    });
    assert_eq!(numeric, invalid, "{}", report.to_text());
    if bytes.contains("-1.5") || bytes.contains("\"-1\"") {
        assert!(
            report
                .findings()
                .iter()
                .any(|d| d.kind == DiagnosticKind::Violation && d.expected == "required Integer"),
            "{}",
            report.to_text()
        );
    }
    assert!(
        report
            .sources()
            .iter()
            .any(|source| source.bytes == bytes.as_bytes())
    );
}

#[test]
fn extended_remove_true_survives_rejected_tags() {
    // GIVEN: an independently true extended flag is beside a rejected optional map sibling.
    let bytes = lines(&[json!({"remove":{"path":"a","dataChange":true,
        "extendedFileMetadata":true,"tags":false}})]);
    // WHEN: canonical field recovery retains the flag without a complete Remove.
    let report = inspect(&[(0, bytes)], 0, &["content.action.fields"]);
    // THEN: both actual missing fields are rejected independently of the malformed sibling.
    assert_eq!(
        report
            .findings()
            .iter()
            .filter(|d| d.kind == DiagnosticKind::Violation)
            .count(),
        2,
        "{}",
        report.to_text()
    );
}

#[test]
fn alternative_source_flags_never_form_one_mixed_cohort() {
    // GIVEN: alternative same-version sources have different individually readable flags.
    let first = lines(&[json!({"add":{"dataChange":true}})]);
    let second = lines(&[json!({"remove":{"dataChange":false}})]);
    // WHEN: public inspection retains both source occurrences rather than selecting one.
    let report = inspect(&[(0, first), (0, second)], 0, &["content.data-change"]);
    // THEN: no cross-source contradiction is manufactured and enumeration stays incomplete.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(
        report
            .coverage()
            .iter()
            .any(|c| c.disposition == lint::Disposition::Blocked)
    );
}

#[test]
fn previous_write_intent_never_governs_a_later_unlabelled_commit() {
    // GIVEN: only v0 declares Append WRITE; v1 independently removes a file.
    let base = lines(&[json!({"commitInfo":{"operation":"WRITE",
        "operationParameters":{"mode":"Append"}}})]);
    let next = lines(&[json!({"remove":{"path":"a","dataChange":true}})]);
    // WHEN: only v1 is inspected by the content operation callback.
    let report = inspect(&[(0, base), (1, next)], 1, &["content.operation.write"]);
    // THEN: absent original intent is not inherited from a preceding summary.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(
        !report
            .coverage()
            .iter()
            .any(|c| c.disposition == lint::Disposition::Blocked)
    );
}

#[rstest::rstest]
#[case::update("UPDATE", false, true)]
#[case::merge("MERGE", false, true)]
#[case::write("WRITE", false, false)]
#[case::whole_delete("DELETE", true, false)]
fn cdf_required_never_uses_operation_metrics_as_nonempty_proof(
    #[case] operation: &str,
    #[case] remove: bool,
    #[case] gap: bool,
) {
    // GIVEN: CDF is supported/active, but only names and unqualified metrics claim changed rows.
    let mut rows = initial();
    rows[0] = json!({"protocol":{"minReaderVersion":1,"minWriterVersion":4}});
    rows[1]["metaData"]["configuration"] = json!({"delta.enableChangeDataFeed":"true"});
    rows.push(
        json!({"commitInfo":{"operation":operation,"operationMetrics":{"numOutputRows":"5"}}}),
    );
    rows.push(if remove {
        json!({"remove":{"path":"a","dataChange":true}})
    } else {
        json!({"add":{"path":"a","dataChange":true}})
    });
    // WHEN: the registered CDF requirement checks only independently established log evidence.
    let report = inspect(&[(0, lines(&rows))], 0, &["content.cdc.required"]);
    // THEN: missing nonempty-change proof remains a gap, with the established exemptions intact.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert_eq!(
        report
            .coverage()
            .iter()
            .any(|c| c.disposition == lint::Disposition::Blocked),
        gap,
        "{}",
        report.to_text()
    );
}

#[rstest::rstest]
fn whole_commit_cdf_metadata_is_independent_of_action_order(
    #[values(false, true)] metadata_last: bool,
) {
    // GIVEN: current P&M enables CDF despite an unrelated rejected metadata name.
    let mut rows = initial();
    rows[0] = json!({"protocol":{"minReaderVersion":1,"minWriterVersion":4}});
    rows[1]["metaData"]["name"] = json!(false);
    rows[1]["metaData"]["configuration"] = json!({"delta.enableChangeDataFeed":"true"});
    let metadata = rows.remove(1);
    rows.push(json!({"cdc":{"path":"c","dataChange":false,"size":1,"partitionValues":{}}}));
    if metadata_last {
        rows.push(metadata);
    } else {
        rows.insert(1, metadata);
    }
    // WHEN: the registered CDC eligibility policy consumes whole-commit effective P&M.
    let report = inspect(&[(0, lines(&rows))], 0, &["content.cdc.feature"]);
    // THEN: neither the unrelated name nor source line order hides known support and activation.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(
        !report
            .coverage()
            .iter()
            .any(|c| c.disposition == lint::Disposition::Blocked),
        "{}",
        report.to_text()
    );
}

#[test]
fn complete_source_cohort_uses_its_aggregate_to_report_every_mixed_flag() {
    // GIVEN: unrelated required Add fields are absent, while three original flags are readable.
    let bytes = b"{\"add\":{\"dataChange\":true}}\n\
                  {\"remove\":{\"dataChange\":false}}\n\
                  {\"add\":{\"dataChange\":false}}\n";
    // WHEN: the registered requirement decodes its whole-cohort aggregate result.
    let report = RuleObservations::new(
        lint::inspect_commits(
            &[RawCommit::new(0, bytes)],
            0,
            &Config {
                metadata: false,
                content: true,
                warnings_as_errors: false,
            },
        )
        .unwrap(),
        &["content.data-change"],
    );
    // THEN: both later conflicting flags keep the actual field and the earlier true witness.
    let violations: Vec<_> = report
        .findings()
        .iter()
        .filter(|d| d.kind == DiagnosticKind::Violation)
        .collect();
    assert_eq!(violations.len(), 2, "{}", report.to_text());
    for violation in violations {
        assert!(
            violation
                .primary
                .as_ref()
                .unwrap()
                .path
                .ends_with(&[lint::PathSegment::Key("dataChange".into()),])
        );
        assert!(
            violation
                .related
                .iter()
                .any(|origin| origin.source.first_line == 1)
        );
        for origin in std::iter::once(violation.primary.as_ref().unwrap()).chain(&violation.related)
        {
            let source = report
                .sources()
                .iter()
                .find(|source| source.id == origin.source)
                .expect("each actual flag witness must retain its original source block");
            assert!(!source.bytes.is_empty());
            let start = source.id.byte_offset;
            assert_eq!(source.bytes, bytes[start..start + source.bytes.len()]);
        }
    }
}
