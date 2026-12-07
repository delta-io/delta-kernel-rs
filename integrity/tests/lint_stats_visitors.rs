pub mod common;

use std::io::Cursor;
use std::sync::Arc;

use common::RuleObservations;
use delta_integrity::lint::{self, Config, DiagnosticKind, PathSegment, RawCommit};

use delta_kernel::arrow::datatypes::{DataType, Field, Schema};
use delta_kernel::arrow::json::ReaderBuilder;

const RULE: &str = "content.stats.counts";

fn config() -> Config {
    Config {
        metadata: false,
        content: true,
        warnings_as_errors: false,
    }
}

fn inspect(bytes: impl Into<Vec<u8>>) -> RuleObservations {
    RuleObservations::new(
        lint::inspect_commits(&[RawCommit::new(0, bytes.into())], 0, &config()).unwrap(),
        &[RULE],
    )
}

#[test]
fn partial_add_counts_collect_independent_contradictions_at_original_fields() {
    // GIVEN: incomplete adds still have independent physical counts and a DV cardinality.
    let bytes = concat!(
        "{\"add\":{\"stats\":\"{\\\"numRecords\\\":-1}\"}}\n",
        "{\"add\":{\"stats\":\"{\\\"numRecords\\\":-2}\"}}\n",
        "{\"add\":{\"stats\":\"{\\\"numRecords\\\":2}\",",
        "\"deletionVector\":{\"cardinality\":3}}}\n",
    )
    .as_bytes()
    .to_vec();
    // WHEN: the public pipeline checks every add without requiring canonical Add construction.
    let report = inspect(bytes.clone());
    // THEN: all count failures retain their own original field and owned source bytes.
    let violations: Vec<_> = report
        .findings()
        .iter()
        .filter(|finding| finding.kind == DiagnosticKind::Violation)
        .collect();
    assert_eq!(violations.len(), 3, "{}", report.to_text());
    assert_eq!(
        violations
            .iter()
            .filter(|finding| finding.primary.as_ref().is_some_and(|origin| {
                origin.path.last() == Some(&PathSegment::Key("numRecords".into()))
            }))
            .count(),
        2
    );
    assert!(
        violations
            .iter()
            .any(|finding| finding.primary.as_ref().is_some_and(|origin| {
                origin.path.last() == Some(&PathSegment::Key("cardinality".into()))
            }))
    );
    assert!(
        report
            .sources()
            .iter()
            .all(|source| !source.bytes.is_empty())
    );
}

#[rstest::rstest]
#[case::zero(r#"{"numRecords":0}"#, false, false)]
#[case::positive(r#"{"numRecords":7}"#, false, false)]
#[case::largest(r#"{"numRecords":9223372036854775807}"#, false, false)]
#[case::negative(r#"{"numRecords":-1}"#, true, false)]
#[case::smallest(r#"{"numRecords":-9223372036854775808}"#, true, false)]
#[case::absent("{}", false, false)]
#[case::null(r#"{"numRecords":null}"#, false, false)]
#[case::string(r#"{"numRecords":"-1"}"#, false, true)]
#[case::fraction(r#"{"numRecords":1.5}"#, false, true)]
#[case::boolean(r#"{"numRecords":true}"#, false, true)]
#[case::malformed_json("{", true, false)]
#[case::duplicate(r#"{"numRecords":-1,"numRecords":2}"#, false, true)]
#[case::duplicate_equal(r#"{"numRecords":2,"numRecords":2}"#, false, true)]
#[case::unrelated_bound(r#"{"numRecords":-1,"minValues":false}"#, true, false)]
fn cached_record_counts_preserve_optional_kinds_and_uncertainty(
    #[case] stats: &str,
    #[case] violation: bool,
    #[case] blocked: bool,
) {
    // GIVEN: only the optional count matters; the add and its governing metadata are incomplete.
    let bytes = serde_json::json!({"add":{"stats":stats}}).to_string();
    // WHEN: the registered count visitor reads the existing fixed statistics cache.
    let report = inspect(bytes);
    // THEN: optional absence differs from corruption and duplicate uncertainty.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Blocked),
        blocked,
        "{}",
        report.to_text()
    );
    assert_eq!(report.is_complete(), !blocked, "{}", report.to_text());
}

#[rstest::rstest]
#[case::equal(r#"{"numRecords":5}"#, "5", false, false)]
#[case::smaller(r#"{"numRecords":5}"#, "4", false, false)]
#[case::exceeds(r#"{"numRecords":5}"#, "6", true, false)]
#[case::empty(r#"{"numRecords":0}"#, "0", false, false)]
#[case::max(
    r#"{"numRecords":9223372036854775807}"#,
    "9223372036854775807",
    false,
    false
)]
#[case::tight_is_physical(r#"{"numRecords":5,"tightBounds":true}"#, "4", false, false)]
#[case::wide_is_physical(r#"{"numRecords":5,"tightBounds":false}"#, "4", false, false)]
#[case::null_count(r#"{"numRecords":null}"#, "0", false, true)]
#[case::absent_count("{}", "0", false, true)]
#[case::negative_count(r#"{"numRecords":-1}"#, "0", true, true)]
#[case::null_cardinality(r#"{"numRecords":5}"#, "null", false, true)]
#[case::malformed_cardinality(r#"{"numRecords":5}"#, "\"bad\"", false, true)]
fn deletion_cardinality_uses_independent_physical_records(
    #[case] stats: &str,
    #[case] cardinality: &str,
    #[case] violation: bool,
    #[case] blocked: bool,
) {
    // GIVEN: the DV descriptor is partial and tight/live counts must not replace physical rows.
    let bytes = format!(
        "{{\"add\":{{\"stats\":{},\"deletionVector\":{{\"cardinality\":{cardinality}}}}}}}",
        serde_json::to_string(stats).unwrap(),
    );
    // WHEN: the relationship executes independently of full Add/DV decoding and table features.
    let report = inspect(bytes);
    // THEN: an unavailable operand leaves a gap; a known excess is a located contradiction.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Blocked),
        blocked,
        "{}",
        report.to_text()
    );
    assert_eq!(report.is_complete(), !blocked, "{}", report.to_text());
}

#[rstest::rstest]
#[case::absent_stats(r#"{"add":{"deletionVector":{"cardinality":4}}}"#)]
#[case::null_stats(r#"{"add":{"stats":null,"deletionVector":{"cardinality":4}}}"#)]
#[case::no_dv(r#"{"add":{"stats":"{\"numRecords\":2}"}}"#)]
#[case::null_dv(r#"{"add":{"stats":"{\"numRecords\":2}","deletionVector":null}}"#)]
fn absent_optional_statistics_or_dv_preserves_count_applicability(#[case] bytes: &str) {
    // GIVEN: required-statistics presence belongs to its separate, unimplemented rule.
    // WHEN: counts inspect optional declarations without inventing a physical population.
    let report = inspect(bytes);
    // THEN: this rule remains complete and does not absorb required-statistics policy.
    assert!(report.findings().is_empty(), "{}", report.to_text());
    assert!(report.is_complete(), "{}", report.to_text());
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
#[case::count(r#"{"numRecords":-1,"numRecords":2}"#, "{}", "numRecords")]
#[case::cardinality(
    r#"{"numRecords":2}"#,
    r#"{"cardinality":1,"cardinality":3}"#,
    "cardinality"
)]
fn duplicate_numbers_keep_all_real_witnesses(
    #[case] stats: &str,
    #[case] dv: &str,
    #[case] leaf: &str,
) {
    // GIVEN: two original occurrences cannot establish a chosen count or cardinality.
    let bytes = format!(
        "{{\"add\":{{\"stats\":{},\"deletionVector\":{dv}}}}}",
        serde_json::to_string(stats).unwrap()
    );
    // WHEN: the shared qualification reaches the count capability.
    let report = inspect(bytes.clone());
    // THEN: the shared nonunique anchor and complete bytes retain both duplicate occurrences.
    assert!(!report.has_violations(), "{}", report.to_text());
    let finding = report
        .findings()
        .iter()
        .find(|d| {
            d.kind == DiagnosticKind::Blocked
                && d.primary
                    .as_ref()
                    .is_some_and(|o| o.path.last() == Some(&PathSegment::Key(leaf.into())))
        })
        .unwrap();
    let origins: Vec<_> = finding.primary.iter().chain(&finding.related).collect();
    assert!(!origins.is_empty(), "{finding:?}");
    assert!(origins.iter().all(|origin| !origin.unique));
    assert!(
        report
            .sources()
            .iter()
            .any(|source| source.bytes == bytes.as_bytes())
    );
}

#[rstest::rstest]
#[case::valid(r#"{"numRecords":5}"#, "4", false, false)]
#[case::negative(r#"{"numRecords":-1}"#, "0", true, true)]
#[case::excess(r#"{"numRecords":2}"#, "3", true, false)]
#[case::absent("{}", "0", false, true)]
#[case::null(r#"{"numRecords":null}"#, "0", false, true)]
#[case::malformed(r#"{"numRecords":"bad"}"#, "0", false, true)]
#[case::duplicate(r#"{"numRecords":-1,"numRecords":2}"#, "0", false, true)]
fn native_counts_keep_partial_add_independence_and_source_contract(
    #[case] stats: &str,
    #[case] cardinality: &str,
    #[case] violation: bool,
    #[case] blocked: bool,
) {
    // GIVEN: native Arrow declares only the independent stats and cardinality fields.
    let bytes = format!(
        "{{\"add\":{{\"stats\":{},\"deletionVector\":{{\"cardinality\":{cardinality}}}}}}}",
        serde_json::to_string(stats).unwrap(),
    );
    let schema = Schema::new(vec![Field::new(
        "add",
        DataType::Struct(
            vec![
                Field::new("stats", DataType::Utf8, true),
                Field::new(
                    "deletionVector",
                    DataType::Struct(vec![Field::new("cardinality", DataType::Int64, true)].into()),
                    true,
                ),
            ]
            .into(),
        ),
        true,
    )]);
    let batches = ReaderBuilder::new(Arc::new(schema))
        .with_batch_size(1)
        .build(Cursor::new(bytes.as_bytes()))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    // WHEN: both public adapters reach the same finished count provider.
    let raw = inspect(bytes);
    let native = RuleObservations::new(lint::inspect_arrow(&batches, 0, &config()), &[RULE]);
    // THEN: scalar violations/gaps agree; native locations never invent byte spans.
    assert_eq!(native.has_violations(), violation, "{}", native.to_text());
    assert_eq!(raw.has_violations(), violation, "{}", raw.to_text());
    assert_eq!(
        native
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Blocked),
        blocked,
        "{}",
        native.to_text()
    );
    assert_eq!(native.is_complete(), raw.is_complete());
    assert!(native.findings().iter().all(|d| {
        d.primary
            .iter()
            .chain(&d.related)
            .all(|origin| origin.span.is_none())
    }));
}

#[rstest::rstest]
#[case::count_string(r#"{"numRecords":"-1"}"#)]
#[case::count_fraction(r#"{"numRecords":1.5}"#)]
#[case::count_boolean(r#"{"numRecords":true}"#)]
fn source_representation_violation_survives_unavailable_typed_count(#[case] stats: &str) {
    // GIVEN: the shared preparation records malformed source kinds separately from typed counts.
    let bytes = serde_json::json!({"add":{"stats":stats}}).to_string();
    // WHEN: all selected rules execute, regardless of which rule observations are requested.
    let report = inspect(bytes);
    // THEN: count comparison stays incomplete while its separate source check proves corruption.
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Blocked)
    );
    assert!(
        report
            .full
            .findings()
            .iter()
            .any(|d| d.rule == "content.stats.fields" && d.kind == DiagnosticKind::Violation)
    );
}

#[test]
fn duplicate_stats_parent_blocks_counts_without_selecting_a_payload() {
    // GIVEN: each original stats occurrence contains a contradictory negative count.
    let bytes = r#"{"add":{"stats":"{\"numRecords\":-1}","stats":"{\"numRecords\":-2}"}}"#;
    // WHEN: the count query sees the original ambiguous parent.
    let report = inspect(bytes);
    // THEN: it keeps both original payloads and never uses one as a qualified scalar.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(!report.is_complete(), "{}", report.to_text());
    assert!(
        report
            .sources()
            .iter()
            .any(|source| source.bytes == bytes.as_bytes())
    );
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Blocked
                && d.primary.as_ref().is_some_and(|origin| !origin.unique))
    );
}

#[test]
fn remove_statistics_and_bootstrap_counts_do_not_become_selected_add_counts() {
    // GIVEN: old original statistics and a selected remove both carry negative counts.
    let old = RawCommit::new(0, r#"{"add":{"stats":"{\"numRecords\":-1}"}}"#);
    let selected = RawCommit::new(1, r#"{"remove":{"stats":"{\"numRecords\":-2}"}}"#);
    // WHEN: the public selected-version API uses the prefix only for shared analysis.
    let report = RuleObservations::new(
        lint::inspect_commits(&[old, selected], 1, &config()).unwrap(),
        &[RULE],
    );
    // THEN: this original-add rule does not assert over old or removed rows.
    assert!(report.findings().is_empty(), "{}", report.to_text());
    assert!(report.is_complete(), "{}", report.to_text());
}

#[test]
fn simultaneous_bounds_and_count_gaps_preserve_commit_cause_order() {
    // GIVEN: bounds and DV counts independently lack a physical record population.
    let bytes = concat!(
        r#"{"add":{"path":"a.parquet","partitionValues":{},"size":1,"#,
        r#""modificationTime":0,"dataChange":true,"#,
        r#""stats":"{\"minValues\":{\"x\":1},\"maxValues\":{\"x\":2}}","#,
        r#""deletionVector":{"cardinality":0}}}"#,
        "\n",
    );
    // WHEN: the public commit pipeline runs both checks at their registry positions.
    let report = lint::inspect_commits(
        &[RawCommit::new(0, bytes.as_bytes().to_vec())],
        0,
        &config(),
    )
    .unwrap();
    let cause = |message| {
        report
            .causes()
            .iter()
            .find(|cause| cause.message == message)
            .unwrap()
            .id
            .rsplit(':')
            .next()
            .unwrap()
            .parse::<usize>()
            .unwrap()
    };
    // THEN: bounds retains the earlier cause identity from the accepted commit phase.
    assert!(
        cause("bound ordering needs a known non-null live population")
            < cause("DV comparison requires independent physical records"),
        "{}",
        report.to_json().unwrap()
    );
}
