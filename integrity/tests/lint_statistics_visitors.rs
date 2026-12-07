pub mod common;

use std::io::Cursor;
use std::sync::Arc;

use common::RuleObservations;
use delta_integrity::lint::{self, Config, DiagnosticKind, RawCommit};
use delta_kernel::arrow::datatypes::{DataType, Field, Schema};
use delta_kernel::arrow::json::ReaderBuilder;

fn inspect(stats: serde_json::Value, rules: &[&str]) -> RuleObservations {
    let bytes = serde_json::json!({"add":{"stats":stats}}).to_string();
    RuleObservations::new(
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
        rules,
    )
}

#[rstest::rstest]
#[case::not_a_string(serde_json::json!(false), false)]
#[case::not_an_object(serde_json::json!("[]"), true)]
fn statistics_representation_rejects_invalid_optional_documents(
    #[case] stats: serde_json::Value,
    #[case] violation: bool,
) {
    // GIVEN: a partial add has statistics with the wrong source representation.
    // WHEN: the registered finished check inspects the prepared document.
    let report = inspect(stats, &["content.stats.json"]);
    // THEN: source defects remain violations without requiring a complete Add or schema.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    if !violation {
        assert!(!report.is_complete(), "{}", report.to_text());
    }
}

#[test]
fn malformed_stats_count_does_not_hide_independent_null_counts() {
    // GIVEN: cached source issues coexist with independently readable numeric siblings.
    let stats = serde_json::json!(r#"{"numRecords":"bad","nullCount":{"p":1}}"#);
    // WHEN: the fields visitor emits prepared source defects without decoding the action again.
    let report = inspect(stats, &["content.stats.fields"]);
    // THEN: the original malformed count remains a source violation.
    assert!(report.has_violations(), "{}", report.to_text());
}

fn with_schema(stats: &str, deleted: i64, data_type: &str, rules: &[&str]) -> RuleObservations {
    let mut rows: Vec<serde_json::Value> = std::str::from_utf8(common::VALID_COMMIT)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    rows[1]["metaData"]["schemaString"] = serde_json::json!({"type":"struct","fields":[
        {"name":"p","type":data_type,"nullable":true,"metadata":{}}
    ]})
    .to_string()
    .into();
    let mut add = serde_json::json!({"stats":stats});
    if deleted > 0 {
        add["deletionVector"] = serde_json::json!({"cardinality":deleted});
    }
    rows.push(serde_json::json!({"add":add}));
    let bytes = rows
        .iter()
        .map(|row| format!("{row}\n"))
        .collect::<String>();
    RuleObservations::new(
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
        rules,
    )
}

#[test]
fn bound_types_reject_exact_declared_short_overflow() {
    // GIVEN: a short column has a bound just outside its canonical integer range.
    // WHEN: the prepared bound type is inspected without requiring the rest of the Add.
    let report = with_schema(
        r#"{"minValues":{"p":32768}}"#,
        0,
        "short",
        &["content.stats.types"],
    );
    // THEN: the original bound encoding remains a located source violation.
    assert!(report.has_violations(), "{}", report.to_text());
}

#[test]
fn malformed_tightness_stays_unavailable_instead_of_becoming_default_true() {
    // GIVEN: an explicit malformed tightBounds cannot use the absent-field default.
    // WHEN: the source-only tightness check observes the cached Boolean qualification.
    let report = inspect(
        serde_json::json!(r#"{"tightBounds":"bad"}"#),
        &["content.stats.tightness"],
    );
    // THEN: unavailable explicit tightness retains its own blocked obligation.
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
}

#[test]
fn bound_schema_requires_the_independent_emission_association() {
    // GIVEN: bounds exist without any qualified original table schema.
    // WHEN: the association check runs independently of the physical-file or latest schema.
    let report = inspect(
        serde_json::json!(r#"{"minValues":{"p":1}}"#),
        &["content.stats.schema"],
    );
    // THEN: missing emission context remains a gap rather than a guessed association.
    assert!(!report.is_complete(), "{}", report.to_text());
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Blocked)
    );
}

#[rstest::rstest]
#[case::negative(-1)]
#[case::exceeds_physical(3)]
fn null_count_predicates_keep_partial_add_independence(#[case] count: i64) {
    // GIVEN: a partial add still has independently typed record and null counts.
    let stats = serde_json::json!({"numRecords":2,"nullCount":{"p":count}}).to_string();
    // WHEN: the finished numeric rule receives qualified scalars and their population.
    let report = inspect(serde_json::json!(stats), &["content.stats.null-count"]);
    // THEN: both intrinsic negativity and an impossible population are detected.
    assert!(report.has_violations(), "{}", report.to_text());
}

#[test]
fn ordered_bounds_detect_a_contradiction_for_known_live_nonnull_rows() {
    // GIVEN: canonical long bounds describe two non-null live rows in reverse order.
    let stats = r#"{"numRecords":2,"minValues":{"p":3},"maxValues":{"p":1},"nullCount":{"p":0}}"#;
    // WHEN: the paired scalar callback checks the prepared emission schema and population.
    let report = with_schema(stats, 0, "long", &["content.stats.bounds"]);
    // THEN: the minimum is located as an ordering violation.
    assert!(report.has_violations(), "{}", report.to_text());
}

#[rstest::rstest]
#[case::physical_valid(2, 0, true, 2, false)]
#[case::physical_impossible(2, 0, true, 3, true)]
#[case::tight_live_valid(2, 1, true, 1, false)]
#[case::tight_live_impossible(2, 1, true, 2, true)]
#[case::wide_physical_valid(2, 1, false, 2, false)]
#[case::wide_physical_impossible(2, 1, false, 3, false)]
#[case::empty(0, 0, true, 0, false)]
#[case::negative(2, 0, true, -1, true)]
fn null_population_keeps_tight_live_and_wide_physical_counts(
    #[case] records: i64,
    #[case] deleted: i64,
    #[case] tight: bool,
    #[case] nulls: i64,
    #[case] violation: bool,
) {
    // GIVEN: the same independently typed counts can denote different tight and wide populations.
    let stats = serde_json::json!({"numRecords":records,"tightBounds":tight,
        "nullCount":{"p":nulls}})
    .to_string();
    // WHEN: the finished null-count callback receives the qualified applicable population.
    let report = with_schema(&stats, deleted, "long", &["content.stats.null-count"]);
    // THEN: tight counts use live rows; wide nonzero, nonphysical counts are uninformative.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert!(report.is_complete(), "{}", report.to_text());
}

#[rstest::rstest]
#[case::equal("long", ("2", "2"), ("0", "2", "true", 0), (false, false))]
#[case::ordered("long", ("1", "3"), ("0", "2", "true", 0), (false, false))]
#[case::reversed("long", ("3", "1"), ("0", "2", "true", 0), (true, false))]
#[case::all_null("long", ("3", "1"), ("2", "2", "true", 0), (false, false))]
#[case::empty("long", ("3", "1"), ("0", "0", "true", 0), (false, false))]
#[case::all_deleted("long", ("3", "1"), ("0", "2", "true", 2), (false, false))]
#[case::wide("long", ("3", "1"), ("0", "2", "false", 0), (true, false))]
#[case::unknown_nulls("long", ("3", "1"), ("null", "2", "true", 0), (false, true))]
#[case::unknown_records("long", ("3", "1"), ("0", "null", "true", 0), (false, true))]
#[case::string_collation("string", ("\"a\"", "\"b\""), ("0", "2", "true", 0), (false, true))]
#[case::nan("double", ("\"NaN\"", "1"), ("0", "2", "true", 0), (false, true))]
#[case::decimal("decimal(10,2)", ("2.20", "1.10"), ("0", "2", "true", 0), (true, false))]
#[case::large_long(
    "long", ("9223372036854775807", "9223372036854775806"),
    ("0", "2", "true", 0), (true, false)
)]
fn ordering_respects_canonical_values_and_nonnull_population_proofs(
    #[case] data_type: &str,
    #[case] bounds: (&str, &str),
    #[case] population: (&str, &str, &str, i64),
    #[case] expected: (bool, bool),
) {
    let (min, max) = bounds;
    let (nulls, records, tight, deleted) = population;
    let (violation, blocked) = expected;
    // GIVEN: canonical scalar encodings have independently declared physical/live populations.
    let stats = format!(
        "{{\"numRecords\":{records},\"tightBounds\":{tight},\"minValues\":{{\"p\":{min}}},\
        \"maxValues\":{{\"p\":{max}}},\"nullCount\":{{\"p\":{nulls}}}}}"
    );
    // WHEN: the ordering predicate uses the cached emission types without numeric coercion.
    let report = with_schema(&stats, deleted, data_type, &["content.stats.bounds"]);
    // THEN: empty/all-null populations are inapplicable and unsupported ordering remains a gap.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(!report.is_complete(), blocked, "{}", report.to_text());
}

#[rstest::rstest]
#[case::valid(r#"{"numRecords":2,"nullCount":{"p":2}}"#, false, false)]
#[case::negative(r#"{"numRecords":2,"nullCount":{"p":-1}}"#, true, false)]
#[case::too_many(r#"{"numRecords":2,"nullCount":{"p":3}}"#, true, false)]
#[case::absent("{}", false, false)]
#[case::null(r#"{"nullCount":null}"#, false, false)]
#[case::unavailable_population(r#"{"nullCount":{"p":1}}"#, false, true)]
#[case::duplicate(r#"{"numRecords":2,"nullCount":{"p":0,"p":3}}"#, false, true)]
#[case::malformed_sibling(r#"{"numRecords":2,"nullCount":{"p":"bad","q":3}}"#, true, true)]
fn native_null_queries_preserve_independent_scalars_and_uncertainty(
    #[case] stats: &str,
    #[case] violation: bool,
    #[case] blocked: bool,
) {
    // GIVEN: native Arrow supplies a partial Add with only the original statistics text.
    let bytes = serde_json::json!({"add":{"stats":stats}}).to_string();
    let schema = Schema::new(vec![Field::new(
        "add",
        DataType::Struct(vec![Field::new("stats", DataType::Utf8, true)].into()),
        true,
    )]);
    let batches = ReaderBuilder::new(Arc::new(schema))
        .build(Cursor::new(bytes.as_bytes()))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    // WHEN: the public raw and native adapters use the same typed scalar capability.
    let raw = inspect(serde_json::json!(stats), &["content.stats.null-count"]);
    let native = RuleObservations::new(
        lint::inspect_arrow(
            &batches,
            0,
            &Config {
                metadata: false,
                content: true,
                warnings_as_errors: false,
            },
        ),
        &["content.stats.null-count"],
    );
    // THEN: both preserve the obligation, and native evidence never receives invented byte spans.
    for report in [&raw, &native] {
        assert_eq!(report.has_violations(), violation, "{}", report.to_text());
        assert_eq!(!report.is_complete(), blocked, "{}", report.to_text());
    }
    assert!(native.findings().iter().all(|d| {
        d.primary
            .iter()
            .chain(&d.related)
            .all(|origin| origin.span.is_none())
    }));
}

#[rstest::rstest]
#[case::explicit_null(serde_json::Value::Null, false)]
#[case::empty(serde_json::json!("{}"), true)]
fn optional_statistics_do_not_acquire_a_required_presence_contract(
    #[case] stats: serde_json::Value,
    #[case] complete: bool,
) {
    // GIVEN: the seven optional source/semantic checks do not own feature-required statistics.
    let rules = [
        "content.stats.json",
        "content.stats.fields",
        "content.stats.types",
        "content.stats.null-count",
        "content.stats.tightness",
        "content.stats.schema",
        "content.stats.bounds",
    ];
    // WHEN: every migrated registration inspects optional absent values or an empty object.
    let report = inspect(stats, &rules);
    // THEN: the existing NULL-document gap does not become a required-presence violation.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert_eq!(report.is_complete(), complete, "{}", report.to_text());
    assert!(
        report
            .full
            .coverage()
            .iter()
            .any(|c| c.rule == "content.stats.required"
                && c.disposition == lint::Disposition::Unimplemented)
    );
}
