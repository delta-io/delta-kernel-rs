pub mod common;

use std::io::Cursor;
use std::sync::Arc;

use common::RuleObservations;
use delta_integrity::lint::{self, Config, DiagnosticKind, RawCommit};
use delta_kernel::actions::get_all_actions_schema;
use delta_kernel::arrow::datatypes::{DataType, Schema};
use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use serde_json::{Value, json};

const ENCODING: &str = "content.partition.encoding";
const SCHEMA: &str = "content.partition.schema";

fn config() -> Config {
    Config {
        metadata: false,
        content: true,
        warnings_as_errors: false,
    }
}

fn rows(fields: Value, columns: Value, values: &str) -> Vec<Value> {
    let mut rows: Vec<Value> = std::str::from_utf8(common::VALID_COMMIT)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    rows[1]["metaData"]["schemaString"] =
        json!({"type":"struct","fields":fields}).to_string().into();
    rows[1]["metaData"]["partitionColumns"] = columns;
    rows.push(
        serde_json::from_str(&format!(r#"{{"add":{{"partitionValues":{values}}}}}"#)).unwrap(),
    );
    rows
}

fn bytes(rows: &[Value]) -> String {
    rows.iter().map(|row| format!("{row}\n")).collect()
}

fn field(name: &str, kind: &str) -> Value {
    json!({"name":name,"type":kind,"nullable":true,"metadata":{}})
}

fn inspect(rows: &[Value], rules: &[&str]) -> RuleObservations {
    RuleObservations::new(
        lint::inspect_commits(&[RawCommit::new(0, bytes(rows))], 0, &config()).unwrap(),
        rules,
    )
}

#[test]
fn partition_encoding_rejects_cached_byte_overflow_in_partial_add() {
    // GIVEN: the partial Add's physical partition type is byte.
    let rows = rows(json!([field("p", "byte")]), json!(["p"]), r#"{"p":"128"}"#);
    // WHEN: the registered encoding requirement consumes the cached codec result.
    let report = inspect(&rows, &[ENCODING]);
    // THEN: overflow remains an original-field violation without a complete Add.
    assert!(report.has_violations(), "{}", report.to_text());
    assert!(
        report
            .findings()
            .iter()
            .all(|d| d.kind == DiagnosticKind::Violation)
    );
}

#[test]
fn partition_schema_reports_missing_and_extra_literal_keys_independently() {
    // GIVEN: p is required but absent, and another literal key was recorded instead.
    let rows = rows(
        json!([field("p", "long")]),
        json!(["p"]),
        r#"{"q/x.y":null}"#,
    );
    // WHEN: the registered schema requirement checks independently of value decoding.
    let report = inspect(&rows, &[SCHEMA]);
    // THEN: the missing key and extra key remain separate contradictions.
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

#[rstest::rstest]
#[case::byte_min("byte", "-128", (false, false))]
#[case::byte_overflow("byte", "128", (true, false))]
#[case::short_max("short", "32767", (false, false))]
#[case::short_overflow("short", "32768", (true, false))]
#[case::integer_max("integer", "2147483647", (false, false))]
#[case::integer_overflow("integer", "2147483648", (true, false))]
#[case::long_max("long", "9223372036854775807", (false, false))]
#[case::long_overflow("long", "9223372036854775808", (true, false))]
#[case::fractional_integer("long", "1.5", (true, false))]
#[case::decimal_exact("decimal(5,2)", "123.45", (false, false))]
#[case::decimal_overflow("decimal(5,2)", "1234.56", (true, false))]
#[case::boolean("boolean", "true", (false, false))]
#[case::invalid_boolean("boolean", "yes", (true, false))]
#[case::leap_date("date", "2024-02-29", (false, false))]
#[case::invalid_date("date", "2023-02-29", (true, false))]
#[case::utc("timestamp", "2024-02-29T12:13:14.123456Z", (false, false))]
#[case::offset("timestamp", "2024-02-29T12:13:14+05:30", (false, false))]
#[case::invalid_utc("timestamp", "2024-02-30T12:13:14Z", (true, false))]
#[case::writer_zone_unknown("timestamp", "2024-02-29 12:13:14", (false, true))]
#[case::empty_timestamp_null("timestamp", "", (false, false))]
#[case::ntz("timestamp_ntz", "2024-02-29 12:13:14.123456", (false, false))]
#[case::invalid_ntz("timestamp_ntz", "2024-02-30 12:13:14", (true, false))]
#[case::empty_long_null("long", "", (false, false))]
#[case::literal_string("string", "p/x.y", (false, false))]
#[case::binary("binary", "abc", (false, false))]
fn primitive_encoding_keeps_exact_cached_codecs(
    #[case] kind: &str,
    #[case] value: &str,
    #[case] expected: (bool, bool),
    #[values(false, true)] native: bool,
) {
    // GIVEN: a physical primitive partition uses its original string encoding.
    let values = json!({"p":value}).to_string();
    let rows = rows(json!([field("p", kind)]), json!(["p"]), &values);
    // WHEN: raw or native evidence reaches the same registered codec callback.
    let report = inspect_adapter(&rows, &[ENCODING], native);
    // THEN: exact codec failures differ from an unavailable writer-zone interpretation.
    assert_eq!(report.has_violations(), expected.0, "{}", report.to_text());
    assert_eq!(has_gap(&report), expected.1, "{}", report.to_text());
    if native {
        assert!(report.findings().iter().all(|d| {
            d.primary
                .iter()
                .chain(&d.related)
                .all(|origin| origin.span.is_none())
        }));
    }
}

fn has_gap(report: &RuleObservations) -> bool {
    report
        .findings()
        .iter()
        .any(|d| d.kind == DiagnosticKind::Blocked)
}

fn inspect_adapter(rows: &[Value], rules: &[&str], native: bool) -> RuleObservations {
    if !native {
        return inspect(rows, rules);
    }
    let canonical: Schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
    let schema = Schema::new(
        canonical
            .fields()
            .iter()
            .map(|field| {
                let mut field = field.as_ref().clone();
                if field.name() == "add"
                    && let DataType::Struct(fields) = field.data_type()
                {
                    let fields = fields
                        .iter()
                        .filter(|f| f.name() == "partitionValues")
                        .cloned()
                        .collect::<Vec<_>>();
                    field = field.with_data_type(DataType::Struct(fields.into()));
                }
                field
            })
            .collect::<Vec<_>>(),
    );
    let bytes = bytes(rows);
    let batches = ReaderBuilder::new(Arc::new(schema))
        .with_batch_size(1)
        .build(Cursor::new(bytes.as_bytes()))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    RuleObservations::new(lint::inspect_arrow(&batches, 0, &config()), rules)
}

#[rstest::rstest]
#[case::present(r#"{"p":"1"}"#, 0)]
#[case::explicit_null(r#"{"p":null}"#, 0)]
#[case::empty_null(r#"{"p":""}"#, 0)]
#[case::missing(r#"{}"#, 1)]
#[case::extra_null(r#"{"p":null,"q.x/y":null}"#, 1)]
fn partition_schema_distinguishes_keys_from_values(
    #[case] values: &str,
    #[case] violations: usize,
    #[values(false, true)] native: bool,
) {
    // GIVEN: p is the one physical partition key, even when its value is NULL.
    let rows = rows(json!([field("p", "long")]), json!(["p"]), values);
    // WHEN: key membership is checked on raw or native partial Adds.
    let report = inspect_adapter(&rows, &[SCHEMA], native);
    // THEN: only absent or extra keys violate membership.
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
    assert!(!has_gap(&report), "{}", report.to_text());
}

#[rstest::rstest]
#[case::physical(r#"{"phys.p/x":"1"}"#, 0)]
#[case::physical_null(r#"{"phys.p/x":null}"#, 0)]
#[case::logical(r#"{"logical":"1"}"#, 2)]
fn mapped_partition_keys_remain_literal_physical_names(
    #[case] values: &str,
    #[case] violations: usize,
    #[values(false, true)] native: bool,
) {
    // GIVEN: a mapped logical column has a physical key containing both dot and slash.
    let mut mapped = field("logical", "long");
    mapped["metadata"] = json!({"delta.columnMapping.id":1,
        "delta.columnMapping.physicalName":"phys.p/x"});
    let mut rows = rows(json!([mapped]), json!(["logical"]), values);
    rows[0] = json!({"protocol":{"minReaderVersion":2,"minWriterVersion":5}});
    rows[1]["metaData"]["configuration"] = json!({"delta.columnMapping.mode":"name",
        "delta.columnMapping.maxColumnId":"1"});
    // WHEN: schema membership uses governing mapping rather than splitting the key as a path.
    let report = inspect_adapter(&rows, &[SCHEMA], native);
    // THEN: logical spelling cannot stand in for the literal physical key.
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
    assert!(!has_gap(&report), "{}", report.to_text());
}

#[rstest::rstest]
#[case::duplicate_key(r#"{"p":"1","p":"2","q":"128"}"#, true, true)]
#[case::bad_codec_sibling(r#"{"p":"bad","q":"128"}"#, true, false)]
#[case::rejected_map(r#"{"p":false,"q":"128"}"#, false, true)]
fn member_qualification_preserves_known_codecs_and_rejected_maps(
    #[case] values: &str,
    #[case] known: bool,
    #[case] blocked: bool,
) {
    // GIVEN: codec failures and source-map rejection have distinct qualification.
    let mut rows = rows(
        json!([field("p", "byte"), field("q", "byte")]),
        json!(["p", "q"]),
        "{}",
    );
    rows.pop();
    let bytes = format!(
        "{}{{\"add\":{{\"partitionValues\":{values}}}}}\n",
        bytes(&rows)
    );
    // WHEN: inspection retains the original duplicate occurrence bytes rather than reserializing.
    let report = RuleObservations::new(
        lint::inspect_commits(&[RawCommit::new(0, bytes)], 0, &config()).unwrap(),
        &[ENCODING],
    );
    // THEN: readable siblings keep their codecs; whole-map rejection stays an explicit gap.
    assert_eq!(report.has_violations(), known, "{}", report.to_text());
    assert_eq!(has_gap(&report), blocked, "{}", report.to_text());
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Violation
                && d.primary
                    .as_ref()
                    .is_some_and(|p| p.path.last() == Some(&lint::PathSegment::Key("q".into())))),
        known
    );
    assert!(report.sources().iter().any(|s| {
        s.bytes
            .windows(values.len())
            .any(|window| window == values.as_bytes())
    }));
}

#[rstest::rstest]
#[case::missing(r#"{}"#)]
#[case::null(r#"{"partitionValues":null}"#)]
#[case::wrong_kind(r#"{"partitionValues":[]}"#)]
fn unusable_partition_containers_do_not_certify_membership(#[case] add: &str) {
    // GIVEN: the partition map cannot establish a closed key population.
    let mut rows = rows(json!([field("p", "long")]), json!(["p"]), "{}");
    *rows.last_mut().unwrap() = json!({"add":serde_json::from_str::<Value>(add).unwrap()});
    // WHEN: both content rules inspect the original partial action.
    let report = inspect(&rows, &[ENCODING, SCHEMA]);
    // THEN: unavailable object evidence cannot masquerade as a proven missing p key.
    assert!(has_gap(&report), "{}", report.to_text());
    assert!(
        !report
            .findings()
            .iter()
            .any(|d| d.expected == "partition key is present, including null values"),
        "{}",
        report.to_text()
    );
}

#[rstest::rstest]
#[case::no_metadata(false)]
#[case::unknown_mapping(true)]
fn unknown_schema_keeps_strings_blocked_but_null_encoding_independent(#[case] mapping: bool) {
    // GIVEN: a string needs a qualified codec while NULL does not.
    let mut rows = rows(
        json!([field("p", "long"), field("q", "long")]),
        json!(["p", "q"]),
        r#"{"p":"1","q":null}"#,
    );
    if mapping {
        rows[1]["metaData"]["configuration"] = json!({"delta.columnMapping.mode":"future"});
    } else {
        rows.remove(1);
    }
    // WHEN: the query refuses to infer an absent schema or an unsupported mapping policy.
    let report = inspect(&rows, &[ENCODING, SCHEMA]);
    // THEN: the string and schema obligations remain gaps without inventing encoding corruption.
    assert!(has_gap(&report), "{}", report.to_text());
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(report.coverage().iter().any(|c| c.rule == ENCODING
        && c.disposition == lint::Disposition::Evaluated
        && matches!(&c.subject, lint::Subject::Occurrence(e)
            if e.origin.path.last() == Some(&lint::PathSegment::Key("q".into())))));
}

#[rstest::rstest]
#[case::new_type(false)]
#[case::new_name(true)]
fn readded_files_use_current_governing_partition_metadata(#[case] renamed: bool) {
    // GIVEN: a file originated under a byte partition before current metadata changed.
    let mut before = rows(json!([field("p", "byte")]), json!(["p"]), r#"{"p":"1"}"#);
    before.last_mut().unwrap()["add"]["path"] = json!("a.parquet");
    let name = if renamed { "q" } else { "p" };
    let values = json!({name:"128"}).to_string();
    let mut after = rows(json!([field(name, "long")]), json!([name]), &values);
    after.last_mut().unwrap()["add"]["path"] = json!("a.parquet");
    // WHEN: the same path is readded under current whole-commit metadata.
    let report = RuleObservations::new(
        lint::inspect_commits(
            &[
                RawCommit::new(0, bytes(&before)),
                RawCommit::new(1, bytes(&after)),
            ],
            1,
            &config(),
        )
        .unwrap(),
        &[ENCODING, SCHEMA],
    );
    // THEN: its physical creation schema is not substituted for governing partition semantics.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(!has_gap(&report), "{}", report.to_text());
}

#[rstest::rstest]
fn whole_commit_metadata_governs_adds_in_either_line_order(#[values(false, true)] add_first: bool) {
    // GIVEN: the Add's partition type and names are established elsewhere in this same commit.
    let mut rows = rows(json!([field("p", "byte")]), json!(["p"]), r#"{"p":"128"}"#);
    if add_first {
        let add = rows.pop().unwrap();
        rows.insert(0, add);
    }
    // WHEN: the shared frame resolves P&M before either named requirement runs.
    let report = inspect(&rows, &[ENCODING, SCHEMA]);
    // THEN: line order changes neither the encoding contradiction nor the legal key membership.
    assert_eq!(
        report
            .findings()
            .iter()
            .filter(|d| d.rule == ENCODING && d.kind == DiagnosticKind::Violation)
            .count(),
        1,
        "{}",
        report.to_text()
    );
    assert!(
        !report.findings().iter().any(|d| d.rule == SCHEMA),
        "{}",
        report.to_text()
    );
}

#[test]
fn remove_and_cdc_partition_maps_do_not_acquire_add_schema_obligations() {
    // GIVEN: non-Add actions carry encodings and keys invalid for the current Add partition schema.
    let mut rows = rows(json!([field("p", "byte")]), json!(["p"]), "{}");
    rows.pop();
    rows.extend([
        json!({"remove":{"partitionValues":{"q":"128"}}}),
        json!({"cdc":{"partitionValues":{"q":"128"}}}),
    ]);
    // WHEN: only original Add populations are selected by the two scoped queries.
    let report = inspect(&rows, &[ENCODING, SCHEMA]);
    // THEN: neither rule invents a current-schema requirement for Remove or CDC.
    assert!(report.findings().is_empty(), "{}", report.to_text());
}

#[test]
fn every_add_keeps_its_own_partition_codec_failure() {
    // GIVEN: three independent original partial Adds overflow the same physical byte partition.
    let mut rows = rows(json!([field("p", "byte")]), json!(["p"]), r#"{"p":"128"}"#);
    let add = rows.last().unwrap().clone();
    rows.extend([add.clone(), add]);
    // WHEN: the finished encoding check processes the whole original Add population.
    let report = inspect(&rows, &[ENCODING]);
    // THEN: an earlier failure does not discard later actions or conflate their source identities.
    assert_eq!(
        report
            .findings()
            .iter()
            .filter(|d| d.kind == DiagnosticKind::Violation)
            .count(),
        3,
        "{}",
        report.to_text()
    );
}

#[rstest::rstest]
#[case::missing(r#"{}"#)]
#[case::extra(r#"{"p":"1","q.x/y":null}"#)]
fn proven_partition_key_violations_complete_their_original_obligations(#[case] values: &str) {
    // GIVEN: the key population proves a missing or unexpected physical partition key.
    let rows = rows(json!([field("p", "long")]), json!(["p"]), values);
    // WHEN: the ordinary key predicate emits the located contradiction.
    let report = inspect(&rows, &[SCHEMA]);
    // THEN: its proven obligation keeps the same completed coverage as the original source check.
    assert!(report.has_violations(), "{}", report.to_text());
    for diagnostic in report.findings() {
        assert!(
            report
                .coverage()
                .iter()
                .any(|entry| entry.subject == diagnostic.subject
                    && entry.disposition == lint::Disposition::Evaluated),
            "{}",
            report.to_text()
        );
    }
}
