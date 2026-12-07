pub mod common;
use common::RuleObservations;

use delta_integrity::lint::{self, Config, DiagnosticKind, RawCommit};
use serde_json::{Value, json};

fn metadata(schema: impl Into<Value>) -> Value {
    json!({"metaData":{
        "id":"c6beb08b-75bc-4ab7-86b8-5a465cf204c0",
        "format":{"provider":"parquet","options":{}},
        "schemaString":schema.into(), "partitionColumns":[], "configuration":{}
    }})
}

fn schema() -> Value {
    json!({"type":"struct","fields":[
        {"name":"id","type":"long","nullable":true,"metadata":{}}
    ]})
}

fn inspect(actions: &[Value], ids: &[&str]) -> RuleObservations {
    inspect_history(&[RawCommit::new(0, encode(actions))], 0, ids)
}

fn encode(actions: &[Value]) -> String {
    actions
        .iter()
        .map(Value::to_string)
        .collect::<Vec<_>>()
        .join("\n")
}

fn inspect_history(commits: &[RawCommit], version: u64, ids: &[&str]) -> RuleObservations {
    let report = lint::inspect_commits(commits, version, &Config::default()).unwrap();
    RuleObservations::new(report, ids)
}

fn finding(report: &RuleObservations, rule: &str, kind: DiagnosticKind) -> bool {
    report
        .findings()
        .iter()
        .any(|f| f.rule == rule && f.kind == kind)
}

#[test]
fn malformed_embedded_schema_is_a_located_violation() {
    let report = inspect(&[metadata("{")], &["metadata.schema.json"]);
    assert!(
        finding(&report, "metadata.schema.json", DiagnosticKind::Violation),
        "{report:#?}"
    );
    assert!(report.findings().iter().all(|f| f.primary.is_some()));
    assert!(report.is_complete());
}

#[rstest::rstest]
#[case::wrong_root(json!({"type":"array",
            "fields":[]}),
     "metadata.schema.serialization",
     DiagnosticKind::Violation)]
#[case::missing_type(json!({"type":"struct",
            "fields":[{"name":"x",
                    "metadata":{},
                    "nullable":true}]}),
     "metadata.schema.serialization",
     DiagnosticKind::Violation)]
#[case::decimal(json!({"type":"struct",
            "fields":[{"name":"x",
                    "type":"decimal(50,2)"}]}),
     "metadata.schema.type",
     DiagnosticKind::Violation)]
#[case::unknown(json!({"type":"struct",
            "fields":[{"name":"x",
                    "type":"future"}]}),
     "metadata.schema.type",
     DiagnosticKind::Blocked)]
#[case::names(json!({"type":"struct",
            "fields":[{"name":"x",
                    "type":"long"},
                {"name":"X",
                    "type":"long"}]}),
     "metadata.schema.names",
     DiagnosticKind::Violation)]
#[case::nullable(json!({"type":"struct",
            "fields":[{"name":"x",
                    "type":"long",
                    "metadata":{}}]}),
     "metadata.schema.serialization",
     DiagnosticKind::Violation)]
fn schema_structure_names_and_types_keep_distinct_findings(
    #[case] schema: Value,
    #[case] rule: &str,
    #[case] kind: DiagnosticKind,
) {
    let report = inspect(&[metadata(schema.to_string())], &[rule]);
    assert!(finding(&report, rule, kind), "{report:#?}");
}

#[rstest::rstest]
#[case::missing(json!(["absent"]), json!("long"))]
#[case::duplicate(json!(["id","ID"]), json!("long"))]
#[case::complex(json!(["id"]), json!({"type":"array","elementType":"long","containsNull":true}))]
#[case::void(json!(["id"]), json!("void"))]
fn partitions_require_distinct_eligible_top_level_columns(
    #[case] partitions: Value,
    #[case] dtype: Value,
) {
    let mut schema = schema();
    schema["fields"][0]["type"] = dtype;
    let mut metadata = metadata(schema.to_string());
    metadata["metaData"]["partitionColumns"] = partitions;
    let report = inspect(&[metadata], &["metadata.schema.partitions"]);
    assert!(
        finding(
            &report,
            "metadata.schema.partitions",
            DiagnosticKind::Violation
        ),
        "{report:#?}"
    );
}

#[rstest::rstest]
#[case::timestamp("timestamp_ntz")]
#[case::variant("variant")]
#[case::file("file")]
fn schema_feature_use_is_independent_of_kernel_support(#[case] dtype: &str) {
    let mut schema = schema();
    schema["fields"][0]["type"] = json!(dtype);
    let report = inspect(
        &[
            json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}}),
            metadata(schema.to_string()),
        ],
        &["metadata.feature.use"],
    );
    assert!(
        finding(&report, "metadata.feature.use", DiagnosticKind::Violation),
        "{report:#?}"
    );
}

#[rstest::rstest]
#[case::id_zero(json!(0), json!("physical"), "5", "metadata.columnMapping.annotations")]
#[case::id_overflow(json!(2147483648_i64),
     json!("physical"),
     "2147483648",
     "metadata.columnMapping.annotations")]
#[case::id_string(json!("5"), json!("physical"), "5", "metadata.columnMapping.annotations")]
#[case::physical_empty(json!(5), json!(""), "5", "metadata.columnMapping.annotations")]
#[case::physical_nonstring(json!(5), json!(false), "5", "metadata.columnMapping.annotations")]
#[case::max_id(json!(5), json!("physical"), "4", "metadata.columnMapping.maxId")]
fn column_mapping_annotations_and_maximum_are_validated(
    #[case] id: Value,
    #[case] physical: Value,
    #[case] maximum: &str,
    #[case] rule: &str,
) {
    let mut schema = schema();
    schema["fields"][0]["metadata"] = json!({
        "delta.columnMapping.id":id,"delta.columnMapping.physicalName":physical
    });
    let mut metadata = metadata(schema.to_string());
    metadata["metaData"]["configuration"] = json!({
        "delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":maximum
    });
    let report = inspect(&[metadata], &[rule]);
    assert!(
        finding(&report, rule, DiagnosticKind::Violation),
        "{report:#?}"
    );
}

#[test]
fn mapping_transition_retains_both_original_schemas() {
    // GIVEN: the same mapped column id changes its physical name in version one.
    let mapped = |physical: &str| {
        let mut schema = schema();
        schema["fields"][0]["metadata"] = json!({
            "delta.columnMapping.id":1,"delta.columnMapping.physicalName":physical
        });
        let mut metadata = metadata(schema.to_string());
        metadata["metaData"]["configuration"] = json!({
            "delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":"1"
        });
        metadata
    };
    // WHEN: mapping-transition observations are inspected at the selected version.
    let report = inspect_history(
        &[
            RawCommit::new(0, encode(&[mapped("old")])),
            RawCommit::new(1, encode(&[mapped("new")])),
        ],
        1,
        &["metadata.columnMapping.transition"],
    );
    // THEN: the changed physical path is a located contradiction with both source versions.
    assert!(
        finding(
            &report,
            "metadata.columnMapping.transition",
            DiagnosticKind::Violation
        ),
        "{report:#?}"
    );
    let finding = report
        .findings()
        .iter()
        .find(|f| f.kind == DiagnosticKind::Violation)
        .unwrap();
    assert_eq!(finding.primary.as_ref().unwrap().source.version, 1);
    assert!(
        finding
            .related
            .iter()
            .any(|origin| origin.source.version == 0)
    );
}

#[rstest::rstest]
#[case::valid("id > 0 AND id IS NOT NULL", None)]
#[case::missing("missing > 0", Some(("metadata.expression.resolution", DiagnosticKind::Violation)))]
#[case::result("id + 1", Some(("metadata.expression.type", DiagnosticKind::Violation)))]
#[case::unknown_function("spark_only(id)",
     Some(("metadata.expression.coverage",
             DiagnosticKind::Blocked)))]
#[case::trailing("id > 0 SELECT 1", Some(("metadata.expression.syntax", DiagnosticKind::Blocked)))]
#[case::empty("", Some(("metadata.expression.syntax", DiagnosticKind::Violation)))]
fn constraints_parse_complete_sql_and_preserve_subset_limits(
    #[case] sql: &str,
    #[case] expected: Option<(&str, DiagnosticKind)>,
) {
    let mut metadata = metadata(schema().to_string());
    metadata["metaData"]["configuration"]["delta.constraints.positive"] = json!(sql);
    let ids = [
        "metadata.expression.syntax",
        "metadata.expression.resolution",
        "metadata.expression.type",
        "metadata.expression.coverage",
    ];
    let report = inspect(&[metadata], &ids);
    if let Some((rule, kind)) = expected {
        assert!(finding(&report, rule, kind), "{report:#?}");
    } else {
        assert!(report.is_success() && report.is_complete(), "{report:#?}");
    }
}

#[rstest::rstest]
#[case::byte_literal("byte", "long", "1000", true)]
#[case::fractional_literal("long", "long", "0.5", true)]
#[case::arithmetic("long", "long", "id + 1", true)]
#[case::mixed_arithmetic("long", "double", "id + 1", true)]
#[case::different_column_type("byte", "long", "id", true)]
#[case::coalesce("byte", "byte", "coalesce(id, 1000)", true)]
#[case::same_byte_column("byte", "byte", "id", false)]
#[case::same_long_column("long", "long", "(id)", false)]
#[case::same_decimal_column("decimal(10,2)", "decimal(10,2)", "id", false)]
fn numeric_assignments_require_an_established_result_type(
    #[case] target: &str,
    #[case] source: &str,
    #[case] sql: &str,
    #[case] blocked: bool,
    #[values("delta.generationExpression", "CURRENT_DEFAULT", "EXISTS_DEFAULT")] annotation: &str,
) {
    // GIVEN: an annotation assigns a numeric expression to a precisely typed target column.
    let mut schema = schema();
    schema["fields"][0]["type"] = json!(source);
    schema["fields"].as_array_mut().unwrap().push(json!({
        "name":"result","type":target,"nullable":true,"metadata":{annotation:sql}
    }));
    // WHEN: assignment compatibility is checked without a Spark coercion engine.
    let report = inspect(
        &[metadata(schema.to_string())],
        &["metadata.expression.type"],
    );
    // THEN: only a direct column with the exact numeric type establishes assignment compatibility.
    assert_eq!(
        finding(&report, "metadata.expression.type", DiagnosticKind::Blocked),
        blocked,
        "{report:#?}"
    );
    assert!(!report.has_violations(), "{report:#?}");
    assert_eq!(report.is_success(), !blocked, "{report:#?}");
    assert_eq!(report.is_complete(), !blocked, "{report:#?}");
}

#[rstest::rstest]
#[case::date(json!("date"))]
#[case::array(json!({"type":"array","elementType":"long","containsNull":true}))]
#[case::nested_struct(json!({"type":"struct",
            "fields":[{"name":"value",
                    "type":"long",
                    "nullable":true,
                    "metadata":{}}]}))]
fn expressions_require_supported_assignment_targets(
    #[case] target: Value,
    #[values("delta.generationExpression", "CURRENT_DEFAULT", "EXISTS_DEFAULT")] annotation: &str,
) {
    let mut schema = schema();
    schema["fields"].as_array_mut().unwrap().push(json!({
        "name":"result","type":target,"nullable":true,"metadata":{annotation:"1"}
    }));
    let report = inspect(
        &[metadata(schema.to_string())],
        &["metadata.expression.type"],
    );
    assert!(
        finding(&report, "metadata.expression.type", DiagnosticKind::Blocked),
        "{report:#?}"
    );
    assert!(!report.has_violations(), "{report:#?}");
}

#[rstest::rstest]
#[case::expression_kind(json!({"delta.generationExpression":false}),
     json!("long"),
     "metadata.schema.annotations",
     DiagnosticKind::Violation)]
#[case::invariant_shape(json!({"delta.invariants":"{}"}),
     json!("long"),
     "metadata.schema.annotations",
     DiagnosticKind::Violation)]
#[case::invariant_json(json!({"delta.invariants":"{"}),
     json!("long"),
     "metadata.schema.json",
     DiagnosticKind::Violation)]
#[case::identity_step(json!({"delta.identity.start":0,
            "delta.identity.step":0,
            "delta.identity.allowExplicitInsert":false}),
     json!("long"),
     "metadata.schema.annotations",
     DiagnosticKind::Violation)]
#[case::identity_missing(json!({"delta.identity.start":0}),
     json!("long"),
     "metadata.schema.annotations",
     DiagnosticKind::Violation)]
#[case::identity_type(json!({"delta.identity.start":0,
            "delta.identity.step":1,
            "delta.identity.allowExplicitInsert":false}),
     json!("integer"),
     "metadata.schema.annotations",
     DiagnosticKind::Violation)]
#[case::identity_unknown(json!({"delta.identity.future":1}),
     json!("long"),
     "metadata.schema.annotations",
     DiagnosticKind::Blocked)]
#[case::collations_invalid(json!({"__COLLATIONS":{"id":false}}),
     json!("string"),
     "metadata.schema.annotations",
     DiagnosticKind::Violation)]
#[case::collations_gap(json!({"__COLLATIONS":{"id":"UTF8_BINARY"}}),
     json!("string"),
     "metadata.schema.annotations",
     DiagnosticKind::Blocked)]
#[case::type_changes_invalid(json!({"delta.typeChanges":[{"fromType":0,
                    "toType":"long"}]}),
     json!("long"),
     "metadata.schema.annotations",
     DiagnosticKind::Violation)]
#[case::reserved(json!({"delta.future":true}),
     json!("long"),
     "metadata.schema.annotations",
     DiagnosticKind::Blocked)]
#[case::generated_variant(json!({"delta.generationExpression":"null"}),
     json!("variant"),
     "metadata.schema.annotations",
     DiagnosticKind::Violation)]
#[case::variant_default(json!({"CURRENT_DEFAULT":"parse_json('{}')"}),
     json!("variant"),
     "metadata.expression.coverage",
     DiagnosticKind::Blocked)]
fn annotation_contracts_keep_observed_errors_and_targeted_gaps(
    #[case] annotations: Value,
    #[case] dtype: Value,
    #[case] rule: &str,
    #[case] kind: DiagnosticKind,
) {
    let mut schema = schema();
    schema["fields"][0]["metadata"] = annotations;
    schema["fields"][0]["type"] = dtype;
    let report = inspect(&[metadata(schema.to_string())], &[rule]);
    assert!(finding(&report, rule, kind), "{report:#?}");
    assert!(
        report.findings().iter().all(|f| f.primary.is_some()),
        "{report:#?}"
    );
}

#[test]
fn embedded_duplicate_keys_keep_each_literal_occurrence_and_first_origin() {
    // GIVEN: duplicate annotation-map keys contain dots and slashes as literal characters.
    let text = r#"{"type":"struct",
        "fields":[{"name":"id",
                "type":"long",
                "metadata":{"a.b":1,
                    "a.b":2,
                    "a/b":1,
                    "a/b":2}}]}"#;
    // WHEN: only embedded JSON syntax is inspected.
    let report = inspect(&[metadata(text)], &["metadata.schema.json"]);
    // THEN: each original occurrence is located without inventing spans inside decoded strings.
    let duplicates: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| f.kind == DiagnosticKind::Blocked)
        .collect();
    assert_eq!(duplicates.len(), 4, "{report:#?}");
    for finding in duplicates {
        let primary = finding.primary.as_ref().unwrap();
        assert!(!primary.unique && primary.span.is_none());
        assert!(primary.path.contains(&lint::PathSegment::Embedded));
        assert!(
            matches!(primary.path.last(), Some(lint::PathSegment::Key(key))
                if key == "a.b" || key == "a/b")
        );
        assert!(!finding.related.is_empty(), "{finding:#?}");
    }
    assert_eq!(report.sources().len(), 1);
    assert!(!report.is_complete());
}

#[test]
fn ambiguous_field_arrays_do_not_invent_duplicate_mapping_ids() {
    // GIVEN: a schema has two alternative field arrays containing the same mapped column.
    let text = r#"{"type":"struct",
        "fields":[{"name":"a",
                "type":"long",
                "metadata":{"delta.columnMapping.id":1,
                    "delta.columnMapping.physicalName":"p"}}],
        "fields":[{"name":"a",
                "type":"long",
                "metadata":{"delta.columnMapping.id":1,
                    "delta.columnMapping.physicalName":"p"}}]}"#;
    let mut metadata = metadata(text);
    metadata["metaData"]["configuration"] =
        json!({"delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":"1"});
    // WHEN: uniqueness is checked while duplicate schema keys remain semantically ambiguous.
    let report = inspect(&[metadata], &["metadata.columnMapping.ids"]);
    // THEN: alternatives block uniqueness rather than becoming simultaneous mapped columns.
    assert!(
        finding(
            &report,
            "metadata.columnMapping.ids",
            DiagnosticKind::Blocked
        ),
        "{report:#?}"
    );
    assert!(!report.has_violations(), "{report:#?}");
}

#[test]
fn duplicate_schema_annotations_do_not_hide_independent_expression_resolution() {
    // GIVEN: an unrelated metadata key is duplicated while the referenced column stays unique.
    let mut metadata = metadata(
        r#"{"type":"struct",
        "fields":[{"name":"id",
                "type":"long",
                "nullable":true,
                "metadata":{"custom":1,
                    "custom":2}}]}"#,
    );
    metadata["metaData"]["configuration"]["delta.constraints.valid"] = json!("id > 0");
    // WHEN: semantic resolution runs with the raw syntax lint excluded.
    let report = inspect(&[metadata], &["metadata.expression.resolution"]);
    // THEN: local qualification preserves the independent column resolution.
    assert!(report.is_success() && report.is_complete(), "{report:#?}");
}

#[rstest::rstest]
#[case::struct_type(json!({"type":"struct",
            "fields":[{"name":"a",
                    "type":"long"},
                {"name":"A",
                    "type":"long"}]}))]
#[case::array(json!({"type":"array",
            "elementType":{"type":"struct",
                "fields":[{"name":"a",
                        "type":"long"},
                    {"name":"A",
                        "type":"long"}]},
            "containsNull":true}))]
#[case::map(json!({"type":"map",
            "keyType":"string",
            "valueType":{"type":"struct",
                "fields":[{"name":"a",
                        "type":"long"},
                    {"name":"A",
                        "type":"long"}]},
            "valueContainsNull":true}))]
fn nested_duplicate_names_are_detected(#[case] dtype: Value) {
    let mut schema = schema();
    schema["fields"][0]["type"] = dtype;
    let report = inspect(&[metadata(schema.to_string())], &["metadata.schema.names"]);
    assert!(
        finding(&report, "metadata.schema.names", DiagnosticKind::Violation),
        "{report:#?}"
    );
}

#[test]
fn malformed_schema_sibling_survives_ambiguous_metadata_and_protocol() {
    // GIVEN: conflicting P&M occurrences include one independently malformed embedded schema.
    let actions = [
        json!({"protocol":{}}),
        metadata("{"),
        json!({"protocol":{}}),
        metadata(schema().to_string()),
    ];
    // WHEN: only raw embedded JSON syntax runs.
    let report = inspect(&actions, &["metadata.schema.json"]);
    // THEN: raw syntax is evaluated independently of governing P&M certainty.
    assert!(
        finding(&report, "metadata.schema.json", DiagnosticKind::Violation),
        "{report:#?}"
    );
    assert!(report.is_complete(), "{report:#?}");
}

#[test]
fn duplicate_mapping_ids_do_not_select_an_arbitrary_transition_witness() {
    // GIVEN: a preceding mapped schema ambiguously assigns one id to two different paths.
    let before = json!({"type":"struct","fields":[
        {"name":"a","type":"long","metadata":{
            "delta.columnMapping.id":1,"delta.columnMapping.physicalName":"p"}},
        {"name":"b","type":"long","metadata":{
            "delta.columnMapping.id":1,"delta.columnMapping.physicalName":"q"}}
    ]});
    let after = json!({"type":"struct","fields":[
        {"name":"a","type":"long","metadata":{
            "delta.columnMapping.id":1,"delta.columnMapping.physicalName":"p"}}
    ]});
    let mapped = |schema: Value| {
        let mut metadata = metadata(schema.to_string());
        metadata["metaData"]["configuration"] =
            json!({"delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":"1"});
        metadata
    };
    // WHEN: a selected transition retains one of those possible paths.
    let report = inspect_history(
        &[
            RawCommit::new(0, encode(&[mapped(before)])),
            RawCommit::new(1, encode(&[mapped(after)])),
        ],
        1,
        &["metadata.columnMapping.transition"],
    );
    // THEN: ambiguity blocks matching without an arbitrary last-wins path-change violation.
    assert!(
        finding(
            &report,
            "metadata.columnMapping.transition",
            DiagnosticKind::Blocked
        ),
        "{report:#?}"
    );
    assert!(!report.has_violations(), "{report:#?}");
}

#[rstest::rstest]
#[case::missing_fields(r#"{"type":"struct"}"#)]
#[case::unknown_object(r#"{"type":"future"}"#)]
fn missing_mapping_enumeration_cannot_close_id_coverage(#[case] schema: &str) {
    let mut metadata = metadata(schema);
    metadata["metaData"]["configuration"] =
        json!({"delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":"1"});
    let report = inspect(&[metadata], &["metadata.columnMapping.ids"]);
    assert!(
        finding(
            &report,
            "metadata.columnMapping.ids",
            DiagnosticKind::Blocked
        ),
        "{report:#?}"
    );
    assert!(!report.is_complete());
}

#[test]
fn unknown_schema_type_cannot_prove_no_feature_is_used() {
    let mut schema = schema();
    schema["fields"][0]["type"] = json!("future");
    let report = inspect(&[metadata(schema.to_string())], &["metadata.feature.use"]);
    assert!(
        finding(&report, "metadata.feature.use", DiagnosticKind::Blocked),
        "{report:#?}"
    );
    assert!(!report.has_violations());
}

#[test]
fn alternative_schema_documents_do_not_share_mapping_ids() {
    // GIVEN: repeated schemaString members each contain one valid mapped column with id one.
    let mut schema = schema();
    schema["fields"][0]["metadata"] = json!({
        "delta.columnMapping.id":1,"delta.columnMapping.physicalName":"p"
    });
    let mut metadata = metadata(schema.to_string());
    metadata["metaData"]["configuration"] =
        json!({"delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":"1"});
    let encoded = serde_json::to_string(&schema.to_string()).unwrap();
    let member = format!("\"schemaString\":{encoded}");
    let bytes = metadata
        .to_string()
        .replace(&member, &format!("{member},{member}"));
    // WHEN: mapping uniqueness inspects both original documents without choosing an alternative.
    let report = inspect_history(
        &[RawCommit::new(0, bytes)],
        0,
        &["metadata.columnMapping.ids"],
    );
    // THEN: governing ambiguity blocks coverage without combining alternative column populations.
    assert!(
        finding(
            &report,
            "metadata.columnMapping.ids",
            DiagnosticKind::Blocked
        ),
        "{report:#?}"
    );
    assert!(!report.has_violations(), "{report:#?}");
    assert!(!report.is_complete());
}

#[rstest::rstest]
#[case::struct_fields(json!({"type":"struct"}))]
#[case::array_element(json!({"type":"array","containsNull":true}))]
#[case::map_key(json!({"type":"map","valueType":"long","valueContainsNull":true}))]
#[case::map_value(json!({"type":"map","keyType":"long","valueContainsNull":true}))]
fn missing_nested_type_evidence_blocks_expression_enumeration(
    #[case] dtype: Value,
    #[values(
        "metadata.expression.syntax",
        "metadata.expression.resolution",
        "metadata.expression.type",
        "metadata.expression.coverage"
    )]
    rule: &str,
) {
    // GIVEN: a nested type omits a required child that could contain expression annotations.
    let mut schema = schema();
    schema["fields"][0]["type"] = dtype;
    // WHEN: one expression lint must enumerate the schema to establish its annotation population.
    let report = inspect(&[metadata(schema.to_string())], &[rule]);
    // THEN: absent traversal evidence blocks the lint without inventing an expression violation.
    assert!(
        finding(&report, rule, DiagnosticKind::Blocked),
        "{report:#?}"
    );
    assert!(!report.has_violations(), "{report:#?}");
    assert!(!report.is_complete());
}

fn traversal_metadata(dtype: Value) -> Value {
    let mut schema = schema();
    schema["fields"][0]["type"] = dtype;
    schema["fields"][0]["metadata"] = json!({
        "delta.columnMapping.id":1,"delta.columnMapping.physicalName":"p"
    });
    let mut metadata = metadata(schema.to_string());
    metadata["metaData"]["configuration"] =
        json!({"delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":"99"});
    metadata
}

#[rstest::rstest]
#[case::valid_struct(json!({"type":"struct","fields":[]}), false)]
#[case::valid_array(json!({"type":"array","elementType":"long","containsNull":true}), false)]
#[case::valid_map(json!({"type":"map","keyType":"string","valueType":"long",
    "valueContainsNull":true}), false)]
#[case::missing_fields(json!({"type":"struct"}), true)]
#[case::null_fields(json!({"type":"struct","fields":null}), true)]
#[case::null_field(json!({"type":"struct","fields":[null]}), true)]
#[case::boolean_field(json!({"type":"struct","fields":[true]}), true)]
#[case::number_field(json!({"type":"struct","fields":[1]}), true)]
#[case::string_field(json!({"type":"struct","fields":["long"]}), true)]
#[case::array_field(json!({"type":"struct","fields":[[]]}), true)]
#[case::missing_element(json!({"type":"array","containsNull":true}), true)]
#[case::null_element(json!({"type":"array","elementType":null,"containsNull":true}), true)]
#[case::array_element(json!({"type":"array","elementType":[],"containsNull":true}), true)]
#[case::missing_key(json!({"type":"map","valueType":"long","valueContainsNull":true}), true)]
#[case::boolean_key(json!({"type":"map","keyType":false,"valueType":"long",
    "valueContainsNull":true}), true)]
#[case::missing_value(json!({"type":"map","keyType":"string","valueContainsNull":true}), true)]
#[case::number_value(json!({"type":"map","keyType":"string","valueType":7,
    "valueContainsNull":true}), true)]
fn semantic_traversals_require_nested_types_and_object_fields(
    #[case] dtype: Value,
    #[case] blocked: bool,
    #[values(
        "metadata.schema.names",
        "metadata.schema.type",
        "metadata.schema.annotations",
        "metadata.feature.use",
        "metadata.columnMapping.annotations",
        "metadata.columnMapping.ids",
        "metadata.columnMapping.maxId",
        "metadata.expression.syntax",
        "metadata.expression.resolution",
        "metadata.expression.type",
        "metadata.expression.coverage"
    )]
    rule: &str,
) {
    // GIVEN: a mapped schema contains a complete or malformed nested type population.
    let actions = [
        json!({"protocol":{"minReaderVersion":3,"minWriterVersion":7,
            "readerFeatures":["columnMapping"],"writerFeatures":["columnMapping"]}}),
        traversal_metadata(dtype),
    ];
    // WHEN: a semantic lint runs with serialization validation excluded.
    let report = inspect(&actions, &[rule]);
    // THEN: each lint independently qualifies traversal evidence and closes only complete inputs.
    assert_eq!(
        finding(&report, rule, DiagnosticKind::Blocked),
        blocked,
        "{report:#?}"
    );
    assert_eq!(report.is_complete(), !blocked, "{report:#?}");
    assert!(!report.has_violations(), "{report:#?}");
}

#[rstest::rstest]
#[case::valid_array(json!({"type":"array","elementType":"long","containsNull":true}), false)]
#[case::missing_element(json!({"type":"array","containsNull":true}), true)]
#[case::null_element(json!({"type":"array","elementType":null,"containsNull":true}), true)]
#[case::missing_key(json!({"type":"map","valueType":"long","valueContainsNull":true}), true)]
#[case::missing_value(json!({"type":"map","keyType":"string","valueContainsNull":true}), true)]
#[case::wrong_key(json!({"type":"map","keyType":false,"valueType":"long",
    "valueContainsNull":true}), true)]
#[case::null_field(json!({"type":"struct","fields":[null]}), true)]
fn mapping_transition_requires_complete_type_traversal(
    #[case] dtype: Value,
    #[case] blocked: bool,
    #[values(false, true)] predecessor: bool,
) {
    // GIVEN: one transition endpoint has a complete or malformed nested type population.
    let complete = traversal_metadata(json!("long"));
    let nested = traversal_metadata(dtype);
    let (before, after) = if predecessor {
        (nested, complete)
    } else {
        (complete, nested)
    };
    // WHEN: transition checking receives both original schemas.
    let report = inspect_history(
        &[
            RawCommit::new(0, encode(&[before])),
            RawCommit::new(1, encode(&[after])),
        ],
        1,
        &["metadata.columnMapping.transition"],
    );
    // THEN: neither endpoint can silently omit required children from physical-path matching.
    assert_eq!(
        finding(
            &report,
            "metadata.columnMapping.transition",
            DiagnosticKind::Blocked
        ),
        blocked,
        "{report:#?}"
    );
    assert_eq!(report.is_complete(), !blocked, "{report:#?}");
    assert!(!report.has_violations(), "{report:#?}");
}

#[rstest::rstest]
#[case::omitted(None, false)]
#[case::null(Some(Value::Null), true)]
#[case::boolean(Some(json!(false)), true)]
#[case::number(Some(json!(1)), true)]
#[case::string(Some(json!("opaque")), true)]
#[case::array(Some(json!([])), true)]
fn expression_annotation_maps_keep_omission_distinct_from_wrong_kind(
    #[case] annotations: Option<Value>,
    #[case] blocked: bool,
    #[values(
        "metadata.expression.syntax",
        "metadata.expression.resolution",
        "metadata.expression.type",
        "metadata.expression.coverage"
    )]
    rule: &str,
) {
    // GIVEN: a valid field omits metadata or carries an observed non-object annotation value.
    let mut schema = schema();
    schema["fields"][0]
        .as_object_mut()
        .unwrap()
        .remove("metadata");
    if let Some(annotations) = annotations {
        schema["fields"][0]["metadata"] = annotations;
    }
    // WHEN: an expression lint enumerates this field's annotations.
    let report = inspect(&[metadata(schema.to_string())], &[rule]);
    // THEN: established optional omission closes; a malformed observed map blocks independently.
    assert_eq!(
        finding(&report, rule, DiagnosticKind::Blocked),
        blocked,
        "{report:#?}"
    );
    assert_eq!(report.is_complete(), !blocked, "{report:#?}");
    assert!(!report.has_violations(), "{report:#?}");
}

#[test]
fn malformed_fields_do_not_hide_sibling_expression_syntax() {
    // GIVEN: one field is malformed while its sibling has an empty default expression.
    let schema = json!({"type":"struct","fields":[null,
        {"name":"id","type":"long","nullable":true,"metadata":{"CURRENT_DEFAULT":""}}]});
    // WHEN: expression syntax enumerates the raw field population.
    let report = inspect(
        &[metadata(schema.to_string())],
        &["metadata.expression.syntax"],
    );
    // THEN: missing traversal coverage and the observed sibling contradiction both survive.
    assert!(
        finding(
            &report,
            "metadata.expression.syntax",
            DiagnosticKind::Blocked
        ),
        "{report:#?}"
    );
    assert!(
        finding(
            &report,
            "metadata.expression.syntax",
            DiagnosticKind::Violation
        ),
        "{report:#?}"
    );
}

#[rstest::rstest]
fn ambiguous_nested_types_do_not_merge_mapping_populations(#[values(false, true)] array: bool) {
    // GIVEN: alternative child types each contain one valid mapped column with id two.
    let nested = json!({"type":"struct","fields":[{"name":"child","type":"long",
        "metadata":{"delta.columnMapping.id":2,"delta.columnMapping.physicalName":"q"}}]});
    let member = format!(
        "\"{}\":{nested}",
        if array { "elementType" } else { "type" }
    );
    let dtype = if array {
        json!({"type":"array","elementType":nested,"containsNull":true})
    } else {
        nested
    };
    let mut metadata = traversal_metadata(dtype);
    let text = metadata["metaData"]["schemaString"]
        .as_str()
        .unwrap()
        .replace(&member, &format!("{member},{member}"));
    metadata["metaData"]["schemaString"] = json!(text);
    // WHEN: uniqueness sees each original child alternative.
    let report = inspect(&[metadata], &["metadata.columnMapping.ids"]);
    // THEN: ambiguity blocks the relation without inventing simultaneous duplicate columns.
    assert!(
        finding(
            &report,
            "metadata.columnMapping.ids",
            DiagnosticKind::Blocked
        ),
        "{report:#?}"
    );
    assert!(!report.has_violations(), "{report:#?}");
}

#[rstest::rstest]
#[case::name("name", json!(false), json!("id"))]
#[case::nullable("nullable", json!("bad"), json!(true))]
#[case::metadata("metadata", json!(false), json!({}))]
#[case::dtype("type", json!(false), json!("long"))]
fn duplicated_field_members_keep_raw_kind_errors_and_qualified_ambiguity(
    #[case] key: &str,
    #[case] bad: Value,
    #[case] good: Value,
    #[values(false, true)] valid_first: bool,
    #[values(1, 2)] malformed_count: usize,
) {
    // GIVEN: repeated field members mix a valid value with independently malformed occurrences.
    let field = schema()["fields"][0].to_string();
    let member = format!("\"{key}\":{good}");
    let mut values = vec![format!("\"{key}\":{bad}"); malformed_count];
    if valid_first {
        values.insert(0, member.clone());
    } else {
        values.push(member.clone());
    }
    let field = field.replace(&member, &values.join(","));
    let schema = format!(r#"{{"type":"struct","fields":[{field}]}}"#);
    // WHEN: serialization runs without depending on the duplicate-JSON lint.
    let report = inspect(&[metadata(schema)], &["metadata.schema.serialization"]);
    // THEN: every wrong-kind occurrence survives alongside qualified member ambiguity.
    let malformed: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| f.kind == DiagnosticKind::Violation)
        .collect();
    assert_eq!(malformed.len(), malformed_count, "{report:#?}");
    assert!(malformed.iter().all(|finding| {
        finding.primary.as_ref().is_some_and(|origin| {
            !origin.unique && origin.path.last() == Some(&lint::PathSegment::Key(key.into()))
        })
    }));
    assert!(
        finding(
            &report,
            "metadata.schema.serialization",
            DiagnosticKind::Blocked
        ),
        "{report:#?}"
    );
    assert!(!report.is_complete());
}

#[rstest::rstest]
#[case::type_tag(json!({"type":"array","elementType":"long","containsNull":true}),
    "type", json!("array"), json!(false))]
#[case::array_boolean(json!({"type":"array","elementType":"long","containsNull":true}),
    "containsNull", json!(true), json!("bad"))]
#[case::map_boolean(json!({"type":"map","keyType":"string","valueType":"long",
    "valueContainsNull":true}), "valueContainsNull", json!(true), json!(7))]
fn duplicated_type_members_keep_raw_kind_errors(
    #[case] dtype: Value,
    #[case] key: &str,
    #[case] good: Value,
    #[case] bad: Value,
    #[values(false, true)] valid_first: bool,
) {
    // GIVEN: a type object's repeated tag or nullability flag contains an observed wrong kind.
    let mut schema = schema();
    schema["fields"][0]["type"] = dtype;
    let member = format!("\"{key}\":{good}");
    let malformed = format!("\"{key}\":{bad}");
    let repeated = if valid_first {
        format!("{member},{malformed}")
    } else {
        format!("{malformed},{member}")
    };
    let text = schema.to_string().replace(&member, &repeated);
    // WHEN: serialization independently checks original type members.
    let report = inspect(&[metadata(text)], &["metadata.schema.serialization"]);
    // THEN: ambiguity does not hide the raw contradiction.
    assert!(
        finding(
            &report,
            "metadata.schema.serialization",
            DiagnosticKind::Violation
        ),
        "{report:#?}"
    );
    assert!(
        finding(
            &report,
            "metadata.schema.serialization",
            DiagnosticKind::Blocked
        ),
        "{report:#?}"
    );
}

#[rstest::rstest]
#[case::empty_map(json!({}), false, 1)]
#[case::wrong_kind(json!(false), true, 1)]
#[case::second_expression(json!({"delta.constraints.second":""}), false, 2)]
fn duplicated_configuration_maps_keep_raw_expression_syntax_independent(
    #[case] other: Value,
    #[case] malformed_container: bool,
    #[case] syntax_violations: usize,
    #[values(false, true)] valid_first: bool,
    #[values(
        "metadata.expression.syntax",
        "metadata.expression.resolution",
        "metadata.expression.type",
        "metadata.expression.coverage"
    )]
    rule: &str,
) {
    // GIVEN: alternative configuration maps contain observable SQL independent of map ambiguity.
    let sql = if rule == "metadata.expression.syntax" {
        ""
    } else {
        "missing > 0"
    };
    let first = json!({"delta.constraints.first":sql});
    let original = metadata(schema().to_string()).to_string();
    let replacement = if valid_first {
        format!("\"configuration\":{first},\"configuration\":{other}")
    } else {
        format!("\"configuration\":{other},\"configuration\":{first}")
    };
    let bytes = original.replace("\"configuration\":{}", &replacement);
    // WHEN: syntax or a semantic expression lint inspects the same original map occurrences.
    let report = inspect_history(&[RawCommit::new(0, bytes)], 0, &[rule]);
    // THEN: syntax checks every raw map while ambiguous semantic interpretation stays blocked.
    let syntax = rule == "metadata.expression.syntax";
    assert_eq!(
        report
            .findings()
            .iter()
            .filter(|f| f.kind == DiagnosticKind::Violation)
            .count(),
        if syntax { syntax_violations } else { 0 },
        "{report:#?}"
    );
    assert_eq!(
        finding(&report, rule, DiagnosticKind::Blocked),
        !syntax || malformed_container,
        "{report:#?}"
    );
    assert_eq!(
        report.is_complete(),
        syntax && !malformed_container,
        "{report:#?}"
    );
}

#[rstest::rstest]
fn expression_container_alternatives_separate_raw_syntax_from_semantics(
    #[values("column_metadata", "schema_document", "metadata_actions")] container: &str,
    #[values(
        "metadata.expression.syntax",
        "metadata.expression.resolution",
        "metadata.expression.type",
        "metadata.expression.coverage"
    )]
    rule: &str,
) {
    // GIVEN: one original expression belongs to an ambiguous annotation or governing container.
    let syntax = rule == "metadata.expression.syntax";
    let mut schema = schema();
    schema["fields"][0]["metadata"] = json!({"CURRENT_DEFAULT":if syntax { "" } else { "true" }});
    let mut metadata = metadata(schema.to_string());
    let bytes = match container {
        "column_metadata" => {
            let original = format!("\"metadata\":{}", schema["fields"][0]["metadata"]);
            let text = schema
                .to_string()
                .replace(&original, &format!("{original},\"metadata\":{{}}"));
            metadata["metaData"]["schemaString"] = json!(text);
            metadata.to_string()
        }
        "schema_document" => {
            let original = format!(
                "\"schemaString\":{}",
                serde_json::to_string(&schema.to_string()).unwrap()
            );
            metadata.to_string().replace(
                &original,
                &format!(
                    "{original},\"schemaString\":{}",
                    serde_json::to_string(r#"{"type":"struct","fields":[]}"#).unwrap()
                ),
            )
        }
        _ => format!("{metadata}\n{}", metadata.clone()),
    };
    // WHEN: raw syntax and semantic consumers inspect the same alternatives independently.
    let report = inspect_history(&[RawCommit::new(0, bytes)], 0, &[rule]);
    // THEN: syntax preserves original contradictions while semantic consumers retain ambiguity.
    assert_eq!(report.has_violations(), syntax, "{report:#?}");
    assert_eq!(
        finding(&report, rule, DiagnosticKind::Blocked),
        !syntax,
        "{report:#?}"
    );
    assert_eq!(report.is_complete(), syntax, "{report:#?}");
}

#[rstest::rstest]
#[case::binary_type_error("(true + 1) > missing", &["missing"][..], false)]
#[case::multiple_references("missing_a + (true + missing_b)",
    &["missing_a", "missing_b"][..], false)]
#[case::multiple_type_errors("(true + 1) > missing_a AND (false + 2) < missing_b",
    &["missing_a", "missing_b"][..], false)]
#[case::unary("-((true + 1) + missing)", &["missing"][..], false)]
#[case::is_null("((true + 1) + missing) IS NULL", &["missing"][..], false)]
#[case::is_true("(true + 1) IS TRUE OR missing", &["missing"][..], false)]
#[case::distinct("(true + 1) IS DISTINCT FROM missing", &["missing"][..], false)]
#[case::between("(true + 1) BETWEEN missing_a AND missing_b",
    &["missing_a", "missing_b"][..], false)]
#[case::in_list("(true + 1) IN (missing_a, missing_b)", &["missing_a", "missing_b"][..], false)]
#[case::coalesce("coalesce(missing_a, missing_b)", &["missing_a", "missing_b"][..], false)]
#[case::unsupported_function("spark_only(missing_a, missing_b)",
    &["missing_a", "missing_b"][..], true)]
#[case::unsupported_operator("lower(true + 1) || missing", &["missing"][..], true)]
#[case::unsupported_case("CASE WHEN id > 0 THEN missing_a ELSE missing_b END", &[][..], true)]
#[case::unsupported_branch("(CASE WHEN id > 0 THEN missing_a ELSE missing_b END) + missing_c",
    &["missing_c"][..], true)]
#[case::unsupported_cast("CAST(missing_a AS BIGINT) > missing_b", &["missing_b"][..], true)]
#[case::wildcard_argument("coalesce(*, missing)", &["missing"][..], true)]
#[case::known_columns_despite_type_error("true + id", &[][..], false)]
#[case::known_columns_despite_coercion_gap("'text' + id", &[][..], false)]
fn identifier_resolution_visits_supported_siblings_independently_of_type_inference(
    #[case] sql: &str,
    #[case] missing: &[&str],
    #[case] blocked: bool,
) {
    // GIVEN: earlier type failures or unsupported branches accompany known identifier expressions.
    let mut metadata = metadata(schema().to_string());
    metadata["metaData"]["configuration"]["delta.constraints.check"] = json!(sql);
    // WHEN: identifier resolution runs independently of expression type inference.
    let report = inspect(&[metadata], &["metadata.expression.resolution"]);
    // THEN: every supported reference is checked, and unsupported unvisited work remains blocked.
    let violations: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| f.kind == DiagnosticKind::Violation)
        .collect();
    assert_eq!(violations.is_empty(), missing.is_empty(), "{report:#?}");
    for name in missing {
        assert!(
            violations
                .iter()
                .any(|finding| finding.observed.contains(&format!("\"{name}\""))),
            "missing reference {name}: {report:#?}"
        );
    }
    assert_eq!(
        finding(
            &report,
            "metadata.expression.resolution",
            DiagnosticKind::Blocked
        ),
        blocked,
        "{report:#?}"
    );
    assert_eq!(report.is_complete(), !blocked, "{report:#?}");
}

#[rstest::rstest]
fn identifier_resolution_visits_every_supported_function_argument(
    #[values("abs", "lower", "upper", "length", "coalesce")] function: &str,
) {
    // GIVEN: a function's first argument has a type error before two missing column arguments.
    let mut metadata = metadata(schema().to_string());
    metadata["metaData"]["configuration"]["delta.constraints.check"] =
        json!(format!("{function}(true + 1, missing_a, missing_b)"));
    // WHEN: the supported function's identifier arguments are visited.
    let report = inspect(&[metadata], &["metadata.expression.resolution"]);
    // THEN: invalid result or argument types cannot hide either identifier obligation.
    let violations: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| f.kind == DiagnosticKind::Violation)
        .collect();
    for name in ["missing_a", "missing_b"] {
        assert!(
            violations
                .iter()
                .any(|finding| finding.observed.contains(&format!("\"{name}\""))),
            "missing reference {name}: {report:#?}"
        );
    }
    assert!(report.is_complete(), "{report:#?}");
}

#[rstest::rstest]
#[case::supported("true + id", false, false)]
#[case::missing_column("(true + 1) > missing", true, false)]
#[case::unsupported_function("(true + 1) > spark_only(id)", true, true)]
#[case::unsupported_ast("(true + 1) > (CASE WHEN id > 0 THEN 1 ELSE 2 END)", true, true)]
#[case::multiple_unsupported(
    "(true + 1) > spark_only(id) AND (false + 1) > other_only(id)",
    true,
    true
)]
fn failed_type_inference_does_not_hide_semantic_prerequisite_gaps(
    #[case] sql: &str,
    #[case] type_blocked: bool,
    #[case] coverage_blocked: bool,
    #[values("metadata.expression.type", "metadata.expression.coverage")] rule: &str,
) {
    // GIVEN: an early type error precedes supported, unresolved, or unsupported semantic work.
    let mut metadata = metadata(schema().to_string());
    metadata["metaData"]["configuration"]["delta.constraints.check"] = json!(sql);
    // WHEN: a semantic lint checks its prerequisites independently of failed result inference.
    let report = inspect(&[metadata], &[rule]);
    // THEN: definite type errors survive while unavailable work keeps blocked coverage.
    let typing = rule == "metadata.expression.type";
    let blocked = if typing {
        type_blocked
    } else {
        coverage_blocked
    };
    assert_eq!(
        finding(&report, rule, DiagnosticKind::Blocked),
        blocked,
        "{report:#?}"
    );
    assert_eq!(report.has_violations(), typing, "{report:#?}");
    assert_eq!(report.is_complete(), !blocked, "{report:#?}");
    if sql.contains("other_only") {
        for name in ["spark_only", "other_only"] {
            assert!(
                report
                    .causes()
                    .iter()
                    .any(|cause| cause.message.contains(name)),
                "{report:#?}"
            );
        }
    }
}

#[rstest::rstest]
#[case::id_kind("delta.columnMapping.id", json!(false), json!(1))]
#[case::id_zero("delta.columnMapping.id", json!(0), json!(1))]
#[case::id_overflow("delta.columnMapping.id", json!(2147483648_i64), json!(1))]
#[case::physical_kind("delta.columnMapping.physicalName", json!(false), json!("p"))]
#[case::physical_empty("delta.columnMapping.physicalName", json!(""), json!("p"))]
#[case::metadata_map("metadata", json!(false), json!({
    "delta.columnMapping.id":1,"delta.columnMapping.physicalName":"p"}))]
fn duplicated_mapping_annotations_keep_each_raw_value_contract(
    #[case] key: &str,
    #[case] bad: Value,
    #[case] good: Value,
    #[values(false, true)] valid_first: bool,
) {
    // GIVEN: an active mapping annotation has ambiguous values including a known contradiction.
    let mut metadata = traversal_metadata(json!("long"));
    let member = format!("\"{key}\":{good}");
    let malformed = format!("\"{key}\":{bad}");
    let repeated = if valid_first {
        format!("{member},{malformed}")
    } else {
        format!("{malformed},{member}")
    };
    let text = metadata["metaData"]["schemaString"]
        .as_str()
        .unwrap()
        .replace(&member, &repeated);
    metadata["metaData"]["schemaString"] = json!(text);
    // WHEN: mapping annotation checks run with schema serialization excluded.
    let report = inspect(&[metadata], &["metadata.columnMapping.annotations"]);
    // THEN: raw kind/range requirements survive alongside semantic ambiguity.
    assert!(report.has_violations(), "{report:#?}");
    assert!(
        finding(
            &report,
            "metadata.columnMapping.annotations",
            DiagnosticKind::Blocked
        ),
        "{report:#?}"
    );
}

#[rstest::rstest]
#[case::from("fromType", "integer")]
#[case::to("toType", "long")]
#[case::path("fieldPath", "element")]
fn duplicated_type_change_members_keep_observed_kind_errors(
    #[case] key: &str,
    #[case] good: &str,
    #[values(false, true)] valid_first: bool,
) {
    // GIVEN: a type-change entry has a raw wrong-kind member beside a valid alternative.
    let mut schema = schema();
    schema["fields"][0]["metadata"] = json!({"delta.typeChanges":[{
        "fromType":"integer","toType":"long","fieldPath":"element"
    }]});
    let member = format!("\"{key}\":{}", json!(good));
    let malformed = format!("\"{key}\":false");
    let repeated = if valid_first {
        format!("{member},{malformed}")
    } else {
        format!("{malformed},{member}")
    };
    let text = schema.to_string().replace(&member, &repeated);
    // WHEN: annotation contracts run independently of unsupported type-change compatibility.
    let report = inspect(&[metadata(text)], &["metadata.schema.annotations"]);
    // THEN: the advanced semantic gap cannot hide an established raw type contradiction.
    assert!(report.has_violations(), "{report:#?}");
    assert!(
        finding(
            &report,
            "metadata.schema.annotations",
            DiagnosticKind::Blocked
        ),
        "{report:#?}"
    );
}

#[rstest::rstest]
fn invariant_wrapper_alternatives_keep_raw_contract_and_sql_syntax(
    #[values(false, true)] outer: bool,
    #[values(
        "metadata.schema.annotations",
        "metadata.expression.syntax",
        "metadata.expression.resolution",
        "metadata.expression.type",
        "metadata.expression.coverage"
    )]
    rule: &str,
) {
    // GIVEN: a known invariant wrapper contains an invalid raw member and an alternative empty SQL.
    let text = if outer {
        r#"{"expression":false,"expression":{"expression":""}}"#
    } else {
        r#"{"expression":{"expression":false,"expression":""}}"#
    };
    let mut schema = schema();
    schema["fields"][0]["metadata"] = json!({"delta.invariants":text});
    // WHEN: each applicable raw or semantic rule inspects that invariant.
    let report = inspect(&[metadata(schema.to_string())], &[rule]);
    // THEN: raw contradictions remain visible while semantic consumers stay blocked by ambiguity.
    let raw = matches!(
        rule,
        "metadata.schema.annotations" | "metadata.expression.syntax"
    );
    assert_eq!(report.has_violations(), raw, "{report:#?}");
    assert!(
        finding(&report, rule, DiagnosticKind::Blocked),
        "{report:#?}"
    );
}

#[rstest::rstest]
fn known_nonobject_invariant_roots_are_raw_annotation_violations(
    #[values("[]", "null", "false", "1", "\"sql\"")] text: &str,
) {
    let mut schema = schema();
    schema["fields"][0]["metadata"] = json!({"delta.invariants":text});
    let report = inspect(
        &[metadata(schema.to_string())],
        &["metadata.schema.annotations"],
    );
    assert!(report.has_violations(), "{report:#?}");
    assert!(report.is_complete(), "{report:#?}");
}

#[rstest::rstest]
#[case::string(json!("bad"), true)]
#[case::null(Value::Null, true)]
#[case::number(json!(1), true)]
#[case::array(json!([]), true)]
#[case::object(json!({}), true)]
#[case::boolean(json!(true), false)]
fn duplicate_type_tags_keep_observed_nullability_contracts(
    #[case] nullability: Value,
    #[case] violation: bool,
    #[values("array", "map")] kind: &str,
) {
    // GIVEN: repeated identical tags leave an observed array/map nullability value unchanged.
    let mut schema = schema();
    let flag = if kind == "array" {
        "containsNull"
    } else {
        "valueContainsNull"
    };
    schema["fields"][0]["type"] = if kind == "array" {
        json!({"type":"array","elementType":"long","containsNull":nullability})
    } else {
        json!({"type":"map","keyType":"string","valueType":"long",
            "valueContainsNull":nullability})
    };
    let tag = format!("\"type\":\"{kind}\"");
    let text = schema.to_string().replace(&tag, &format!("{tag},{tag}"));
    // WHEN: serialization checks applicable raw members without choosing one type-tag occurrence.
    let report = inspect(&[metadata(text)], &["metadata.schema.serialization"]);
    // THEN: raw Boolean contradictions remain independent of the blocked unique type tag.
    assert_eq!(report.has_violations(), violation, "{report:#?}");
    assert!(
        finding(
            &report,
            "metadata.schema.serialization",
            DiagnosticKind::Blocked
        ),
        "{report:#?}"
    );
    assert!(
        report
            .findings()
            .iter()
            .filter(|f| f.kind == DiagnosticKind::Violation)
            .all(|finding| finding.primary.as_ref().is_some_and(
                |origin| origin.path.last() == Some(&lint::PathSegment::Key(flag.into()))
            ))
    );
}

#[rstest::rstest]
#[case::binary("(true + 1) > ('text' + 2)", true, &["String to Number"][..])]
#[case::reverse_binary("('text' + 2) > (true + 1)", true, &["String to Number"][..])]
#[case::arithmetic_operands("true + 'text'", true, &["String to Number"][..])]
#[case::logical_operands("1 AND 'text'", true, &["String to Boolean"][..])]
#[case::between_child("(true + 1) BETWEEN ('text' + 2) AND 4", true,
    &["String to Number"][..])]
#[case::list_child("id IN ((true + 1), ('text' + 2))", true, &["String to Number"][..])]
#[case::coalesce_child("coalesce(true + 1, 'text' + 2)", true, &["String to Number"][..])]
#[case::coalesce_local("coalesce(true + 1, id, 'text')", true, &["Number and String"][..])]
#[case::between_local("id BETWEEN true AND 'text'", false,
    &["Number and Boolean", "Number and String"][..])]
#[case::list_local("id IN (true, 'text')", false,
    &["Number and Boolean", "Number and String"][..])]
#[case::distinct("(true + 1) IS DISTINCT FROM ('text' + 2)", true,
    &["String to Number"][..])]
#[case::unary("-'text' > (true + 1)", true, &["String to Number"][..])]
#[case::known_type_error("(true + 1) > 2", true, &[][..])]
#[case::only_coercion("'text' + 2", false, &["String to Number"][..])]
#[case::valid("id > 0", false, &[][..])]
fn semantic_inference_collects_issues_across_supported_siblings(
    #[case] sql: &str,
    #[case] type_violation: bool,
    #[case] gaps: &[&str],
    #[values("metadata.expression.type", "metadata.expression.coverage")] rule: &str,
) {
    // GIVEN: supported sibling expressions contain independent type errors or coercion gaps.
    let mut metadata = metadata(schema().to_string());
    metadata["metaData"]["configuration"]["delta.constraints.check"] = json!(sql);
    // WHEN: one semantic lint evaluates the complete supported expression population.
    let report = inspect(&[metadata], &[rule]);
    // THEN: every known coercion gap survives regardless of earlier inference failure.
    assert_eq!(
        report.has_violations(),
        rule == "metadata.expression.type" && type_violation,
        "{report:#?}"
    );
    assert_eq!(
        finding(&report, rule, DiagnosticKind::Blocked),
        !gaps.is_empty(),
        "{report:#?}"
    );
    assert_eq!(report.is_complete(), gaps.is_empty(), "{report:#?}");
    for gap in gaps {
        assert!(
            report
                .causes()
                .iter()
                .any(|cause| cause.message.contains(gap)),
            "missing coercion gap {gap}: {report:#?}"
        );
    }
}

#[rstest::rstest]
fn semantic_inference_visits_all_supported_function_arguments(
    #[values("abs", "lower", "upper", "length", "coalesce")] function: &str,
    #[values("metadata.expression.type", "metadata.expression.coverage")] rule: &str,
) {
    // GIVEN: a supported function has a type error before an independently unsupported coercion.
    let mut metadata = metadata(schema().to_string());
    metadata["metaData"]["configuration"]["delta.constraints.check"] =
        json!(format!("{function}(true + 1, 'text' + 2)"));
    // WHEN: semantic checking evaluates every supported argument before reporting failure.
    let report = inspect(&[metadata], &[rule]);
    // THEN: the later coercion remains blocked and a known type error retains its own violation.
    assert_eq!(
        report.has_violations(),
        rule == "metadata.expression.type",
        "{report:#?}"
    );
    assert!(
        finding(&report, rule, DiagnosticKind::Blocked),
        "{report:#?}"
    );
    assert!(
        report
            .causes()
            .iter()
            .any(|cause| cause.message.contains("String to Number")),
        "{report:#?}"
    );
}

#[rstest::rstest]
#[case::inactive_absent(Some(json!({})), true, false)]
#[case::inactive_none(Some(json!({"delta.columnMapping.mode":"none"})), true, false)]
#[case::active_name(Some(json!({"delta.columnMapping.mode":"name",
    "delta.columnMapping.maxColumnId":"99"})), false, false)]
#[case::active_id(Some(json!({"delta.columnMapping.mode":"id",
    "delta.columnMapping.maxColumnId":"99"})), false, false)]
#[case::unknown_mode(Some(json!({"delta.columnMapping.mode":"future"})), false, true)]
#[case::malformed_config(Some(json!(false)), false, true)]
#[case::missing_config(None, false, true)]
fn mapping_allocation_qualifies_activation_before_schema_dependencies(
    #[case] configuration: Option<Value>,
    #[case] inactive: bool,
    #[case] unknown: bool,
    #[values(
        ("valid", false),
        ("malformed_json", true),
        ("missing", true),
        ("wrong_kind", true),
        ("wrong_root", true),
        ("missing_fields", true),
        ("bad_field", true)
    )]
    shape: (&str, bool),
    #[values("metadata.columnMapping.ids", "metadata.columnMapping.maxId")] rule: &str,
) {
    // GIVEN: mapping is inactive, active, or unknown independently of the schema's usability.
    let mut metadata = traversal_metadata(json!("long"));
    if let Some(configuration) = configuration {
        metadata["metaData"]["configuration"] = configuration;
    } else {
        metadata["metaData"]
            .as_object_mut()
            .unwrap()
            .remove("configuration");
    }
    match shape.0 {
        "malformed_json" => metadata["metaData"]["schemaString"] = json!("{"),
        "missing" => {
            metadata["metaData"]
                .as_object_mut()
                .unwrap()
                .remove("schemaString");
        }
        "wrong_kind" => metadata["metaData"]["schemaString"] = json!(false),
        "wrong_root" => metadata["metaData"]["schemaString"] = json!("[]"),
        "missing_fields" => metadata["metaData"]["schemaString"] = json!(r#"{"type":"struct"}"#),
        "bad_field" => {
            metadata["metaData"]["schemaString"] = json!(r#"{"type":"struct","fields":[null]}"#)
        }
        _ => {}
    }
    // WHEN: allocation observations are inspected alongside raw schema validation.
    let report = inspect(&[metadata], &[rule]);
    // THEN: inactive allocation is inapplicable; active/unknown checks retain needed schema gaps.
    let blocked = !inactive && (unknown || shape.1);
    if shape.0 == "wrong_kind" {
        assert!(report.full.findings().iter().any(|finding| {
            finding.rule == "metadata.fields"
                && finding.kind == DiagnosticKind::Violation
                && finding.primary.as_ref().is_some_and(|origin| {
                    origin.path.last() == Some(&lint::PathSegment::Key("schemaString".into()))
                })
        }));
    }
    assert_eq!(
        finding(&report, rule, DiagnosticKind::Blocked),
        blocked,
        "{report:#?}"
    );
    assert_eq!(report.is_complete(), !blocked, "{report:#?}");
    assert_eq!(report.is_success(), !blocked, "{report:#?}");
    assert!(!report.has_violations(), "{report:#?}");
    if inactive {
        assert!(
            report
                .coverage()
                .iter()
                .filter(|entry| entry.rule == rule)
                .all(|entry| entry.disposition == lint::Disposition::Inapplicable),
            "{report:#?}"
        );
    }
}

#[rstest::rstest]
fn inactive_mapping_keeps_raw_annotation_validation_independent(
    #[values(false, true)] malformed_schema: bool,
    #[values(false, true)] explicit_none: bool,
) {
    // GIVEN: inactive mapping accompanies either unreadable schema JSON or a visible invalid id.
    let mut metadata = traversal_metadata(json!("long"));
    metadata["metaData"]["configuration"] = if explicit_none {
        json!({"delta.columnMapping.mode":"none"})
    } else {
        json!({})
    };
    let schema = if malformed_schema {
        "{".to_owned()
    } else {
        metadata["metaData"]["schemaString"]
            .as_str()
            .unwrap()
            .replace(
                "\"delta.columnMapping.id\":1",
                "\"delta.columnMapping.id\":0",
            )
    };
    metadata["metaData"]["schemaString"] = json!(schema);
    // WHEN: the raw annotation lint runs independently of allocation applicability.
    let report = inspect(&[metadata], &["metadata.columnMapping.annotations"]);
    // THEN: inactive allocation cannot suppress observed contradictions or incomplete raw evidence.
    assert_eq!(report.has_violations(), !malformed_schema, "{report:#?}");
    assert_eq!(
        finding(
            &report,
            "metadata.columnMapping.annotations",
            DiagnosticKind::Blocked
        ),
        malformed_schema,
        "{report:#?}"
    );
    assert_eq!(report.is_complete(), !malformed_schema, "{report:#?}");
}

#[test]
fn recorded_supported_type_change_has_complete_representation_and_widening_checks() {
    // GIVEN: a supported widening is recorded on its nearest named field.
    let mut schema = schema();
    schema["fields"][0]["type"] = json!("long");
    schema["fields"][0]["metadata"] =
        json!({"delta.typeChanges":[{"fromType":"integer","toType":"long"}]});
    // WHEN: the complete metadata pipeline checks representation and the dedicated widening rule.
    let report = inspect(
        &[metadata(schema.to_string())],
        &["metadata.schema.annotations", "metadata.schema.typeChanges"],
    );
    // THEN: a checked supported pair is complete rather than an implementation gap.
    assert!(!report.has_violations(), "{report:#?}");
    assert!(report.is_complete(), "{report:#?}");
}

#[rstest::rstest]
#[case::valid(json!({"col-1.element":2}), false)]
#[case::wrong_map(json!(false), true)]
#[case::null_map(Value::Null, true)]
#[case::array_map(json!([]), true)]
#[case::string_id(json!({"col-1.element":"not-a-long"}), true)]
#[case::boolean_id(json!({"col-1.element":false}), true)]
#[case::null_id(json!({"col-1.element":null}), true)]
#[case::fractional_id(json!({"col-1.element":1.5}), true)]
fn nested_mapping_id_annotations_preserve_observed_map_and_long_contracts(
    #[case] nested_ids: Value,
    #[case] violation: bool,
) {
    // GIVEN: an observed nested-id annotation accompanies an independently valid field schema.
    let mut schema = schema();
    schema["fields"][0]["metadata"] = json!({"delta.columnMapping.nested.ids":nested_ids});
    // WHEN: its source representation contract runs through the complete metadata pipeline.
    let report = inspect(
        &[metadata(schema.to_string())],
        &["metadata.columnMapping.annotations"],
    );
    // THEN: observed kind contradictions are violations, rather than only unavailable ID semantics.
    assert_eq!(report.has_violations(), violation, "{report:#?}");
    assert!(
        report.findings().iter().all(|finding| finding
            .primary
            .as_ref()
            .is_some_and(|origin| { origin.path.contains(&lint::PathSegment::Embedded) })),
        "{report:#?}"
    );
}

#[rstest::rstest]
fn repeated_nested_id_declarations_keep_malformed_original_occurrences(
    #[values(false, true)] outer_annotation: bool,
    #[values(false, true)] valid_first: bool,
) {
    // GIVEN: a repeated annotation or nested key has one malformed original and one valid value.
    let (good, bad) = if outer_annotation {
        (
            r#""delta.columnMapping.nested.ids":{"col-1.element":2}"#,
            r#""delta.columnMapping.nested.ids":false"#,
        )
    } else {
        (r#""col-1.element":2"#, r#""col-1.element":"bad""#)
    };
    let members = if valid_first {
        format!("{good},{bad}")
    } else {
        format!("{bad},{good}")
    };
    let annotation = if outer_annotation {
        members
    } else {
        format!("\"delta.columnMapping.nested.ids\":{{{members}}}")
    };
    let schema = format!(
        "{{\"type\":\"struct\",\"fields\":[{{\"name\":\"id\",\"type\":\"long\",\
         \"nullable\":true,\"metadata\":{{{annotation}}}}}]}}"
    );
    // WHEN: the full source/typed pipeline inspects both actual source alternatives.
    let report = inspect(&[metadata(schema)], &["metadata.columnMapping.annotations"]);
    // THEN: neither normalized ordering hides the contradiction or certifies a unique map.
    assert!(report.has_violations(), "{report:#?}");
    assert!(!report.is_complete(), "{report:#?}");
    assert!(
        report
            .findings()
            .iter()
            .filter(|finding| finding.kind == DiagnosticKind::Violation)
            .all(|finding| finding
                .primary
                .as_ref()
                .is_some_and(|origin| !origin.unique)),
        "{report:#?}"
    );
}
