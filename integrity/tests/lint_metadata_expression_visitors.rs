use std::io::Cursor;
use std::sync::Arc;

use delta_kernel::actions::get_all_actions_schema;
use delta_kernel::arrow::datatypes::Schema;
use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;

use delta_integrity::lint::{self, Config, DiagnosticKind, RawCommit};
use serde_json::{Value, json};

#[test]
fn expression_types_keep_known_operand_errors_beside_valid_constraints() {
    // GIVEN: one constraint mixes Boolean and numeric operands beside a valid sibling.
    let metadata = metadata(json!({
        "delta.constraints.bad":"(true + 1) > 0",
        "delta.constraints.good":"id > 0"
    }));
    // WHEN: the public selected-metadata inspector checks the original commit.
    let report = inspect(metadata);
    // THEN: the independent operand contradiction has its original constraint location.
    let finding = report
        .findings()
        .iter()
        .find(|finding| {
            finding.rule == "metadata.expression.type" && finding.kind == DiagnosticKind::Violation
        })
        .expect("known operand error");
    assert!(
        finding
            .primary
            .as_ref()
            .unwrap()
            .path
            .iter()
            .any(|segment| {
                matches!(segment, lint::PathSegment::Key(key) if key == "delta.constraints.bad")
            })
    );
}

#[test]
fn expression_resolution_proves_missing_references_beside_known_columns() {
    // GIVEN: independent constraints reference a missing column and an existing logical column.
    let metadata = metadata(json!({"delta.constraints.bad":"missing > 0",
        "delta.constraints.good":"id > 0"}));
    // WHEN: the public inspector resolves the table-owned expressions.
    let report = inspect(metadata);
    // THEN: the missing logical reference is a contradiction at its actual SQL field.
    assert!(report.findings().iter().any(|f| {
        f.rule == "metadata.expression.resolution" && f.kind == DiagnosticKind::Violation
    }));
}

#[test]
fn expression_syntax_retains_empty_sql_beside_failed_and_valid_parses() {
    // GIVEN: an empty SQL value, a parser failure and a valid independently readable sibling.
    let metadata = metadata(json!({"delta.constraints.empty":"",
        "delta.constraints.failed":"id +", "delta.constraints.good":"id > 0"}));
    // WHEN: the public inspector checks all original SQL occurrences.
    let report = inspect(metadata);
    // THEN: empty SQL violates syntax while the failed parse remains a separate gap.
    assert!(report.findings().iter().any(|f| {
        f.rule == "metadata.expression.syntax" && f.kind == DiagnosticKind::Violation
    }));
    assert!(
        report.findings().iter().any(|f| {
            f.rule == "metadata.expression.syntax" && f.kind == DiagnosticKind::Blocked
        })
    );
}

#[test]
fn expression_coverage_retains_unsupported_sql_beside_supported_siblings() {
    // GIVEN: an unsupported function and an independent supported expression.
    let metadata = metadata(json!({"delta.constraints.unsupported":"spark_only(id)",
        "delta.constraints.good":"abs(id) > 0"}));
    // WHEN: the public inspector determines support without inventing function semantics.
    let report = inspect(metadata);
    // THEN: unsupported semantics leave a coverage gap without a fabricated violation.
    assert!(report.findings().iter().any(|f| {
        f.rule == "metadata.expression.coverage" && f.kind == DiagnosticKind::Blocked
    }));
    assert!(!report.findings().iter().any(|f| {
        f.rule == "metadata.expression.coverage" && f.kind == DiagnosticKind::Violation
    }));
}

#[test]
fn schema_partitions_prove_missing_logical_references_beside_known_columns() {
    // GIVEN: a missing partition reference beside an eligible top-level logical column.
    let mut metadata = metadata(json!({}));
    metadata["metaData"]["partitionColumns"] = json!(["absent", "id"]);
    // WHEN: the public inspector resolves the original partition declaration.
    let report = inspect(metadata);
    // THEN: the independently proved missing reference violates the partition contract.
    assert!(report.findings().iter().any(|f| {
        f.rule == "metadata.schema.partitions" && f.kind == DiagnosticKind::Violation
    }));
}

#[rstest::rstest]
fn each_expression_kind_keeps_typed_policy_and_native_origins(
    #[values(
        "constraint",
        "delta.generationExpression",
        "CURRENT_DEFAULT",
        "EXISTS_DEFAULT",
        "delta.invariants"
    )]
    annotation: &str,
    #[values(false, true)] corrupt: bool,
    #[values(false, true)] native: bool,
) {
    // GIVEN: an independently qualified SQL occurrence with a known Boolean or numeric target.
    let boolean_target = annotation == "constraint" || annotation == "delta.invariants";
    let sql = match (boolean_target, corrupt) {
        (true, true) => "id + 1",
        (true, false) => "id > 0",
        (false, true) => "true",
        (false, false) => "id",
    };
    // WHEN: the public raw/native path checks the same table-owned SQL.
    let report = inspect_form(expression_metadata(annotation, sql), native);
    // THEN: known contradictions are collected without broadening numeric assignment support.
    assert_eq!(
        has(
            &report,
            "metadata.expression.type",
            DiagnosticKind::Violation
        ),
        corrupt,
        "{report:#?}"
    );
    for f in report
        .findings()
        .iter()
        .filter(|f| f.rule.starts_with("metadata.expression."))
    {
        assert!(f.primary.is_some());
        if native {
            assert!(f.primary.as_ref().unwrap().span.is_none());
        }
    }
}

#[rstest::rstest]
fn parse_errors_remain_shared_failures_for_every_expression_kind(
    #[values(
        "constraint",
        "delta.generationExpression",
        "CURRENT_DEFAULT",
        "EXISTS_DEFAULT",
        "delta.invariants"
    )]
    annotation: &str,
    #[values(false, true)] native: bool,
) {
    // GIVEN: one actual SQL occurrence cannot be parsed by the supported parser.
    let input = expression_metadata(annotation, "id +");
    // WHEN: all four expression rules consume its prepared outcome.
    let report = inspect_form(input, native);
    // THEN: a parse error stays a gap for every rule and is never retried or treated as absent.
    for rule in [
        "metadata.expression.syntax",
        "metadata.expression.resolution",
        "metadata.expression.type",
        "metadata.expression.coverage",
    ] {
        assert!(
            has(&report, rule, DiagnosticKind::Blocked),
            "{rule}: {report:#?}"
        );
        assert!(!has(&report, rule, DiagnosticKind::Violation));
    }
    assert!(
        !report
            .causes()
            .iter()
            .any(|cause| cause.message.contains("was not prepared"))
    );
}

#[rstest::rstest]
fn atomic_unknown_and_duplicate_tags_do_not_create_phantom_sql(
    #[values("atomic", "unknown", "duplicate")] tag: &str,
    #[values(false, true)] native: bool,
) {
    // GIVEN: fake schema edges are attached to an atomic, unknown or ambiguous type object.
    let ghost = r#"[{"name":"ghost","type":"long","nullable":true,
        "metadata":{"CURRENT_DEFAULT":""}}]"#;
    let header = match tag {
        "atomic" => r#""type":"long""#,
        "unknown" => r#""type":"future""#,
        _ => r#""type":"struct","type":"array""#,
    };
    let dtype = format!(
        r#"{{{header},"fields":{ghost},
        "elementType":{{"type":"struct","fields":{ghost}}},
        "keyType":{{"type":"struct","fields":{ghost}}},
        "valueType":{{"type":"struct","fields":{ghost}}}}}"#
    );
    let schema = format!(
        r#"{{"type":"struct","fields":[{{"name":"id","type":{dtype},
        "nullable":true,"metadata":{{}}}}]}}"#
    );
    let mut input = metadata(json!({}));
    input["metaData"]["schemaString"] = json!(schema);
    // WHEN: source syntax and shared SQL preparation follow the actual schema discriminator.
    let report = inspect_form(input, native);
    // THEN: unsupported parents may be gaps, but fake child edges never introduce SQL findings.
    assert!(!has(
        &report,
        "metadata.expression.syntax",
        DiagnosticKind::Violation
    ));
    assert!(
        !report
            .findings()
            .iter()
            .filter(|f| f.rule.starts_with("metadata.expression."))
            .any(|f| f
                .primary
                .as_ref()
                .is_some_and(|origin| origin.path.iter().any(|segment| {
                    matches!(segment, lint::PathSegment::Key(key) if key == "CURRENT_DEFAULT")
                })))
    );
}

#[rstest::rstest]
fn actual_annotations_survive_independently_malformed_field_components(
    #[values("name", "type", "nullable")] component: &str,
    #[values(false, true)] native: bool,
) {
    // GIVEN: a real field annotation is readable despite a malformed independent component.
    let mut input = expression_metadata("CURRENT_DEFAULT", "");
    let mut schema: Value =
        serde_json::from_str(input["metaData"]["schemaString"].as_str().unwrap()).unwrap();
    schema["fields"][0][component] = json!(false);
    input["metaData"]["schemaString"] = json!(schema.to_string());
    // WHEN: syntax inspects real annotations without requiring a complete canonical field.
    let report = inspect_form(input, native);
    // THEN: the empty original SQL remains an independent contradiction.
    assert!(has(
        &report,
        "metadata.expression.syntax",
        DiagnosticKind::Violation
    ));
    assert!(
        !report
            .causes()
            .iter()
            .any(|cause| cause.message.contains("was not prepared"))
    );
}

#[rstest::rstest]
fn actual_type_alternatives_retain_source_syntax_occurrences(
    #[values(false, true)] reverse: bool,
    #[values(false, true)] native: bool,
) {
    // GIVEN: two actual field-type occurrences include one real nested empty SQL annotation.
    let nested = r#""type":{"type":"struct","fields":[{"name":"child","type":"long",
        "nullable":true,"metadata":{"CURRENT_DEFAULT":""}}]}"#;
    let types = if reverse {
        format!(r#""type":"long",{nested}"#)
    } else {
        format!(r#"{nested},"type":"long""#)
    };
    let schema = format!(
        r#"{{"type":"struct","fields":[{{"name":"id",{types},
        "nullable":true,"metadata":{{}}}}]}}"#
    );
    let mut input = metadata(json!({}));
    input["metaData"]["schemaString"] = json!(schema);
    // WHEN: syntax examines actual alternatives while semantic type binding stays uncertain.
    let report = inspect_form(input, native);
    // THEN: actual alternative ordinals are retained instead of pruning both values as a tag.
    assert!(has(
        &report,
        "metadata.expression.syntax",
        DiagnosticKind::Violation
    ));
    assert!(
        !report
            .causes()
            .iter()
            .any(|cause| cause.message.contains("was not prepared"))
    );
}

#[test]
fn duplicate_sql_members_keep_both_owned_original_occurrences() {
    // GIVEN: duplicate original constraint members contain independently empty SQL values.
    let text = metadata(json!({})).to_string().replace(
        "\"configuration\":{}",
        r#""configuration":{"delta.constraints.duplicate":"","delta.constraints.duplicate":""}"#,
    ) + "\n";
    // WHEN: the public report outlives its raw commit input.
    let report =
        lint::inspect_commits(&[RawCommit::new(0, text.clone())], 0, &Config::default()).unwrap();
    // THEN: duplicate subjects stay distinct and the complete actual evidence bytes remain owned.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| f.rule == "metadata.expression.syntax" && f.kind == DiagnosticKind::Violation)
        .collect();
    assert_eq!(findings.len(), 2);
    assert_ne!(findings[0].subject, findings[1].subject);
    assert!(findings.iter().all(|f| !f.primary.as_ref().unwrap().unique));
    assert!(
        report
            .sources()
            .iter()
            .any(|source| source.bytes == text.as_bytes())
    );
    assert!(!has(
        &report,
        "metadata.expression.resolution",
        DiagnosticKind::Violation
    ));
}

#[rstest::rstest]
fn recovered_partition_queries_keep_known_errors_beside_unknown_population(
    #[values(false, true)] unknown_name: bool,
    #[values(false, true)] native: bool,
) {
    // GIVEN: a partial schema has either an unknown name or an independent malformed nullable flag.
    let mut input = metadata(json!({}));
    let field = if unknown_name {
        json!({"name":false,"type":"long","nullable":true,"metadata":{}})
    } else {
        json!({"name":"id","type":"long","nullable":"bad","metadata":{}})
    };
    input["metaData"]["schemaString"] =
        json!({"type":"struct","fields":[field]}).to_string().into();
    input["metaData"]["partitionColumns"] = if unknown_name {
        json!(["id", "id"])
    } else {
        json!(["absent"])
    };
    // WHEN: the shared source query applies only independently established scalar predicates.
    let report = inspect_form(input, native);
    // THEN: known duplicate or missing-reference contradictions survive; unknown names stay gaps.
    assert!(
        has(
            &report,
            "metadata.schema.partitions",
            DiagnosticKind::Violation
        ),
        "{report:#?}"
    );
    assert_eq!(
        has(
            &report,
            "metadata.schema.partitions",
            DiagnosticKind::Blocked
        ),
        unknown_name,
        "{report:#?}"
    );
}

#[rstest::rstest]
#[case::duplicate_wrapper(
    r#"{"expression":{"expression":"id + 1"},
    "expression":{"expression":"id > 0"}}"#
)]
#[case::duplicate_sql(r#"{"expression":{"expression":"id + 1","expression":"id > 0"}}"#)]
#[case::wrong_wrapper(r#"{"expression":false}"#)]
#[case::wrong_sql(r#"{"expression":{"expression":false}}"#)]
#[case::missing_wrapper("{}")]
#[case::malformed_json("{")]
fn invariant_recovery_keeps_ambiguous_and_missing_sql_blocked(
    #[case] invariant: &str,
    #[values(false, true)] native: bool,
) {
    // GIVEN: an invariant wrapper or SQL leaf lacks the qualification needed to select an AST.
    let mut input = expression_metadata("delta.invariants", "id + 1");
    let mut schema: Value =
        serde_json::from_str(input["metaData"]["schemaString"].as_str().unwrap()).unwrap();
    schema["fields"][0]["metadata"]["delta.invariants"] = json!(invariant);
    input["metaData"]["schemaString"] = json!(schema.to_string());
    // WHEN: the public inspector attempts the scoped decoded-invariant join.
    let report = inspect_form(input, native);
    // THEN: ambiguity or unsupported encoding stays a gap and never selects a bad expression.
    assert!(
        has(&report, "metadata.expression.type", DiagnosticKind::Blocked),
        "{report:#?}"
    );
    assert!(!has(
        &report,
        "metadata.expression.type",
        DiagnosticKind::Violation
    ));
}

#[rstest::rstest]
fn native_partition_absence_uses_only_closed_real_name_populations(
    #[values("nullable", "type")] rejected: &str,
    #[values(false, true)] unknown_name: bool,
) {
    // GIVEN: all real names are known unless the name itself is explicitly made unavailable.
    let mut input = metadata(json!({}));
    let mut field = json!({"name":"id","type":"long","nullable":true,"metadata":{}});
    field[rejected] = json!("bad");
    if unknown_name {
        field["name"] = json!(false);
    }
    input["metaData"]["schemaString"] =
        json!({"type":"struct","fields":[field]}).to_string().into();
    input["metaData"]["partitionColumns"] = json!(["absent"]);
    // WHEN: native partition recovery borrows the actual serialized name inventory.
    let report = inspect_form(input, true);
    // THEN: unrelated rejected fields cannot hide absence, while an unknown name prevents it.
    assert_eq!(
        has(
            &report,
            "metadata.schema.partitions",
            DiagnosticKind::Violation
        ),
        !unknown_name
    );
    assert_eq!(
        has(
            &report,
            "metadata.schema.partitions",
            DiagnosticKind::Blocked
        ),
        unknown_name
    );
}

#[test]
fn recovered_invariant_findings_retain_exact_original_sql_evidence() {
    // GIVEN: one real invariant has a known numeric result and the protocol's Boolean target.
    let input = expression_metadata("delta.invariants", "id + 1");
    let text = input.to_string();
    // WHEN: the report outlives its raw input and decoded wrapper values.
    let report =
        lint::inspect_commits(&[RawCommit::new(0, text.clone())], 0, &Config::default()).unwrap();
    // THEN: its SQL finding resolves to owned original bytes without a fabricated embedded span.
    let finding = report
        .findings()
        .iter()
        .find(|f| f.rule == "metadata.expression.type" && f.kind == DiagnosticKind::Violation)
        .unwrap();
    let primary = finding.primary.as_ref().unwrap();
    assert!(primary.span.is_none());
    assert_eq!(
        primary
            .path
            .iter()
            .filter(|s| **s == lint::PathSegment::Embedded)
            .count(),
        2
    );
    assert!(
        report
            .sources()
            .iter()
            .any(|source| source.id == primary.source && source.bytes == text.as_bytes())
    );
}

#[test]
fn decoded_invariant_ast_uses_its_current_governing_schema() {
    // GIVEN: the same SQL text governs a Long column before it becomes String.
    let before = expression_metadata("delta.invariants", "id + 1");
    let mut after = before.clone();
    let mut schema: Value =
        serde_json::from_str(after["metaData"]["schemaString"].as_str().unwrap()).unwrap();
    schema["fields"][0]["type"] = json!("string");
    after["metaData"]["schemaString"] = json!(schema.to_string());
    // WHEN: only the newer selected metadata is asserted with the earlier commit as a witness.
    let report = lint::inspect_commits(
        &[
            RawCommit::new(0, before.to_string()),
            RawCommit::new(1, after.to_string()),
        ],
        1,
        &Config::default(),
    )
    .unwrap();
    // THEN: unsupported String arithmetic stays a gap rather than borrowing the old numeric type.
    assert!(has(
        &report,
        "metadata.expression.type",
        DiagnosticKind::Blocked
    ));
    assert!(!has(
        &report,
        "metadata.expression.type",
        DiagnosticKind::Violation
    ));
}

#[test]
fn native_partition_recovery_never_borrows_another_rows_schema() {
    // GIVEN: two actual metadata rows have different closed names and rejected nullable flags.
    let mut first = metadata(json!({}));
    let mut second = first.clone();
    for (input, name) in [(&mut first, "first"), (&mut second, "second")] {
        input["metaData"]["schemaString"] = json!({"type":"struct","fields":[{
            "name":name,"type":"long","nullable":"bad","metadata":{}
        }]})
        .to_string()
        .into();
        input["metaData"]["partitionColumns"] = json!([name]);
    }
    let text = format!("{}\n{}", first, second);
    let schema: Schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
    let batches = ReaderBuilder::new(Arc::new(schema))
        .build(Cursor::new(text))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    // WHEN: recovery joins each row by its actual schemaString source identity.
    let report = lint::inspect_arrow(&batches, 0, &Config::default());
    // THEN: neither row is compared against the other row's name inventory.
    assert!(!has(
        &report,
        "metadata.schema.partitions",
        DiagnosticKind::Violation
    ));
    assert!(!has(
        &report,
        "metadata.schema.partitions",
        DiagnosticKind::Blocked
    ));
}

fn metadata(configuration: Value) -> Value {
    json!({"metaData":{
        "id":"c6beb08b-75bc-4ab7-86b8-5a465cf204c0",
        "format":{"provider":"parquet","options":{}},
        "schemaString":json!({"type":"struct","fields":[
            {"name":"id","type":"long","nullable":true,"metadata":{}}
        ]}).to_string(),
        "partitionColumns":[],"configuration":configuration
    }})
}

fn inspect(metadata: Value) -> lint::Report {
    lint::inspect_commits(
        &[RawCommit::new(0, metadata.to_string())],
        0,
        &Config::default(),
    )
    .unwrap()
}

fn expression_metadata(annotation: &str, sql: &str) -> Value {
    if annotation == "constraint" {
        return metadata(json!({"delta.constraints.test":sql}));
    }
    let mut input = metadata(json!({}));
    let mut schema: Value =
        serde_json::from_str(input["metaData"]["schemaString"].as_str().unwrap()).unwrap();
    schema["fields"][0]["metadata"][annotation] = if annotation == "delta.invariants" {
        json!({"expression":{"expression":sql}}).to_string().into()
    } else {
        json!(sql)
    };
    input["metaData"]["schemaString"] = json!(schema.to_string());
    input
}

fn inspect_form(input: Value, native: bool) -> lint::Report {
    let text = input.to_string();
    if native {
        let schema: Schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
        let batches = ReaderBuilder::new(Arc::new(schema))
            .build(Cursor::new(text))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        lint::inspect_arrow(&batches, 0, &Config::default())
    } else {
        inspect(input)
    }
}

fn has(report: &lint::Report, rule: &str, kind: DiagnosticKind) -> bool {
    report
        .findings()
        .iter()
        .any(|f| f.rule == rule && f.kind == kind)
}
