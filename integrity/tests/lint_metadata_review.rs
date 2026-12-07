use std::collections::BTreeSet;

use delta_integrity::lint::{
    self, Config, DiagnosticKind, Disposition, PathSegment, RawCommit, Subject,
};
use rstest::rstest;
use serde_json::{Value, json};

fn metadata(dtype: &str, annotations: Value, configuration: Value) -> Value {
    json!({
        "id":"12345678-1234-1234-1234-123456789abc",
        "format":{"provider":"parquet","options":{}},
        "schemaString":json!({"type":"struct","fields":[{
            "name":"x","type":dtype,"nullable":true,"metadata":annotations
        }]}).to_string(),
        "partitionColumns":[],"configuration":configuration
    })
}

fn commit(version: u64, actions: Vec<Value>) -> RawCommit {
    RawCommit::new(
        version,
        actions.iter().map(|a| format!("{a}\n")).collect::<String>(),
    )
}

#[rstest]
#[case::first_missing("missing", 1, "long", false, true)]
#[case::trailing_missing("trailing", 1, "long", false, true)]
#[case::filled("filled", 1, "long", false, false)]
#[case::recovered("recovered", 2, "long", false, false)]
#[case::known_before_gap("missing", 0, "integer", false, false)]
#[case::wrong_known_before_gap("missing", 0, "long", true, false)]
#[case::unusable("unusable", 1, "long", false, true)]
fn restore_target_schema_knowledge_stops_at_first_missing_version(
    #[case] history: &str,
    #[case] target: u64,
    #[case] dtype: &str,
    #[case] violation: bool,
    #[case] blocked: bool,
) {
    // GIVEN: version one is missing/unusable, filled, or followed by a qualified schema recovery.
    let mut commits = vec![commit(
        0,
        vec![
            json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}}),
            json!({"metaData":metadata("integer",json!({}),json!({}))}),
        ],
    )];
    if history == "filled" {
        commits.push(commit(
            1,
            vec![json!({"metaData":metadata("long",json!({}),json!({}))})],
        ));
    } else if history == "unusable" {
        commits.push(RawCommit::new(1, "{\"metaData\":false}\n"));
    }
    let mut intermediate = vec![json!({"commitInfo":{"operation":"WRITE"}})];
    if history == "recovered" {
        intermediate.push(json!({"metaData":metadata("long",json!({}),json!({}))}));
    }
    if history != "trailing" {
        commits.push(commit(2, intermediate));
    }
    commits.push(commit(
        3,
        vec![
            json!({"commitInfo":{"operation":"RESTORE","operationParameters":{
                "version":target.to_string()
            }}}),
            json!({"metaData":metadata(dtype,json!({}),json!({}))}),
        ],
    ));
    // WHEN: RESTORE compares its declared historical target through the public pipeline.
    let report = lint::inspect_commits(&commits, 3, &Config::default()).unwrap();
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|d| d.rule == "metadata.schema.typeHistory")
        .collect();
    // THEN: only known target contradictions violate; a later gap cannot erase earlier knowledge.
    assert_eq!(
        findings.iter().any(|d| d.kind == DiagnosticKind::Violation),
        violation,
        "{}",
        report.to_text()
    );
    assert_eq!(
        findings.iter().any(|d| d.kind == DiagnosticKind::Blocked),
        blocked,
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::unknown_target(1, false, true)]
#[case::known_target_before_gap(0, true, false)]
#[case::recovered_target(2, false, false)]
fn restore_identity_uses_the_same_target_knowledge_intervals(
    #[case] target: u64,
    #[case] advice: bool,
    #[case] blocked: bool,
) {
    // GIVEN: an identity schema is unknown at one, then explicitly recovered at two.
    let annotations = |start| {
        json!({"delta.identity.start":start,"delta.identity.step":1,
        "delta.identity.allowExplicitInsert":false,"delta.identity.highWaterMark":30})
    };
    let commits = [
        commit(
            0,
            vec![
                json!({"protocol":{"minReaderVersion":1,"minWriterVersion":6}}),
                json!({"metaData":metadata("long",annotations(1),json!({}))}),
            ],
        ),
        commit(
            2,
            vec![json!({"metaData":metadata("long",annotations(20),json!({}))})],
        ),
        commit(
            3,
            vec![
                json!({"commitInfo":{"operation":"RESTORE","operationParameters":{
                    "version":target.to_string()
                }}}),
                json!({"metaData":metadata("long",annotations(20),json!({}))}),
            ],
        ),
    ];
    // WHEN: the restored identity parameters are compared against the declared target.
    let report = lint::inspect_commits(&commits, 3, &Config::default()).unwrap();
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|d| d.rule == "metadata.identity.history")
        .collect();
    // THEN: guidance needs a known target; earlier and recovered targets remain usable.
    assert_eq!(
        findings.iter().any(|d| d.kind == DiagnosticKind::Advice),
        advice,
        "{}",
        report.to_text()
    );
    assert_eq!(
        findings.iter().any(|d| d.kind == DiagnosticKind::Blocked),
        blocked,
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::duplicate_endpoint(
    r#"[{"fromType":"integer","toType":"double","toType":"long"}]"#,
    false,
    true
)]
#[case::duplicate_path(
    r#"[{"fromType":"integer","toType":"long","fieldPath":"element","fieldPath":"value"}]"#,
    false,
    true
)]
#[case::known_match_ambiguous_sibling(
    concat!(r#"[{"fromType":"integer","toType":"long"},"#,
        r#"{"fromType":"byte","fromType":"integer","toType":"double"}]"#),
    false, false)]
#[case::known_match_last_ambiguous_sibling(
    concat!(r#"[{"fromType":"byte","fromType":"integer","toType":"double"},"#,
        r#"{"fromType":"integer","toType":"long"}]"#),
    false, false)]
#[case::no_record_pooling(r#"[{"fromType":"integer"},{"toType":"long"}]"#, false, true)]
#[case::absent("ABSENT", true, false)]
#[case::known_nonmatch(r#"[{"fromType":"integer","toType":"double"}]"#, true, false)]
#[case::empty("[]", true, false)]
fn widening_records_use_qualified_existential_matching(
    #[case] records: &str,
    #[case] violation: bool,
    #[case] blocked: bool,
    #[values(false, true)] reverse: bool,
) {
    // GIVEN: a metadata-only widening whose record may have unresolved endpoints or paths.
    let config = json!({"delta.enableTypeWidening":"true"});
    let mut after = metadata("long", json!({}), config.clone());
    let mut schema: Value = serde_json::from_str(after["schemaString"].as_str().unwrap()).unwrap();
    if records != "ABSENT" {
        schema["fields"][0]["metadata"]["delta.typeChanges"] = json!("RECORDS");
    }
    // Retain duplicate members in the actual embedded schema rather than normalizing their values.
    let schema = schema.to_string().replace("\"RECORDS\"", records);
    let schema = if reverse {
        schema
            .replace(
                "\"toType\":\"double\",\"toType\":\"long\"",
                "\"toType\":\"long\",\"toType\":\"double\"",
            )
            .replace(
                "\"fieldPath\":\"element\",\"fieldPath\":\"value\"",
                "\"fieldPath\":\"value\",\"fieldPath\":\"element\"",
            )
            .replace(
                "\"fromType\":\"byte\",\"fromType\":\"integer\"",
                "\"fromType\":\"integer\",\"fromType\":\"byte\"",
            )
    } else {
        schema
    };
    after["schemaString"] = json!(schema);
    let commits = [
        commit(
            0,
            vec![
                json!({"protocol":{"minReaderVersion":3,"minWriterVersion":7,
                "readerFeatures":["typeWidening"],"writerFeatures":["typeWidening"]}}),
                json!({"metaData":metadata("integer",json!({}),config)}),
            ],
        ),
        commit(
            1,
            vec![
                json!({"metaData":after}),
                json!({"commitInfo":{"operation":"CHANGE COLUMN"}}),
            ],
        ),
    ];
    // WHEN: the public pipeline checks whether any record proves this actual widening.
    let report = lint::inspect_commits(&commits, 1, &Config::default()).unwrap();
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|d| d.rule == "metadata.schema.evolution")
        .collect();
    // THEN: a known match wins; an unresolved candidate blocks only an otherwise missing match.
    assert_eq!(
        findings.iter().any(|d| d.kind == DiagnosticKind::Violation),
        violation,
        "{}",
        report.to_text()
    );
    assert_eq!(
        findings.iter().any(|d| d.kind == DiagnosticKind::Blocked),
        blocked,
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::hex_upper("binary", "X'ABCD'", false, false)]
#[case::hex_lower("binary", "x'abcd'", false, false)]
#[case::binary_string("binary", "'data'", false, false)]
#[case::number("long", "42", false, false)]
#[case::signed_number("long", "-42", false, false)]
#[case::boolean("boolean", "true", false, false)]
#[case::string("string", "'data'", false, false)]
#[case::variant_null("variant", "NULL", false, false)]
#[case::nonliteral_number("long", "1 + 2", true, false)]
#[case::nonliteral_string("string", "concat('a','b')", true, false)]
#[case::unimplemented_cast("long", "CAST(42 AS BIGINT)", false, true)]
#[case::unimplemented_typed_literal("date", "DATE '2025-01-01'", false, true)]
#[case::unverified_date_parser("date", "'2025-01-01'", false, true)]
#[case::target_mismatch("long", "X'ABCD'", false, true)]
#[case::unknown_target("geometry(4326)", "X'ABCD'", false, true)]
fn v3_defaults_classify_only_supported_target_specific_literal_forms(
    #[case] dtype: &str,
    #[case] default: &str,
    #[case] violation: bool,
    #[case] blocked: bool,
) {
    // GIVEN: active V3 compatibility and one original default string with its declared target type.
    let raw = commit(
        0,
        vec![
            json!({"protocol":{"minReaderVersion":2,"minWriterVersion":7,
            "writerFeatures":["columnMapping","icebergCompatV3"]}}),
            json!({"metaData":metadata(dtype,json!({"CURRENT_DEFAULT":default,
            "delta.columnMapping.id":1,"delta.columnMapping.physicalName":"col-1"}),
            json!({"delta.enableIcebergCompatV3":"true","delta.columnMapping.mode":"name",
                "delta.columnMapping.maxColumnId":"1"}))}),
        ],
    );
    // WHEN: the shared Databricks parser supplies an AST to the metadata V3 rule.
    let report = lint::inspect_commits(&[raw], 0, &Config::default()).unwrap();
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|d| d.rule == "metadata.iceberg.schema")
        .collect();
    // THEN: supported literals pass, known computations violate, and unimplemented forms block.
    assert_eq!(
        findings.iter().any(|d| d.kind == DiagnosticKind::Violation),
        violation,
        "{}",
        report.to_text()
    );
    assert_eq!(
        findings.iter().any(|d| d.kind == DiagnosticKind::Blocked),
        blocked,
        "{}",
        report.to_text()
    );
}

#[rstest]
fn duplicate_semantic_member_subjects_preserve_source_nonuniqueness(
    #[values(false, true)] reverse: bool,
) {
    // GIVEN: two original reserved property occurrences and one independently unique sibling.
    let values = if reverse { ["b", "a"] } else { ["a", "b"] };
    let meta = metadata("long", json!({}), json!("CONFIG"));
    let config = format!(
        r#"{{"delta.future":"{}","delta.future":"{}","delta.unique":"c"}}"#,
        values[0], values[1]
    );
    let input = format!(
        "{{\"protocol\":{{\"minReaderVersion\":1,\"minWriterVersion\":2}}}}\n{{\"metaData\":{}}}\n",
        meta.to_string().replace("\"CONFIG\"", &config)
    );
    // WHEN: callers serialize the complete public report after inspecting the original bytes.
    let report = lint::inspect_commits(&[RawCommit::new(0, input)], 0, &Config::default()).unwrap();
    let serialized: Value = serde_json::from_str(&report.to_json().unwrap()).unwrap();
    let findings: Vec<_> = serialized["findings"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|d| d["rule"] == "metadata.property.unknown")
        .collect();
    // THEN: both locations retain nonunique paths and distinct occurrence ordinals.
    let duplicate: Vec<_> = findings
        .iter()
        .filter(|d| {
            d["primary"]["path"].as_array().unwrap().last().unwrap()["value"] == "delta.future"
        })
        .collect();
    assert_eq!(duplicate.len(), 2);
    for finding in &duplicate {
        assert_eq!(finding["primary"]["unique"], false);
        assert_eq!(finding["subject"]["kind"], "occurrence");
        assert_eq!(finding["subject"]["name"]["origin"]["unique"], false);
        assert_eq!(
            finding["subject"]["name"]["origin"]["path"],
            finding["primary"]["path"]
        );
    }
    assert_ne!(
        duplicate[0]["subject"]["name"]["ordinals"],
        duplicate[1]["subject"]["name"]["ordinals"]
    );
    let unique = findings
        .iter()
        .find(|d| {
            d["primary"]["path"].as_array().unwrap().last().unwrap()["value"] == "delta.unique"
        })
        .unwrap();
    assert_eq!(unique["primary"]["unique"], true);
    assert_eq!(unique["subject"]["name"]["origin"]["unique"], true);
}

#[rstest]
fn unchanged_schema_history_retains_feature_use_across_protocol_changes(
    #[values(false, true)] retain: bool,
) {
    // GIVEN: inherited metadata records legacy feature use across info-only and protocol commits.
    let mut commits = vec![commit(
        0,
        vec![
            json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}}),
            json!({"metaData":metadata("long",json!({}),json!({"delta.appendOnly":"true"}))}),
        ],
    )];
    for version in 1..=5 {
        let action = if version == 3 {
            json!({"protocol":{"minReaderVersion":1,"minWriterVersion":3}})
        } else {
            json!({"commitInfo":{"operation":"WRITE"}})
        };
        commits.push(commit(version, vec![action]));
    }
    commits.push(commit(
        6,
        vec![json!({"protocol":{
            "minReaderVersion":1,"minWriterVersion":7,
            "writerFeatures":if retain { vec!["appendOnly"] } else { vec![] }
        }})],
    ));
    // WHEN: explicit support is checked at the later protocol-only upgrade.
    let report = lint::inspect_commits(&commits, 6, &Config::default()).unwrap();
    let violations: Vec<_> = report
        .findings()
        .iter()
        .filter(|d| d.rule == "metadata.protocol.upgrade" && d.kind == DiagnosticKind::Violation)
        .collect();
    // THEN: cached historical use retains its original metadata witness across every cursor step.
    assert_eq!(violations.is_empty(), retain, "{}", report.to_text());
    assert!(
        violations
            .iter()
            .all(|d| d.related.iter().any(|origin| origin.source.version == 0))
    );
}

#[rstest]
#[case::original_marker(false, "100", false, false)]
#[case::wrong_marker(false, "200", true, false)]
#[case::intervening_gap(true, "100", false, true)]
fn unchanged_schema_history_preserves_timestamp_boundaries_and_gaps(
    #[case] gap: bool,
    #[case] marker: &str,
    #[case] violation: bool,
    #[case] blocked: bool,
) {
    // GIVEN: ICT activates once, followed by inherited metadata and independently advancing clocks.
    let config = |clock| {
        json!({"delta.enableInCommitTimestamps":"true",
        "delta.inCommitTimestampEnablementVersion":"1",
        "delta.inCommitTimestampEnablementTimestamp":clock})
    };
    let mut commits = vec![
        commit(
            0,
            vec![
                json!({"protocol":{"minReaderVersion":1,"minWriterVersion":7,
                "writerFeatures":["inCommitTimestamp"]}}),
                json!({"metaData":metadata("long",json!({}),json!({}))}),
            ],
        ),
        commit(
            1,
            vec![
                json!({"metaData":metadata("long",json!({}),config("100"))}),
                json!({"commitInfo":{"inCommitTimestamp":100}}),
            ],
        ),
    ];
    for version in 2..=4 {
        if !gap || version != 2 {
            commits.push(commit(
                version,
                vec![json!({"commitInfo":{
                    "inCommitTimestamp":100*version,"operation":"WRITE"
                }})],
            ));
        }
    }
    commits.push(commit(
        5,
        vec![
            json!({"metaData":metadata("long",json!({}),config(marker))}),
            json!({"commitInfo":{"inCommitTimestamp":500}}),
        ],
    ));
    // WHEN: the selected metadata edit checks the original enablement boundary.
    let report = lint::inspect_commits(&commits, 5, &Config::default()).unwrap();
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|d| d.rule == "metadata.timestamp.markers")
        .collect();
    // THEN: inherited schemas preserve the original boundary and gap accounting.
    assert_eq!(
        findings.iter().any(|d| d.kind == DiagnosticKind::Violation),
        violation,
        "{}",
        report.to_text()
    );
    assert_eq!(
        findings.iter().any(|d| d.kind == DiagnosticKind::Blocked),
        blocked,
        "{}",
        report.to_text()
    );
}

#[rstest]
fn unchanged_schema_history_retains_original_mapping_allocations(
    #[values(false, true)] reuse: bool,
) {
    // GIVEN: a mapped identity is inherited through several commits before another allocation.
    let config = json!({"delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":"2"});
    let mapped = |id, physical| {
        metadata(
            "long",
            json!({
                "delta.columnMapping.id":id,"delta.columnMapping.physicalName":physical
            }),
            config.clone(),
        )
    };
    let mut commits = vec![commit(
        0,
        vec![
            json!({"protocol":{"minReaderVersion":2,"minWriterVersion":5}}),
            json!({"metaData":mapped(1,"col-1")}),
        ],
    )];
    for version in 1..=5 {
        commits.push(commit(
            version,
            vec![json!({"commitInfo":{"operation":"WRITE"}})],
        ));
    }
    commits.push(commit(
        6,
        vec![json!({"metaData":mapped(1,if reuse { "col-2" } else { "col-1" })})],
    ));
    // WHEN: the selected state is checked against all original column allocations.
    let report = lint::inspect_commits(&commits, 6, &Config::default()).unwrap();
    let violations: Vec<_> = report
        .findings()
        .iter()
        .filter(|d| {
            d.rule == "metadata.columnMapping.history" && d.kind == DiagnosticKind::Violation
        })
        .collect();
    // THEN: ID/path contradictions retain the bootstrap witness rather than an inherited cursor.
    assert_eq!(!violations.is_empty(), reuse, "{}", report.to_text());
    assert!(
        violations
            .iter()
            .all(|d| d.related.iter().any(|origin| origin.source.version == 0))
    );
}

#[rstest]
fn wide_schema_coverage_retains_distinct_subjects_and_stable_final_reports(
    #[values(4, 64)] width: usize,
) {
    // GIVEN: a valid bootstrap schema with many independently identified field obligations.
    let fields: Vec<_> = (0..width)
        .map(|i| {
            json!({
                "name":format!("field_{i}"),"type":"long","nullable":true,"metadata":{}
            })
        })
        .collect();
    let mut meta = metadata("long", json!({}), json!({}));
    meta["schemaString"] = json!(json!({"type":"struct","fields":fields}).to_string());
    let raw = commit(
        0,
        vec![
            json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}}),
            json!({"metaData":meta}),
        ],
    );
    // WHEN: repeated inspections exercise coverage initialization and upserts.
    let report = lint::inspect_commits(std::slice::from_ref(&raw), 0, &Config::default()).unwrap();
    let repeated = lint::inspect_commits(&[raw], 0, &Config::default()).unwrap();
    // THEN: each field closes once; subjects remain distinct and final reports stay deterministic.
    assert!(report.is_complete(), "{}", report.to_text());
    let identities: BTreeSet<_> = report
        .coverage()
        .iter()
        .map(|c| (&c.rule, &c.subject))
        .collect();
    assert_eq!(identities.len(), report.coverage().len());
    for index in 0..width {
        let entries: Vec<_> = report
            .coverage()
            .iter()
            .filter(|c| {
                c.rule == "metadata.schema.type"
                    && matches!(&c.subject,Subject::Occurrence(evidence)
                if evidence.origin.path.last() == Some(&PathSegment::Index(index)))
            })
            .collect();
        assert_eq!(entries.len(), 1, "field {index}");
        assert_eq!(entries[0].disposition, Disposition::Evaluated);
        assert!(entries[0].enumeration_closed);
    }
    assert_eq!(report.to_json().unwrap(), repeated.to_json().unwrap());
}
