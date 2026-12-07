pub mod common;
use common::RuleObservations;
use delta_integrity::lint::{self, Config, DiagnosticKind, RawCommit};
use delta_kernel::actions::get_all_actions_schema;
use delta_kernel::arrow::datatypes::Schema;
use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use serde_json::json;
use std::io::Cursor;
use std::process::Command;
use std::sync::Arc;

#[test]
fn nested_duplicate_mapping_and_identity_remain_independent_without_configuration() {
    // GIVEN: nested mapped columns repeat ID7 and a sibling has an invalid identity step.
    let field = |name: &str| {
        json!({"name":name,"type":"long","nullable":true,
        "metadata":{"delta.columnMapping.id":7,"delta.columnMapping.physicalName":name}})
    };
    let schema = json!({"type":"struct","fields":[
        {"name":"parent","type":{"type":"struct","fields":[field("left"),field("right")]},
         "nullable":true,"metadata":{"delta.columnMapping.id":1,
         "delta.columnMapping.physicalName":"p"}},
        {"name":"identity","type":"long","nullable":true,"metadata":{
         "delta.identity.start":0,"delta.identity.step":0,
         "delta.identity.allowExplicitInsert":false,"delta.columnMapping.id":8,
         "delta.columnMapping.physicalName":"i"}}]});
    let bytes = json!({"metaData":{"schemaString":schema.to_string(),"configuration":{
        "delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":"8"}}})
    .to_string();
    // WHEN: raw inspection has no URL or constructible whole-table configuration.
    let report = RuleObservations::new(
        lint::inspect_commits(&[RawCommit::new(0, bytes.as_str())], 0, &Config::default()).unwrap(),
        &["metadata.columnMapping.ids", "metadata.schema.annotations"],
    );
    // THEN: both independent failures retain their actual embedded field anchors.
    for id in ["metadata.columnMapping.ids", "metadata.schema.annotations"] {
        let finding = report
            .findings()
            .iter()
            .find(|d| d.rule == id && d.kind == DiagnosticKind::Violation)
            .unwrap_or_else(|| panic!("missing {id}: {report:#?}"));
        let origin = finding.primary.as_ref().unwrap();
        assert!(report.sources().iter().any(|s| s.id == origin.source));
        assert!(!origin.path.is_empty());
    }
}

#[test]
fn active_mapping_requires_names_and_a_covering_watermark() {
    // GIVEN: one mapped column has no physical name and lies above the declared maximum.
    let schema = json!({"type":"struct","fields":[{"name":"x","type":"long",
        "nullable":true,"metadata":{"delta.columnMapping.id":7}}]});
    let bytes = json!({"metaData":{"schemaString":schema.to_string(),"configuration":{
        "delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":"6"}}})
    .to_string();
    // WHEN: both new point registrations inspect the same selected schema.
    let report = RuleObservations::new(
        lint::inspect_commits(&[RawCommit::new(0, bytes.as_str())], 0, &Config::default()).unwrap(),
        &[
            "metadata.columnMapping.annotations",
            "metadata.columnMapping.maxId",
        ],
    );
    // THEN: the omission and numeric contradiction remain separate, located failures.
    for rule in [
        "metadata.columnMapping.annotations",
        "metadata.columnMapping.maxId",
    ] {
        assert!(
            report
                .findings()
                .iter()
                .any(|d| d.rule == rule && d.kind == DiagnosticKind::Violation),
            "{report:#?}"
        );
    }
}

#[rstest::rstest]
#[case::null("NULL", false, true)]
#[case::cast_null("CAST(NULL AS VARIANT)", false, true)]
#[case::nonnull("42", true, true)]
#[case::unknown("unknown_function()", false, false)]
fn variant_default_proofs_are_independent_of_configuration(
    #[case] sql: &str,
    #[case] violation: bool,
    #[case] complete: bool,
) {
    // GIVEN: a Variant default whose supported SQL form establishes NULL, non-NULL, or neither.
    let schema = json!({"type":"struct","fields":[{"name":"v","type":"variant",
        "nullable":true,"metadata":{"CURRENT_DEFAULT":sql}}]});
    let bytes = json!({"metaData":{"schemaString":schema.to_string()}}).to_string();
    // WHEN: the finished metadata-root check runs without URL or a valid full configuration.
    let report = RuleObservations::new(
        lint::inspect_commits(&[RawCommit::new(0, bytes.as_str())], 0, &Config::default()).unwrap(),
        &["metadata.default.variant"],
    );
    // THEN: canonical construction policy cannot replace the established literal-nullness contract.
    assert_eq!(report.has_violations(), violation, "{report:#?}");
    assert_eq!(report.is_complete(), complete, "{report:#?}");
}

#[test]
fn unrelated_unknown_type_cannot_erase_known_identity_or_mapping_contradictions() {
    // GIVEN: an unsupported sibling prevents constructing a complete Kernel schema.
    let schema = json!({"type":"struct","fields":[
        {"name":"future","type":"future_type","nullable":true,"metadata":{}},
        {"name":"x","type":"integer","nullable":true,"metadata":{
            "delta.identity.start":0,"delta.identity.step":1,
            "delta.identity.allowExplicitInsert":false,"delta.columnMapping.id":7,
            "delta.columnMapping.physicalName":"x"}},
        {"name":"y","type":"long","nullable":true,"metadata":{
            "delta.columnMapping.id":7,"delta.columnMapping.physicalName":"y"}}]});
    let bytes = json!({"metaData":{"schemaString":schema.to_string(),"configuration":{
        "delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":"7"}}})
    .to_string();
    // WHEN: source-qualified independent fields are inspected through the selected metadata root.
    let report = RuleObservations::new(
        lint::inspect_commits(&[RawCommit::new(0, bytes.as_str())], 0, &Config::default()).unwrap(),
        &["metadata.schema.annotations", "metadata.columnMapping.ids"],
    );
    // THEN: neither missing whole-schema capability nor its gap can erase positive contradictions.
    for id in ["metadata.schema.annotations", "metadata.columnMapping.ids"] {
        assert!(
            report
                .findings()
                .iter()
                .any(|d| d.rule == id && d.kind == DiagnosticKind::Violation),
            "missing {id}: {report:#?}"
        );
        assert!(
            report
                .findings()
                .iter()
                .any(|d| d.rule == id && d.kind == DiagnosticKind::Blocked),
            "missing gap {id}: {report:#?}"
        );
    }
}

#[rstest::rstest]
fn repeated_physical_names_do_not_select_a_collision(
    #[values(false, true)] outer: bool,
    #[values(false, true)] reverse: bool,
) {
    // GIVEN: alternatives have valid names; selecting the duplicate's last value invents a
    // collision.
    let (first, second) = if reverse {
        ("other", "shared")
    } else {
        ("shared", "other")
    };
    let metadata = if outer {
        format!(
            concat!(
                r#""metadata":{{"delta.columnMapping.id":1,"delta.columnMapping"#,
                r#".physicalName":"{first}"}},"metadata":{{"delta.columnMapping"#,
                r#".id":1,"delta.columnMapping.physicalName":"{second}"}}"#
            ),
            first = first,
            second = second
        )
    } else {
        format!(
            concat!(
                r#""metadata":{{"delta.columnMapping.id":1,"delta.columnMapping"#,
                r#".physicalName":"{first}","delta.columnMapping.physicalName":"#,
                r#""{second}"}}"#
            ),
            first = first,
            second = second
        )
    };
    let schema = format!(
        concat!(
            r#"{{"type":"struct","fields":[{{"name":"x","type":"long","nullable":true,{}}},"#,
            concat!(
                r#"{{"name":"y","type":"long","nullable":true,"metadata":{{"del"#,
                r#"ta.columnMapping.id":2,"delta.columnMapping.physicalName":"{"#,
                r#"}"}}}}]}}"#
            )
        ),
        metadata, second
    );
    let bytes = json!({"metaData":{"schemaString":schema,"configuration":{
        "delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":"2"}}})
    .to_string();
    // WHEN: original annotation qualification reaches the typed point check.
    let report = RuleObservations::new(
        lint::inspect_commits(&[RawCommit::new(0, bytes.as_str())], 0, &Config::default()).unwrap(),
        &["metadata.columnMapping.annotations"],
    );
    // THEN: the unresolved declaration remains a gap and cannot manufacture a unique physical name.
    assert!(!report.has_violations(), "{report:#?}");
    assert!(!report.is_complete(), "{report:#?}");
}

fn observe(bytes: &str, native: bool, rules: &[&str]) -> RuleObservations {
    let config = Config::default();
    let report = if native {
        let schema: Schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
        let batches = ReaderBuilder::new(Arc::new(schema))
            .build(Cursor::new(bytes))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        lint::inspect_arrow(&batches, 0, &config)
    } else {
        lint::inspect_commits(&[RawCommit::new(0, bytes)], 0, &config).unwrap()
    };
    RuleObservations::new(report, rules)
}

#[rstest::rstest]
fn mapping_modes_keep_raw_annotation_ranges_independent(
    #[values("none", "name", "id", "future")] mode: &str,
    #[values(0, 7)] id: i64,
    #[values(false, true)] native: bool,
) {
    // GIVEN: activation varies independently of an observed valid or invalid annotation.
    let schema = json!({"type":"struct","fields":[{"name":"x","type":"long",
        "nullable":true,"metadata":{"delta.columnMapping.id":id,
        "delta.columnMapping.physicalName":"p"}}]});
    let text = json!({"metaData":{"id":"12345678-1234-1234-1234-123456789abc",
        "format":{"provider":"parquet","options":{}},"partitionColumns":[],
        "schemaString":schema.to_string(),"configuration":{
        "delta.columnMapping.mode":mode,"delta.columnMapping.maxColumnId":"7"}}})
    .to_string();
    // WHEN: both public frontends reach the same metadata point check.
    let report = observe(&text, native, &["metadata.columnMapping.annotations"]);
    // THEN: inactive/unknown activation cannot hide an observed out-of-range ID.
    assert_eq!(report.has_violations(), id == 0, "{report:#?}");
    assert_eq!(report.is_complete(), mode != "future", "{report:#?}");
    for finding in report.findings() {
        assert!(finding.primary.is_some());
    }
}

#[test]
fn repaired_selected_schema_does_not_recheck_an_old_point_defect() {
    // GIVEN: version zero repeats ID7; version one repairs the selected schema.
    let metadata = |second| {
        let field = |name, id| {
            json!({"name":name,"type":"long","nullable":true,"metadata":{
            "delta.columnMapping.id":id,"delta.columnMapping.physicalName":name}})
        };
        let schema = json!({"type":"struct","fields":[field("x",7),field("y",second)]});
        json!({"metaData":{"schemaString":schema.to_string(),"configuration":{
            "delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":"8"}}})
        .to_string()
    };
    let raw = [
        RawCommit::new(0, metadata(7)),
        RawCommit::new(1, metadata(8)),
    ];
    // WHEN: only version one is selected; older records remain historical witnesses.
    let report = RuleObservations::new(
        lint::inspect_commits(&raw, 1, &Config::default()).unwrap(),
        &["metadata.columnMapping.ids"],
    );
    // THEN: the point port retains its frozen entry bound rather than auditing the old version.
    assert!(!report.has_violations(), "{report:#?}");
    assert!(report.is_complete(), "{report:#?}");
}

#[test]
fn cli_and_local_api_preserve_mapping_failure_and_original_bytes() {
    // GIVEN: a local log contains a mapped column with an out-of-range ID.
    let root = tempfile::tempdir().unwrap();
    let log = root.path().join("_delta_log");
    std::fs::create_dir(&log).unwrap();
    let schema = json!({"type":"struct","fields":[{"name":"x","type":"long",
        "nullable":true,"metadata":{"delta.columnMapping.id":0,
        "delta.columnMapping.physicalName":"p"}}]});
    let bytes = json!({"metaData":{"schemaString":schema.to_string(),"configuration":{
        "delta.columnMapping.mode":"none"}}})
    .to_string();
    std::fs::write(log.join("00000000000000000000.json"), &bytes).unwrap();
    // WHEN: the production CLI and local API inspect the same original bytes.
    let api = lint::inspect_local(root.path().to_str().unwrap(), 0, &Config::default()).unwrap();
    let cli = Command::new(env!("CARGO_BIN_EXE_delta-integrity"))
        .arg(root.path())
        .args(["--version", "0", "--format", "json"])
        .output()
        .unwrap();
    // THEN: exit policy, complete owned report and all original source witnesses agree.
    assert_eq!(cli.status.code(), Some(1));
    assert!(cli.stderr.is_empty());
    let expected: serde_json::Value = serde_json::from_str(&api.to_json().unwrap()).unwrap();
    let actual: serde_json::Value = serde_json::from_slice(&cli.stdout).unwrap();
    assert_eq!(actual, expected);
    let finding = api
        .findings()
        .iter()
        .find(|d| {
            d.rule == "metadata.columnMapping.annotations" && d.kind == DiagnosticKind::Violation
        })
        .unwrap();
    assert!(
        api.sources()
            .iter()
            .any(|s| s.id == finding.primary.as_ref().unwrap().source
                && s.bytes.as_slice() == bytes.as_bytes())
    );
}

#[rstest::rstest]
fn duplicate_field_types_cannot_select_an_identity_target(
    #[values(false, true)] reverse: bool,
    #[values(false, true)] native: bool,
) {
    // GIVEN: one original field has two valid but contradictory target declarations.
    let types = if reverse {
        r#""type":"integer","type":"long""#
    } else {
        r#""type":"long","type":"integer""#
    };
    let schema = format!(
        concat!(
            r#"{{"type":"struct","fields":[{{"name":"x",{},"nullable":true,"metadata":{{"#,
            concat!(
                r#""delta.identity.start":0,"delta.identity.step":1,"delta.iden"#,
                r#"tity.allowExplicitInsert":false}}}}]}}"#
            )
        ),
        types
    );
    let bytes = json!({"metaData":{"id":"12345678-1234-1234-1234-123456789abc",
        "format":{"provider":"parquet","options":{}},"partitionColumns":[],
        "configuration":{},"schemaString":schema}})
    .to_string();
    // WHEN: either frontend reaches the canonical type cache and original annotation analysis.
    let report = observe(&bytes, native, &["metadata.schema.annotations"]);
    // THEN: a selected winner cannot invent a Long-target violation or certify the unknown type.
    assert!(!report.has_violations(), "{report:#?}");
    assert!(!report.is_complete(), "{report:#?}");
}

#[test]
fn inherited_selected_metadata_keeps_target_and_prior_source_distinct() {
    // GIVEN: the selected commit contains no metadata action, inheriting a defective schema.
    let field = |name| {
        json!({"name":name,"type":"long","nullable":true,"metadata":{
        "delta.columnMapping.id":7,"delta.columnMapping.physicalName":name}})
    };
    let schema = json!({"type":"struct","fields":[field("x"),field("y")]});
    let metadata = json!({"metaData":{"schemaString":schema.to_string(),"configuration":{
        "delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":"7"}}})
    .to_string();
    let raw = [
        RawCommit::new(0, metadata),
        RawCommit::new(1, r#"{"commitInfo":{"operation":"WRITE"}}"#),
    ];
    // WHEN: metadata-only selection evaluates state at version one rather than original events.
    let report = RuleObservations::new(
        lint::inspect_commits(&raw, 1, &Config::default()).unwrap(),
        &["metadata.columnMapping.ids"],
    );
    // THEN: the selected obligation retains its inherited original bytes.
    let failure = report
        .findings()
        .iter()
        .find(|d| d.kind == DiagnosticKind::Violation)
        .unwrap();
    assert_eq!(failure.target, 1);
    assert_eq!(failure.primary.as_ref().unwrap().source.version, 0);
    assert!(
        report
            .sources()
            .iter()
            .any(|s| s.id == failure.primary.as_ref().unwrap().source)
    );
}

#[rstest::rstest]
#[case::id_zero("delta.columnMapping.id", json!(0), "metadata.columnMapping.annotations")]
#[case::id_above_i32("delta.columnMapping.id", json!(2147483648_i64),
    "metadata.columnMapping.annotations")]
#[case::empty_name("delta.columnMapping.physicalName", json!(""),
    "metadata.columnMapping.annotations")]
#[case::zero_step("delta.identity.step", json!(0), "metadata.schema.annotations")]
fn annotation_scalar_policies_keep_independent_original_leaves(
    #[case] key: &str,
    #[case] value: serde_json::Value,
    #[case] rule: &str,
    #[values(false, true)] native: bool,
) {
    // GIVEN: configuration and another type are unusable beside a qualified scalar annotation.
    let mut metadata = json!({"delta.identity.start":0,"delta.identity.step":1,
        "delta.identity.allowExplicitInsert":false});
    metadata[key] = value;
    let schema = json!({"type":"struct","fields":[
        {"name":"future","type":"future_type","nullable":true,"metadata":{}},
        {"name":"known","type":"long","nullable":true,"metadata":metadata}]});
    let bytes = json!({"metaData":{"id":"12345678-1234-1234-1234-123456789abc",
        "format":{"provider":"parquet","options":{}},"partitionColumns":[],
        "schemaString":schema.to_string(),"configuration":{"delta.columnMapping.mode":"future"}}})
    .to_string();
    // WHEN: the named typed rule receives the source-qualified scalar independently.
    let report = observe(&bytes, native, &[rule]);
    // THEN: policy failure retains the annotation leaf despite unusable unrelated prerequisites.
    let finding = report
        .findings()
        .iter()
        .find(|f| f.kind == DiagnosticKind::Violation)
        .unwrap_or_else(|| panic!("missing {key}: {report:#?}"));
    assert_eq!(
        finding.primary.as_ref().unwrap().path.last(),
        Some(&lint::PathSegment::Key(key.to_owned()))
    );
}

#[rstest::rstest]
#[case::composite_identity("identity", json!({"type":"array","elementType":"long",
    "containsNull":true}), json!({"delta.identity.start":0,"delta.identity.step":1,
    "delta.identity.allowExplicitInsert":false}), "type")]
#[case::variant_generated("variant", json!("variant"),
    json!({"delta.generationExpression":"1"}), "delta.generationExpression")]
fn partial_schema_targets_keep_composite_contradictions_and_exact_leaf_origins(
    #[case] name: &str,
    #[case] dtype: serde_json::Value,
    #[case] metadata: serde_json::Value,
    #[case] leaf: &str,
    #[values(false, true)] native: bool,
) {
    // GIVEN: an unsupported sibling prevents complete schema construction.
    let schema = json!({"type":"struct","fields":[
        {"name":"future","type":"future_type","nullable":true,"metadata":{}},
        {"name":name,"type":dtype,"nullable":true,"metadata":metadata}]});
    let bytes = json!({"metaData":{"id":"12345678-1234-1234-1234-123456789abc",
        "format":{"provider":"parquet","options":{}},"partitionColumns":[],
        "configuration":{},"schemaString":schema.to_string()}})
    .to_string();
    // WHEN: an independently constructible target reaches its point predicate.
    let report = observe(&bytes, native, &["metadata.schema.annotations"]);
    // THEN: its contradiction is retained at type or annotation, not its enclosing field.
    let finding = report
        .findings()
        .iter()
        .find(|f| f.kind == DiagnosticKind::Violation)
        .unwrap_or_else(|| panic!("missing {name}: {report:#?}"));
    assert_eq!(
        finding.primary.as_ref().unwrap().path.last(),
        Some(&lint::PathSegment::Key(leaf.to_owned()))
    );
    assert!(!report.is_complete(), "{report:#?}");
}

#[test]
fn alternative_schema_cohorts_keep_independent_invalid_annotations_without_id_collisions() {
    // GIVEN: each original schema has one ID7 and an independently invalid identity step.
    let schema = |name| {
        json!({"type":"struct","fields":[
        {"name":name,"type":"long","nullable":true,"metadata":{
        "delta.columnMapping.id":7,"delta.columnMapping.physicalName":name,
        "delta.identity.start":0,"delta.identity.step":0,
        "delta.identity.allowExplicitInsert":false}}]})
        .to_string()
    };
    let a = serde_json::to_string(&schema("left")).unwrap();
    let b = serde_json::to_string(&schema("right")).unwrap();
    let bytes = format!(
        concat!(
            r#"{{"metaData":{{"schemaString":{},"schemaString":{},"#,
            r#""configuration":{{"delta.columnMapping.mode":"name","#,
            r#""delta.columnMapping.maxColumnId":"7"}}}}}}"#
        ),
        a, b
    );
    // WHEN: selected metadata observes both cohorts without selecting a schema alternative.
    let report = observe(
        &bytes,
        false,
        &["metadata.columnMapping.ids", "metadata.schema.annotations"],
    );
    // THEN: cross-document equality is not a collision, while both bad scalar witnesses survive.
    assert!(
        !report
            .findings()
            .iter()
            .any(|f| f.rule == "metadata.columnMapping.ids" && f.kind == DiagnosticKind::Violation),
        "{report:#?}"
    );
    assert_eq!(
        report
            .findings()
            .iter()
            .filter(
                |f| f.rule == "metadata.schema.annotations" && f.kind == DiagnosticKind::Violation
            )
            .count(),
        2,
        "{report:#?}"
    );
    assert!(!report.is_complete());
}

#[rstest::rstest]
fn duplicate_logical_paths_cannot_select_another_original_identity_target(
    #[values(false, true)] reverse: bool,
    #[values(false, true)] native: bool,
) {
    // GIVEN: different original field occurrences share a name but only the Long has identity.
    let identity = json!({"name":"same","type":"long","nullable":true,"metadata":{
        "delta.identity.start":0,"delta.identity.step":1,
        "delta.identity.allowExplicitInsert":false}});
    let other = json!({"name":"same","type":{"type":"array","elementType":"long",
        "containsNull":true},"nullable":true,"metadata":{}});
    let mut fields = if reverse {
        vec![other, identity]
    } else {
        vec![identity, other]
    };
    fields.push(json!({"name":"future","type":"future_type","nullable":true,"metadata":{}}));
    let schema = json!({"type":"struct","fields":fields});
    let bytes = json!({"metaData":{"id":"12345678-1234-1234-1234-123456789abc",
        "format":{"provider":"parquet","options":{}},"partitionColumns":[],
        "configuration":{},"schemaString":schema.to_string()}})
    .to_string();
    // WHEN: independent fragment construction retains original field identities.
    let report = observe(&bytes, native, &["metadata.schema.annotations"]);
    // THEN: a map keyed only by logical path must not invent an identity type contradiction.
    assert!(!report.has_violations(), "{report:#?}");
    assert!(!report.is_complete());
}

#[rstest::rstest]
#[case::array(json!({"type":"array","containsNull":true,"keyType":"long",
    "elementType":{"type":"struct","fields":[
    {"name":"future","type":"future_type","nullable":true,"metadata":{}},
    {"name":"real.dot","type":"integer","nullable":true,"metadata":{
    "delta.identity.start":0,"delta.identity.step":1,"delta.identity.allowExplicitInsert":false}}
    ]}}))]
#[case::map(json!({"type":"map","keyType":"future_type","elementType":"long",
    "valueContainsNull":true,"valueType":{"type":"struct","fields":[
    {"name":"real.dot","type":"integer","nullable":true,"metadata":{
    "delta.identity.start":0,"delta.identity.step":1,"delta.identity.allowExplicitInsert":false}}
    ]}}))]
fn collection_recovery_keeps_genuine_sibling_annotation_origins(
    #[case] dtype: serde_json::Value,
    #[values(false, true)] native: bool,
) {
    // GIVEN: a genuine nested field has an invalid identity target beside an unsupported child.
    let schema = json!({"type":"struct","fields":[
        {"name":"items.name","type":dtype,"nullable":true,"metadata":{}}]});
    let bytes = json!({"metaData":{"id":"12345678-1234-1234-1234-123456789abc",
        "format":{"provider":"parquet","options":{}},"partitionColumns":[],
        "configuration":{},"schemaString":schema.to_string()}})
    .to_string();
    // WHEN: either source frontend evaluates the existing registered annotation rule.
    let report = observe(&bytes, native, &["metadata.schema.annotations"]);
    // THEN: recovery preserves the actual type contradiction and its owned original leaf.
    let finding = report
        .findings()
        .iter()
        .find(|f| f.kind == DiagnosticKind::Violation)
        .unwrap_or_else(|| panic!("missing genuine nested contradiction: {report:#?}"));
    let origin = finding.primary.as_ref().unwrap();
    assert_eq!(
        origin.path.last(),
        Some(&lint::PathSegment::Key("type".into()))
    );
    if native {
        assert!(origin.span.is_none());
    } else {
        assert!(report.sources().iter().any(|s| s.id == origin.source));
    }
    assert!(!report.is_complete(), "{report:#?}");
}
