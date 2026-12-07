pub mod common;
use common::RuleObservations;
use delta_integrity::lint::{self, Config, RawCommit};
use delta_kernel::arrow::{datatypes::Schema, json::ReaderBuilder};
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use rstest::rstest;
use serde_json::{Value, json};
use std::io::Cursor;
use std::sync::Arc;
fn raw(fields: Value, features: &[&str], config: Value) -> RawCommit {
    let readers = features
        .iter()
        .filter(|name| matches!(**name, "typeWidening" | "columnMapping"))
        .collect::<Vec<_>>();
    RawCommit::new(
        0,
        format!(
            "{}\n{}\n",
            json!({"protocol":{
        "minReaderVersion":3,"minWriterVersion":7,"readerFeatures":readers,
        "writerFeatures":features}}),
            json!({"metaData":{
        "id":"12345678-1234-1234-1234-123456789abc", "format":{"provider":"parquet","options":{}},
        "schemaString":json!({"type":"struct","fields":fields}).to_string(),
        "partitionColumns":[],"configuration":config}})
        ),
    )
}
fn changed(from: &str, to: &str) -> Value {
    json!({"name":"x","type":to,"nullable":true,"metadata":{
        "delta.typeChanges":[{"fromType":from,"toType":to}]}})
}
#[rstest]
#[case::delta_only("integer", "double", false, true)]
#[case::both("integer", "long", false, false)]
#[case::neither("long", "integer", true, true)]
fn widening_policies_are_distinct_while_v2_is_inactive(
    #[case] from: &str,
    #[case] to: &str,
    #[case] delta_bad: bool,
    #[case] iceberg_bad: bool,
) {
    // GIVEN: declared V2 support and an original widening record, without active compatibility.
    let input = raw(
        json!([changed(from, to)]),
        &["typeWidening", "icebergCompatV2"],
        json!({"delta.enableIcebergCompatV2":"false"}),
    );
    // WHEN: only the registered named finished recipes receive selected metadata.
    let report = lint::inspect_commits(&[input], 0, &Config::default()).unwrap();
    // THEN: Delta and Iceberg retain independent endpoint policies.
    for (rule, bad) in [
        ("metadata.schema.typeChanges", delta_bad),
        ("metadata.iceberg.widening", iceberg_bad),
    ] {
        let observed = RuleObservations::new(report.clone(), &[rule]);
        assert_eq!(observed.has_violations(), bad, "{}", observed.to_text());
        assert!(observed.is_complete(), "{}", observed.to_text());
    }
}

#[rstest]
#[case::v1_array(
    "metadata.iceberg.schema",1,
    json!({"type":"array","elementType":"long","containsNull":true}),
    json!({}),true
)]
#[case::v1_long("metadata.iceberg.schema",1,json!("long"),json!({}),false)]
#[case::v2_nested_void(
    "metadata.iceberg.schema",2,
    json!({"type":"map","keyType":"string","valueType":"void","valueContainsNull":true}),
    json!({}),true
)]
#[case::v2_ids(
    "metadata.iceberg.ids",2,
    json!({"type":"array","elementType":"long","containsNull":true}),
    json!({}),true
)]
#[case::v2_good_ids(
    "metadata.iceberg.ids",2,
    json!({"type":"array","elementType":"long","containsNull":true}),
    json!({"delta.columnMapping.nested.ids":{"col-1.element":2}}),false
)]
fn iceberg_points_use_recursive_kernel_types(
    #[case] rule: &str,
    #[case] version: u8,
    #[case] dtype: Value,
    #[case] extra: Value,
    #[case] bad: bool,
) {
    // GIVEN: a mapped field and separately enabled compatibility contract.
    let mut field = json!({"name":"x","type":dtype,"nullable":true,"metadata":{
        "delta.columnMapping.id":1,"delta.columnMapping.physicalName":"col-1"}});
    field["metadata"]
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    let mut config = json!({"delta.columnMapping.mode":"id","delta.columnMapping.maxColumnId":"2"});
    config[format!("delta.enableIcebergCompatV{version}")] = json!("true");
    let feature = format!("icebergCompatV{version}");
    let input = raw(json!([field]), &["columnMapping", &feature], config);
    // WHEN: the registered recursive point recipe runs.
    let report = RuleObservations::new(
        lint::inspect_commits(&[input], 0, &Config::default()).unwrap(),
        &[rule],
    );
    // THEN: unnamed container children and physical nested-ID requirements remain checked.
    assert_eq!(report.has_violations(), bad, "{}", report.to_text());
    assert!(report.is_complete(), "{}", report.to_text());
}
#[rstest]
#[case::name("metadata.iceberg.nativeSchema", "long", "wrong", None, true)]
#[case::byte("metadata.iceberg.nativeSchema", "byte", "col-1", None, true)]
#[case::long("metadata.iceberg.nativeSchema", "long", "col-1", None, false)]
#[case::incompatible_feature(
    "metadata.iceberg.nativeFeatures",
    "long",
    "col-1",
    Some("icebergCompatV2"),
    true
)]
fn native_points_are_distinct_from_ordinary_iceberg(
    #[case] rule: &str,
    #[case] dtype: &str,
    #[case] physical: &str,
    #[case] extra: Option<&str>,
    #[case] bad: bool,
) {
    // GIVEN: independently active native compatibility and its supported canonical fields.
    let field = json!({"name":"x","type":dtype,"nullable":true,"metadata":{
        "delta.columnMapping.id":1,"delta.columnMapping.physicalName":physical}});
    let mut features = vec!["columnMapping", "icebergNativeV4-preview"];
    if let Some(extra) = extra {
        features.push(extra);
    }
    let input = raw(
        json!([field]),
        &features,
        json!({"delta.enableIcebergNativeV4":"true",
        "delta.columnMapping.mode":"id","delta.columnMapping.maxColumnId":"2"}),
    );
    // WHEN: the actual native-only registration executes.
    let report = RuleObservations::new(
        lint::inspect_commits(&[input], 0, &Config::default()).unwrap(),
        &[rule],
    );
    // THEN: the separate native writer constraints remain visible.
    assert_eq!(report.has_violations(), bad, "{}", report.to_text());
    assert!(report.is_complete(), "{}", report.to_text());
}
#[test]
fn unsupported_endpoint_does_not_hide_invalid_table_owned_path() {
    // GIVEN: a supported governing collection with an unsupported historical endpoint.
    let mut field = changed("futureType", "long");
    field["type"] = json!({"type":"array","elementType":"long","containsNull":true});
    field["metadata"]["delta.typeChanges"][0]["fieldPath"] = json!("key");
    let input = raw(json!([field]), &["typeWidening"], json!({}));
    // WHEN: the endpoint and path recipes receive the same independently qualified record.
    let report = lint::inspect_commits(&[input], 0, &Config::default()).unwrap();
    // THEN: unsupported endpoints block their rule, while a proven bad table path violates.
    let endpoints = RuleObservations::new(report.clone(), &["metadata.schema.typeChanges"]);
    let path = RuleObservations::new(report, &["metadata.schema.typeChangePath"]);
    assert!(!endpoints.is_complete());
    assert!(!endpoints.has_violations());
    assert!(path.has_violations(), "{}", path.to_text());
}

#[rstest]
#[case::endpoint("metadata.schema.typeChanges")]
#[case::path("metadata.schema.typeChangePath")]
fn duplicate_record_member_blocks_only_its_own_operand(#[case] rule: &str) {
    // GIVEN: repeated endpoint text beside a valid bad record and an independently invalid path.
    let input = raw(
        json!([changed("integer", "long")]),
        &["typeWidening"],
        json!({}),
    );
    let bytes = String::from_utf8(input.bytes.to_vec()).unwrap();
    let schema = concat!(
        r#"{"type":"struct","fields":[{"name":"x","type":{"type":"array","elementType":"lon"#,
        r#"g","containsNull":true},"nullable":true,"metadata":{"delta.typeChanges":[{"fromT"#,
        r#"ype":"integer","fromType":"long","toType":"long","fieldPath":"key"},{"fromType":"#,
        r#""long","toType":"integer","fieldPath":"element"}]}}]}"#,
    );
    let mut lines: Vec<Value> = bytes
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    lines[1]["metaData"]["schemaString"] = json!(schema);
    let input = RawCommit::new(
        0,
        lines
            .iter()
            .map(|line| format!("{line}\n"))
            .collect::<String>(),
    );
    // WHEN: independently qualified operands reach the actual named rules.
    let report = RuleObservations::new(
        lint::inspect_commits(&[input], 0, &Config::default()).unwrap(),
        &[rule],
    );
    // THEN: an ambiguous endpoint cannot erase the other record or its own invalid fieldPath.
    assert!(report.has_violations(), "{}", report.to_text());
}
#[test]
fn partial_field_construction_keeps_native_identity_operands() {
    // GIVEN: a malformed required nullable member beside independently qualified ID/name scalars.
    let field = json!({"name":"x","type":"long","nullable":"bad","metadata":{
        "delta.columnMapping.id":7,"delta.columnMapping.physicalName":"col-8"}});
    let input = raw(
        json!([field]),
        &["columnMapping", "icebergNativeV4-preview"],
        json!({"delta.enableIcebergNativeV4":"true","delta.columnMapping.mode":"id"}),
    );
    // WHEN: the native point rule consumes recovered source-qualified operands.
    let report = RuleObservations::new(
        lint::inspect_commits(&[input], 0, &Config::default()).unwrap(),
        &["metadata.iceberg.nativeSchema"],
    );
    // THEN: unrelated construction failure remains a gap without hiding the naming contradiction.
    assert!(report.has_violations(), "{}", report.to_text());
    assert!(!report.is_complete());
}

#[rstest]
fn selected_metadata_keeps_old_source_and_literal_field_paths(
    #[values(false, true)] native: bool,
    #[values(false, true)] malformed_metadata: bool,
) {
    // GIVEN: selected v1 inherits a v0 record; the literal column name contains path punctuation.
    let mut field = changed("long", "integer");
    field["name"] = json!("a.b/key");
    let input = raw(json!([field]), &["typeWidening"], json!({}));
    let mut lines: Vec<Value> = String::from_utf8(input.bytes)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    if malformed_metadata {
        lines[1]["metaData"]["id"] = Value::Null;
    }
    let bytes = lines
        .iter()
        .map(|line| format!("{line}\n"))
        .collect::<String>();
    // WHEN: native Arrow and original bytes feed the actual selected-state visitor.
    let report = if native {
        let mut schema: Schema = delta_kernel::actions::get_all_actions_schema()
            .as_ref()
            .try_into_arrow()
            .unwrap();
        if malformed_metadata {
            let fields = schema
                .fields()
                .iter()
                .map(|field| {
                    if field.name() != "metaData" {
                        return field.clone();
                    }
                    let delta_kernel::arrow::datatypes::DataType::Struct(children) =
                        field.data_type()
                    else {
                        panic!("metadata struct")
                    };
                    let children = children
                        .iter()
                        .map(|child| {
                            if child.name() == "id" {
                                Arc::new(child.as_ref().clone().with_nullable(true))
                            } else {
                                child.clone()
                            }
                        })
                        .collect::<Vec<_>>();
                    Arc::new(field.as_ref().clone().with_data_type(
                        delta_kernel::arrow::datatypes::DataType::Struct(children.into()),
                    ))
                })
                .collect::<Vec<_>>();
            schema = Schema::new(fields);
        }
        let batches = ReaderBuilder::new(Arc::new(schema))
            .build(Cursor::new(&bytes))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        lint::inspect_arrow(&batches, 0, &Config::default())
    } else {
        lint::inspect_commits(
            &[
                RawCommit::new(0, bytes.as_bytes()),
                RawCommit::new(1, r#"{"commitInfo":{"operation":"WRITE"}}"#),
            ],
            1,
            &Config::default(),
        )
        .unwrap()
    };
    // THEN: constructor failure does not erase record operands or fabricate selected-version
    // origins.
    let finding = report
        .findings()
        .iter()
        .find(|finding| {
            finding.rule == "metadata.schema.typeChanges"
                && finding.kind == lint::DiagnosticKind::Violation
        })
        .unwrap_or_else(|| panic!("{}", report.to_text()));
    assert_eq!(finding.primary.as_ref().unwrap().source.version, 0);
    if !native {
        let location = finding.primary.as_ref().unwrap();
        assert!(
            location
                .path
                .contains(&lint::PathSegment::Key("delta.typeChanges".into()))
        );
        let source = report
            .sources()
            .iter()
            .find(|source| source.id == location.source)
            .unwrap();
        assert_eq!(source.bytes, bytes.as_bytes()[source.id.byte_offset..]);
    }
}
#[rstest]
#[case::v3_inactive("false", false, true)]
#[case::v3_active("true", true, true)]
#[case::v3_unknown("maybe", false, false)]
fn v3_widening_uses_activation_without_strengthening_old_record_targets(
    #[case] flag: &str,
    #[case] bad: bool,
    #[case] complete: bool,
) {
    // GIVEN: an older widening record need not end at the current schema type.
    let mut field = changed("integer", "double");
    field["type"] = json!("long");
    let input = raw(
        json!([field]),
        &["typeWidening", "icebergCompatV3"],
        json!({"delta.enableIcebergCompatV3":flag}),
    );
    // WHEN: the point rule checks the recorded endpoint pair under V3 applicability.
    let report = lint::inspect_commits(&[input], 0, &Config::default()).unwrap();
    let iceberg = RuleObservations::new(report.clone(), &["metadata.iceberg.widening"]);
    let delta = RuleObservations::new(report, &["metadata.schema.typeChanges"]);
    // THEN: supported historical endpoint pairs are not forced to equal the current field type.
    assert_eq!(iceberg.has_violations(), bad, "{}", iceberg.to_text());
    assert_eq!(iceberg.is_complete(), complete, "{}", iceberg.to_text());
    assert!(!delta.has_violations());
    assert!(delta.is_complete());
}
#[test]
fn alternative_schemas_never_share_id_uniqueness_populations() {
    // GIVEN: two alternative metadata sources each contain one internally unique ID.
    let field = json!({"name":"x","type":"long","nullable":true,"metadata":{
        "delta.columnMapping.id":1,"delta.columnMapping.physicalName":"col-1"}});
    let input = raw(
        json!([field]),
        &["columnMapping", "icebergCompatV2"],
        json!({
        "delta.enableIcebergCompatV2":"true","delta.columnMapping.mode":"id",
        "delta.columnMapping.maxColumnId":"1"}),
    );
    // WHEN: conflicting original source cohorts reach a selected metadata frame.
    let report = RuleObservations::new(
        lint::inspect_commits(&[input.clone(), input], 0, &Config::default()).unwrap(),
        &["metadata.iceberg.ids"],
    );
    // THEN: governing ambiguity remains a gap rather than a cross-document duplicate-ID violation.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(!report.is_complete(), "{}", report.to_text());
}

#[rstest]
#[case::array("array", "keyType", "elementType")]
#[case::map("map", "elementType", "valueType")]
fn source_record_inventory_ignores_phantom_collection_edges(
    #[case] kind: &str,
    #[case] phantom: &str,
    #[case] genuine: &str,
    #[values(false, true)] native: bool,
    #[values(false, true)] real_bad: bool,
) {
    // GIVEN: an unknown real child and an unrelated struct-shaped extension containing a bad
    // record.
    let mut dtype = json!({"type":kind,"containsNull":true,"valueContainsNull":true,
        "keyType":"string","valueType":"future_type","elementType":"future_type"});
    dtype[genuine] = json!("future_type");
    dtype[phantom] = json!({"type":"struct","fields":[changed("long","integer")]});
    let mut actual = changed("integer", "long");
    if real_bad {
        actual = changed("long", "integer");
    }
    let input = raw(
        json!([{"name":"collection","type":dtype,"nullable":true,"metadata":{}},actual]),
        &["typeWidening"],
        json!({}),
    );
    // WHEN: the same corrected shared schema inventory serves byte and native frontends.
    let report = if native {
        let schema: Schema = delta_kernel::actions::get_all_actions_schema()
            .as_ref()
            .try_into_arrow()
            .unwrap();
        let batches = ReaderBuilder::new(Arc::new(schema))
            .build(Cursor::new(&input.bytes))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        lint::inspect_arrow(&batches, 0, &Config::default())
    } else {
        lint::inspect_commits(&[input], 0, &Config::default()).unwrap()
    };
    let observed = RuleObservations::new(report, &["metadata.schema.typeChanges"]);
    // THEN: only a genuine independently qualified field can produce the endpoint contradiction.
    assert_eq!(
        observed.has_violations(),
        real_bad,
        "{}",
        observed.to_text()
    );
    assert!(!observed.is_complete());
}

#[rstest]
#[case::unknown_child("element", false)]
#[case::proven_bad_relationship("key", true)]
fn path_binding_uses_only_qualified_governing_relationships(#[case] path: &str, #[case] bad: bool) {
    // GIVEN: the array relationship is known but its primitive child has future semantics.
    let mut field = changed("integer", "long");
    field["type"] = json!({"type":"array","elementType":"future_type","containsNull":true});
    field["metadata"]["delta.typeChanges"][0]["fieldPath"] = json!(path);
    let input = raw(json!([field]), &["typeWidening"], json!({}));
    // WHEN: a table-supplied path is bound against the qualified portion of that schema.
    let report = RuleObservations::new(
        lint::inspect_commits(&[input], 0, &Config::default()).unwrap(),
        &["metadata.schema.typeChangePath"],
    );
    // THEN: a proven wrong edge violates; the unknown endpoint never certifies a valid path.
    assert_eq!(report.has_violations(), bad, "{}", report.to_text());
    assert!(!report.is_complete(), "{}", report.to_text());
    assert!(
        report
            .findings()
            .iter()
            .any(|finding| finding.rule == "metadata.schema.typeChangePath"
                && finding.kind == lint::DiagnosticKind::Blocked)
    );
}
#[rstest]
fn unknown_parent_does_not_admit_struct_shaped_extensions(#[values(false, true)] native: bool) {
    // GIVEN: an unknown parent discriminator cannot establish its extra fields as schema children.
    let dtype = json!({"type":"future_type","fields":[changed("long","integer")],
        "elementType":{"type":"struct","fields":[changed("long","integer")]}});
    let input = raw(
        json!([{"name":"unknown","type":dtype,"nullable":true,"metadata":{}},
        changed("integer","long")]),
        &["typeWidening"],
        json!({}),
    );
    // WHEN: raw and Arrow inputs share field preparation.
    let report = if native {
        let schema: Schema = delta_kernel::actions::get_all_actions_schema()
            .as_ref()
            .try_into_arrow()
            .unwrap();
        let batches = ReaderBuilder::new(Arc::new(schema))
            .build(Cursor::new(&input.bytes))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        lint::inspect_arrow(&batches, 0, &Config::default())
    } else {
        lint::inspect_commits(&[input], 0, &Config::default()).unwrap()
    };
    // THEN: genuine sibling facts run while no phantom endpoint relation produces a violation.
    let observed = RuleObservations::new(report, &["metadata.schema.typeChanges"]);
    assert!(!observed.has_violations(), "{}", observed.to_text());
    assert!(!observed.is_complete());
}

fn observe_point(input: &RawCommit, native: bool, rule: &str) -> RuleObservations {
    let report = if native {
        let schema: Schema = delta_kernel::actions::get_all_actions_schema()
            .as_ref()
            .try_into_arrow()
            .unwrap();
        let batches = ReaderBuilder::new(Arc::new(schema))
            .build(Cursor::new(&input.bytes))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        lint::inspect_arrow(&batches, 0, &Config::default())
    } else {
        lint::inspect_commits(std::slice::from_ref(input), 0, &Config::default()).unwrap()
    };
    RuleObservations::new(report, &[rule])
}

#[rstest]
#[case::missing(Value::Null, false)]
#[case::wrong_kind(json!(7), false)]
#[case::known(json!("pb"), true)]
fn collection_owner_is_nearest_named_field_even_with_unknown_prefix(
    #[case] prefix: Value,
    #[case] known: bool,
    #[values(false, true)] native: bool,
) {
    // GIVEN: an array's own named owner differs from its named struct ancestor.
    let mut child = json!({"name":"b","nullable":true,"type":{
        "type":"array","elementType":"long","containsNull":true},
        "metadata":{"delta.columnMapping.id":2}});
    if !prefix.is_null() {
        child["metadata"]["delta.columnMapping.physicalName"] = prefix;
    }
    if known {
        child["metadata"]["delta.columnMapping.nested.ids"] = json!({"pb.element":3});
    }
    let input = raw(
        json!([{"name":"a","nullable":true,"type":{
        "type":"struct","fields":[child]},"metadata":{
        "delta.columnMapping.id":1,"delta.columnMapping.physicalName":"pa"}}]),
        &["columnMapping", "icebergCompatV2"],
        json!({"delta.enableIcebergCompatV2":"true",
        "delta.columnMapping.mode":"id","delta.columnMapping.maxColumnId":"10"}),
    );
    // WHEN: collection requirements are bound through the canonical field inventory.
    let report = observe_point(&input, native, "metadata.iceberg.ids");
    // THEN: an unknown nearest prefix blocks without inventing pa.b.element on the ancestor.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert_eq!(report.is_complete(), known, "{}", report.to_text());
}

#[rstest]
fn unknown_owner_prefix_keeps_independent_sibling_requirement(#[values(false, true)] native: bool) {
    // GIVEN: one unknown array prefix and another independently missing collection identifier.
    let input = raw(
        json!([
            {"name":"a","nullable":true,"type":{"type":"struct","fields":[
                {"name":"b","nullable":true,"type":{
                    "type":"array","elementType":"long","containsNull":true},
                    "metadata":{"delta.columnMapping.id":2}}]},
                "metadata":{"delta.columnMapping.id":1,"delta.columnMapping.physicalName":"pa"}},
            {"name":"c","nullable":true,"type":{
                "type":"array","elementType":"long","containsNull":true},
                "metadata":{"delta.columnMapping.id":4,"delta.columnMapping.physicalName":"pc"}}
        ]),
        &["columnMapping", "icebergCompatV2"],
        json!({
        "delta.enableIcebergCompatV2":"true","delta.columnMapping.mode":"id",
        "delta.columnMapping.maxColumnId":"10"}),
    );
    // WHEN: independently qualified sibling obligations run in the same point check.
    let report = observe_point(&input, native, "metadata.iceberg.ids");
    // THEN: pc.element violates, while an unrelated unknown owner leaves its localized gap.
    assert!(report.has_violations(), "{}", report.to_text());
    assert!(!report.is_complete());
    assert!(
        !report
            .findings()
            .iter()
            .any(|finding| finding.rule == "metadata.iceberg.ids"
                && finding.kind == lint::DiagnosticKind::Violation
                && finding.expected.contains("pa.b.element"))
    );
    assert!(
        report
            .findings()
            .iter()
            .any(|finding| finding.rule == "metadata.iceberg.ids"
                && finding.kind == lint::DiagnosticKind::Violation
                && finding.expected.contains("pc.element"))
    );
}

#[rstest]
#[case::null_fields(json!({"type":"struct","fields":null}))]
#[case::unknown_parent(json!({"type":"future_type"}))]
#[case::readable_member(json!({"type":"struct","fields":[{"name":"x",
    "type":"future_type","nullable":true,"metadata":{"delta.invariants":"known"}}]}))]
fn native_feature_population_gaps_keep_independent_contradictions(
    #[case] schema: Value,
    #[values(false, true)] native: bool,
) {
    // GIVEN: native activation and a disallowed feature are known, but schema coverage is partial.
    let input = raw(
        json!([]),
        &[
            "columnMapping",
            "icebergNativeV4-preview",
            "invariants",
            "icebergCompatV2",
        ],
        json!({"delta.enableIcebergNativeV4":"true",
        "delta.columnMapping.mode":"id"}),
    );
    let mut lines: Vec<Value> = String::from_utf8(input.bytes)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    lines[1]["metaData"]["schemaString"] = json!(schema.to_string());
    let input = RawCommit::new(
        0,
        lines
            .iter()
            .map(|line| format!("{line}\n"))
            .collect::<String>(),
    );
    // WHEN: the native feature rule inspects declarations and active annotation uses.
    let report = observe_point(&input, native, "metadata.iceberg.nativeFeatures");
    // THEN: a positive feature contradiction survives, without certifying the unknown population.
    assert!(report.has_violations(), "{}", report.to_text());
    assert!(!report.is_complete(), "{}", report.to_text());
}

#[rstest]
fn closed_native_annotation_population_can_prove_inactive_legacy_support(
    #[values(false, true)] native: bool,
) {
    // GIVEN: native V4 permits supported invariants when no field uses them.
    let input = raw(
        json!([{"name":"x","type":"long","nullable":true,"metadata":{}}]),
        &["columnMapping", "icebergNativeV4-preview", "invariants"],
        json!({
        "delta.enableIcebergNativeV4":"true","delta.columnMapping.mode":"id"}),
    );
    // WHEN: the original schema population is closed and constructible.
    let report = observe_point(&input, native, "metadata.iceberg.nativeFeatures");
    // THEN: supported-but-inactive legacy use remains complete and legal.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(report.is_complete(), "{}", report.to_text());
}

#[rstest]
#[case::native_name("metadata.iceberg.nativeSchema", 7_i64, "col-8", false)]
#[case::named_range("metadata.iceberg.ids", i64::MAX, "matching", false)]
#[case::nested_range("metadata.iceberg.ids", 7_i64, "col-7", true)]
fn intrinsic_identity_checks_do_not_need_logical_name(
    #[case] rule: &str,
    #[case] id: i64,
    #[case] physical: &str,
    #[case] nested: bool,
    #[values(Value::Null,json!(false))] name: Value,
    #[values(false, true)] native: bool,
) {
    // GIVEN: name is absent or malformed, while the original identity scalar fault is known.
    let physical = if physical == "matching" {
        format!("col-{id}")
    } else {
        physical.to_owned()
    };
    let mut field = json!({"type":"long","nullable":true,"metadata":{
        "delta.columnMapping.id":id,"delta.columnMapping.physicalName":physical}});
    if !name.is_null() {
        field["name"] = name;
    }
    if nested {
        field["metadata"]["delta.columnMapping.nested.ids"] = json!({"col-7.element":i64::MAX});
    }
    let input = raw(
        json!([field]),
        &[
            "columnMapping",
            "icebergNativeV4-preview",
            "icebergCompatV2",
        ],
        json!({"delta.enableIcebergNativeV4":"true","delta.enableIcebergCompatV2":"true",
        "delta.columnMapping.mode":"id","delta.columnMapping.maxColumnId":i64::MAX.to_string()}),
    );
    // WHEN: intrinsic scalar relationships run beside unresolved logical path construction.
    let report = observe_point(&input, native, rule);
    // THEN: only the dependent path/schema obligations block; the original scalar fault violates.
    assert!(report.has_violations(), "{}", report.to_text());
    assert!(!report.is_complete());
    if rule == "metadata.iceberg.nativeSchema" {
        assert!(report.findings().iter().any(|finding| finding.rule == rule
            && finding.kind == lint::DiagnosticKind::Violation
            && finding.primary.as_ref().unwrap().path.last()
                == Some(&lint::PathSegment::Key(
                    "delta.columnMapping.physicalName".into()
                ))));
    }
}

#[rstest]
fn unknown_logical_name_does_not_invent_native_identity_fault(#[values(false, true)] native: bool) {
    // GIVEN: the logical name is absent, but the independent ID/name relationship is legal.
    let input = raw(
        json!([{"type":"long","nullable":true,"metadata":{
        "delta.columnMapping.id":7,"delta.columnMapping.physicalName":"col-7"}}]),
        &["columnMapping", "icebergNativeV4-preview"],
        json!({
        "delta.enableIcebergNativeV4":"true","delta.columnMapping.mode":"id"}),
    );
    // WHEN: intrinsic values are checked independently of canonical field construction.
    let report = observe_point(&input, native, "metadata.iceberg.nativeSchema");
    // THEN: the unknown schema remains a gap with no invented scalar contradiction.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(!report.is_complete());
}
