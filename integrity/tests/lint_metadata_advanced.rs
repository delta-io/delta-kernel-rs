pub mod common;

use common::RuleObservations;
use delta_integrity::lint::{self, Config, DiagnosticKind, RawCommit};
use rstest::rstest;
use serde_json::{Value, json};

fn metadata(fields: Value, configuration: Value) -> Value {
    json!({
        "id":"12345678-1234-1234-1234-123456789abc",
        "format":{"provider":"parquet","options":{}},
        "schemaString":json!({"type":"struct","fields":fields}).to_string(),
        "configuration":configuration,"partitionColumns":[]
    })
}

fn field(name: &str, dtype: Value, id: i64) -> Value {
    json!({"name":name,"type":dtype,"nullable":true,"metadata":{
        "delta.columnMapping.id":id,"delta.columnMapping.physicalName":format!("col-{id}")
    }})
}

fn protocol(features: &[&str]) -> Value {
    json!({"minReaderVersion":2,"minWriterVersion":7,"writerFeatures":features})
}

fn commit(version: u64, actions: Vec<Value>) -> RawCommit {
    RawCommit::new(
        version,
        actions.iter().map(|a| format!("{a}\n")).collect::<String>(),
    )
}

fn inspect(commits: &[RawCommit], version: u64, rule: &str) -> RuleObservations {
    RuleObservations::new(
        lint::inspect_commits(commits, version, &Config::default()).unwrap(),
        &[rule],
    )
}

#[rstest]
#[case::primitive(json!("long"), "true", false, true)]
#[case::array(json!({"type":"array","elementType":"long","containsNull":true}),
    "true", true, true)]
#[case::nested_array(json!({"type":"struct","fields":[{
    "name":"nested","type":{"type":"array","elementType":"long","containsNull":true},
    "nullable":true,"metadata":{}
}]}), "true", true, true)]
#[case::inactive_array(json!({"type":"array","elementType":"long","containsNull":true}),
    "false", false, true)]
#[case::unknown_activation(json!("long"), "perhaps", false, false)]
fn iceberg_v1_checks_recursive_types_only_when_active(
    #[case] dtype: Value,
    #[case] active: &str,
    #[case] violation: bool,
    #[case] complete: bool,
) {
    // GIVEN: a mapped table declaring compatibility with independently qualified activation.
    let m = metadata(
        json!([field("x", dtype, 1)]),
        json!({
            "delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":"1",
            "delta.enableIcebergCompatV1":active
        }),
    );
    let raw = commit(
        0,
        vec![
            json!({"protocol":protocol(&["columnMapping","icebergCompatV1"])}),
            json!({"metaData":m}),
        ],
    );
    // WHEN: the public pipeline inspects the metadata group.
    let report = inspect(&[raw], 0, "metadata.iceberg.schema");
    // THEN: recursive forbidden types violate only the active compatibility contract.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(report.is_complete(), complete, "{}", report.to_text());
    assert!(
        report
            .findings()
            .iter()
            .all(|d| d.kind != DiagnosticKind::Advice)
    );
}

#[rstest]
#[case::nested_void(json!({"type":"array","elementType":"void","containsNull":true}),
    "metadata.iceberg.schema", true, true)]
#[case::map_values(json!({"type":"map","keyType":"string","valueType":"long",
    "valueContainsNull":true}), "metadata.iceberg.schema", false, true)]
#[case::missing_element(json!({"type":"array","containsNull":true}),
    "metadata.iceberg.schema", false, false)]
fn iceberg_v2_enforces_recursive_allowlist(
    #[case] dtype: Value,
    #[case] rule: &str,
    #[case] violation: bool,
    #[case] complete: bool,
) {
    // GIVEN: active V2 compatibility and a nested schema type.
    let m = metadata(
        json!([field("x", dtype, 1)]),
        json!({
            "delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":"1",
            "delta.enableIcebergCompatV2":"true"
        }),
    );
    let raw = commit(
        0,
        vec![
            json!({"protocol":protocol(&["columnMapping","icebergCompatV2"])}),
            json!({"metaData":m}),
        ],
    );
    // WHEN: all selected checks run before the relevant observations are extracted.
    let report = inspect(&[raw], 0, rule);
    // THEN: only known forbidden types violate, and absent children cannot close traversal.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(report.is_complete(), complete, "{}", report.to_text());
}

#[rstest]
#[case::valid(json!({"col-1.element":2,"col-1.element.key":3,"col-1.element.value":4}), "4",
    false, true)]
#[case::missing(json!({"col-1.element":2,"col-1.element.key":3}), "4", true, true)]
#[case::named_collision(json!({"col-1.element":1,"col-1.element.key":3,
    "col-1.element.value":4}), "4", true, true)]
#[case::nested_collision(json!({"col-1.element":2,"col-1.element.key":2,
    "col-1.element.value":4}), "4", true, true)]
#[case::overflow(json!({"col-1.element":2147483648_i64,"col-1.element.key":3,
    "col-1.element.value":4}), "2147483648", true, true)]
#[case::watermark(json!({"col-1.element":2,"col-1.element.key":3,
    "col-1.element.value":4}), "3", true, true)]
#[case::retained_unused(json!({"col-1.element":2,"col-1.element.key":3,
    "col-1.element.value":4,"col-1.element.element":9}), "9", false, true)]
fn iceberg_nested_ids_use_physical_nearest_field_paths(
    #[case] ids: Value,
    #[case] maximum: &str,
    #[case] violation: bool,
    #[case] complete: bool,
) {
    // GIVEN: collection nesting within one named column and its retained metadata ID map.
    let mut x = field(
        "logical",
        json!({"type":"array","containsNull":true,"elementType":{
            "type":"map","keyType":"string","valueType":"long","valueContainsNull":true
        }}),
        1,
    );
    x["metadata"]["delta.columnMapping.nested.ids"] = ids;
    let m = metadata(
        json!([x]),
        json!({"delta.enableIcebergCompatV2":"true",
        "delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":maximum}),
    );
    let raw = commit(
        0,
        vec![
            json!({"protocol":protocol(&["columnMapping","icebergCompatV2"])}),
            json!({"metaData":m}),
        ],
    );
    // WHEN: the metadata-only nested identity contract is inspected.
    let report = inspect(&[raw], 0, "metadata.iceberg.ids");
    // THEN: required paths, global uniqueness/range and allocation watermark are checked.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(report.is_complete(), complete, "{}", report.to_text());
}

#[rstest]
#[case::integral("integer", "long", false)]
#[case::float("float", "double", false)]
#[case::decimal_precision("decimal(10,2)", "decimal(12,2)", false)]
#[case::int_double("integer", "double", true)]
#[case::date_ntz("date", "timestamp_ntz", true)]
#[case::decimal_scale("decimal(10,2)", "decimal(12,3)", true)]
#[case::int_decimal("integer", "decimal(12,2)", true)]
fn iceberg_support_restricts_historical_widening_even_while_inactive(
    #[case] from: &str,
    #[case] to: &str,
    #[case] violation: bool,
) {
    // GIVEN: compatibility support without activation and an existing type-change record.
    let mut x = field("x", json!(to), 1);
    x["metadata"]["delta.typeChanges"] = json!([{"fromType":from,"toType":to}]);
    let m = metadata(json!([x]), json!({"delta.enableIcebergCompatV2":"false"}));
    let p = json!({"minReaderVersion":3,"minWriterVersion":7,
        "readerFeatures":["columnMapping","typeWidening"],
        "writerFeatures":["columnMapping","icebergCompatV2","typeWidening"]});
    let raw = commit(0, vec![json!({"protocol":p}), json!({"metaData":m})]);
    // WHEN: historical recorded changes are compared with the Iceberg subset.
    let report = inspect(&[raw], 0, "metadata.iceberg.widening");
    // THEN: activation is irrelevant to the support-level restriction.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert!(report.is_complete(), "{}", report.to_text());
}

#[rstest]
#[case::integer("byte", "long", "", false)]
#[case::int_to_decimal("integer", "decimal(12,2)", "", false)]
#[case::int_to_narrow_decimal("integer", "decimal(10,2)", "", true)]
#[case::decimal("decimal(10,2)", "decimal(12,3)", "", false)]
#[case::narrow_decimal("decimal(10,2)", "decimal(10,3)", "", true)]
#[case::timestamp_not_protocol_widening("timestamp", "timestamp_ntz", "", true)]
#[case::array_element("integer", "long", "element", false)]
#[case::wrong_collection_path("integer", "long", "value", true)]
fn type_change_records_follow_protocol_matrix_and_nearest_collection_path(
    #[case] from: &str,
    #[case] to: &str,
    #[case] path: &str,
    #[case] violation: bool,
) {
    // GIVEN: a nearest-field change record, optionally naming a collection child.
    let dtype = if path.is_empty() {
        json!(to)
    } else {
        json!({"type":"array","elementType":to,"containsNull":true})
    };
    let mut x = field("x", dtype, 1);
    let mut change = json!({"fromType":from,"toType":to});
    if !path.is_empty() {
        change["fieldPath"] = json!(path);
    }
    x["metadata"]["delta.typeChanges"] = json!([change]);
    let m = metadata(json!([x]), json!({}));
    let p = json!({"minReaderVersion":3,"minWriterVersion":7,
        "readerFeatures":["typeWidening"],"writerFeatures":["typeWidening"]});
    let raw = commit(0, vec![json!({"protocol":p}), json!({"metaData":m})]);
    // WHEN: recorded source/target and path semantics are inspected.
    let report = RuleObservations::new(
        lint::inspect_commits(&[raw], 0, &Config::default()).unwrap(),
        &[
            "metadata.schema.typeChanges",
            "metadata.schema.typeChangePath",
        ],
    );
    // THEN: protocol widening differs from permissive physical checkpoint casts.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert!(report.is_complete(), "{}", report.to_text());
}

#[rstest]
#[case::same_names("REPLACE TABLE", "p", false, true)]
#[case::different_names("REPLACE TABLE", "q", true, true)]
#[case::create_or_replace("CREATE OR REPLACE TABLE", "q", true, true)]
#[case::ordinary_write("WRITE", "q", false, true)]
#[case::missing_operation("", "q", false, false)]
fn iceberg_partition_names_are_preserved_for_qualified_replacements(
    #[case] operation: &str,
    #[case] after_name: &str,
    #[case] violation: bool,
    #[case] complete: bool,
) {
    // GIVEN: active V2 on an existing partitioned table and its own replacement intent.
    let config = json!({"delta.enableIcebergCompatV2":"true"});
    let mut before = metadata(json!([field("p", json!("long"), 1)]), config.clone());
    before["partitionColumns"] = json!(["p"]);
    let mut after = metadata(json!([field(after_name, json!("long"), 1)]), config);
    after["partitionColumns"] = json!([after_name]);
    let mut actions = vec![json!({"metaData":after})];
    if !operation.is_empty() {
        actions.push(json!({"commitInfo":{"operation":operation}}));
    }
    let commits = [
        commit(
            0,
            vec![
                json!({"protocol":protocol(&["icebergCompatV2","columnMapping"])}),
                json!({"metaData":before}),
            ],
        ),
        commit(1, actions),
    ];
    // WHEN: only the original selected operation qualifies the partition transition.
    let report = inspect(&commits, 1, "metadata.iceberg.partitions");
    // THEN: a replacement changes no partition names; unknown intent remains incomplete.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(report.is_complete(), complete, "{}", report.to_text());
}

#[rstest]
#[case::fresh_above_mark(11, "col-11", "10", "11", false, true)]
#[case::fresh_below_mark(9, "col-9", "10", "11", true, true)]
#[case::retained(1, "col-1", "10", "11", false, true)]
#[case::retained_changed_path(1, "changed", "10", "11", true, true)]
#[case::reassigned_path(11, "col-1", "10", "11", true, true)]
#[case::lower_mark(1, "col-1", "10", "0", true, true)]
fn column_identity_history_survives_table_uuid_replacement(
    #[case] next_id: i64,
    #[case] physical: &str,
    #[case] old_max: &str,
    #[case] new_max: &str,
    #[case] violation: bool,
    #[case] complete: bool,
) {
    // GIVEN: a replacement changes UUID while named-column allocations retain their history.
    let before = metadata(
        json!([field("old", json!("long"), 1)]),
        json!({
        "delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":old_max}),
    );
    let mut x = field("new", json!("long"), next_id);
    x["metadata"]["delta.columnMapping.physicalName"] = json!(physical);
    let mut after = metadata(
        json!([x]),
        json!({"delta.columnMapping.mode":"name",
        "delta.columnMapping.maxColumnId": new_max}),
    );
    after["id"] = json!("12345678-1234-1234-1234-abcdef123456");
    let commits = [
        commit(
            0,
            vec![
                json!({"protocol":{"minReaderVersion":2,"minWriterVersion":5}}),
                json!({"metaData":before}),
            ],
        ),
        commit(
            1,
            vec![
                json!({"metaData":after}),
                json!({"commitInfo":{"operation":"REPLACE TABLE"}}),
            ],
        ),
    ];
    // WHEN: retained and fresh identities are checked against carried allocations.
    let report = inspect(&commits, 1, "metadata.columnMapping.history");
    // THEN: UUID changes do not reset allocation history or prohibit legitimate reuse.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(report.is_complete(), complete, "{}", report.to_text());
    if violation {
        assert!(
            report.findings().iter().any(|d| !d.related.is_empty()),
            "{}",
            report.to_text()
        );
    }
}

#[rstest]
#[case::restored(1, "col-1", false)]
#[case::reused_physical(3, "col-1", true)]
fn historical_column_restoration_is_not_a_fresh_allocation(
    #[case] next_id: i64,
    #[case] physical: &str,
    #[case] violation: bool,
) {
    // GIVEN: a mapped column is removed, then its historical identity is restored.
    let config = json!({"delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":"2"});
    let before = metadata(json!([field("x", json!("long"), 1)]), config.clone());
    let empty = metadata(json!([]), config.clone());
    let mut restored = field("renamed", json!("long"), next_id);
    restored["metadata"]["delta.columnMapping.physicalName"] = json!(physical);
    let after = metadata(
        json!([restored]),
        json!({"delta.columnMapping.mode":"name",
        "delta.columnMapping.maxColumnId":"3"}),
    );
    let commits = [
        commit(
            0,
            vec![
                json!({"protocol":{"minReaderVersion":2,"minWriterVersion":5}}),
                json!({"metaData":before}),
            ],
        ),
        commit(1, vec![json!({"metaData":empty})]),
        commit(2, vec![json!({"metaData":after})]),
    ];
    // WHEN: all original witnesses are supplied to a selected-version inspection.
    let report = inspect(&commits, 2, "metadata.columnMapping.history");
    // THEN: prior identity reuse is allowed; reassigning its physical path is not.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert!(report.is_complete(), "{}", report.to_text());
}

#[rstest]
#[case::preserved(Some("1"), Some("100"), false, true)]
#[case::missing(None, None, true, true)]
#[case::rewritten_version(Some("2"), Some("100"), true, true)]
#[case::rewritten_timestamp(Some("1"), Some("200"), true, true)]
fn timestamp_markers_keep_the_original_enablement_witness(
    #[case] version: Option<&str>,
    #[case] timestamp: Option<&str>,
    #[case] violation: bool,
    #[case] complete: bool,
) {
    // GIVEN: ICT activates at version one; a later metadata action may rewrite its markers.
    let before = metadata(json!([]), json!({}));
    let enabled = metadata(
        json!([]),
        json!({"delta.enableInCommitTimestamps":"true",
        "delta.inCommitTimestampEnablementVersion":"1",
        "delta.inCommitTimestampEnablementTimestamp":"100"}),
    );
    let mut after = metadata(json!([]), json!({"delta.enableInCommitTimestamps":"true"}));
    if let Some(version) = version {
        after["configuration"]["delta.inCommitTimestampEnablementVersion"] = json!(version);
    }
    if let Some(timestamp) = timestamp {
        after["configuration"]["delta.inCommitTimestampEnablementTimestamp"] = json!(timestamp);
    }
    let commits = [
        commit(
            0,
            vec![
                json!({"protocol":protocol(&["inCommitTimestamp"])}),
                json!({"metaData":before}),
            ],
        ),
        commit(
            1,
            vec![
                json!({"metaData":enabled}),
                json!({"commitInfo":{"inCommitTimestamp":100}}),
            ],
        ),
        commit(
            2,
            vec![
                json!({"metaData":after}),
                json!({"commitInfo":{"inCommitTimestamp":200}}),
            ],
        ),
    ];
    // WHEN: marker correspondence is inspected after the activation commit.
    let report = inspect(&commits, 2, "metadata.timestamp.markers");
    // THEN: later markers identify the original enablement clock rather than the current one.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(report.is_complete(), complete, "{}", report.to_text());
    if violation {
        assert!(report.findings().iter().any(|d| !d.related.is_empty()));
    }
}

#[rstest]
#[case::retained_cdf(true, true, false, true)]
#[case::omitted_historical_cdf(true, false, true, true)]
#[case::proved_unused(false, false, false, true)]
#[case::unknown_history(false, false, false, false)]
fn explicit_feature_upgrade_uses_history_instead_of_current_activation(
    #[case] used: bool,
    #[case] retain: bool,
    #[case] violation: bool,
    #[case] complete: bool,
) {
    // GIVEN: CDF may have been enabled and is currently disabled before explicit-feature upgrade.
    let before = metadata(
        json!([]),
        json!({"delta.enableChangeDataFeed":used.to_string()}),
    );
    let disabled = metadata(json!([]), json!({"delta.enableChangeDataFeed":"false"}));
    let mut commits = if complete || used || retain {
        vec![commit(
            0,
            vec![
                json!({"protocol":{"minReaderVersion":1,"minWriterVersion":4}}),
                json!({"metaData":before}),
            ],
        )]
    } else {
        Vec::new()
    };
    commits.push(commit(
        1,
        vec![
            json!({"protocol":{"minReaderVersion":1,"minWriterVersion":4}}),
            json!({"metaData":disabled}),
        ],
    ));
    commits.push(commit(
        2,
        vec![json!({"protocol":protocol(if retain { &["changeDataFeed"] } else { &[] })})],
    ));
    // WHEN: explicit capability declarations are compared with retained original witnesses.
    let report = inspect(&commits, 2, "metadata.protocol.upgrade");
    // THEN: current false is not historical non-use, while genuine non-use can be proved.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(report.is_complete(), complete, "{}", report.to_text());
}

#[rstest]
#[case::add("ADD COLUMNS", true, true, true)]
#[case::add_singular("ADD COLUMN", true, true, true)]
#[case::create("CREATE TABLE", true, false, true)]
#[case::replace("REPLACE TABLE", true, false, true)]
#[case::alter_existing("CHANGE COLUMN", false, false, true)]
#[case::missing_operation("", true, false, false)]
fn defaults_are_not_added_by_the_same_add_column_command(
    #[case] operation: &str,
    #[case] new_column: bool,
    #[case] violation: bool,
    #[case] complete: bool,
) {
    // GIVEN: CURRENT_DEFAULT is assigned with either a new column or an existing one.
    let before = metadata(
        if new_column {
            json!([])
        } else {
            json!([field("x", json!("long"), 1)])
        },
        json!({}),
    );
    let mut x = field("x", json!("long"), 1);
    x["metadata"]["CURRENT_DEFAULT"] = json!("42");
    let after = metadata(json!([x]), json!({}));
    let mut actions = vec![json!({"metaData":after})];
    if !operation.is_empty() {
        actions.push(json!({"commitInfo":{"operation":operation}}));
    }
    let commits = [
        commit(
            0,
            vec![
                json!({"protocol":protocol(&["allowColumnDefaults"])}),
                json!({"metaData":before}),
            ],
        ),
        commit(1, actions),
    ];
    // WHEN: the public pipeline compares the qualified original operation and column inventory.
    let report = inspect(&commits, 1, "metadata.default.transition");
    // THEN: only an established ADD of this new column forbids the simultaneous default.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(report.is_complete(), complete, "{}", report.to_text());
}

#[rstest]
#[case::null("NULL", false, true)]
#[case::parenthesized_null("((NULL))", false, true)]
#[case::cast_null("CAST(NULL AS VARIANT)", false, true)]
#[case::string("'value'", true, true)]
#[case::number("0", true, true)]
#[case::boolean("FALSE", true, true)]
#[case::unknown_function("unknown_function()", false, false)]
fn variant_default_nullness_is_proved_without_guessing_functions(
    #[case] expression: &str,
    #[case] violation: bool,
    #[case] complete: bool,
) {
    // GIVEN: a Variant column with a literal, null-preserving cast or unevaluated function default.
    let mut x = field("x", json!("variant"), 1);
    x["metadata"]["CURRENT_DEFAULT"] = json!(expression);
    let m = metadata(json!([x]), json!({}));
    let p = json!({"minReaderVersion":3,"minWriterVersion":7,
        "readerFeatures":["variantType"],"writerFeatures":["variantType","allowColumnDefaults"]});
    let raw = commit(0, vec![json!({"protocol":p}), json!({"metaData":m})]);
    // WHEN: nullness of the supported default form is checked.
    let report = inspect(&[raw], 0, "metadata.default.variant");
    // THEN: known nonnull values violate, while unknown SQL remains an explicit proof gap.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(report.is_complete(), complete, "{}", report.to_text());
}

fn identity(start: i64, step: i64, explicit: bool, mark: i64) -> Value {
    let mut x = field("x", json!("long"), 1);
    x["metadata"]["delta.identity.start"] = json!(start);
    x["metadata"]["delta.identity.step"] = json!(step);
    x["metadata"]["delta.identity.allowExplicitInsert"] = json!(explicit);
    x["metadata"]["delta.identity.highWaterMark"] = json!(mark);
    x
}

#[rstest]
#[case::same(1, 1, false, 20, false)]
#[case::start(2, 1, false, 20, true)]
#[case::step(1, 2, false, 20, true)]
#[case::explicit(1, 1, true, 20, true)]
#[case::regressing_mark(1, 1, false, 9, true)]
fn identity_preservation_is_warning_advice_not_an_integrity_violation(
    #[case] start: i64,
    #[case] step: i64,
    #[case] explicit: bool,
    #[case] mark: i64,
    #[case] advice: bool,
) {
    // GIVEN: an ordinary write retains the same identity column across consecutive metadata.
    let before = metadata(json!([identity(1, 1, false, 10)]), json!({}));
    let after = metadata(json!([identity(start, step, explicit, mark)]), json!({}));
    let commits = [
        commit(
            0,
            vec![
                json!({"protocol":protocol(&["identityColumns"])}),
                json!({"metaData":before}),
            ],
        ),
        commit(
            1,
            vec![
                json!({"metaData":after}),
                json!({"commitInfo":{"operation":"WRITE"}}),
            ],
        ),
    ];
    // WHEN: warnings retain their declared severity without global promotion.
    let report = RuleObservations::new(
        lint::inspect_commits(
            &commits,
            1,
            &Config {
                warnings_as_errors: false,
                ..Config::default()
            },
        )
        .unwrap(),
        &["metadata.identity.history"],
    );
    // THEN: SHOULD guidance emits advice with original current/prior witnesses.
    assert!(!report.has_violations());
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Advice),
        advice,
        "{}",
        report.to_text()
    );
    assert!(report.is_complete(), "{}", report.to_text());
    assert!(
        report
            .findings()
            .iter()
            .all(|d| d.severity == lint::Severity::Warning && !d.related.is_empty())
    );
}

#[rstest]
#[case::same("opaque-old", false)]
#[case::changed("opaque-new", true)]
#[case::json_is_opaque("{\"a\":1}", true)]
fn domain_tombstone_preimage_advice_keeps_configuration_opaque(
    #[case] tombstone: &str,
    #[case] advice: bool,
) {
    // GIVEN: a known live user domain and a tombstone with an opaque configuration string.
    let domain = |configuration: &str, removed| {
        json!({"domainMetadata":{
        "domain":"com.example.opaque","configuration":configuration,"removed":removed}})
    };
    let commits = [
        commit(
            0,
            vec![
                json!({"protocol":protocol(&["domainMetadata"])}),
                json!({"metaData":metadata(json!([]),json!({}))}),
                domain("opaque-old", false),
            ],
        ),
        commit(1, vec![domain(tombstone, true)]),
    ];
    // WHEN: the SHOULD preimage relation is inspected without parsing user configuration.
    let report = inspect(&commits, 1, "metadata.domain.preimage");
    // THEN: changed opaque text emits advice, preserving the preceding original witness.
    assert!(!report.has_violations());
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Advice),
        advice,
        "{}",
        report.to_text()
    );
    assert!(report.is_complete(), "{}", report.to_text());
    assert!(report.findings().iter().all(|d| !d.related.is_empty()));
}

#[rstest]
#[case::clean(false, false, false, false)]
#[case::annotation(true, false, true, false)]
#[case::property_still_set(false, true, true, false)]
#[case::retained(true, true, false, true)]
fn widening_feature_drop_checks_metadata_cleanup_without_certifying_file_rewrites(
    #[case] annotation: bool,
    #[case] property_set: bool,
    #[case] violation: bool,
    #[case] retained: bool,
) {
    // GIVEN: removal has independently visible metadata prerequisites.
    let before = metadata(json!([field("x", json!("long"), 1)]), json!({}));
    let mut x = field("x", json!("long"), 1);
    if annotation {
        x["metadata"]["delta.typeChanges"] = json!([{"fromType":"integer","toType":"long"}]);
    }
    let mut after = metadata(json!([x]), json!({}));
    if property_set {
        after["configuration"]["delta.enableTypeWidening"] = json!("false");
    }
    let p = |retain: bool| {
        json!({"minReaderVersion":3,"minWriterVersion":7,
        "readerFeatures":if retain {vec!["typeWidening"]} else {vec![]},
        "writerFeatures":if retain {vec!["typeWidening"]} else {vec![]}})
    };
    let commits = [
        commit(
            0,
            vec![json!({"protocol":p(true)}), json!({"metaData":before})],
        ),
        commit(
            1,
            vec![json!({"protocol":p(retained)}), json!({"metaData":after})],
        ),
    ];
    // WHEN: actual capability removal triggers its source-backed metadata prerequisites.
    let report = inspect(&commits, 1, "metadata.protocol.drop");
    // THEN: cleanup contradictions remain visible beside unproved rewrite/protected-history facts.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(report.is_complete(), retained, "{}", report.to_text());
}

#[test]
fn equivalent_protocol_normalization_can_lower_numeric_versions() {
    // GIVEN: explicit legacy writer capabilities normalize to their equivalent numeric regime.
    let commits = [
        commit(
            0,
            vec![
                json!({"protocol":protocol(&["appendOnly","invariants"])}),
                json!({"metaData":metadata(json!([]),json!({}))}),
            ],
        ),
        commit(
            1,
            vec![json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}})],
        ),
    ];
    // WHEN: a lower writer number is compared by capabilities instead of numeric ordering.
    let report = inspect(&commits, 1, "metadata.protocol.drop");
    // THEN: equivalent normalization has no missing cleanup obligation.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(report.is_complete(), "{}", report.to_text());
}

#[rstest]
#[case::metadata_widening("CHANGE COLUMN", "integer", "long", true, false, true)]
#[case::disabled_widening("CHANGE COLUMN", "integer", "long", false, true, true)]
#[case::narrowing("CHANGE COLUMN", "long", "integer", true, true, true)]
#[case::rewrite("WRITE", "long", "integer", false, false, true)]
#[case::unknown_intent("", "integer", "long", true, false, false)]
fn schema_type_evolution_uses_the_original_operation_not_just_schema_difference(
    #[case] operation: &str,
    #[case] from: &str,
    #[case] to: &str,
    #[case] enabled: bool,
    #[case] violation: bool,
    #[case] complete: bool,
) {
    // GIVEN: the same column changes primitive type under a declared metadata edit or a write.
    let before = metadata(
        json!([field("x", json!(from), 1)]),
        json!({"delta.enableTypeWidening":"true"}),
    );
    let mut x = field("x", json!(to), 1);
    if operation == "CHANGE COLUMN" {
        x["metadata"]["delta.typeChanges"] = json!([{"fromType":from,"toType":to}]);
    }
    let after = metadata(
        json!([x]),
        json!({"delta.enableTypeWidening":enabled.to_string()}),
    );
    let p = json!({"minReaderVersion":3,"minWriterVersion":7,
        "readerFeatures":["typeWidening"],"writerFeatures":["typeWidening"]});
    let mut actions = vec![json!({"metaData":after})];
    if !operation.is_empty() {
        actions.push(json!({"commitInfo":{"operation":operation}}));
    }
    let commits = [
        commit(0, vec![json!({"protocol":p}), json!({"metaData":before})]),
        commit(1, actions),
    ];
    // WHEN: the new semantic rule distinguishes metadata-only widening from a possible rewrite.
    let report = inspect(&commits, 1, "metadata.schema.evolution");
    // THEN: unsupported metadata changes violate; writes are not subjected to a blanket type ban.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(report.is_complete(), complete, "{}", report.to_text());
}

#[rstest]
#[case::ordinary_tighten("CHANGE COLUMN", true, false, false, false)]
#[case::replace_tighten("REPLACE COLUMNS", true, false, true, true)]
#[case::loosen("REPLACE COLUMNS", false, true, false, true)]
fn ordinary_nullability_tightening_is_not_a_universal_integrity_ban(
    #[case] operation: &str,
    #[case] old: bool,
    #[case] new: bool,
    #[case] violation: bool,
    #[case] complete: bool,
) {
    // GIVEN: an ordinary field's nullability changes under a qualified command.
    let mut x = field("x", json!("long"), 1);
    x["nullable"] = json!(old);
    let before = metadata(json!([x]), json!({}));
    let mut x = field("x", json!("long"), 1);
    x["nullable"] = json!(new);
    let after = metadata(json!([x]), json!({}));
    let commits = [
        commit(
            0,
            vec![
                json!({"protocol":protocol(&[])}),
                json!({"metaData":before}),
            ],
        ),
        commit(
            1,
            vec![
                json!({"metaData":after}),
                json!({"commitInfo":{"operation":operation}}),
            ],
        ),
    ];
    // WHEN: metadata contracts are checked without inspecting existing rows.
    let report = inspect(&commits, 1, "metadata.schema.evolution");
    // THEN: ordinary tightening needs row proof, while REPLACE COLUMNS has its stricter contract.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(report.is_complete(), complete, "{}", report.to_text());
}

#[rstest]
#[case::clean_ict("inCommitTimestamp",json!({}),json!({}),false,true)]
#[case::ict_markers_remain("inCommitTimestamp",json!({}),
    json!({"delta.inCommitTimestampEnablementVersion":"1"}),true,true)]
#[case::constraints_clean("checkConstraints",
    json!({"delta.constraints.x":"TRUE"}),json!({}),false,true)]
#[case::constraints_remain("checkConstraints",json!({}),
    json!({"delta.constraints.x":"TRUE"}),true,true)]
#[case::row_properties_removed("rowTracking",json!({"delta.enableRowTracking":"false",
    "delta.rowTrackingSuspended":"true"}),json!({}),false,false)]
fn feature_specific_metadata_drop_checks_use_the_correct_side_of_the_transition(
    #[case] feature: &str,
    #[case] old_config: Value,
    #[case] new_config: Value,
    #[case] violation: bool,
    #[case] complete: bool,
) {
    // GIVEN: selected downgrade metadata differs from the prepared pre-downgrade snapshot.
    let before = metadata(json!([]), old_config);
    let after = metadata(json!([]), new_config);
    let p = |features: Vec<&str>| {
        json!({
            "minReaderVersion":1,
            "minWriterVersion":7,
            "writerFeatures":features
        })
    };
    let commits = [
        commit(
            0,
            vec![
                json!({"protocol":p(vec![feature])}),
                json!({"metaData":before}),
            ],
        ),
        commit(
            1,
            vec![json!({"protocol":p(vec![])}), json!({"metaData":after})],
        ),
    ];
    // WHEN: metadata cleanup is checked without pretending to inspect active row/file state.
    let report = inspect(&commits, 1, "metadata.protocol.drop");
    // THEN: metadata-only writer drops close; row tracking retains its specific active-file gap.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(report.is_complete(), complete, "{}", report.to_text());
}

#[rstest]
#[case::null("variant", "NULL", false, true)]
#[case::long_literal("long", "42", false, true)]
#[case::long_expression("long", "1 + 2", true, true)]
#[case::string_literal("string", "'literal'", false, true)]
#[case::string_expression("string", "concat('a','b')", true, true)]
#[case::unknown_type("geometry(4326)", "NULL", false, false)]
fn v3_default_contract_keeps_supported_literals_separate_from_preview_gaps(
    #[case] dtype: &str,
    #[case] default: &str,
    #[case] violation: bool,
    #[case] complete: bool,
) {
    // GIVEN: an active source-pinned V3 schema with a write default.
    let mut x = field("x", json!(dtype), 1);
    x["metadata"]["CURRENT_DEFAULT"] = json!(default);
    let m = metadata(json!([x]), json!({"delta.enableIcebergCompatV3":"true"}));
    let raw = commit(
        0,
        vec![
            json!({"protocol":protocol(&["icebergCompatV3","columnMapping"])}),
            json!({"metaData":m}),
        ],
    );
    // WHEN: the version-specific metadata default contract is inspected.
    let report = inspect(&[raw], 0, "metadata.iceberg.schema");
    // THEN: supported nonliteral SQL contradicts the literal contract; unverified type forms block.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(report.is_complete(), complete, "{}", report.to_text());
}

#[rstest]
#[case::negative_advances(-20,false)]
#[case::negative_regresses(-9,true)]
fn identity_high_water_guidance_respects_negative_step(#[case] mark: i64, #[case] advice: bool) {
    // GIVEN: a descending identity sequence across an ordinary write.
    let commits = [
        commit(
            0,
            vec![
                json!({"protocol":protocol(&["identityColumns"])}),
                json!({"metaData":metadata(json!([identity(-1,-1,false,-10)]),json!({}))}),
            ],
        ),
        commit(
            1,
            vec![
                json!({"metaData":metadata(json!([identity(-1,-1,false,mark)]),json!({}))}),
                json!({"commitInfo":{"operation":"WRITE"}}),
            ],
        ),
    ];
    // WHEN: directional highwater advice is checked through the public report.
    let report = inspect(&commits, 1, "metadata.identity.history");
    // THEN: more-negative marks advance the sequence; guidance never becomes Violation.
    assert!(!report.has_violations());
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Advice),
        advice
    );
    assert!(report.is_complete());
}

#[test]
fn removing_a_subset_of_type_change_history_keeps_the_required_rewrite_proof_visible() {
    // GIVEN: one retained field loses its earlier record but retains a later widening record.
    let mut old = field("x", json!("long"), 1);
    old["metadata"]["delta.typeChanges"] = json!([
        {"fromType":"byte","toType":"integer"},{"fromType":"integer","toType":"long"}]);
    let mut new = field("x", json!("long"), 1);
    new["metadata"]["delta.typeChanges"] = json!([{"fromType":"integer","toType":"long"}]);
    let commits = [
        commit(
            0,
            vec![
                json!({"protocol":protocol(&[])}),
                json!({"metaData":metadata(json!([old]),json!({}))}),
            ],
        ),
        commit(
            1,
            vec![
                json!({"metaData":metadata(json!([new]),json!({}))}),
                json!({"commitInfo":{"operation":"SET TBLPROPERTIES"}}),
            ],
        ),
    ];
    // WHEN: the selected transition is inspected without file-rewrite evidence.
    let report = inspect(&commits, 1, "metadata.schema.evolution");
    // THEN: keeping an annotation array does not prove preservation of every necessary record.
    assert!(!report.has_violations());
    assert!(!report.is_complete(), "{}", report.to_text());
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Blocked)
    );
}

#[test]
fn missing_enablement_clock_does_not_hide_a_known_marker_version_contradiction() {
    // GIVEN: ICT activates at version one without a usable clock, then the version marker changes.
    let config = json!({"delta.enableInCommitTimestamps":"true",
        "delta.inCommitTimestampEnablementVersion":"1",
        "delta.inCommitTimestampEnablementTimestamp":"100"});
    let enabled = metadata(json!([]), config.clone());
    let mut changed = metadata(json!([]), config);
    changed["configuration"]["delta.inCommitTimestampEnablementVersion"] = json!("2");
    let commits = [
        commit(
            0,
            vec![
                json!({"protocol":protocol(&["inCommitTimestamp"])}),
                json!({"metaData":metadata(json!([]),json!({}))}),
            ],
        ),
        commit(1, vec![json!({"metaData":enabled})]),
        commit(2, vec![json!({"metaData":changed})]),
    ];
    // WHEN: marker fields are checked independently against their respective witnesses.
    let report = inspect(&commits, 2, "metadata.timestamp.markers");
    // THEN: the known version mismatch remains a violation beside the unavailable-clock gap.
    assert!(report.has_violations(), "{}", report.to_text());
    assert!(!report.is_complete());
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Blocked)
    );
}

#[test]
fn missing_history_does_not_certify_even_an_id_above_the_last_observed_watermark() {
    // GIVEN: an unavailable intervening commit could have allocated the selected identity.
    let before = metadata(
        json!([field("x", json!("long"), 1)]),
        json!({
        "delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":"10"}),
    );
    let after = metadata(
        json!([field("y", json!("long"), 11)]),
        json!({
        "delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":"11"}),
    );
    let commits = [
        commit(
            0,
            vec![
                json!({"protocol":{"minReaderVersion":2,"minWriterVersion":5}}),
                json!({"metaData":before}),
            ],
        ),
        commit(
            2,
            vec![
                json!({"protocol":{"minReaderVersion":2,"minWriterVersion":5}}),
                json!({"metaData":after}),
            ],
        ),
    ];
    // WHEN: the selected allocation is inspected against partial original history.
    let report = inspect(&commits, 2, "metadata.columnMapping.history");
    // THEN: a larger observed ID alone cannot prove global historical uniqueness.
    assert!(!report.has_violations());
    assert!(!report.is_complete(), "{}", report.to_text());
}

#[test]
fn reader_only_feature_upgrade_preserves_historically_used_mapping() {
    // GIVEN: writer features are already explicit while reader mapping remains implicit at R2.
    let mapped = metadata(
        json!([field("x", json!("long"), 1)]),
        json!({
        "delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":"1"}),
    );
    let unused = metadata(json!([]), json!({"delta.columnMapping.mode":"none"}));
    let commits = [
        commit(
            0,
            vec![
                json!({"protocol":protocol(&["columnMapping"])}),
                json!({"metaData":mapped}),
            ],
        ),
        commit(1, vec![json!({"metaData":unused})]),
        commit(
            2,
            vec![
                json!({"protocol":{"minReaderVersion":3,"minWriterVersion":7,
        "readerFeatures":[],"writerFeatures":[]}}),
            ],
        ),
    ];
    // WHEN: the upgrade requires a historical read capability that is currently inactive.
    let report = inspect(&commits, 2, "metadata.protocol.upgrade");
    // THEN: checking writer-version transitions alone cannot certify the omission.
    assert!(report.has_violations(), "{}", report.to_text());
    assert!(report.is_complete());
}

#[test]
fn unknown_removed_feature_keeps_its_transition_contract_blocked() {
    // GIVEN: a future capability disappears from otherwise well-formed protocol declarations.
    let commits = [
        commit(
            0,
            vec![
                json!({"protocol":protocol(&["futureCapability"])}),
                json!({"metaData":metadata(json!([]),json!({}))}),
            ],
        ),
        commit(1, vec![json!({"protocol":protocol(&[])})]),
    ];
    // WHEN: the selected transition is inspected independently of current unknown-feature checks.
    let report = inspect(&commits, 1, "metadata.protocol.drop");
    // THEN: current absence does not establish the unimplemented feature-removal contract.
    assert!(!report.has_violations());
    assert!(!report.is_complete(), "{}", report.to_text());
}

#[test]
fn malformed_preceding_schema_does_not_prove_that_a_default_column_is_new() {
    // GIVEN: the preceding schema has no interpretable struct inventory.
    let mut before = metadata(json!([]), json!({}));
    before["schemaString"] = json!("\"long\"");
    let mut x = field("x", json!("long"), 1);
    x["metadata"]["CURRENT_DEFAULT"] = json!("42");
    let commits = [
        commit(
            0,
            vec![
                json!({"protocol":protocol(&["allowColumnDefaults"])}),
                json!({"metaData":before}),
            ],
        ),
        commit(
            1,
            vec![
                json!({"metaData":metadata(json!([x]),json!({}))}),
                json!({"commitInfo":{"operation":"ADD COLUMNS"}}),
            ],
        ),
    ];
    // WHEN: new-column default timing needs proof that the column did not already exist.
    let report = inspect(&commits, 1, "metadata.default.transition");
    // THEN: an invalid root is unknown history, not a known empty schema.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert!(!report.is_complete());
}

#[rstest]
#[case::unsupported(false, "metadata.iceberg.schema", false, true)]
#[case::supported(true, "metadata.iceberg.schema", true, true)]
#[case::v1_has_no_nested_id_contract(true, "metadata.iceberg.ids", false, true)]
fn compatibility_type_and_nested_id_obligations_use_their_exact_feature_regime(
    #[case] supported: bool,
    #[case] rule: &str,
    #[case] violation: bool,
    #[case] complete: bool,
) {
    // GIVEN: V1 activation is requested with or without its required support declaration.
    let m = metadata(
        json!([field(
            "x",
            json!({"type":"array","elementType":"long",
        "containsNull":true}),
            1
        )]),
        json!({"delta.enableIcebergCompatV1":"true"}),
    );
    let p = protocol(if supported { &["icebergCompatV1"] } else { &[] });
    let raw = commit(0, vec![json!({"protocol":p}), json!({"metaData":m})]);
    // WHEN: each semantic obligation qualifies both support and activation.
    let report = inspect(&[raw], 0, rule);
    // THEN: unsupported activation has its own lint; V2 IDs do not apply to V1.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(report.is_complete(), complete, "{}", report.to_text());
}

#[rstest]
#[case::enable_name("none", "name", "SET TBLPROPERTIES", false, true)]
#[case::enable_id_ordinary("none", "id", "SET TBLPROPERTIES", true, true)]
#[case::replace_id("none", "id", "REPLACE TABLE", false, true)]
#[case::name_to_id("name", "id", "SET TBLPROPERTIES", true, true)]
#[case::remove_mapping("name", "none", "SET TBLPROPERTIES", false, false)]
#[case::unknown_operation("none", "id", "", false, false)]
fn mapping_mode_changes_distinguish_ordinary_updates_from_replacement_and_setting_gaps(
    #[case] old: &str,
    #[case] new: &str,
    #[case] operation: &str,
    #[case] violation: bool,
    #[case] complete: bool,
) {
    // GIVEN: mapping mode changes under an ordinary metadata update or a replacement operation.
    let m = |mode| {
        metadata(
            json!([]),
            json!({"delta.columnMapping.mode":mode,
        "delta.columnMapping.maxColumnId":"0"}),
        )
    };
    let mut actions = vec![json!({"metaData":m(new)})];
    if !operation.is_empty() {
        actions.push(json!({"commitInfo":{"operation":operation}}));
    }
    let commits = [
        commit(
            0,
            vec![
                json!({"protocol":protocol(&["columnMapping"])}),
                json!({"metaData":m(old)}),
            ],
        ),
        commit(1, actions),
    ];
    // WHEN: source-backed ordinary-mode rules are qualified by this commit's own operation.
    let report = inspect(&commits, 1, "metadata.columnMapping.modeTransition");
    // THEN: replacement is distinct, while removal remains dependent on unrecorded settings/proof.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(report.is_complete(), complete, "{}", report.to_text());
}

#[test]
fn dropping_partition_column_is_checked_against_the_preceding_partition_spec() {
    // GIVEN: a mapped DROP removes both a preceding partition column and its current declaration.
    let config = json!({"delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":"1"});
    let mut before = metadata(json!([field("p", json!("long"), 1)]), config.clone());
    before["partitionColumns"] = json!(["p"]);
    let after = metadata(json!([]), config);
    let commits = [
        commit(
            0,
            vec![
                json!({"protocol":protocol(&["columnMapping"])}),
                json!({"metaData":before}),
            ],
        ),
        commit(
            1,
            vec![
                json!({"metaData":after}),
                json!({"commitInfo":{"operation":"DROP COLUMNS"}}),
            ],
        ),
    ];
    // WHEN: the original DROP contract checks its preceding dependencies.
    let report = inspect(&commits, 1, "metadata.schema.evolution");
    // THEN: deleting both current declarations does not erase the preceding partition dependency.
    assert!(report.has_violations(), "{}", report.to_text());
    assert!(report.is_complete());
}

#[test]
fn renamed_mapped_identity_retains_its_preservation_guidance() {
    // GIVEN: a mapped rename retains physical identity but changes its identity start annotation.
    let config = json!({"delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":"1"});
    let old = identity(1, 1, false, 10);
    let mut new = identity(2, 1, false, 10);
    new["name"] = json!("renamed");
    let commits = [
        commit(
            0,
            vec![
                json!({"protocol":protocol(&["identityColumns","columnMapping"])}),
                json!({"metaData":metadata(json!([old]),config.clone())}),
            ],
        ),
        commit(
            1,
            vec![
                json!({"metaData":metadata(json!([new]),config)}),
                json!({"commitInfo":{"operation":"RENAME COLUMN"}}),
            ],
        ),
    ];
    // WHEN: identity advice matches mapped identity independently of its logical name.
    let report = inspect(&commits, 1, "metadata.identity.history");
    // THEN: a rename cannot hide the retained identity's changed start guidance.
    assert!(!report.has_violations());
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Advice),
        "{}",
        report.to_text()
    );
    assert!(report.is_complete());
}

#[test]
fn dropping_clustering_column_cannot_hide_the_preceding_domain_with_a_tombstone() {
    // GIVEN: the DROP simultaneously removes a clustered column and tombstones its current domain.
    let config = json!({"delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":"1"});
    let domain = |removed| {
        json!({"domainMetadata":{"domain":"delta.clustering",
        "configuration":json!({"clusteringColumns":[["col-1"]]}).to_string(),"removed":removed}})
    };
    let commits = [
        commit(
            0,
            vec![
                json!({"protocol":protocol(&["domainMetadata","clustering","columnMapping"])}),
                json!({"metaData":metadata(json!([field("x",json!("long"),1)]),config.clone())}),
                domain(false),
            ],
        ),
        commit(
            1,
            vec![
                json!({"metaData":metadata(json!([]),config)}),
                domain(true),
                json!({"commitInfo":{"operation":"DROP COLUMNS"}}),
            ],
        ),
    ];
    // WHEN: the metadata command checks its preceding clustering dependency.
    let report = inspect(&commits, 1, "metadata.schema.evolution");
    // THEN: the current tombstone does not erase the original command's protected column.
    assert!(report.has_violations(), "{}", report.to_text());
    assert!(report.is_complete());
}

#[rstest]
#[case::inactive(false, false)]
#[case::active(true, true)]
fn v3_widening_subset_uses_its_own_activation_condition(
    #[case] active: bool,
    #[case] violation: bool,
) {
    // GIVEN: V3 support alone has a different RFC condition from V1/V2 support restrictions.
    let mut x = field("x", json!("double"), 1);
    x["metadata"]["delta.typeChanges"] = json!([{"fromType":"integer","toType":"double"}]);
    let m = metadata(
        json!([x]),
        json!({"delta.enableIcebergCompatV3":active.to_string()}),
    );
    let raw = commit(
        0,
        vec![
            json!({"protocol":{"minReaderVersion":3,"minWriterVersion":7,
            "readerFeatures":["typeWidening"],
            "writerFeatures":["icebergCompatV3","typeWidening"]}}),
            json!({"metaData":m}),
        ],
    );
    // WHEN: the recorded change is checked under the V3 supported-and-enabled clause.
    let report = inspect(&[raw], 0, "metadata.iceberg.widening");
    // THEN: inactive V3 does not inherit V1/V2's stronger support-only restriction.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert!(report.is_complete());
}

#[rstest]
#[case::creation(true, false, true, false)]
#[case::late_enable(false, false, true, true)]
#[case::disable(false, true, false, true)]
fn native_v4_activation_transition_is_distinct_from_ordinary_compatibility(
    #[case] bootstrap: bool,
    #[case] before_active: bool,
    #[case] after_active: bool,
    #[case] violation: bool,
) {
    // GIVEN: the source-pinned native feature has creation-only enablement and cannot be disabled.
    let native = |enabled: bool| {
        metadata(
            json!([]),
            json!({"delta.enableIcebergNativeV4":enabled.to_string()}),
        )
    };
    let mut commits = Vec::new();
    if !bootstrap {
        commits.push(commit(
            0,
            vec![
                json!({"protocol":protocol(&["icebergNativeV4-preview"])}),
                json!({"metaData":native(before_active)}),
            ],
        ));
    }
    let version = u64::from(!bootstrap);
    commits.push(commit(
        version,
        vec![
            json!({"protocol":protocol(&["icebergNativeV4-preview"])}),
            json!({"metaData":native(after_active)}),
        ],
    ));
    // WHEN: metadata-only native transition prerequisites are checked under their distinct lint.
    let report = inspect(&commits, version, "metadata.iceberg.nativeTransition");
    // THEN: ordinary V1/V2 behavior is not used as the native transition contract.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert!(report.is_complete());
}

#[test]
fn add_column_missing_nullability_is_an_unavailable_required_fact() {
    // GIVEN: an ADD introduces a field whose original nullability is absent.
    let mut x = field("x", json!("long"), 1);
    x.as_object_mut().unwrap().remove("nullable");
    let commits = [
        commit(
            0,
            vec![
                json!({"protocol":protocol(&[])}),
                json!({"metaData":metadata(json!([]),json!({}))}),
            ],
        ),
        commit(
            1,
            vec![
                json!({"metaData":metadata(json!([x]),json!({}))}),
                json!({"commitInfo":{"operation":"ADD COLUMNS"}}),
            ],
        ),
    ];
    // WHEN: nullable-only ADD must qualify the actual declaration instead of an omission default.
    let report = inspect(&commits, 1, "metadata.schema.evolution");
    // THEN: independent source shape checking owns the raw error; this obligation stays blocked.
    assert!(!report.has_violations());
    assert!(!report.is_complete(), "{}", report.to_text());
}

#[rstest]
#[case::proved_unused(false, false)]
#[case::used(true, false)]
#[case::history_gap(false, true)]
fn entering_explicit_writer_features_is_not_an_ordinary_feature_drop(
    #[case] used: bool,
    #[case] gap: bool,
) {
    // GIVEN: implicit legacy capabilities normalize to explicit writer features.
    let mut commits = Vec::new();
    if !gap {
        commits.push(commit(
            0,
            vec![
                json!({"protocol":{"minReaderVersion":1,"minWriterVersion":4}}),
                json!({"metaData":metadata(json!([]),
                json!({"delta.enableChangeDataFeed":used.to_string()}))}),
            ],
        ));
    }
    commits.push(commit(
        1,
        vec![
            json!({"protocol":{"minReaderVersion":1,"minWriterVersion":4}}),
            json!({"metaData":metadata(json!([]),json!({}))}),
        ],
    ));
    commits.push(commit(
        2,
        vec![
            json!({"protocol":{"minReaderVersion":3,"minWriterVersion":7,
        "readerFeatures":[],"writerFeatures":[]}}),
        ],
    ));
    // WHEN: normalization and ordinary capability-removal obligations run independently.
    let report = inspect(&commits, 2, "metadata.protocol.drop");
    let upgrade = inspect(&commits, 2, "metadata.protocol.upgrade");
    // THEN: historical use/non-use belongs to upgrade, with no invented DROP barrier requirement.
    assert!(report.findings().is_empty(), "{}", report.to_text());
    assert!(report.is_complete());
    assert_eq!(upgrade.has_violations(), used);
    assert_eq!(upgrade.is_complete(), !gap);
}

fn native_protocol(extra: &[&str]) -> Value {
    let mut features = vec!["columnMapping", "icebergNativeV4-preview"];
    features.extend_from_slice(extra);
    protocol(&features)
}

fn native_config() -> Value {
    json!({"delta.enableIcebergNativeV4":"true","delta.columnMapping.mode":"id",
        "delta.columnMapping.maxColumnId":"10"})
}

#[rstest]
#[case::long(json!("long"),"col-1","id",false,true)]
#[case::byte(json!("byte"),"col-1","id",true,true)]
#[case::nested_short(json!({"type":"array","elementType":"short","containsNull":true}),
    "col-1","id",true,true)]
#[case::void(json!("void"),"col-1","id",true,true)]
#[case::physical_name(json!("long"),"arbitrary","id",true,true)]
#[case::mapping_mode(json!("long"),"col-1","name",true,true)]
#[case::missing_child(json!({"type":"array","containsNull":true}),"col-1","id",false,false)]
fn native_schema_uses_writer_types_and_field_id_physical_names(
    #[case] dtype: Value,
    #[case] physical: &str,
    #[case] mode: &str,
    #[case] violation: bool,
    #[case] complete: bool,
) {
    // GIVEN: active native V4 has a distinct writer schema contract from ordinary Iceberg V3.
    let mut x = field("x", dtype, 1);
    x["metadata"]["delta.columnMapping.physicalName"] = json!(physical);
    let mut config = native_config();
    config["delta.columnMapping.mode"] = json!(mode);
    let raw = commit(
        0,
        vec![
            json!({"protocol":native_protocol(&[])}),
            json!({"metaData":metadata(json!([x]),config)}),
        ],
    );
    // WHEN: native writer metadata constraints are evaluated independently of physical files.
    let report = inspect(&[raw], 0, "metadata.iceberg.nativeSchema");
    // THEN: logical byte/short and mismatched col-ID names violate the pinned native contract.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(report.is_complete(), complete, "{}", report.to_text());
}

#[test]
fn ordinary_iceberg_v2_keeps_byte_and_arbitrary_mapped_physical_names() {
    // GIVEN: ordinary V2 permits logical byte and name mapping with arbitrary physical names.
    let mut x = field("x", json!("byte"), 1);
    x["metadata"]["delta.columnMapping.physicalName"] = json!("physical");
    let raw = commit(
        0,
        vec![
            json!({"protocol":protocol(&["columnMapping","icebergCompatV2"])}),
            json!({"metaData":metadata(json!([x]),json!({"delta.enableIcebergCompatV2":"true",
        "delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":"1"}))}),
        ],
    );
    // WHEN: the native-only schema rule runs as part of the complete metadata group.
    let report = inspect(&[raw], 0, "metadata.iceberg.nativeSchema");
    // THEN: native writer restrictions do not leak into ordinary compatibility tables.
    assert!(report.findings().is_empty(), "{}", report.to_text());
    assert!(report.is_complete());
}

#[rstest]
#[case::inactive_legacy(vec!["appendOnly","invariants","identityColumns","generatedColumns",
    "changeDataFeed","checkConstraints"],json!({}),None,false,true)]
#[case::incompatible_support(vec!["icebergCompatV2"],json!({}),None,true,true)]
#[case::unknown_future(vec!["futureNativeFeature"],json!({}),None,false,false)]
#[case::active_cdf(vec!["changeDataFeed"],
    json!({"delta.enableChangeDataFeed":"true"}),None,true,true)]
#[case::active_append_only(vec!["appendOnly"],json!({"delta.appendOnly":"true"}),None,true,true)]
#[case::constraint(vec!["checkConstraints"],json!({"delta.constraints.c":"x > 0"}),None,true,true)]
#[case::generated(vec!["generatedColumns"],json!({}),Some("generated"),true,true)]
#[case::invariant(vec!["invariants"],json!({}),Some("invariant"),true,true)]
#[case::identity(vec!["identityColumns"],json!({}),Some("identity"),true,true)]
fn native_feature_surface_distinguishes_supported_legacy_from_active_uses(
    #[case] extra: Vec<&str>,
    #[case] configuration: Value,
    #[case] annotation: Option<&str>,
    #[case] violation: bool,
    #[case] complete: bool,
) {
    // GIVEN: native V4 allows inactive legacy capabilities but forbids their relevant active uses.
    let mut config = native_config();
    config
        .as_object_mut()
        .unwrap()
        .extend(configuration.as_object().unwrap().clone());
    let mut x = field("x", json!("long"), 1);
    match annotation {
        Some("generated") => x["metadata"]["delta.generationExpression"] = json!("x"),
        Some("invariant") => {
            x["metadata"]["delta.invariants"] = json!("{\"expression\":{\"expression\":\"x > 0\"}}")
        }
        Some("identity") => x = identity(1, 1, false, 10),
        _ => {}
    }
    let raw = commit(
        0,
        vec![
            json!({"protocol":native_protocol(&extra)}),
            json!({"metaData":metadata(json!([x]),config)}),
        ],
    );
    // WHEN: the exact pinned native feature surface and common active-use checks are inspected.
    let report = inspect(&[raw], 0, "metadata.iceberg.nativeFeatures");
    // THEN: inactive support stays legal; unknown contracts block without inventing corruption.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(report.is_complete(), complete, "{}", report.to_text());
}

fn native_map(key_fields: Value) -> Value {
    let mut map = field(
        "m",
        json!({"type":"map","keyType":{"type":"struct","fields":key_fields},
        "valueType":"string","valueContainsNull":true}),
        1,
    );
    map["metadata"]["delta.columnMapping.nested.ids"] = json!({"col-1.key":2,"col-1.value":3});
    map
}

#[rstest]
#[case::unchanged("none", false, true)]
#[case::type_change("type", true, true)]
#[case::nullability("nullable", true, true)]
#[case::metadata("metadata", true, true)]
#[case::floating_metadata("float", true, true)]
#[case::new_field("add", true, true)]
#[case::missing_nullable("missing", false, false)]
#[case::duplicate_nullable("duplicate", false, false)]
fn native_map_struct_keys_compare_qualified_canonical_struct_types(
    #[case] change: &str,
    #[case] violation: bool,
    #[case] complete: bool,
) {
    // GIVEN: retained map identity has a struct key whose full type includes field metadata.
    let mut old = field("k", json!("long"), 4);
    old["metadata"]["user.score"] = json!(1.5);
    let mut new = old.clone();
    match change {
        "type" => new["type"] = json!("double"),
        "nullable" => new["nullable"] = json!(false),
        "metadata" => new["metadata"]["comment"] = json!("changed"),
        "float" => new["metadata"]["user.score"] = json!(2.5),
        "missing" => {
            new.as_object_mut().unwrap().remove("nullable");
        }
        _ => {}
    }
    let next_fields = if change == "add" {
        json!([new, field("new", json!("long"), 5)])
    } else {
        json!([new])
    };
    let before = metadata(json!([native_map(json!([old]))]), native_config());
    let mut after = metadata(json!([native_map(next_fields)]), native_config());
    if change == "duplicate" {
        after["schemaString"] = json!(
            after["schemaString"]
                .as_str()
                .unwrap()
                .replace("\"nullable\":true", "\"nullable\":true,\"nullable\":false")
        );
    }
    let commits = [
        commit(
            0,
            vec![
                json!({"protocol":native_protocol(&[])}),
                json!({"metaData":before}),
            ],
        ),
        commit(
            1,
            vec![
                json!({"metaData":after}),
                json!({"commitInfo":{"operation":"WRITE"}}),
            ],
        ),
    ];
    // WHEN: equality borrows canonical StructType only after complete subtree qualification.
    let report = inspect(&commits, 1, "metadata.iceberg.nativeMapKey");
    // THEN: real struct changes violate; absent/duplicate facts cannot be defaulted away.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(report.is_complete(), complete, "{}", report.to_text());
    if violation {
        assert!(report.findings().iter().any(|d| !d.related.is_empty()));
    }
}

#[rstest]
#[case::preserved(1, 1, false, 10, false, true)]
#[case::start_changed(2, 1, false, 10, true, true)]
#[case::step_changed(1, 2, false, 10, true, true)]
#[case::explicit_changed(1, 1, true, 10, true, true)]
#[case::ordinary_regression(1, 1, false, 9, true, true)]
#[case::restore_regression(1, 1, false, 9, false, false)]
fn nonadjacent_mapped_identity_parameters_keep_the_original_witness(
    #[case] start: i64,
    #[case] step: i64,
    #[case] explicit: bool,
    #[case] mark: i64,
    #[case] advice: bool,
    #[case] complete: bool,
) {
    // GIVEN: a mapped identity is absent for a commit before its historical physical ID returns.
    let config = json!({"delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":"1"});
    let old = metadata(json!([identity(1, 1, false, 10)]), config.clone());
    let empty = metadata(json!([]), config.clone());
    let new = metadata(json!([identity(start, step, explicit, mark)]), config);
    let operation = if start == 1 && step == 1 && !explicit && mark == 9 && !advice {
        "RESTORE"
    } else {
        "ADD COLUMNS"
    };
    let commits = [
        commit(
            0,
            vec![
                json!({"protocol":protocol(&["columnMapping","identityColumns"])}),
                json!({"metaData":old}),
            ],
        ),
        commit(
            1,
            vec![
                json!({"metaData":empty}),
                json!({"commitInfo":{"operation":"DROP COLUMNS"}}),
            ],
        ),
        commit(
            2,
            vec![json!({"commitInfo":{"operation":"SET TBLPROPERTIES"}})],
        ),
        commit(
            3,
            vec![
                json!({"metaData":new}),
                json!({"commitInfo":{"operation":operation,
        "operationParameters":{"version":"0"}}}),
            ],
        ),
    ];
    // WHEN: parameters are compared across the absent interval using carried scalar observations.
    let report = inspect(&commits, 3, "metadata.identity.history");
    // THEN: guidance retains version-zero provenance, not the intermediate cursor version.
    assert!(!report.has_violations());
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Advice),
        advice,
        "{}",
        report.to_text()
    );
    assert_eq!(report.is_complete(), complete, "{}", report.to_text());
    assert!(
        report
            .findings()
            .iter()
            .filter(|d| d.kind == DiagnosticKind::Advice)
            .all(|d| d.related.iter().any(|origin| origin.source.version == 0))
    );
}

#[rstest]
#[case::fresh_add("ADD COLUMNS", None, 20, false, true)]
#[case::restore_original("RESTORE", Some("0"), 1, false, true)]
#[case::wrong_restore_parameters("RESTORE", Some("0"), 20, true, true)]
#[case::unknown_restore_target("RESTORE", None, 1, false, false)]
fn unmapped_name_reuse_and_version_qualified_restore_have_distinct_identity_lifecycles(
    #[case] operation: &str,
    #[case] target: Option<&str>,
    #[case] start: i64,
    #[case] advice: bool,
    #[case] complete: bool,
) {
    // GIVEN: an unmapped name can identify a new ADD or an explicitly named historical version.
    let old = metadata(json!([identity(1, 1, false, 10)]), json!({}));
    let empty = metadata(json!([]), json!({}));
    let new = metadata(json!([identity(start, 1, false, 10)]), json!({}));
    let mut info = json!({"operation":operation});
    if let Some(version) = target {
        info["operationParameters"] = json!({"version":version});
    }
    let commits = [
        commit(
            0,
            vec![
                json!({"protocol":protocol(&["identityColumns"])}),
                json!({"metaData":old}),
            ],
        ),
        commit(
            1,
            vec![
                json!({"metaData":empty}),
                json!({"commitInfo":{"operation":"DROP COLUMNS"}}),
            ],
        ),
        commit(2, vec![json!({"metaData":new}), json!({"commitInfo":info})]),
    ];
    // WHEN: history qualifies actual identity instead of equating a reused logical name.
    let report = inspect(&commits, 2, "metadata.identity.history");
    // THEN: a fresh ADD resets guidance, while RESTORE compares the declared target's parameters.
    assert!(!report.has_violations());
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|d| d.kind == DiagnosticKind::Advice),
        advice,
        "{}",
        report.to_text()
    );
    assert_eq!(report.is_complete(), complete, "{}", report.to_text());
}

#[rstest]
#[case::valid("WRITE", false, false, true)]
#[case::unrelated_history("SET TBLPROPERTIES", true, true, true)]
#[case::rewrite_uncertain("WRITE", true, false, false)]
fn type_history_associations_use_original_emissions_and_qualified_rewrite_boundaries(
    #[case] intermediate: &str,
    #[case] unrelated: bool,
    #[case] violation: bool,
    #[case] complete: bool,
    #[values(false, true)] mapped: bool,
) {
    // GIVEN: an actual widening precedes an info-only commit and a later metadata-only widening.
    let config = if mapped {
        json!({"delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":"1",
        "delta.enableTypeWidening":"true"})
    } else {
        json!({"delta.enableTypeWidening":"true"})
    };
    let mut middle = field("x", json!("integer"), 1);
    middle["metadata"]["delta.typeChanges"] = json!([{"fromType":"byte","toType":"integer"}]);
    let mut last = field("x", json!("long"), 1);
    last["metadata"]["delta.typeChanges"] = if unrelated {
        json!([
        {"fromType":"float","toType":"double"},{"fromType":"integer","toType":"long"}])
    } else {
        json!([{ "fromType":"byte","toType":"integer"},{"fromType":"integer","toType":"long"}])
    };
    let p = json!({"minReaderVersion":3,"minWriterVersion":7,
        "readerFeatures":["columnMapping","typeWidening"],
        "writerFeatures":["columnMapping","typeWidening"]});
    let commits = [
        commit(
            0,
            vec![
                json!({"protocol":p}),
                json!({"metaData":metadata(json!([field("x",json!("byte"),1)]),config.clone())}),
            ],
        ),
        commit(
            1,
            vec![
                json!({"metaData":metadata(json!([middle]),config.clone())}),
                json!({"commitInfo":{"operation":"CHANGE COLUMN"}}),
            ],
        ),
        commit(2, vec![json!({"commitInfo":{"operation":intermediate}})]),
        commit(
            3,
            vec![
                json!({"metaData":metadata(json!([last]),config)}),
                json!({"commitInfo":{"operation":"CHANGE COLUMN"}}),
            ],
        ),
    ];
    // WHEN: indexed observed transitions qualify each historical record for its actual column.
    let report = inspect(&commits, 3, "metadata.schema.typeHistory");
    // THEN: unrelated records contradict closed metadata-only history; rewrites narrow proof.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(report.is_complete(), complete, "{}", report.to_text());
    if violation {
        assert!(
            report
                .findings()
                .iter()
                .filter(|d| d.kind == DiagnosticKind::Violation)
                .all(
                    |d| d.related.iter().any(|origin| origin.source.version == 1)
                        && d.related.iter().all(|origin| origin.source.version != 2)
                )
        );
    }
}

#[rstest]
#[case::matching_target("integer", Some("1"), false, true)]
#[case::wrong_target_type("double", Some("1"), true, true)]
#[case::unknown_target("integer", None, false, false)]
fn restored_type_history_is_bound_to_the_declared_historical_version(
    #[case] dtype: &str,
    #[case] target: Option<&str>,
    #[case] violation: bool,
    #[case] complete: bool,
) {
    // GIVEN: RESTORE selects a schema before the latest observed widening.
    let config = json!({"delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":"1",
        "delta.enableTypeWidening":"true"});
    let mut middle = field("x", json!("integer"), 1);
    middle["metadata"]["delta.typeChanges"] = json!([{"fromType":"byte","toType":"integer"}]);
    let mut latest = field("x", json!("long"), 1);
    latest["metadata"]["delta.typeChanges"] = json!([
        {"fromType":"byte","toType":"integer"},{"fromType":"integer","toType":"long"}]);
    let mut restored = middle.clone();
    restored["type"] = json!(dtype);
    let mut info = json!({"operation":"RESTORE"});
    if let Some(version) = target {
        info["operationParameters"] = json!({"version":version});
    }
    let p = json!({"minReaderVersion":3,"minWriterVersion":7,
        "readerFeatures":["columnMapping","typeWidening"],
        "writerFeatures":["columnMapping","typeWidening"]});
    let commits = [
        commit(
            0,
            vec![
                json!({"protocol":p}),
                json!({"metaData":metadata(json!([field("x",json!("byte"),1)]),config.clone())}),
            ],
        ),
        commit(
            1,
            vec![
                json!({"metaData":metadata(json!([middle]),config.clone())}),
                json!({"commitInfo":{"operation":"CHANGE COLUMN"}}),
            ],
        ),
        commit(
            2,
            vec![
                json!({"metaData":metadata(json!([latest]),config.clone())}),
                json!({"commitInfo":{"operation":"CHANGE COLUMN"}}),
            ],
        ),
        commit(
            3,
            vec![
                json!({"metaData":metadata(json!([restored]),config)}),
                json!({"commitInfo":info}),
            ],
        ),
    ];
    // WHEN: type/record associations use the requested target rather than the latest schema.
    let report = inspect(&commits, 3, "metadata.schema.typeHistory");
    // THEN: a known mismatched restored type violates its metadata intent; missing intent blocks.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(report.is_complete(), complete, "{}", report.to_text());
}

#[rstest]
#[case::bootstrap(true, "false", "true", true, Some("CREATE TABLE"), false, true)]
#[case::disable_replace(false, "true", "false", false, Some("REPLACE TABLE"), true, true)]
#[case::retained(false, "true", "true", true, Some("SET TBLPROPERTIES"), false, true)]
#[case::upgrade_tracking(false, "false", "true", true, Some("SET TBLPROPERTIES"), true, true)]
#[case::other_command(false, "false", "true", true, Some("REPLACE TABLE"), false, true)]
#[case::tracking_disabled(false, "false", "true", false, Some("SET TBLPROPERTIES"), false, true)]
#[case::unknown_before(
    false,
    "unknown",
    "true",
    true,
    Some("SET TBLPROPERTIES"),
    false,
    false
)]
#[case::unknown_operation(false, "false", "true", true, None, false, false)]
fn v3_compatibility_transitions_use_source_qualified_activation_and_own_operation(
    #[case] bootstrap: bool,
    #[case] before: &str,
    #[case] after: &str,
    #[case] row_tracking: bool,
    #[case] operation: Option<&str>,
    #[case] violation: bool,
    #[case] complete: bool,
) {
    // GIVEN: V3 compatibility has independent disable and ALTER-upgrade producer guards.
    let p = protocol(&["icebergCompatV3", "rowTracking", "domainMetadata"]);
    let config = |active: &str| {
        json!({"delta.enableIcebergCompatV3":active,
            "delta.enableRowTracking":row_tracking.to_string()})
    };
    let mut commits = Vec::new();
    if !bootstrap {
        commits.push(commit(
            0,
            vec![
                json!({"protocol":p}),
                json!({"metaData":metadata(json!([]),config(before))}),
            ],
        ));
    }
    let version = u64::from(!bootstrap);
    let mut actions = vec![
        json!({"protocol":p}),
        json!({"metaData":metadata(json!([]),config(after))}),
    ];
    if let Some(operation) = operation {
        actions.push(json!({"commitInfo":{"operation":operation}}));
    }
    commits.push(commit(version, actions));
    // WHEN: only this source-qualified transition lint's public findings are observed.
    let report = inspect(&commits, version, "metadata.iceberg.compatTransition");
    // THEN: REPLACE does not permit disable, while upgrade restrictions require the own command.
    assert_eq!(report.has_violations(), violation, "{}", report.to_text());
    assert_eq!(report.is_complete(), complete, "{}", report.to_text());
    assert!(
        report
            .findings()
            .iter()
            .filter(|finding| finding.kind == DiagnosticKind::Violation)
            .all(|finding| finding
                .related
                .iter()
                .any(|origin| origin.source.version == 0))
    );
}

#[rstest]
#[case::same(json!(["p"]),json!(["p"]),true)]
#[case::changed(json!(["p"]),json!(["q"]),false)]
#[case::previously_empty(json!([]),json!(["q"]),true)]
fn native_partition_changes_require_the_producer_exception_context(
    #[case] before: Value,
    #[case] after: Value,
    #[case] complete: bool,
) {
    // GIVEN: an active native table has original partition-name observations on both sides.
    let fields = json!([field("p", json!("long"), 1), field("q", json!("long"), 2)]);
    let mut old = metadata(fields.clone(), native_config());
    old["partitionColumns"] = before;
    let mut new = metadata(fields, native_config());
    new["partitionColumns"] = after;
    let commits = [
        commit(
            0,
            vec![
                json!({"protocol":native_protocol(&[])}),
                json!({"metaData":old}),
            ],
        ),
        commit(
            1,
            vec![
                json!({"metaData":new}),
                json!({"commitInfo":{"operation":"WRITE"}}),
            ],
        ),
    ];
    // WHEN: partition evolution is assessed without assuming unlogged session/reset settings.
    let report = inspect(&commits, 1, "metadata.iceberg.nativePartitions");
    // THEN: changed nonempty partitions block proof instead of inventing a universal violation.
    assert!(!report.has_violations(), "{}", report.to_text());
    assert_eq!(report.is_complete(), complete, "{}", report.to_text());
    if !complete {
        assert!(report.findings().iter().any(|finding| {
            finding.kind == DiagnosticKind::Blocked
                && finding.observed.contains("DLT reset")
                && finding.observed.contains("liquid conversion")
        }));
    }
}
