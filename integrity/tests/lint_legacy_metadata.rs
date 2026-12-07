use rstest::rstest;
use serde_json::{Value, json};

use delta_integrity::lint::{
    Config, DiagnosticKind, Disposition, PathSegment, RawCommit, Report, inspect_commits,
};

fn schema() -> Value {
    json!({"type":"struct", "fields":[{"name":"id", "type":"long", "nullable":true,"metadata":{}}]})
}

fn metadata() -> Value {
    json!({"metaData":{
        "id":"c6beb08b-75bc-4ab7-86b8-5a465cf204c0",
        "format":{"provider":"parquet","options":{}},
        "schemaString":schema().to_string(), "partitionColumns":[], "configuration":{}
    }})
}

fn protocol() -> Value {
    json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}})
}

fn modern(readers: &[&str], writers: &[&str]) -> Value {
    json!({"protocol":{"minReaderVersion":3,
                "minWriterVersion":7,
                "readerFeatures":readers,
                "writerFeatures":writers}})
}

fn inspect(actions: &[Value]) -> Report {
    let json = actions
        .iter()
        .map(Value::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    inspect_commits(&[RawCommit::new(0, json)], 0, &Config::default()).unwrap()
}

fn finding(report: &Report, rule: &str, kind: DiagnosticKind) -> bool {
    report
        .findings()
        .iter()
        .any(|f| f.rule == rule && f.kind == kind)
}

#[rstest]
#[case::legacy(protocol(), false)]
#[case::legacy_null_optional_arrays(json!({"protocol":{"minReaderVersion":1,
                    "minWriterVersion":2,
                    "readerFeatures":null,
                    "writerFeatures":null}}), false)]
#[case::modern(modern(&[], &[]), false)]
#[case::inactive_features(modern(&[],
             &["appendOnly",
                "identityColumns",
                "icebergCompatV1",
                "materializePartitionColumns"]), true)]
#[case::check_constraints_are_supported(modern(&[], &["checkConstraints"]), false)]
fn valid_metadata_does_not_require_commit_info(
    #[case] protocol: Value,
    #[case] missing_mapping: bool,
) {
    // GIVEN: each protocol retains its original support declarations and no commitInfo.
    // WHEN: metadata inspection checks shape independently of feature dependencies.
    let report = inspect(&[protocol, metadata()]);
    // THEN: protocol shape is assessed; the Iceberg support omission remains its own violation.
    if missing_mapping {
        assert!(finding(
            &report,
            "metadata.feature.dependencies",
            DiagnosticKind::Violation
        ));
        assert!(
            report
                .findings()
                .iter()
                .filter(|d| d.kind == DiagnosticKind::Violation)
                .all(|d| d.rule == "metadata.feature.dependencies")
        );
    } else {
        assert!(!report.has_violations(), "{}", report.to_text());
    }
    evaluated(&report, "metadata.protocol.fields");
    evaluated(&report, "metadata.protocol.version");
    evaluated(&report, "metadata.protocol.features");
    evaluated(&report, "metadata.fields");
    evaluated(&report, "metadata.id");
    evaluated(&report, "metadata.schema.serialization");
}

#[rstest]
#[case("minReaderVersion", json!(0), "metadata.protocol.version")]
#[case("minWriterVersion", json!(false), "metadata.protocol.fields")]
#[case("readerFeatures", json!([]), "metadata.protocol.features")]
fn invalid_legacy_protocol_fields_are_located(
    #[case] field: &str,
    #[case] value: Value,
    #[case] rule: &str,
) {
    let mut protocol = protocol();
    protocol["protocol"][field] = value;
    let report = inspect(&[protocol, metadata()]);
    assert!(
        finding(&report, rule, DiagnosticKind::Violation),
        "{report:#?}"
    );
    assert!(
        report
            .findings()
            .iter()
            .filter(|f| f.rule == rule)
            .all(|f| f.primary.as_ref().is_some_and(|origin| {
                origin.source.version == 0
                    && origin.source.first_line == 1
                    && origin.path.first() == Some(&PathSegment::Key("protocol".into()))
            }))
    );
}

#[rstest]
#[case::missing_reader_features(json!({"minReaderVersion":3,
                "minWriterVersion":7,
                "writerFeatures":[]}))]
#[case::missing_writer_features(json!({"minReaderVersion":1,"minWriterVersion":7}))]
#[case::null_features(json!({"minReaderVersion":3,
                "minWriterVersion":7,
                "readerFeatures":null,
                "writerFeatures":[]}))]
#[case::nonstring_feature(json!({"minReaderVersion":3,
                "minWriterVersion":7,
                "readerFeatures":[],
                "writerFeatures":[null]}))]
#[case::duplicate_feature(json!({"minReaderVersion":3,
                "minWriterVersion":7,
                "readerFeatures":[],
                "writerFeatures":["appendOnly",
                    "appendOnly"]}))]
fn modern_feature_arrays_have_required_shape(#[case] protocol: Value) {
    let report = inspect(&[json!({"protocol":protocol}), metadata()]);
    assert!(
        finding(
            &report,
            "metadata.protocol.features",
            DiagnosticKind::Violation
        ),
        "{report:#?}"
    );
}

#[rstest]
#[case::writer_only_reader(modern(&["appendOnly"], &["appendOnly"]))]
#[case::missing_writer_copy(modern(&["timestampNtz"], &[]))]
#[case::missing_reader_copy(modern(&[], &["timestampNtz"]))]
fn feature_classification_is_independent_of_kernel_support(#[case] protocol: Value) {
    let report = inspect(&[protocol, metadata()]);
    assert!(
        finding(
            &report,
            "metadata.feature.classification",
            DiagnosticKind::Violation
        ),
        "{report:#?}"
    );
}

#[rstest]
#[case::unknown(modern(&[], &["futureFeature"]), "metadata.feature.unknown")]
#[case::future_protocol(json!({"protocol":{"minReaderVersion":4,
                    "minWriterVersion":8}}),
         "metadata.protocol.version")]
fn unknown_protocol_semantics_are_incomplete(#[case] protocol: Value, #[case] rule: &str) {
    let report = inspect(&[protocol, metadata()]);
    assert!(
        finding(&report, rule, DiagnosticKind::Blocked),
        "{report:#?}"
    );
    assert!(
        !report
            .findings()
            .iter()
            .any(|f| f.kind == DiagnosticKind::Violation),
        "{report:#?}"
    );
}

#[rstest]
#[case("id", json!(12), "metadata.fields")]
#[case("schemaString", json!({}), "metadata.fields")]
#[case("partitionColumns", json!([12]), "metadata.fields")]
#[case("configuration", json!({"custom":null}), "metadata.map")]
#[case("format", json!({"provider":"parquet","options":{"compression":false}}), "metadata.map")]
fn metadata_maps_and_required_fields_preserve_raw_types(
    #[case] key: &str,
    #[case] value: Value,
    #[case] rule: &str,
) {
    let mut metadata = metadata();
    metadata["metaData"][key] = value;
    let report = inspect(&[protocol(), metadata]);
    assert!(
        finding(&report, rule, DiagnosticKind::Violation),
        "{report:#?}"
    );
}

#[rstest]
#[case::not_json("{", "metadata.schema.json", DiagnosticKind::Violation)]
#[case::wrong_root(
    r#"{"type":"array","fields":[]}"#,
    "metadata.schema.serialization",
    DiagnosticKind::Violation
)]
#[case::missing_type(
    r#"{"type":"struct","fields":[{"name":"x","nullable":true,"metadata":{}}]}"#,
    "metadata.schema.serialization",
    DiagnosticKind::Violation
)]
#[case::invalid_decimal(
    r#"{"type":"struct",
    "fields":[{"name":"x",
    "type":"decimal(50,2)",
    "nullable":true,
    "metadata":{}}]}"#,
    "metadata.schema.type",
    DiagnosticKind::Violation
)]
#[case::future_type(
    r#"{"type":"struct","fields":[{"name":"x","type":"future","nullable":true,"metadata":{}}]}"#,
    "metadata.schema.type",
    DiagnosticKind::Blocked
)]
#[case::duplicate_json(
    r#"{"type":"struct","fields":[],"fields":[]}"#,
    "metadata.schema.json",
    DiagnosticKind::Blocked
)]
fn embedded_schema_errors_do_not_disappear(
    #[case] text: &str,
    #[case] rule: &str,
    #[case] kind: DiagnosticKind,
) {
    let mut metadata = metadata();
    metadata["metaData"]["schemaString"] = json!(text);
    let report = inspect(&[protocol(), metadata]);
    assert!(finding(&report, rule, kind), "{report:#?}");
}

#[rstest]
#[case::nested_struct(json!({"type":"struct",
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
    let mut metadata = metadata();
    metadata["metaData"]["schemaString"] = json!(schema.to_string());
    let report = inspect(&[protocol(), metadata]);
    assert!(
        finding(&report, "metadata.schema.names", DiagnosticKind::Violation),
        "{report:#?}"
    );
}

#[rstest]
#[case::missing(json!(["absent"]))]
#[case::duplicate(json!(["id","ID"]))]
fn partition_columns_resolve_to_distinct_top_level_fields(#[case] partitions: Value) {
    let mut metadata = metadata();
    metadata["metaData"]["partitionColumns"] = partitions;
    let report = inspect(&[protocol(), metadata]);
    assert!(
        finding(
            &report,
            "metadata.schema.partitions",
            DiagnosticKind::Violation
        ),
        "{report:#?}"
    );
}

#[rstest]
#[case::timestamp("timestamp_ntz")]
#[case::variant("variant")]
#[case::file("file")]
fn schema_types_require_protocol_features(#[case] dtype: &str) {
    let mut schema = schema();
    schema["fields"][0]["type"] = json!(dtype);
    let mut metadata = metadata();
    metadata["metaData"]["schemaString"] = json!(schema.to_string());
    let report = inspect(&[protocol(), metadata]);
    assert!(
        finding(&report, "metadata.feature.use", DiagnosticKind::Violation),
        "{report:#?}"
    );
}

#[rstest]
#[case::boolean(
    "delta.enableDeletionVectors",
    "truthy",
    "metadata.property.syntax",
    DiagnosticKind::Violation
)]
#[case::integer(
    "delta.checkpointInterval",
    "0",
    "metadata.property.syntax",
    DiagnosticKind::Violation
)]
#[case::mapping(
    "delta.columnMapping.mode",
    "other",
    "metadata.property.syntax",
    DiagnosticKind::Violation
)]
#[case::feature_use(
    "delta.enableDeletionVectors",
    "true",
    "metadata.feature.use",
    DiagnosticKind::Violation
)]
#[case::reserved(
    "delta.futureSetting",
    "enabled",
    "metadata.property.unknown",
    DiagnosticKind::Blocked
)]
fn known_property_syntax_and_feature_use_are_distinct(
    #[case] key: &str,
    #[case] value: &str,
    #[case] rule: &str,
    #[case] kind: DiagnosticKind,
) {
    let mut metadata = metadata();
    metadata["metaData"]["configuration"][key] = json!(value);
    let report = inspect(&[protocol(), metadata]);
    assert!(finding(&report, rule, kind), "{report:#?}");
}

#[test]
fn custom_configuration_and_opaque_user_domains_are_accepted() {
    let mut metadata = metadata();
    metadata["metaData"]["configuration"]["company.setting"] = json!("opaque");
    let report = inspect(&[
        modern(&[], &["domainMetadata"]),
        metadata,
        json!({"domainMetadata":{"domain":"company.domain",
                    "configuration":"not JSON",
                    "removed":false}}),
    ]);
    assert!(!report.has_violations(), "{}", report.to_text());
    evaluated(&report, "metadata.property.syntax");
    evaluated(&report, "metadata.domain.fields");
}

#[rstest]
#[case::unknown(
    "delta.future",
    "opaque",
    "metadata.domain.unknown",
    DiagnosticKind::Blocked
)]
#[case::malformed(
    "delta.rowTracking",
    "{",
    "metadata.domain.json",
    DiagnosticKind::Violation
)]
#[case::duplicate_keys(
    "delta.rowTracking",
    r#"{"rowIdHighWaterMark":0,"rowIdHighWaterMark":1}"#,
    "metadata.domain.json",
    DiagnosticKind::Blocked
)]
#[case::watermark_type(
    "delta.rowTracking",
    r#"{"rowIdHighWaterMark":"1"}"#,
    "metadata.domain.rowTracking",
    DiagnosticKind::Violation
)]
fn system_domains_have_individual_contracts(
    #[case] domain: &str,
    #[case] config: &str,
    #[case] rule: &str,
    #[case] kind: DiagnosticKind,
) {
    let report = inspect(&[
        modern(&[], &["domainMetadata", "rowTracking"]),
        metadata(),
        json!({"domainMetadata":{"domain":domain,"configuration":config,"removed":false}}),
    ]);
    assert!(finding(&report, rule, kind), "{report:#?}");
}

#[rstest]
#[case::protocol(protocol())]
#[case::metadata(metadata())]
#[case::transaction(json!({"txn":{"appId":"app","version":1}}))]
#[case::domain(json!({"domainMetadata":{"domain":"user",
                    "configuration":"opaque",
                    "removed":false}}))]
fn duplicate_noncontent_action_keys_are_not_lost_to_reconciliation(#[case] duplicate: Value) {
    let report = inspect(&[protocol(), metadata(), duplicate.clone(), duplicate]);
    assert!(
        finding(&report, "metadata.action.unique", DiagnosticKind::Violation),
        "{report:#?}"
    );
}

#[rstest]
#[case::valid("id > 0 AND id IS NOT NULL", None)]
#[case::unknown_column("missing > 0",
         Some(("metadata.expression.resolution",
                 DiagnosticKind::Violation)))]
#[case::wrong_result("id + 1", Some(("metadata.expression.type", DiagnosticKind::Violation)))]
#[case::unknown_function("spark_only(id)",
         Some(("metadata.expression.coverage",
                 DiagnosticKind::Blocked)))]
#[case::trailing_tokens("id > 0 SELECT 1",
         Some(("metadata.expression.syntax",
                 DiagnosticKind::Blocked)))]
#[case::empty("", Some(("metadata.expression.syntax", DiagnosticKind::Violation)))]
fn constraints_parse_complete_sql_and_check_safe_subset(
    #[case] sql: &str,
    #[case] expected: Option<(&str, DiagnosticKind)>,
) {
    let mut metadata = metadata();
    metadata["metaData"]["configuration"]["delta.constraints.positive"] = json!(sql);
    let report = inspect(&[modern(&[], &["checkConstraints"]), metadata]);
    if let Some((rule, kind)) = expected {
        assert!(finding(&report, rule, kind), "{report:#?}");
    } else {
        assert!(!report.has_violations(), "{}", report.to_text());
        evaluated(&report, "metadata.expression.syntax");
        evaluated(&report, "metadata.expression.resolution");
        evaluated(&report, "metadata.expression.type");
    }
}

#[test]
fn mapping_checks_annotation_types_and_maximum_ids() {
    // GIVEN: an active mapped schema whose declared maximum is below its assigned column id.
    let mut schema = schema();
    schema["fields"][0]["metadata"] =
        json!({"delta.columnMapping.id":5,"delta.columnMapping.physicalName":"physical_id"});
    let mut metadata = metadata();
    metadata["metaData"]["schemaString"] = json!(schema.to_string());
    metadata["metaData"]["configuration"] =
        json!({"delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":"4"});
    // WHEN: the metadata group inspects the raw metadata.
    let report = inspect(&[modern(&["columnMapping"], &["columnMapping"]), metadata]);
    // THEN: it reports the allocation contradiction without relying on a Kernel write validator.
    assert!(
        finding(
            &report,
            "metadata.columnMapping.maxId",
            DiagnosticKind::Violation
        ),
        "{report:#?}"
    );
}

#[test]
fn feature_removal_and_application_version_rollback_are_not_blanket_banned() {
    // GIVEN: a table with an inactive writer feature and an application transaction.
    let first = [
        modern(&[], &["appendOnly"]),
        metadata(),
        json!({"txn":{"appId":"app","version":5}}),
    ];
    let second = [
        modern(&[], &[]),
        json!({"txn":{"appId":"app","version":-1}}),
    ];
    let encode = |actions: &[Value]| {
        actions
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n")
    };
    // WHEN: the selected commit removes that feature and rolls the application marker back.
    let report = inspect_commits(
        &[
            RawCommit::new(0, encode(&first)),
            RawCommit::new(1, encode(&second)),
        ],
        1,
        &Config::default(),
    )
    .unwrap();
    // THEN: metadata validation invents neither a feature-drop ban nor txn monotonicity.
    assert!(!report.has_violations(), "{}", report.to_text());
    evaluated(&report, "metadata.txn.fields");
    evaluated(&report, "metadata.protocol.version");
    assert!(finding(
        &report,
        "metadata.protocol.drop",
        DiagnosticKind::Blocked
    ));
}

#[test]
fn incomplete_history_cannot_prove_missing_protocol_or_domain() {
    // GIVEN: the supplied history starts at version one with clustering declared but no domain.
    let actions = [modern(&[], &["clustering", "domainMetadata"]), metadata()];
    let commit = RawCommit::new(
        1,
        actions
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n"),
    );
    // WHEN: the inspector cannot reconstruct the state at version zero.
    let report = inspect_commits(&[commit], 1, &Config::default()).unwrap();
    // THEN: the absent domain is incomplete evidence, not a demonstrated corruption.
    assert!(
        finding(
            &report,
            "metadata.domain.clustering",
            DiagnosticKind::Blocked
        ),
        "{report:#?}"
    );
    assert!(
        !report
            .findings()
            .iter()
            .any(|f| f.kind == DiagnosticKind::Violation),
        "{report:#?}"
    );
}

#[rstest]
#[case::increasing(100, 101, true, None)]
#[case::equal(100, 100, true, Some(DiagnosticKind::Violation))]
#[case::decreasing(100, 99, true, Some(DiagnosticKind::Violation))]
#[case::enable_above_modification_time(100, 101, false, None)]
#[case::enable_at_modification_time(100, 100, false, Some(DiagnosticKind::Violation))]
fn timestamp_order_uses_the_required_predecessor_clock(
    #[case] previous: i64,
    #[case] current: i64,
    #[case] previously_enabled: bool,
    #[case] expected: Option<DiagnosticKind>,
) {
    // GIVEN: the preceding commit has either an enabled ICT or a storage modification time.
    let protocol = modern(&[], &["inCommitTimestamp"]);
    let mut previous_metadata = metadata();
    if previously_enabled {
        previous_metadata["metaData"]["configuration"]["delta.enableInCommitTimestamps"] =
            json!("true");
    }
    let first_actions = [
        json!({"commitInfo":{"inCommitTimestamp":previous}}),
        protocol,
        previous_metadata,
    ];
    let encode = |actions: &[Value]| {
        actions
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n")
    };
    let mut first = RawCommit::new(0, encode(&first_actions));
    first.last_modified = Some(previous);
    let mut second = vec![json!({"commitInfo":{"inCommitTimestamp":current}})];
    if !previously_enabled {
        let mut current_metadata = metadata();
        current_metadata["metaData"]["configuration"] = json!({
            "delta.enableInCommitTimestamps":"true",
            "delta.inCommitTimestampEnablementVersion":"1",
            "delta.inCommitTimestampEnablementTimestamp":current.to_string()
        });
        second.push(current_metadata);
    }
    // WHEN: the selected commit is checked against its immediate predecessor.
    let report = inspect_commits(
        &[first, RawCommit::new(1, encode(&second))],
        1,
        &Config::default(),
    )
    .unwrap();
    // THEN: only a strictly increasing timestamp satisfies the observed clock bound.
    if let Some(kind) = expected {
        assert!(
            finding(&report, "metadata.timestamp.history", kind),
            "{report:#?}"
        );
    } else {
        assert!(report.is_success(), "{report:#?}");
        evaluated(&report, "metadata.timestamp.history");
    }
}

#[test]
fn enabling_timestamps_without_storage_time_reports_only_missing_clock_evidence() {
    // GIVEN: version zero predates ICT and its file modification time was not supplied.
    let first = RawCommit::new(
        0,
        [protocol(), metadata()]
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n"),
    );
    let mut current_metadata = metadata();
    current_metadata["metaData"]["configuration"] = json!({
        "delta.enableInCommitTimestamps":"true", "delta.inCommitTimestampEnablementVersion":"1",
        "delta.inCommitTimestampEnablementTimestamp":"100"
    });
    let actions = [
        json!({"commitInfo":{"inCommitTimestamp":100}}),
        modern(&[], &["inCommitTimestamp"]),
        current_metadata,
    ];
    // WHEN: an ICT enablement commit is inspected using in-memory raw evidence.
    let second = RawCommit::new(
        1,
        actions
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n"),
    );
    let report = inspect_commits(&[first, second], 1, &Config::default()).unwrap();
    // THEN: missing storage evidence limits the check without demonstrating invalidity.
    assert!(
        finding(
            &report,
            "metadata.timestamp.history",
            DiagnosticKind::Blocked
        ),
        "{report:#?}"
    );
    assert!(
        !report
            .findings()
            .iter()
            .any(|f| f.kind == DiagnosticKind::Violation),
        "{report:#?}"
    );
}

#[test]
fn catalog_transaction_identifier_cannot_repeat_across_commits() {
    // GIVEN: a catalog-managed table whose preceding commit used the identifier "transaction".
    let mut metadata = metadata();
    metadata["metaData"]["configuration"]["delta.enableInCommitTimestamps"] = json!("true");
    let actions = [
        json!({"commitInfo":{"inCommitTimestamp":100,"txnId":"transaction"}}),
        modern(
            &["catalogManaged"],
            &["catalogManaged", "inCommitTimestamp"],
        ),
        metadata,
    ];
    let first = RawCommit::new(
        0,
        actions
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n"),
    );
    // WHEN: the selected commit repeats the catalog transaction identifier.
    let second = RawCommit::new(
        1,
        json!({"commitInfo":{"inCommitTimestamp":101,"txnId":"transaction"}}).to_string(),
    );
    let report = inspect_commits(&[first, second], 1, &Config::default()).unwrap();
    // THEN: uniqueness fails even though the timestamp is correctly increasing.
    assert!(
        finding(&report, "metadata.commitInfo", DiagnosticKind::Violation),
        "{report:#?}"
    );
    assert!(
        !finding(
            &report,
            "metadata.timestamp.history",
            DiagnosticKind::Violation
        ),
        "{report:#?}"
    );
}

#[rstest]
#[case::version(json!({"appId":"a","version":"bad"}), "version")]
#[case::last_updated(json!({"appId":"a","version":1,"lastUpdated":"bad"}), "lastUpdated")]
fn surviving_transactions_retain_raw_field_validation(
    #[case] transaction: Value,
    #[case] invalid_field: &str,
    #[values(false, true)] replaced: bool,
) {
    // GIVEN: a malformed transaction marker was recorded in an earlier commit.
    let first = [protocol(), metadata(), json!({"txn":transaction})];
    let mut selected = vec![json!({"commitInfo":{}})];
    if replaced {
        selected.push(json!({"txn":{"appId":"a","version":2}}));
    }
    let encode = |actions: &[Value]| {
        actions
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n")
    };
    // WHEN: the selected version retains that marker or replaces it with a valid marker.
    let report = inspect_commits(
        &[
            RawCommit::new(0, encode(&first)),
            RawCommit::new(1, encode(&selected)),
        ],
        1,
        &Config::default(),
    )
    .unwrap();
    // THEN: only the surviving malformed state is invalid, with its original field location.
    if replaced {
        assert!(!report.has_violations(), "{}", report.to_text());
        evaluated(&report, "metadata.txn.fields");
    } else {
        assert!(
            report.findings().iter().any(|finding| {
                finding.rule == "metadata.txn.fields"
                    && finding.kind == DiagnosticKind::Violation
                    && finding
                        .primary
                        .as_ref()
                        .is_some_and(|origin| origin.source.version == 0)
                    && finding.primary.as_ref().is_some_and(|origin| {
                        origin.source.source == "00000000000000000000.json"
                            && origin.source.first_line == 3
                            && origin.path
                                == vec![
                                    PathSegment::Key("txn".into()),
                                    PathSegment::Key(invalid_field.into()),
                                ]
                    })
            }),
            "{report:#?}"
        );
    }
}

#[rstest]
#[case::date(json!("date"))]
#[case::array(json!({"type":"array","elementType":"long","containsNull":true}))]
#[case::nested_struct(json!({"type":"struct",
                "fields":[{"name":"value",
                        "type":"long",
                        "nullable":true,
                        "metadata":{}}]}))]
fn expression_result_compatibility_requires_a_supported_target(
    #[case] target_type: Value,
    #[values("delta.generationExpression", "CURRENT_DEFAULT", "EXISTS_DEFAULT")] annotation: &str,
) {
    // GIVEN: an expression annotation targets a date or complex column outside the safe subset.
    let mut schema = schema();
    schema["fields"].as_array_mut().unwrap().push(json!({
        "name":"generated", "type":target_type, "nullable":true, "metadata":{annotation:"1"}
    }));
    let mut metadata = metadata();
    metadata["metaData"]["schemaString"] = json!(schema.to_string());
    // WHEN: the inspector resolves a numeric expression against the unsupported target type.
    let report = inspect(&[
        modern(&[], &["generatedColumns", "allowColumnDefaults"]),
        metadata,
    ]);
    // THEN: it reports incomplete compatibility checking instead of silently passing.
    assert!(
        finding(&report, "metadata.expression.type", DiagnosticKind::Blocked),
        "{report:#?}"
    );
    assert!(
        !report
            .findings()
            .iter()
            .any(|finding| finding.kind == DiagnosticKind::Violation),
        "{report:#?}"
    );
}

#[rstest]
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
    #[case] target_type: &str,
    #[case] source_type: &str,
    #[case] sql: &str,
    #[case] incomplete: bool,
    #[values("delta.generationExpression", "CURRENT_DEFAULT", "EXISTS_DEFAULT")] annotation: &str,
) {
    // GIVEN: an expression assigns a numeric result to a column with a specific numeric type.
    let mut schema = schema();
    schema["fields"][0]["type"] = json!(source_type);
    schema["fields"].as_array_mut().unwrap().push(json!({
        "name":"result", "type":target_type, "nullable":true, "metadata":{annotation:sql}
    }));
    let mut metadata = metadata();
    metadata["metaData"]["schemaString"] = json!(schema.to_string());
    // WHEN: the metadata inspector checks result compatibility without a Spark coercion analyzer.
    let report = inspect(&[
        modern(&[], &["generatedColumns", "allowColumnDefaults"]),
        metadata,
    ]);
    // THEN: matching direct columns pass; unestablished literal, arithmetic and coercion types do
    // not.
    if incomplete {
        assert!(
            finding(&report, "metadata.expression.type", DiagnosticKind::Blocked),
            "{report:#?}"
        );
        assert!(
            !report
                .findings()
                .iter()
                .any(|finding| finding.kind == DiagnosticKind::Violation),
            "{report:#?}"
        );
    } else {
        assert!(!report.has_violations(), "{}", report.to_text());
        evaluated(&report, "metadata.expression.type");
    }
}

#[rstest]
#[case::canonical("c6beb08b-75bc-4ab7-86b8-5a465cf204c0", None)]
#[case::compact("c6beb08b75bc4ab786b85a465cf204c0", None)]
#[case::misplaced(
    "c6beb08-b75bc4ab7-86b8-5a46-5cf204c0",
    Some(DiagnosticKind::Violation)
)]
#[case::extra(
    "c6beb08b--75bc-4ab7-86b8-5a465cf204c0",
    Some(DiagnosticKind::Violation)
)]
#[case::leading("-c6beb08b75bc4ab786b85a465cf204c0", Some(DiagnosticKind::Violation))]
#[case::braced(
    "{c6beb08b-75bc-4ab7-86b8-5a465cf204c0}",
    Some(DiagnosticKind::Blocked)
)]
fn guid_spelling_preserves_hyphen_positions(
    #[case] id: &str,
    #[case] expected: Option<DiagnosticKind>,
) {
    let mut metadata = metadata();
    metadata["metaData"]["id"] = json!(id);
    let report = inspect(&[protocol(), metadata]);
    if let Some(kind) = expected {
        assert!(finding(&report, "metadata.id", kind), "{report:#?}");
    } else {
        assert!(!report.has_violations(), "{}", report.to_text());
        evaluated(&report, "metadata.id");
    }
}

fn evaluated(report: &Report, rule: &str) {
    assert!(
        report.coverage().iter().any(|coverage| {
            coverage.rule == rule && coverage.disposition == Disposition::Evaluated
        }),
        "{rule} must be evaluated: {}",
        report.to_text()
    );
}
