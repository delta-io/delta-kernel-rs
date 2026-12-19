use std::error::Error as _;

use rstest::rstest;
use serde_json::{Value, json};

use super::*;
use crate::Error;
use crate::error::DeltaErrorCondition;
use crate::expressions::column_name;
use crate::schema::{ArrayType, schema};
use crate::transaction::SchemaOperation;
use crate::transaction::schema_evolution::evolve_table_config;
use crate::unit_test_utils::{MockProtocolBuilder, MockTableConfigurationBuilder};

fn data_type(name: &str) -> DataType {
    serde_json::from_value(json!(name)).unwrap()
}

fn recording(name: &str, data_type: impl Into<DataType>, type_changes: Value) -> StructField {
    let type_changes_key = ColumnMetadataKey::TypeChanges.as_ref();
    StructField::nullable(name, data_type)
        .add_metadata([(type_changes_key, MetadataValue::Other(type_changes))])
}

fn load(
    field: StructField,
    features: impl IntoIterator<Item = TableFeature>,
) -> Result<TableConfiguration> {
    MockTableConfigurationBuilder::new()
        .with_schema(StructType::try_new([field]).unwrap())
        .with_protocol(MockProtocolBuilder::new().with_features(features).build())
        .try_build()
}

#[test]
fn protocol_widenings_are_exactly_the_type_widening_feature_list() {
    // GIVEN: primitive types and the widenings the type widening protocol lists between them.
    let types = [
        "byte",
        "short",
        "integer",
        "long",
        "float",
        "double",
        "date",
        "timestamp",
        "timestamp_ntz",
        "string",
        "boolean",
        "binary",
        "decimal(5,2)",
        "decimal(7,2)",
        "decimal(7,4)",
        "decimal(10,0)",
        "decimal(20,0)",
    ];
    let widenings = [
        ("byte", "short"),
        ("byte", "integer"),
        ("byte", "long"),
        ("byte", "double"),
        ("byte", "decimal(10,0)"),
        ("byte", "decimal(20,0)"),
        ("short", "integer"),
        ("short", "long"),
        ("short", "double"),
        ("short", "decimal(10,0)"),
        ("short", "decimal(20,0)"),
        ("integer", "long"),
        ("integer", "double"),
        ("integer", "decimal(10,0)"),
        ("integer", "decimal(20,0)"),
        ("long", "decimal(20,0)"),
        ("float", "double"),
        ("date", "timestamp_ntz"),
        ("decimal(5,2)", "decimal(7,2)"),
        ("decimal(5,2)", "decimal(7,4)"),
        ("decimal(10,0)", "decimal(20,0)"),
    ];
    // WHEN: every ordered pair of types is checked.
    // THEN: exactly the listed widenings and identity changes are allowed.
    for from in types {
        for to in types {
            let expected = from == to || widenings.contains(&(from, to));
            let allowed = is_allowed_type_change(&data_type(from), &data_type(to));
            assert_eq!(allowed, expected, "{from} -> {to}");
        }
    }
    // Identity changes of non-primitive types, which writers may record, are allowed too.
    assert!(is_allowed_type_change(
        &data_type("variant"),
        &data_type("variant")
    ));
}

fn change(from: &str, to: &str, field_path: Option<&str>) -> Value {
    let mut entry = json!({"fromType": from, "toType": to});
    if let Some(field_path) = field_path {
        entry["fieldPath"] = json!(field_path);
    }
    json!([entry])
}

#[test]
fn readable_type_changes_load() {
    let type_changes = json!([
        {"fromType": "byte", "toType": "integer"},
        {"fromType": "integer", "toType": "long", "tableVersion": 1},
        {"fromType": "char(3)", "toType": "varchar(5)"},
    ]);
    let field = recording("a", DataType::LONG, type_changes);
    load(field, Some(TableFeature::TypeWidening)).unwrap();
}

#[test]
fn empty_type_changes_load() {
    let field = recording("a", DataType::LONG, json!([]));
    load(field, Some(TableFeature::TypeWidening)).unwrap();
}

#[rstest]
#[case::tinyint("TinyInt", Some(DataType::BYTE))]
#[case::byte("byte", Some(DataType::BYTE))]
#[case::smallint("SMALLINT", Some(DataType::SHORT))]
#[case::short("short", Some(DataType::SHORT))]
#[case::int(" int ", Some(DataType::INTEGER))]
#[case::integer("integer", Some(DataType::INTEGER))]
#[case::bigint("BIGINT", Some(DataType::LONG))]
#[case::long("long", Some(DataType::LONG))]
#[case::float("float", Some(DataType::FLOAT))]
#[case::real("Real", Some(DataType::FLOAT))]
#[case::double("DOUBLE", Some(DataType::DOUBLE))]
#[case::boolean("boolean", Some(DataType::BOOLEAN))]
#[case::string("String", Some(DataType::STRING))]
#[case::char("char(3)", Some(DataType::STRING))]
#[case::character("CHARACTER(3)", Some(DataType::STRING))]
#[case::varchar("varchar( 5 )", Some(DataType::STRING))]
#[case::binary("binary", Some(DataType::BINARY))]
#[case::date("date", Some(DataType::DATE))]
#[case::timestamp("timestamp", Some(DataType::TIMESTAMP))]
#[case::timestamp_ltz("TIMESTAMP_LTZ", Some(DataType::TIMESTAMP))]
#[case::timestamp_ntz("timestamp_ntz", Some(DataType::TIMESTAMP_NTZ))]
#[case::bare_numeric("numeric", Some(DataType::decimal(10, 0).unwrap()))]
#[case::decimal_precision("decimal(12)", Some(DataType::decimal(12, 0).unwrap()))]
#[case::decimal_spaced("DECIMAL (10, 2)", Some(DataType::decimal(10, 2).unwrap()))]
#[case::dec("dec(7,2)", Some(DataType::decimal(7, 2).unwrap()))]
#[case::unknown_name("int32", None)]
#[case::char_without_length("char", None)]
#[case::varchar_with_a_name("varchar(n)", None)]
#[case::unclosed("varchar(5", None)]
#[case::int_with_arguments("int(5)", None)]
#[case::decimal_with_three_arguments("decimal(10,2,1)", None)]
#[case::decimal_out_of_range("decimal(39,0)", None)]
#[case::nested_type("array<int>", None)]
fn type_names_parse_like_spark_sql(#[case] name: &str, #[case] expected: Option<DataType>) {
    assert_eq!(parse_type_name(name), expected);
}

#[rstest]
#[case::not_an_array(json!("x"), "non-array")]
#[case::missing_to_type(json!([{"fromType": "integer"}]), "missing field `toType`")]
#[case::not_a_type_name(change("int32", "long", None), "invalid")]
#[case::char_without_length(change("char(n)", "string", None), "invalid")]
#[case::varchar_without_paren(change("varchar(5", "string", None), "invalid")]
fn malformed_type_changes_fail_to_load(#[case] type_changes: Value, #[case] expected: &str) {
    // GIVEN: a field whose `delta.typeChanges` is not an array, or holds an entry that
    // can't be read.
    let type_changes = match type_changes {
        Value::String(value) => MetadataValue::String(value),
        other => MetadataValue::Other(other),
    };
    let field = StructField::nullable("a", DataType::LONG)
        .add_metadata([(ColumnMetadataKey::TypeChanges.as_ref(), type_changes)]);
    // WHEN: a type widening table with that field is loaded.
    let error = load(field, Some(TableFeature::TypeWidening)).unwrap_err();
    // THEN: the load fails with a schema error that names the problem.
    let Error::Kernel(error) = error else {
        panic!("expected a Kernel error, got {error:?}");
    };
    let KernelError::Schema(message) = error.without_backtrace() else {
        panic!("expected a schema error, got {error:?}");
    };
    assert!(message.contains(expected), "unexpected error: {message}");
}

fn assert_unsupported_type_change(error: Error, path: &[&str], from: DataType, to: DataType) {
    let Error::Delta(error) = error else {
        panic!("expected a Delta error, got {error:?}");
    };
    assert_eq!(
        error.condition(),
        DeltaErrorCondition::DeltaUnsupportedTypeChangeInSchema
    );
    let source =
        (error.source().unwrap().downcast_ref::<KernelError>()).map(KernelError::without_backtrace);
    let Some(KernelError::UnsupportedTypeChange {
        field_path,
        from_type,
        to_type,
    }) = source
    else {
        panic!("expected an unsupported type change, got {source:?}");
    };
    assert_eq!(*field_path, ColumnName::new(path.iter().copied()));
    assert_eq!((**from_type).clone(), from);
    assert_eq!((**to_type).clone(), to);
}

#[rstest]
#[case::narrowing(None, "long", "integer", &["a"])]
#[case::preview_narrow_decimal(None, "byte", "decimal(4,1)", &["a"])]
#[case::long_to_double(None, "long", "double", &["a"])]
#[case::array_element(Some("element"), "string", "integer", &["a", "element"])]
#[case::map_key(Some("key"), "string", "integer", &["a", "key"])]
#[case::map_value(Some("value"), "string", "integer", &["a", "value"])]
#[case::nested_map_value(Some("element.value"), "string", "integer", &["a", "element", "value"])]
fn unsupported_type_changes_fail_to_load(
    #[case] field_path: Option<&str>,
    #[case] from: &str,
    #[case] to: &str,
    #[case] path: &[&str],
    #[values(
        vec![TableFeature::TypeWidening],
        vec![TableFeature::TypeWideningPreview],
        vec![TableFeature::TypeWidening, TableFeature::IcebergCompatV2]
    )]
    features: Vec<TableFeature>,
) {
    // GIVEN: field `a` records a change the protocol doesn't allow, optionally at a `fieldPath`
    // inside it.
    let field = recording("a", DataType::LONG, change(from, to, field_path));
    // WHEN: a table with stable or preview type widening, possibly also IcebergCompatV2, is loaded.
    let error = load(field, features).unwrap_err();
    // THEN: it fails with DELTA_UNSUPPORTED_TYPE_CHANGE_IN_SCHEMA, whose typed source names the
    // owning field joined with the `fieldPath` segments, and both types.
    assert_unsupported_type_change(error, path, data_type(from), data_type(to));
}

#[rstest]
#[case::varchar("varchar(5)", "integer", DataType::STRING, DataType::INTEGER)]
#[case::bigint_int("BIGINT", "INT", DataType::LONG, DataType::INTEGER)]
#[case::double_real("double", "REAL", DataType::DOUBLE, DataType::FLOAT)]
#[case::numeric_dec(
    "NUMERIC(7,2)", "DEC(5,2)", DataType::decimal(7, 2).unwrap(), DataType::decimal(5, 2).unwrap()
)]
fn unsupported_changes_with_type_name_aliases_report_the_parsed_types(
    #[case] from: &str,
    #[case] to: &str,
    #[case] from_type: DataType,
    #[case] to_type: DataType,
) {
    // GIVEN: field `a` records a change the protocol doesn't allow, written with type name aliases.
    let field = recording("a", DataType::INTEGER, change(from, to, None));
    // WHEN: the type widening table is loaded.
    let error = load(field, Some(TableFeature::TypeWidening)).unwrap_err();
    // THEN: the rejected change's source reports the types the aliases name.
    assert_unsupported_type_change(error, &["a"], from_type, to_type);
}

#[test]
fn unsupported_type_change_of_a_struct_in_an_array_names_the_nested_field() {
    // GIVEN: struct field `x`, inside the elements of array `a`, records `long -> integer`.
    let x = recording("x", DataType::INTEGER, change("long", "integer", None));
    let element = StructType::try_new([x]).unwrap();
    let field = StructField::nullable("a", ArrayType::new(element, true));
    // WHEN: the type widening table is loaded.
    let error = load(field, Some(TableFeature::TypeWidening)).unwrap_err();
    // THEN: the rejected change's path is `a.element.x`.
    assert_unsupported_type_change(
        error,
        &["a", "element", "x"],
        DataType::LONG,
        DataType::INTEGER,
    );
}

#[rstest]
fn only_tables_supporting_type_widening_are_checked(
    #[values(TableFeature::TypeWidening, TableFeature::TypeWideningPreview)] feature: TableFeature,
) {
    // GIVEN: field `a` records `long -> integer`, which the protocol doesn't allow.
    let field = || recording("a", DataType::INTEGER, change("long", "integer", None));
    // WHEN: the table's protocol supports neither type widening feature.
    // THEN: the annotation isn't checked and the table loads.
    load(field(), None).unwrap();
    // WHEN: the protocol supports stable or preview type widening.
    // THEN: the load fails with DELTA_UNSUPPORTED_TYPE_CHANGE_IN_SCHEMA.
    let error = load(field(), Some(feature)).unwrap_err();
    assert_unsupported_type_change(error, &["a"], DataType::LONG, DataType::INTEGER);
}

fn table_for_change(features: &[TableFeature], properties: &[(&str, &str)]) -> TableConfiguration {
    MockTableConfigurationBuilder::new()
        .with_schema(schema! {
            nullable "i": INTEGER,
            nullable "p": SHORT,
            nullable "s": { nullable "x": SHORT },
            nullable "arr": [ nullable BYTE ],
        })
        .with_partition_columns(["p"])
        .with_protocol(
            MockProtocolBuilder::new()
                .with_features(features.iter().cloned())
                .build(),
        )
        .with_properties(properties)
        .build()
}

const TYPE_WIDENING_ENABLED: (&str, &str) = ("delta.enableTypeWidening", "true");

fn data_type_of_s() -> DataType {
    StructType::try_new([StructField::nullable("x", DataType::SHORT)])
        .unwrap()
        .into()
}

#[rstest]
#[case::top_level(&["i"], DataType::INTEGER, DataType::LONG, true)]
#[case::nested_field(&["s", "x"], DataType::SHORT, DataType::DOUBLE, true)]
#[case::array_element(&["arr", "element"], DataType::BYTE, DataType::INTEGER, true)]
#[case::identity(&["i"], DataType::INTEGER, DataType::INTEGER, true)]
#[case::narrowing(&["i"], DataType::INTEGER, DataType::SHORT, false)]
#[case::not_a_widening(&["i"], DataType::INTEGER, DataType::STRING, false)]
#[case::non_primitive(&["s"], data_type_of_s(), DataType::LONG, false)]
#[case::partition_column(&["p"], DataType::SHORT, DataType::INTEGER, true)]
#[case::caller_old_type_decides(&["i"], DataType::SHORT, DataType::LONG, true)]
#[case::column_not_looked_up(&["missing"], DataType::INTEGER, DataType::LONG, true)]
fn type_change_follows_the_protocol_list(
    #[case] column: &[&str],
    #[case] old_type: DataType,
    #[case] new_type: DataType,
    #[case] allowed: bool,
) {
    // GIVEN: a table with stable type widening enabled, partitioned by `p`, whose `i` is an
    // integer column.
    let table = table_for_change(&[TableFeature::TypeWidening], &[TYPE_WIDENING_ENABLED]);
    // WHEN: a type change of `column` from the caller's `old_type` to `new_type` is checked.
    let change = SchemaOperation::ChangeType {
        column: ColumnName::new(column.iter().copied()),
        old_type,
        new_type,
    };
    // THEN: it is allowed when the protocol allows `old_type -> new_type`, including on the
    // partition column, whatever the table's schema says about `column`.
    assert_eq!(table.is_schema_operation_allowed(&change), allowed);
}

#[rstest]
#[case::not_enabled(&[TableFeature::TypeWidening], &[])]
#[case::disabled(&[TableFeature::TypeWidening], &[("delta.enableTypeWidening", "false")])]
#[case::preview_only(&[TableFeature::TypeWideningPreview], &[TYPE_WIDENING_ENABLED])]
#[case::unsupported(&[], &[TYPE_WIDENING_ENABLED])]
fn type_change_requires_enabled_stable_type_widening(
    #[case] features: &[TableFeature],
    #[case] properties: &[(&str, &str)],
) {
    // GIVEN: a table without stable type widening enabled.
    let table = table_for_change(features, properties);
    // WHEN: the `integer -> long` widening of column `i` is checked.
    let change = SchemaOperation::ChangeType {
        column: ColumnName::new(["i"]),
        old_type: DataType::INTEGER,
        new_type: DataType::LONG,
    };
    // THEN: it is not allowed.
    assert!(!table.is_schema_operation_allowed(&change));
}

#[test]
fn other_operations_are_left_to_the_transaction_build() {
    // GIVEN: a table without type widening.
    let table = table_for_change(&[], &[]);
    // WHEN: a nullability change of a column that doesn't exist is checked.
    let change = SchemaOperation::SetNullable {
        column: ColumnName::new(["missing"]),
    };
    // THEN: it is allowed, since only type changes are checked at analysis time.
    assert!(table.is_schema_operation_allowed(&change));
}

#[rstest]
#[case::no_iceberg(&[], true)]
#[case::iceberg_compat_v1(&[TableFeature::IcebergCompatV1], false)]
#[case::iceberg_compat_v2(&[TableFeature::IcebergCompatV2], false)]
#[case::iceberg_compat_v3(&[TableFeature::IcebergCompatV3], false)]
#[case::iceberg_native_v4_preview(&[TableFeature::IcebergNativeV4Preview], false)]
#[case::iceberg_native_v4(&[TableFeature::IcebergNativeV4], false)]
#[case::iceberg_native_v4_dev(&[TableFeature::IcebergNativeV4Dev], false)]
fn iceberg_tables_allow_only_iceberg_widenings(
    #[case] iceberg: &[TableFeature],
    #[case] delta_only_widening_allowed: bool,
) {
    // GIVEN: a table with stable type widening enabled whose protocol supports the `iceberg`
    // features, without enabling them.
    let features = [TableFeature::TypeWidening, TableFeature::ColumnMapping];
    let features: Vec<_> = features.iter().chain(iceberg).cloned().collect();
    let table = table_for_change(&features, &[TYPE_WIDENING_ENABLED]);
    let allowed = |new_type| {
        let change = SchemaOperation::ChangeType {
            column: ColumnName::new(["i"]),
            old_type: DataType::INTEGER,
            new_type,
        };
        table.is_schema_operation_allowed(&change)
    };
    // WHEN: column `i` is checked for `integer -> long`, which Iceberg allows, and for
    // `integer -> double`, which only Delta allows.
    // THEN: `integer -> long` is allowed, and `integer -> double` only without Iceberg support.
    assert!(allowed(DataType::LONG));
    assert_eq!(allowed(DataType::DOUBLE), delta_only_widening_allowed);
}

fn type_widening_table(features: &[TableFeature]) -> TableConfiguration {
    let i = StructField::not_null("i", DataType::INTEGER).with_metadata([("comment", "kept")]);
    let h = recording(
        "h",
        DataType::SHORT,
        json!([{"fromType": "byte", "toType": "short"}]),
    );
    MockTableConfigurationBuilder::new()
        .with_schema(schema! {
            (i),
            (h),
            nullable "p": SHORT,
            nullable "s": { nullable "x": SHORT },
            nullable "arr": [ nullable BYTE ],
            nullable "m": { INTEGER => nullable FLOAT },
        })
        .with_partition_columns(["p"])
        .with_protocol(
            MockProtocolBuilder::new()
                .with_features(features.iter().cloned())
                .build(),
        )
        .with_properties([("delta.enableTypeWidening", "true")])
        .build()
}

fn change_type(column: &[&str], old_type: DataType, new_type: DataType) -> SchemaOperation {
    let column = ColumnName::new(column.iter().copied());
    SchemaOperation::ChangeType {
        column,
        old_type,
        new_type,
    }
}

fn type_changes(schema: &StructType, field: &[&str]) -> Option<MetadataValue> {
    let path: Vec<String> = field.iter().map(ToString::to_string).collect();
    let metadata = schema.field_at_path(&path).metadata();
    metadata
        .get(ColumnMetadataKey::TypeChanges.as_ref())
        .cloned()
}

#[rstest]
#[case::top_level(&["i"], DataType::INTEGER, DataType::LONG, &["i"], json!([
    {"fromType": "integer", "toType": "long"},
]))]
#[case::case_insensitive(&["I"], DataType::INTEGER, DataType::LONG, &["i"], json!([
    {"fromType": "integer", "toType": "long"},
]))]
#[case::nested_field(&["s", "x"], DataType::SHORT, DataType::decimal(12, 2).unwrap(), &["s", "x"], json!([
    {"fromType": "short", "toType": "decimal(12,2)"},
]))]
#[case::array_element(&["arr", "element"], DataType::BYTE, DataType::SHORT, &["arr"], json!([
    {"fromType": "byte", "toType": "short", "fieldPath": "element"},
]))]
#[case::map_value(&["m", "value"], DataType::FLOAT, DataType::DOUBLE, &["m"], json!([
    {"fromType": "float", "toType": "double", "fieldPath": "value"},
]))]
#[case::partition_column(&["p"], DataType::SHORT, DataType::INTEGER, &["p"], json!([
    {"fromType": "short", "toType": "integer"},
]))]
#[case::appends_to_history(&["h"], DataType::SHORT, DataType::INTEGER, &["h"], json!([
    {"fromType": "byte", "toType": "short"},
    {"fromType": "short", "toType": "integer"},
]))]
fn type_change_is_recorded_on_the_nearest_struct_field(
    #[case] column: &[&str],
    #[case] old_type: DataType,
    #[case] new_type: DataType,
    #[case] field: &[&str],
    #[case] expected: serde_json::Value,
) {
    // GIVEN: a table with stable type widening enabled, where `h` already records one change
    let table = type_widening_table(&[TableFeature::TypeWidening]);

    // WHEN: a ChangeType widens a column, nested field, array element, or map value
    let (evolved, staged) =
        evolve_table_config(&table, vec![change_type(column, old_type, new_type)]).unwrap();

    // THEN: the change is appended to `delta.typeChanges` on the nearest enclosing struct field,
    // with `fieldPath` for an array or map position, and the commit check accepts the evolved
    // schema
    let schema = evolved.logical_schema();
    assert_eq!(
        type_changes(&schema, field),
        Some(MetadataValue::Other(expected))
    );
    check_staged_type_changes(&table.logical_schema(), &schema, &staged).unwrap();
}

#[test]
fn type_change_keeps_nullability_and_metadata() {
    // GIVEN: a NOT NULL column `i` with a `comment` annotation
    let table = type_widening_table(&[TableFeature::TypeWidening]);

    // WHEN: `i` is widened from integer to long
    let (evolved, _) = evolve_table_config(
        &table,
        vec![change_type(&["i"], DataType::INTEGER, DataType::LONG)],
    )
    .unwrap();

    // THEN: only the type changes; the field stays NOT NULL and keeps its annotation
    let schema = evolved.logical_schema();
    let field = schema.field("i").unwrap();
    assert_eq!(field.data_type(), &DataType::LONG);
    assert!(!field.is_nullable());
    assert_eq!(
        field.metadata().get("comment"),
        Some(&MetadataValue::String("kept".into()))
    );
}

#[rstest]
#[case::same_type(
    vec![change_type(&["i"], DataType::INTEGER, DataType::INTEGER)],
    &["i"],
    DataType::INTEGER
)]
#[case::added_column(
    vec![
        SchemaOperation::add_column(None, StructField::nullable("n", DataType::INTEGER)),
        change_type(&["n"], DataType::INTEGER, DataType::LONG),
    ],
    &["n"],
    DataType::LONG
)]
#[case::added_nested_field(
    vec![
        SchemaOperation::add_column(column_name!("s"), StructField::nullable("y", DataType::LONG)),
        change_type(&["s", "y"], DataType::LONG, DataType::INTEGER),
    ],
    &["s", "y"],
    DataType::INTEGER
)]
fn type_change_without_older_values_is_not_recorded(
    #[case] operations: Vec<SchemaOperation>,
    #[case] column: &[&str],
    #[case] expected_type: DataType,
) {
    // GIVEN: a table with stable type widening enabled
    let table = type_widening_table(&[TableFeature::TypeWidening]);

    // WHEN: a ChangeType keeps a column's type, or changes a column the same transaction adds,
    // so no data file holds values of the old type
    let (evolved, staged) = evolve_table_config(&table, operations).unwrap();

    // THEN: the column has the requested type, but nothing is recorded or staged for the commit
    // check
    let schema = evolved.logical_schema();
    let path: Vec<String> = column.iter().map(ToString::to_string).collect();
    assert_eq!(schema.field_at_path(&path).data_type(), &expected_type);
    assert_eq!(type_changes(&schema, column), None);
    assert!(staged.is_empty());
}

#[rstest]
#[case::narrowing(&[TableFeature::TypeWidening], &["i"], DataType::INTEGER, DataType::SHORT)]
#[case::not_a_widening(&[TableFeature::TypeWidening], &["i"], DataType::INTEGER, DataType::STRING)]
#[case::struct_column(
    &[TableFeature::TypeWidening],
    &["s"],
    DataType::from(schema! { nullable "x": SHORT }),
    DataType::LONG
)]
#[case::preview_only(&[TableFeature::TypeWideningPreview], &["i"], DataType::INTEGER, DataType::LONG)]
#[case::not_supported(&[], &["i"], DataType::INTEGER, DataType::LONG)]
fn disallowed_type_change_fails(
    #[case] features: &[TableFeature],
    #[case] column: &[&str],
    #[case] old_type: DataType,
    #[case] new_type: DataType,
) {
    // GIVEN: a table with stable type widening, preview type widening only, or no type widening
    let table = type_widening_table(features);

    // WHEN: a ChangeType is not a widening, targets a struct column, or the table
    // doesn't enable stable type widening
    let result = evolve_table_config(&table, vec![change_type(column, old_type, new_type)]);

    // THEN: it fails with Delta Spark's error class for a disallowed column type change
    let Err(Error::Delta(error)) = result else {
        panic!("expected a Delta error, got {result:?}");
    };
    assert_eq!(error.name(), "DELTA_UNSUPPORTED_ALTER_TABLE_CHANGE_COL_OP");
}

#[rstest]
fn iceberg_tables_reject_widenings_iceberg_does_not_allow(
    #[values(
        TableFeature::IcebergCompatV1,
        TableFeature::IcebergCompatV2,
        TableFeature::IcebergCompatV3,
        TableFeature::IcebergNativeV4Preview,
        TableFeature::IcebergNativeV4,
        TableFeature::IcebergNativeV4Dev
    )]
    iceberg: TableFeature,
) {
    // GIVEN: a type widening table whose protocol supports an IcebergCompat or icebergNativeV4
    // feature.
    let table = type_widening_table(&[TableFeature::TypeWidening, iceberg.clone()]);

    // WHEN: the `integer -> long` widening Iceberg allows is applied to column `i`.
    let (evolved, staged) = evolve_table_config(
        &table,
        vec![change_type(&["i"], DataType::INTEGER, DataType::LONG)],
    )
    .unwrap();

    // THEN: it is staged and recorded.
    assert_eq!(staged.len(), 1);
    assert_eq!(
        type_changes(&evolved.logical_schema(), &["i"]),
        Some(MetadataValue::Other(
            json!([{"fromType": "integer", "toType": "long"}])
        ))
    );

    // WHEN: the `integer -> double` widening only Delta allows is applied to column `i`.
    let result = evolve_table_config(
        &table,
        vec![change_type(&["i"], DataType::INTEGER, DataType::DOUBLE)],
    );

    // THEN: it fails with a schema error naming the Iceberg feature, the column and both types.
    let Err(Error::Kernel(error @ KernelError::Schema(_))) = result else {
        panic!("expected a schema error, got {result:?}");
    };
    assert_eq!(
        error.to_string(),
        format!(
            "Schema error: {iceberg} does not support type change on field 'i': integer -> double"
        )
    );
}

#[rstest]
#[case::stale_type(vec![change_type(&["i"], DataType::SHORT, DataType::LONG)], "its type is integer")]
#[case::stale_type_of_added_column(
    vec![
        SchemaOperation::add_column(None, StructField::nullable("n", DataType::INTEGER)),
        change_type(&["n"], DataType::LONG, DataType::DOUBLE),
    ],
    "its type is integer"
)]
#[case::missing_column(
    vec![change_type(&["missing"], DataType::INTEGER, DataType::LONG)],
    "does not exist"
)]
fn type_change_of_a_missing_column_or_from_a_stale_type_fails(
    #[case] operations: Vec<SchemaOperation>,
    #[case] expected_message: &str,
) {
    // GIVEN: a table with stable type widening enabled
    let table = type_widening_table(&[TableFeature::TypeWidening]);

    // WHEN: a ChangeType names a column that doesn't exist, or expects a type other than the one
    // the column has at that point, as when it was prepared against an older schema
    let error = evolve_table_config(&table, operations).unwrap_err();

    // THEN: building fails, naming the problem
    assert!(
        error.to_string().contains(expected_message),
        "unexpected error: {error}"
    );
}

#[test]
fn changing_a_type_twice_fails() {
    let table = type_widening_table(&[TableFeature::TypeWidening]);
    let operations = vec![
        change_type(&["i"], DataType::INTEGER, DataType::LONG),
        change_type(&["I"], DataType::LONG, DataType::DOUBLE),
    ];
    let error = evolve_table_config(&table, operations).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("more than once in a transaction"),
        "unexpected error: {error}"
    );
}

#[rstest]
#[case::staged_change(schema! { nullable "a": LONG, nullable "arr": [ nullable INTEGER ] }, true)]
#[case::added_column(
    schema! { nullable "a": LONG, nullable "arr": [ nullable INTEGER ], nullable "c": STRING },
    true
)]
#[case::staged_change_missing(
    schema! { nullable "a": INTEGER, nullable "arr": [ nullable INTEGER ] },
    false
)]
#[case::other_type(schema! { nullable "a": DOUBLE, nullable "arr": [ nullable INTEGER ] }, false)]
#[case::unstaged_change(schema! { nullable "a": LONG, nullable "arr": [ nullable LONG ] }, false)]
fn committed_types_must_match_the_staged_type_changes(
    #[case] committed: StructType,
    #[case] matches: bool,
) {
    // GIVEN: a read schema and one staged change of `a` from integer to long
    let read = schema! { nullable "a": INTEGER, nullable "arr": [ nullable INTEGER ] };
    let staged = [StagedTypeChange {
        column: column_name!("a"),
        from_type: DataType::INTEGER,
        to_type: DataType::LONG,
    }];

    // WHEN: the commit checks a committed schema against the staged change
    let result = check_staged_type_changes(&read, &committed, &staged);

    // THEN: it passes only if the committed types differ from the read types exactly by the
    // staged change, allowing added columns; any other difference is an internal error
    match result {
        Ok(()) => assert!(matches),
        Err(error) => assert!(
            !matches && matches!(error.without_backtrace(), KernelError::InternalError(_)),
            "unexpected error: {error}"
        ),
    }
}
