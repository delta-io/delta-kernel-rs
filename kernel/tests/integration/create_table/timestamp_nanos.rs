//! TimestampNanos and TimestampNanosNtz integration tests for the CreateTable API.
//!
//! Tests that creating a table with TimestampNanos or TimestampNanosNtz columns in the schema
//! automatically adds the `timestampNanos` feature to the protocol, and that
//! such columns interact correctly with other features (column mapping, variant).

use std::sync::Arc;

use delta_kernel::KernelError;
use delta_kernel::arrow::datatypes::{
    DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema, TimeUnit,
};
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::engine::arrow_conversion::TryFromArrow as _;
#[cfg(feature = "udt-in-dev")]
use delta_kernel::schema::{ArrayType, MapType, UserDefinedType};
use delta_kernel::schema::{DataType, StructField, StructType};
use delta_kernel::snapshot::Snapshot;
use delta_kernel::table_features::{
    ColumnMappingMode, TABLE_FEATURES_MIN_READER_VERSION, TABLE_FEATURES_MIN_WRITER_VERSION,
    TableFeature,
};
use delta_kernel::transaction::create_table::create_table;
use test_utils::{
    cm_properties, multiple_nanots_ntz_schema, multiple_nanots_schema, nested_nanots_ntz_schema,
    nested_nanots_schema, test_table_setup, top_level_nanots_ntz_schema, top_level_nanots_schema,
};

/// Asserts the snapshot's protocol includes timestampNanos with correct reader/writer versions.
fn assert_timestamp_nanos_protocol(snapshot: &Snapshot) {
    let table_config = snapshot.table_configuration();
    assert!(
        table_config.is_feature_supported(&TableFeature::TimestampNanos),
        "timestampNanos feature should be supported"
    );
    assert!(
        table_config.is_feature_supported(&TableFeature::TimestampWithoutTimezone),
        "timestampNtz feature should be supported"
    );
    let protocol = table_config.protocol();
    assert!(
        protocol.min_reader_version() >= TABLE_FEATURES_MIN_READER_VERSION,
        "Reader version should be at least {TABLE_FEATURES_MIN_READER_VERSION}"
    );
    assert!(
        protocol.min_writer_version() >= TABLE_FEATURES_MIN_WRITER_VERSION,
        "Writer version should be at least {TABLE_FEATURES_MIN_WRITER_VERSION}"
    );
}

/// TimestampNanos and TimestampNanosNtz schemas auto-enable timestampNanos across schema shapes
/// and column mapping modes.
#[rstest::rstest]
fn test_create_table_with_timestamp_nanos(
    #[values(
        top_level_nanots_schema(),
        nested_nanots_schema(),
        multiple_nanots_schema(),
        top_level_nanots_ntz_schema(),
        nested_nanots_ntz_schema(),
        multiple_nanots_ntz_schema()
    )]
    schema: Arc<StructType>,
    #[values("none", "name", "id")] cm_mode: &str,
) -> delta_kernel::Result<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;

    let _ = create_table(&table_path, schema.clone(), "Test/1.0", true)
        .with_table_properties(cm_properties(cm_mode))
        .build(engine.as_ref())?
        .commit(engine.as_ref(), &FileSystemCommitter)?
        .unwrap_committed();

    let table_url = delta_kernel::try_parse_uri(&table_path)?;
    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;

    assert_timestamp_nanos_protocol(&snapshot);

    if cm_mode != "none" {
        let table_config = snapshot.table_configuration();
        assert!(
            table_config.is_feature_supported(&TableFeature::ColumnMapping),
            "columnMapping feature should be supported when cm_mode={cm_mode}"
        );
        let expected_mode = match cm_mode {
            "name" => ColumnMappingMode::Name,
            "id" => ColumnMappingMode::Id,
            _ => unreachable!(),
        };
        assert_eq!(table_config.column_mapping_mode(), expected_mode);
    }

    let read_schema = snapshot.schema();
    let stripped = super::column_mapping::strip_column_mapping_metadata(&read_schema);
    assert_eq!(
        &stripped,
        schema.as_ref(),
        "Schema should round-trip through create table"
    );

    Ok(())
}

/// A schema without TimestampNanos columns should not add the timestampNanos feature.
#[test]
fn test_create_table_no_timestamp_nanos_no_feature() -> delta_kernel::Result<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;

    let schema = Arc::new(StructType::try_new(vec![
        StructField::new("id", DataType::INTEGER, false),
        StructField::new("name", DataType::STRING, true),
    ])?);

    let _ = create_table(&table_path, schema, "Test/1.0", true)
        .build(engine.as_ref())?
        .commit(engine.as_ref(), &FileSystemCommitter)?
        .unwrap_committed();

    let table_url = delta_kernel::try_parse_uri(&table_path)?;
    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;

    let table_config = snapshot.table_configuration();
    assert!(
        !table_config.is_feature_supported(&TableFeature::TimestampNanos),
        "timestampNanos feature should NOT be in protocol for non-nanos schema"
    );

    Ok(())
}

/// A schema with a TimestampNanos (or TimestampNanosNtz) and Variant column enables both features.
#[rstest::rstest]
fn test_create_table_timestamp_nanos_and_variant(
    #[values(DataType::TIMESTAMP_NANOS, DataType::TIMESTAMP_NANOS_NTZ)] ts_type: DataType,
) -> delta_kernel::Result<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;

    let schema = Arc::new(StructType::new_unchecked(vec![
        StructField::new("id", DataType::INTEGER, false),
        StructField::new("ts", ts_type, true),
        StructField::new("v", DataType::unshredded_variant(), true),
    ]));

    let _ = create_table(&table_path, schema, "Test/1.0", true)
        .build(engine.as_ref())?
        .commit(engine.as_ref(), &FileSystemCommitter)?
        .unwrap_committed();

    let table_url = delta_kernel::try_parse_uri(&table_path)?;
    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;

    let table_config = snapshot.table_configuration();
    assert!(
        table_config.is_feature_supported(&TableFeature::TimestampNanos),
        "timestampNanos feature should be supported"
    );
    assert!(
        table_config.is_feature_supported(&TableFeature::TimestampWithoutTimezone),
        "timestampNtz feature should be supported"
    );
    assert!(
        table_config.is_feature_supported(&TableFeature::VariantType),
        "variantType feature should be supported"
    );

    Ok(())
}

/// A schema with both TimestampNtz and nanosecond timestamp columns results in the `timestampNtz`
/// feature only being added once.
#[rstest::rstest]
fn test_create_table_timestamp_nanos_with_timestamp_ntz_column_no_duplicate_features(
    #[values(DataType::TIMESTAMP_NANOS, DataType::TIMESTAMP_NANOS_NTZ)] nanos_type: DataType,
) -> delta_kernel::Result<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;

    let schema = Arc::new(StructType::try_new(vec![
        StructField::not_null("id", DataType::INTEGER),
        StructField::nullable("ts_ntz", DataType::TIMESTAMP_NTZ),
        StructField::nullable("ts_nanos", nanos_type),
    ])?);

    let _ = create_table(&table_path, schema, "Test/1.0", true)
        .build(engine.as_ref())?
        .commit(engine.as_ref(), &FileSystemCommitter)?
        .unwrap_committed();

    let table_url = delta_kernel::try_parse_uri(&table_path)?;
    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    assert_timestamp_nanos_protocol(&snapshot);

    let protocol = snapshot.table_configuration().protocol();
    let reader_features = protocol
        .reader_features()
        .expect("reader features should be present");
    let writer_features = protocol
        .writer_features()
        .expect("writer features should be present");
    for feature in [
        TableFeature::TimestampWithoutTimezone,
        TableFeature::TimestampNanos,
    ] {
        for (list_name, features) in [
            ("readerFeatures", reader_features),
            ("writerFeatures", writer_features),
        ] {
            let count = features.iter().filter(|f| **f == feature).count();
            assert_eq!(
                count, 1,
                "{feature} should appear exactly once in {list_name}; got {count}"
            );
        }
    }

    Ok(())
}

/// A nanosecond timestamp used as, or nested in, a UDT's physical type enables timestampNanos.
#[cfg(feature = "udt-in-dev")]
#[rstest::rstest]
fn test_create_table_timestamp_nanos_inside_udt(
    #[values(DataType::TIMESTAMP_NANOS, DataType::TIMESTAMP_NANOS_NTZ)] ts_type: DataType,
    #[values("direct", "struct", "array", "map")] shape: &str,
) -> delta_kernel::Result<()> {
    let sql_type = match shape {
        "direct" => ts_type,
        "struct" => StructType::try_new([StructField::nullable("inner_ts", ts_type)])?.into(),
        "array" => ArrayType::new(ts_type, true).into(),
        "map" => MapType::new(DataType::STRING, ts_type, true).into(),
        _ => unreachable!(),
    };
    let udt = UserDefinedType::try_new(
        sql_type,
        [("class".to_owned(), Some("Ts".to_owned()))].into(),
    )?;
    let schema = Arc::new(StructType::try_new([
        StructField::not_null("id", DataType::INTEGER),
        StructField::nullable("udt", udt),
    ])?);

    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let _ = create_table(&table_path, schema.clone(), "Test/1.0", true)
        .build(engine.as_ref())?
        .commit(engine.as_ref(), &FileSystemCommitter)?
        .unwrap_committed();

    let table_url = delta_kernel::try_parse_uri(&table_path)?;
    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    assert_timestamp_nanos_protocol(&snapshot);
    assert_eq!(snapshot.schema().as_ref(), schema.as_ref());

    Ok(())
}

/// A schema converted from Arrow nanosecond timestamps creates nanosecond columns and enables
/// timestampNanos, while microsecond timestamps keep the microsecond types.
#[test]
fn test_create_table_from_arrow_nanosecond_schema_enables_timestamp_nanos()
-> delta_kernel::Result<()> {
    let arrow_schema = ArrowSchema::new(vec![
        ArrowField::new("id", ArrowDataType::Int32, false),
        ArrowField::new(
            "ts",
            ArrowDataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            true,
        ),
        ArrowField::new(
            "ts_ntz",
            ArrowDataType::Timestamp(TimeUnit::Nanosecond, None),
            true,
        ),
        ArrowField::new(
            "ts_us",
            ArrowDataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
        ArrowField::new(
            "ts_ntz_us",
            ArrowDataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        ),
    ]);
    let schema = Arc::new(StructType::try_from_arrow(&arrow_schema).map_err(KernelError::from)?);

    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let _ = create_table(&table_path, schema, "Test/1.0", true)
        .build(engine.as_ref())?
        .commit(engine.as_ref(), &FileSystemCommitter)?
        .unwrap_committed();

    let table_url = delta_kernel::try_parse_uri(&table_path)?;
    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    assert_timestamp_nanos_protocol(&snapshot);

    let read_schema = snapshot.schema();
    let field_type = |name: &str| read_schema.field(name).unwrap().data_type().clone();
    assert_eq!(field_type("ts"), DataType::TIMESTAMP_NANOS);
    assert_eq!(field_type("ts_ntz"), DataType::TIMESTAMP_NANOS_NTZ);
    assert_eq!(field_type("ts_us"), DataType::TIMESTAMP);
    assert_eq!(field_type("ts_ntz_us"), DataType::TIMESTAMP_NTZ);

    Ok(())
}
