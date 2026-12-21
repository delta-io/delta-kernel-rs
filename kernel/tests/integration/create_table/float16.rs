//! Float16 integration tests for the CreateTable API.
//!
//! Tests that creating a table with Float16 columns in the schema automatically adds the
//! `float16-dev` feature to the protocol, and that Float16 columns interact correctly
//! with other features (column mapping, variant).

use std::sync::Arc;

use delta_kernel::arrow::datatypes::{
    DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema,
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
use delta_kernel::{KernelError, Result};
use test_utils::{
    cm_properties, multiple_float16_schema, nested_float16_schema, test_table_setup,
    top_level_float16_schema,
};

/// Asserts the snapshot's protocol includes float16-dev with correct reader/writer versions.
fn assert_float16_protocol(snapshot: &Snapshot) {
    let table_config = snapshot.table_configuration();
    assert!(
        table_config.is_feature_supported(&TableFeature::Float16Dev),
        "float16-dev feature should be supported"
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

/// Float16 schema auto-enables float16 across schema shapes and column mapping modes.
#[rstest::rstest]
fn test_create_table_with_float16(
    #[values(
        top_level_float16_schema(),
        nested_float16_schema(),
        multiple_float16_schema()
    )]
    schema: Arc<StructType>,
    #[values("none", "name", "id")] cm_mode: &str,
) -> Result<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;

    let _ = create_table(&table_path, schema.clone(), "Test/1.0", true)
        .with_table_properties(cm_properties(cm_mode))
        .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?
        .commit(engine.as_ref())?;

    let table_url = delta_kernel::try_parse_uri(&table_path)?;
    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;

    assert_float16_protocol(&snapshot);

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

/// A schema without Float16 columns should not add the float16-dev feature.
#[test]
fn test_create_table_no_float16_no_feature() -> Result<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;

    let schema = Arc::new(StructType::try_new(vec![
        StructField::new("id", DataType::INTEGER, false),
        StructField::new("name", DataType::STRING, true),
    ])?);

    let _ = create_table(&table_path, schema, "Test/1.0", true)
        .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?
        .commit(engine.as_ref())?;

    let table_url = delta_kernel::try_parse_uri(&table_path)?;
    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;

    let table_config = snapshot.table_configuration();
    assert!(
        !table_config.is_feature_supported(&TableFeature::Float16Dev),
        "float16-dev feature should NOT be in protocol for non-float16 schema"
    );

    Ok(())
}

/// A schema with both Float16 and Variant columns enables both features.
#[test]
fn test_create_table_float16_and_variant() -> Result<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;

    let schema = Arc::new(StructType::new_unchecked(vec![
        StructField::new("id", DataType::INTEGER, false),
        StructField::new("f16", DataType::FLOAT16, true),
        StructField::new("v", DataType::unshredded_variant(), true),
    ]));

    let _ = create_table(&table_path, schema, "Test/1.0", true)
        .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?
        .commit(engine.as_ref())?;

    let table_url = delta_kernel::try_parse_uri(&table_path)?;
    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;

    let table_config = snapshot.table_configuration();
    assert!(
        table_config.is_feature_supported(&TableFeature::Float16Dev),
        "float16-dev feature should be supported"
    );
    assert!(
        table_config.is_feature_supported(&TableFeature::VariantType),
        "variantType feature should be supported"
    );

    Ok(())
}

/// The feature is enabled when the type is used as, or nested in, a UDT's physical type.
#[cfg(feature = "udt-in-dev")]
#[rstest::rstest]
fn test_create_table_float16_inside_udt(
    #[values(DataType::FLOAT16)] data_type: DataType,
    #[values("direct", "struct", "array", "map")] shape: &str,
) -> Result<()> {
    let sql_type = match shape {
        "direct" => data_type,
        "struct" => StructType::try_new([StructField::nullable("inner", data_type)])?.into(),
        "array" => ArrayType::new(data_type, true).into(),
        "map" => MapType::new(DataType::STRING, data_type, true).into(),
        _ => unreachable!(),
    };
    let udt = UserDefinedType::try_new(
        sql_type,
        [("class".to_owned(), Some("Udt".to_owned()))].into(),
    )?;
    let schema = Arc::new(StructType::try_new([
        StructField::not_null("id", DataType::INTEGER),
        StructField::nullable("udt", udt),
    ])?);

    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let _ = create_table(&table_path, schema.clone(), "Test/1.0", true)
        .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?
        .commit(engine.as_ref())?;

    let table_url = delta_kernel::try_parse_uri(&table_path)?;
    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    let protocol = snapshot.table_configuration().protocol();
    assert!(
        protocol
            .reader_features()
            .is_some_and(|f| f.contains(&TableFeature::Float16Dev))
    );
    assert!(
        protocol
            .writer_features()
            .is_some_and(|f| f.contains(&TableFeature::Float16Dev))
    );
    assert_eq!(snapshot.schema().as_ref(), schema.as_ref());

    Ok(())
}

/// A schema converted from Arrow Float16 creates float16 columns and enables float16-dev, while
/// float32/float64 keep their respective types.
#[test]
fn test_create_table_from_arrow_float16_schema_enables_float16() -> Result<()> {
    let arrow_schema = ArrowSchema::new(vec![
        ArrowField::new("id", ArrowDataType::Int32, false),
        ArrowField::new("f16", ArrowDataType::Float16, true),
        ArrowField::new("f32", ArrowDataType::Float32, true),
        ArrowField::new("f64", ArrowDataType::Float64, true),
    ]);
    let schema = Arc::new(StructType::try_from_arrow(&arrow_schema).map_err(KernelError::from)?);

    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let _ = create_table(&table_path, schema, "Test/1.0", true)
        .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?
        .commit(engine.as_ref())?;

    let table_url = delta_kernel::try_parse_uri(&table_path)?;
    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    assert_float16_protocol(&snapshot);

    let read_schema = snapshot.schema();
    let field_type = |name: &str| read_schema.field(name).unwrap().data_type().clone();
    assert_eq!(field_type("f16"), DataType::FLOAT16);
    assert_eq!(field_type("f32"), DataType::FLOAT);
    assert_eq!(field_type("f64"), DataType::DOUBLE);

    Ok(())
}
