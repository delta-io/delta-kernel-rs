//! File type integration tests for the CreateTable API.
//!
//! Tests that creating a table with File columns in the schema automatically adds the
//! `fileType-preview` feature to the protocol (and not the stable `fileType`), and that File
//! columns interact correctly with other features (column mapping, clustering and map-key
//! rejection).

use std::sync::Arc;

use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::schema::{ArrayType, DataType, MapType, StructField, StructType, schema_ref};
use delta_kernel::snapshot::Snapshot;
use delta_kernel::table_features::{
    ColumnMappingMode, TABLE_FEATURES_MIN_READER_VERSION, TABLE_FEATURES_MIN_WRITER_VERSION,
    TableFeature,
};
use delta_kernel::transaction::create_table::create_table;
use delta_kernel::transaction::data_layout::DataLayout;
use delta_kernel::{DeltaErrorCondition, KernelResult};
use rstest::rstest;
use test_utils::rstest_reuse::apply;
use test_utils::{
    TransactionTestHelper, assert_result_delta_error, assert_result_error_with_message,
    cm_properties, multiple_file_schema, nested_file_schema, test_all_txn_modes, test_table_setup,
    top_level_file_schema,
};

/// A schema with a single `file` column held in an array.
fn array_of_file_schema() -> Arc<StructType> {
    let column = StructField::nullable("col", ArrayType::new(DataType::file_type(), true));
    Arc::new(StructType::try_new([column]).unwrap())
}

/// A schema with a single column that is a map with `file` values.
fn map_value_file_schema() -> Arc<StructType> {
    let map = MapType::new(DataType::STRING, DataType::file_type(), true);
    Arc::new(StructType::try_new([StructField::nullable("col", map)]).unwrap())
}

/// Asserts the snapshot's protocol includes fileType-preview, and not the stable fileType, with
/// correct reader/writer versions.
fn assert_file_protocol(snapshot: &Snapshot) {
    let table_config = snapshot.table_configuration();
    assert!(
        table_config.is_feature_supported(&TableFeature::FileTypePreview),
        "fileType-preview feature should be supported"
    );
    let protocol = table_config.protocol();
    assert!(
        !table_config.is_feature_supported(&TableFeature::FileType),
        "the stable fileType feature must not be written while the protocol change is only proposed"
    );
    assert!(
        protocol.min_reader_version() >= TABLE_FEATURES_MIN_READER_VERSION,
        "Reader version should be at least {TABLE_FEATURES_MIN_READER_VERSION}"
    );
    assert!(
        protocol.min_writer_version() >= TABLE_FEATURES_MIN_WRITER_VERSION,
        "Writer version should be at least {TABLE_FEATURES_MIN_WRITER_VERSION}"
    );
}

/// File schema auto-enables fileType-preview across schema shapes and column mapping modes.
#[apply(test_all_txn_modes)]
fn test_create_table_with_file(
    helper: impl TransactionTestHelper,
    #[values(
        top_level_file_schema(),
        nested_file_schema(),
        multiple_file_schema(),
        array_of_file_schema(),
        map_value_file_schema()
    )]
    schema: Arc<StructType>,
    #[values("none", "name", "id")] cm_mode: &str,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup()?;

    let txn = helper.build_txn(
        create_table(&table_path, schema.clone(), "Test/1.0", true)
            .with_table_properties(cm_properties(cm_mode)),
        engine.as_ref(),
    )?;
    let post = helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_post_commit_snapshot();

    let table_url = delta_kernel::try_parse_uri(&table_path)?;
    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    assert_eq!(post.table_configuration(), snapshot.table_configuration());

    assert_file_protocol(&snapshot);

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

    // Verify the schema round-trips correctly (strip CM metadata before comparing,
    // since the read-back schema has physical names/IDs that the original doesn't).
    let read_schema = snapshot.schema();
    let stripped = super::column_mapping::strip_column_mapping_metadata(&read_schema);
    assert_eq!(
        &stripped,
        schema.as_ref(),
        "Schema should round-trip through create table"
    );

    Ok(())
}

/// A schema without file columns should not add either file feature.
#[apply(test_all_txn_modes)]
fn test_create_table_no_file_no_feature(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup()?;

    let schema = schema_ref! {
        nullable "id": INTEGER,
        nullable "name": STRING,
    };

    let txn = helper.build_txn(
        create_table(&table_path, schema, "Test/1.0", true),
        engine.as_ref(),
    )?;
    let post = helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_post_commit_snapshot();

    let table_url = delta_kernel::try_parse_uri(&table_path)?;
    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    assert_eq!(post.table_configuration(), snapshot.table_configuration());

    let table_config = snapshot.table_configuration();
    for feature in [TableFeature::FileType, TableFeature::FileTypePreview] {
        assert!(
            !table_config.is_feature_supported(&feature),
            "{feature:?} should NOT be in protocol for non-file schema"
        );
    }

    Ok(())
}

/// A `file` cannot be a map key (it is not comparable), including inside a key type.
#[apply(test_all_txn_modes)]
#[case::file_key(MapType::new(DataType::file_type(), DataType::STRING, true))]
#[case::array_of_file_key(MapType::new(
    ArrayType::new(DataType::file_type(), true),
    DataType::STRING,
    true
))]
fn test_create_table_file_map_key_rejected(
    helper: impl TransactionTestHelper,
    #[case] map: MapType,
) -> KernelResult<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let schema = Arc::new(StructType::try_new([StructField::nullable("col", map)])?);

    let result = helper.build_txn(
        create_table(&table_path, schema, "Test/1.0", true),
        engine.as_ref(),
    );

    assert_result_error_with_message(result, "map key");

    Ok(())
}

/// Partitioning on a file column is rejected (a `file` value is a group and has no partition-value
/// serialization).
#[apply(test_all_txn_modes)]
fn test_create_table_file_partitioning_rejected(
    helper: impl TransactionTestHelper,
) -> KernelResult<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;

    let result = helper.build_txn(
        create_table(&table_path, top_level_file_schema(), "Test/1.0", true)
            .with_data_layout(DataLayout::partitioned(["col"])),
        engine.as_ref(),
    );

    let delta_kernel::Error::Delta(error) = result.unwrap_err() else {
        panic!("expected Delta error")
    };
    assert_eq!(error.name(), "DELTA_INVALID_PARTITION_COLUMN_TYPE");
    assert_eq!(error.parameters()[0].value(), "col");
    assert_eq!(error.parameters()[1].value(), "file");

    Ok(())
}

/// Clustering on a file column is rejected (a `file` value is not a comparable type).
#[apply(test_all_txn_modes)]
fn test_create_table_file_clustering_rejected(
    helper: impl TransactionTestHelper,
) -> KernelResult<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;

    let result = helper.build_txn(
        create_table(&table_path, top_level_file_schema(), "Test/1.0", true)
            .with_data_layout(DataLayout::clustered(["col"])),
        engine.as_ref(),
    );

    assert_result_delta_error(
        result,
        DeltaErrorCondition::DeltaClusteringColumnsDatatypeNotSupported,
    );

    Ok(())
}
