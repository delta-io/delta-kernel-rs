//! Geospatial type integration tests for the CreateTable API.
//!
//! Tests that creating a table with geometry or geography columns automatically adds the
//! `geospatial` feature to the protocol, and that geospatial columns are rejected as partition
//! and clustering columns.

use delta_kernel::DeltaErrorCondition;
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::schema::{
    DataType, EdgeInterpolationAlgorithm, GeographyType, GeometryType, SchemaRef, schema_ref,
};
use delta_kernel::snapshot::Snapshot;
use delta_kernel::table_features::{
    TABLE_FEATURES_MIN_READER_VERSION, TABLE_FEATURES_MIN_WRITER_VERSION, TableFeature,
};
use delta_kernel::transaction::create_table::create_table;
use delta_kernel::transaction::data_layout::DataLayout;
use rstest::rstest;
use test_utils::rstest_reuse::apply;
use test_utils::{
    TransactionTestHelper, assert_result_delta_error, assert_result_error_with_message,
    cm_properties, test_all_txn_modes, test_table_setup,
};

use super::column_mapping::strip_column_mapping_metadata;

fn geometry() -> DataType {
    GeometryType::try_new("OGC:CRS84").unwrap().into()
}

fn geography() -> DataType {
    GeographyType::try_new("OGC:CRS84", EdgeInterpolationAlgorithm::Spherical)
        .unwrap()
        .into()
}

fn top_level_schema(geo: DataType) -> SchemaRef {
    schema_ref! {
        not_null "id": INTEGER,
        nullable "geo": (geo),
    }
}

fn nested_struct_schema(geo: DataType) -> SchemaRef {
    schema_ref! {
        not_null "id": INTEGER,
        nullable "nested": { nullable "geo": (geo) },
    }
}

fn array_schema(geo: DataType) -> SchemaRef {
    schema_ref! {
        not_null "id": INTEGER,
        nullable "geos": [ nullable (geo) ],
    }
}

fn map_value_schema(geo: DataType) -> SchemaRef {
    schema_ref! {
        not_null "id": INTEGER,
        nullable "geos": { STRING => nullable (geo) },
    }
}

/// Asserts the snapshot's protocol includes geospatial with table-features reader/writer versions.
fn assert_geospatial_protocol(snapshot: &Snapshot) {
    let table_config = snapshot.table_configuration();
    assert!(
        table_config.is_feature_supported(&TableFeature::GeospatialType),
        "geospatial feature should be supported"
    );
    let protocol = table_config.protocol();
    assert!(protocol.min_reader_version() >= TABLE_FEATURES_MIN_READER_VERSION);
    assert!(protocol.min_writer_version() >= TABLE_FEATURES_MIN_WRITER_VERSION);
}

#[apply(test_all_txn_modes)]
fn test_create_table_with_geo_column_auto_enables_geospatial(
    helper: impl TransactionTestHelper,
    #[values(geometry(), geography())] geo: DataType,
    #[values(top_level_schema, nested_struct_schema, array_schema, map_value_schema)]
    make_schema: fn(DataType) -> SchemaRef,
    #[values("none", "name", "id")] cm_mode: &str,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let schema = make_schema(geo);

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

    assert_geospatial_protocol(&snapshot);
    let read_schema = snapshot.schema();
    assert_eq!(
        &strip_column_mapping_metadata(&read_schema),
        schema.as_ref(),
        "schema should round-trip through create table"
    );
    Ok(())
}

#[apply(test_all_txn_modes)]
fn test_create_table_with_geospatial_feature_signal_enables_feature(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let schema = schema_ref! { nullable "id": INTEGER };

    let txn = helper.build_txn(
        create_table(&table_path, schema, "Test/1.0", true)
            .with_table_properties([("delta.feature.geospatial", "supported")]),
        engine.as_ref(),
    )?;
    let post = helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_post_commit_snapshot();

    let table_url = delta_kernel::try_parse_uri(&table_path)?;
    let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    assert_eq!(post.table_configuration(), snapshot.table_configuration());
    assert_geospatial_protocol(&snapshot);
    Ok(())
}

#[apply(test_all_txn_modes)]
fn test_create_table_without_geo_column_omits_geospatial_feature(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let schema = schema_ref! { nullable "id": INTEGER };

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
    assert!(
        !snapshot
            .table_configuration()
            .is_feature_supported(&TableFeature::GeospatialType)
    );
    Ok(())
}

#[apply(test_all_txn_modes)]
fn test_create_table_with_partition_geo_column_rejected(
    helper: impl TransactionTestHelper,
    #[values(geometry(), geography())] geo: DataType,
) -> delta_kernel::Result<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;

    let result = helper.build_txn(
        create_table(&table_path, top_level_schema(geo), "Test/1.0", true)
            .with_data_layout(DataLayout::partitioned(["geo"])),
        engine.as_ref(),
    );

    assert_result_error_with_message(result, "Geospatial columns cannot be partition columns");
    Ok(())
}

#[apply(test_all_txn_modes)]
fn test_create_table_with_clustering_geo_column_rejected(
    helper: impl TransactionTestHelper,
    #[values(geometry(), geography())] geo: DataType,
) -> delta_kernel::Result<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;

    let result = helper.build_txn(
        create_table(&table_path, top_level_schema(geo), "Test/1.0", true)
            .with_data_layout(DataLayout::clustered(["geo"])),
        engine.as_ref(),
    );

    assert_result_delta_error(
        result,
        DeltaErrorCondition::DeltaClusteringColumnsDatatypeNotSupported,
    );
    Ok(())
}
