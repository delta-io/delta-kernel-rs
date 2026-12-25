//! Variant type integration tests for the CreateTable API.
//!
//! Tests that creating a table with Variant columns in the schema automatically adds the
//! `variantType` feature to the protocol, and that Variant columns interact correctly
//! with other features (column mapping, clustering rejection).

use std::sync::Arc;

use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::schema::{StructType, schema_ref};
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
    TransactionTestHelper, assert_result_delta_error, cm_properties, multiple_variant_schema,
    nested_variant_schema, test_all_txn_modes, test_table_setup, top_level_variant_schema,
};

/// Asserts the snapshot's protocol includes variantType with correct reader/writer versions.
fn assert_variant_protocol(snapshot: &Snapshot) {
    let table_config = snapshot.table_configuration();
    assert!(
        table_config.is_feature_supported(&TableFeature::VariantType),
        "variantType feature should be supported"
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

/// Variant schema auto-enables variantType across schema shapes and column mapping modes.
#[apply(test_all_txn_modes)]
fn test_create_table_with_variant(
    helper: impl TransactionTestHelper,
    #[values(
        top_level_variant_schema(),
        nested_variant_schema(),
        multiple_variant_schema()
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

    assert_variant_protocol(&snapshot);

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

/// A schema without variant columns should not add the variantType feature.
#[apply(test_all_txn_modes)]
fn test_create_table_no_variant_no_feature(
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
    assert!(
        !table_config.is_feature_supported(&TableFeature::VariantType),
        "variantType feature should NOT be in protocol for non-variant schema"
    );

    Ok(())
}

/// Clustering on a variant column is rejected per the Delta spec.
#[apply(test_all_txn_modes)]
fn test_create_table_variant_clustering_rejected(
    helper: impl TransactionTestHelper,
) -> KernelResult<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;

    let result = helper.build_txn(
        create_table(&table_path, top_level_variant_schema(), "Test/1.0", true)
            .with_data_layout(DataLayout::clustered(["col"])),
        engine.as_ref(),
    );

    assert_result_delta_error(
        result,
        DeltaErrorCondition::DeltaClusteringColumnsDatatypeNotSupported,
    );

    Ok(())
}
