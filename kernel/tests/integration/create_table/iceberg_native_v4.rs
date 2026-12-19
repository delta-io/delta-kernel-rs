//! IcebergNativeV4 integration tests for the CreateTable API.
#![cfg(feature = "adaptive-metadata-in-dev")]

use std::collections::HashSet;

use delta_kernel::FileMeta;
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::schema::schema_ref;
use delta_kernel::snapshot::Snapshot;
use delta_kernel::table_features::{ColumnMappingMode, TableFeature};
use delta_kernel::table_properties::{
    COLUMN_MAPPING_MAX_COLUMN_ID_PROPERTY, COLUMN_MAPPING_MODE_PROPERTY,
    ENABLE_DELETION_VECTORS_PROPERTY, ENABLE_ICEBERG_NATIVE_V4_PROPERTY,
    ENABLE_IN_COMMIT_TIMESTAMPS_PROPERTY, ENABLE_ROW_TRACKING_PROPERTY,
    MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_PROPERTY, MATERIALIZED_ROW_ID_COLUMN_NAME_PROPERTY,
};
use delta_kernel::transaction::UpdateTableOperation;
use delta_kernel::transaction::create_table::create_table;
use test_utils::{read_actions_from_commit, test_table_setup};
use url::Url;

#[test]
fn test_create_table_iceberg_native_v4_then_commit_root_manifest_only()
-> Result<(), Box<dyn std::error::Error>> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let schema = schema_ref! {
        nullable "id": LONG,
        nullable "name": STRING,
    };

    create_table(&table_path, schema, "Test/1.0", true)
        .with_table_properties([("delta.enableIcebergNativeV4", "true")])
        .build(engine.as_ref())?
        .commit(engine.as_ref(), &FileSystemCommitter)?
        .unwrap_committed();

    let snapshot = Snapshot::builder_for(&table_path).build(engine.as_ref())?;
    assert_eq!(snapshot.version(), 0);

    let table_configuration = snapshot.table_configuration();
    assert!(
        table_configuration
            .is_feature_enabled(&TableFeature::IcebergNativeV4Preview)
            .unwrap()
    );

    let protocol = table_configuration.protocol();
    let reader_features: HashSet<_> = protocol.reader_features().unwrap().iter().collect();
    assert_eq!(
        reader_features,
        HashSet::from([
            &TableFeature::ColumnMapping,
            &TableFeature::DeletionVectors,
            &TableFeature::AdaptiveMetadataPreview,
        ])
    );
    let writer_features: HashSet<_> = protocol.writer_features().unwrap().iter().collect();
    assert_eq!(
        writer_features,
        HashSet::from([
            &TableFeature::ColumnMapping,
            &TableFeature::DeletionVectors,
            &TableFeature::RowTracking,
            &TableFeature::DomainMetadata,
            &TableFeature::InCommitTimestamp,
            &TableFeature::AdaptiveMetadataPreview,
            &TableFeature::IcebergNativeV4Preview,
        ])
    );

    let properties = snapshot.table_properties();
    assert_eq!(
        properties.get(&ENABLE_ICEBERG_NATIVE_V4_PROPERTY).unwrap(),
        Some(true)
    );
    assert_eq!(
        properties.get(&COLUMN_MAPPING_MODE_PROPERTY).unwrap(),
        Some(ColumnMappingMode::Id)
    );
    assert_eq!(
        properties
            .get(&COLUMN_MAPPING_MAX_COLUMN_ID_PROPERTY)
            .unwrap(),
        Some(2)
    );
    assert_eq!(
        properties.get(&ENABLE_ROW_TRACKING_PROPERTY).unwrap(),
        Some(true)
    );
    assert_eq!(
        properties.get(&ENABLE_DELETION_VECTORS_PROPERTY).unwrap(),
        Some(true)
    );
    assert_eq!(
        properties
            .get(&ENABLE_IN_COMMIT_TIMESTAMPS_PROPERTY)
            .unwrap(),
        Some(true)
    );
    assert!(
        properties
            .get(&MATERIALIZED_ROW_ID_COLUMN_NAME_PROPERTY)
            .unwrap()
            .is_some()
    );
    assert!(
        properties
            .get(&MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME_PROPERTY)
            .unwrap()
            .is_some()
    );

    let table_url = Url::from_directory_path(&table_path).expect("valid path");
    assert!(read_actions_from_commit(&table_url, 0, "add")?.is_empty());
    assert!(read_actions_from_commit(&table_url, 0, "checkpoint")?.is_empty());

    let root_manifest = FileMeta {
        location: table_url.join("metadata/root-v1.parquet")?,
        last_modified: 0,
        size: 1024,
    };
    let committed = snapshot
        .update_table(UpdateTableOperation::Write, "Test/1.0", true)
        .build(engine.as_ref())?
        .with_root_manifest_file(root_manifest.clone())?
        .commit(engine.as_ref(), &FileSystemCommitter)?
        .unwrap_committed();
    assert_eq!(committed.commit_version(), 1);

    assert!(read_actions_from_commit(&table_url, 1, "add")?.is_empty());
    let checkpoint_actions = read_actions_from_commit(&table_url, 1, "checkpoint")?;
    assert_eq!(checkpoint_actions.len(), 1);
    let content_root = checkpoint_actions[0]
        .as_array()
        .expect("checkpoint is an array")
        .iter()
        .find_map(|e| e.get("contentRoot"))
        .expect("contentRoot entry");
    assert_eq!(
        content_root["path"].as_str(),
        Some(root_manifest.location.as_str())
    );
    Ok(())
}
