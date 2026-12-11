//! Write-path tests for tables with the `geospatial` feature.
//!
//! The default engine cannot write geospatial Parquet data, so add-file metadata is staged
//! directly.

use delta_kernel::Result;
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::schema::{
    DataType, EdgeInterpolationAlgorithm, GeographyType, GeometryType, schema_ref,
};
use delta_kernel::snapshot::Snapshot;
use delta_kernel::table_features::TableFeature;
use delta_kernel::transaction::UpdateTableOperation;
use delta_kernel::transaction::create_table::create_table;
use test_utils::{create_add_files_metadata, test_table_setup_mt};

#[tokio::test(flavor = "multi_thread")]
async fn test_write_and_checkpoint_on_geospatial_table() -> Result<()> {
    let geometry: DataType = GeometryType::try_new("OGC:CRS84")?.into();
    let geography: DataType =
        GeographyType::try_new("OGC:CRS84", EdgeInterpolationAlgorithm::Spherical)?.into();
    let schema = schema_ref! {
        not_null "id": LONG,
        nullable "geom": (geometry),
        nullable "geog": (geography),
    };

    let (_temp_dir, table_path, engine) = test_table_setup_mt()?;
    let snapshot = create_table(&table_path, schema, "Test/1.0", true)
        .with_table_properties([("delta.checkpoint.writeStatsAsStruct", "true")])
        .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?
        .commit(engine.as_ref())?
        .unwrap_post_commit_snapshot();

    let mut txn = snapshot
        .update_table(UpdateTableOperation::Write, "Test/1.0", true)
        .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;
    txn.add_files(create_add_files_metadata(
        txn.add_files_schema(),
        vec![("geo.parquet", 1024, 1_000_000, Some(3))],
    )?);
    let snapshot = txn.commit(engine.as_ref())?.unwrap_post_commit_snapshot();
    snapshot.checkpoint(engine.as_ref(), None)?;

    let table_url = snapshot.table_root().clone();
    let reloaded = Snapshot::builder_for(table_url).build(engine.as_ref())?;
    assert_eq!(reloaded.version(), 1);
    assert!(
        reloaded
            .table_configuration()
            .is_feature_supported(&TableFeature::GeospatialType),
        "geospatial feature should be supported after reload"
    );
    Ok(())
}
