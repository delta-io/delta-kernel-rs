//! Partition integration tests for the CreateTable API.
//!
//! TODO(#2201): Add end-to-end tests for insert + scan + checkpoint on partitioned tables.

use std::error::Error as _;

use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::expressions::ColumnName;
use delta_kernel::schema::{ArrayType, DataType, MapType, schema_ref};
use delta_kernel::snapshot::Snapshot;
use delta_kernel::table_features::TableFeature;
use delta_kernel::transaction::create_table::create_table;
use delta_kernel::transaction::data_layout::DataLayout;
use delta_kernel::{DeltaErrorCondition, Error, KernelError};
use rstest::rstest;
use test_utils::rstest_reuse::apply;
use test_utils::{TransactionTestHelper, test_all_txn_modes, test_table_setup};

use super::{partition_test_schema, simple_schema};

#[apply(test_all_txn_modes)]
#[case::exact_casing("date")]
#[case::mismatched_casing("DATE")]
fn test_create_table_partitioned_basic(
    helper: impl TransactionTestHelper,
    #[case] partition_col: &str,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let schema = partition_test_schema()?;
    let (_temp_dir, table_path, engine) = test_table_setup()?;

    let txn = helper.build_txn(
        create_table(&table_path, schema, "Test/1.0", true)
            .with_data_layout(DataLayout::partitioned([partition_col])),
        engine.as_ref(),
    )?;
    let post = helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_post_commit_snapshot();

    let snapshot = Snapshot::builder_for(&table_path).build(engine.as_ref())?;
    assert_eq!(post.table_configuration(), snapshot.table_configuration());
    assert_eq!(snapshot.version(), 0);

    // Partition column should be stored matching the casing in the schema
    let partition_cols = snapshot.table_configuration().logical_partition_columns();
    assert_eq!(partition_cols, &["date"]);

    let clustering = snapshot
        .reader()
        .get_physical_clustering_columns(engine.as_ref())?;
    assert!(
        clustering.is_none(),
        "Partitioned table should not have clustering columns"
    );

    Ok(())
}

/// CREATE TABLE accepts `delta.feature.materializePartitionColumns=supported` regardless of
/// whether the table is partitioned. The feature is harmless on a non-partitioned table
/// (nothing to materialize) and Delta-Spark also does not error in that case, so kernel
/// matches that behavior.
#[apply(test_all_txn_modes)]
#[case::partitioned(true)]
#[case::non_partitioned(false)]
fn test_create_table_with_materialize_partition_columns_partitioned_and_not(
    helper: impl TransactionTestHelper,
    #[case] partitioned: bool,
) -> delta_kernel::Result<()> {
    let state = helper.new_state(None);
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let schema = if partitioned {
        partition_test_schema()?
    } else {
        simple_schema()?
    };

    let mut builder = create_table(&table_path, schema, "Test/1.0", true)
        .with_table_properties([("delta.feature.materializePartitionColumns", "supported")]);
    if partitioned {
        builder = builder.with_data_layout(DataLayout::partitioned(["date"]));
    }
    let txn = helper.build_txn(builder, engine.as_ref())?;
    let post = helper
        .commit(txn, engine.as_ref(), &FileSystemCommitter, &state)?
        .unwrap_post_commit_snapshot();

    let snapshot = Snapshot::builder_for(&table_path).build(engine.as_ref())?;
    assert_eq!(post.table_configuration(), snapshot.table_configuration());
    assert!(
        snapshot
            .table_configuration()
            .is_feature_enabled(&TableFeature::MaterializePartitionColumns),
        "MaterializePartitionColumns should be enabled (partitioned={partitioned})"
    );

    Ok(())
}

#[apply(test_all_txn_modes)]
#[case::nested(&["date.child"], DeltaErrorCondition::DeltaUnsupportedNestedFieldInOperation,
    "0AKDC", "fieldName", "date.child")]
#[case::duplicate(&["date", "date"], DeltaErrorCondition::DeltaDuplicateColumnsFoundPartitionColumns,
    "42711", "duplicateCols", "date")]
#[case::missing(&["missing"], DeltaErrorCondition::DeltaPartitionColumnNotFound,
    "42703", "columnName", "missing")]
fn partition_validation_returns_delta_error(
    helper: impl TransactionTestHelper,
    #[case] columns: &[&str],
    #[case] condition: DeltaErrorCondition,
    #[case] sql_state: &str,
    #[case] parameter_name: &str,
    #[case] parameter_value: &str,
) -> delta_kernel::Result<()> {
    // GIVEN: a create-table location and an invalid partition declaration.
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    // WHEN: the public builder validates the declaration.
    let error = helper
        .build_txn(
            create_table(&table_path, partition_test_schema()?, "test", true).with_data_layout(
                DataLayout::Partitioned {
                    columns: columns
                        .iter()
                        .map(ColumnName::from_naive_str_split)
                        .collect(),
                },
            ),
            engine.as_ref(),
        )
        .unwrap_err();
    // THEN: the catalog fields identify the failure and retain its original Kernel cause.
    let Error::Delta(error) = error else {
        panic!("expected Delta error: {error:?}")
    };
    assert_eq!(error.condition(), condition);
    assert_eq!(error.sql_state(), Some(sql_state));
    assert!(
        error
            .parameters()
            .iter()
            .any(|p| p.name() == parameter_name && p.value() == parameter_value)
    );
    assert!(matches!(
        error
            .source()
            .unwrap()
            .downcast_ref::<KernelError>()
            .unwrap()
            .without_backtrace(),
        KernelError::Generic(_)
    ));
    Ok(())
}

#[apply(test_all_txn_modes)]
#[case::array(ArrayType::new(DataType::INTEGER, true).into())]
#[case::map(MapType::new(DataType::STRING, DataType::INTEGER, true).into())]
#[case::struct_type(delta_kernel::schema::schema! { nullable "nested": INTEGER }.into())]
fn create_rejects_complex_partition_type(
    helper: impl TransactionTestHelper,
    #[case] data_type: DataType,
) -> delta_kernel::Result<()> {
    // GIVEN: a create-table location and an invalid partition declaration.
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let schema = schema_ref! { nullable "id": INTEGER, nullable "p": (data_type.clone()) };
    // WHEN: the public builder validates the declaration.
    let error = helper
        .build_txn(
            create_table(&table_path, schema, "test", true)
                .with_data_layout(DataLayout::partitioned(["p"])),
            engine.as_ref(),
        )
        .unwrap_err();
    // THEN: the catalog fields identify the failure and retain its original Kernel cause.
    let Error::Delta(error) = error else {
        panic!("expected Delta error")
    };
    assert_eq!(
        error.condition(),
        DeltaErrorCondition::DeltaInvalidPartitionColumnType
    );
    assert_eq!(error.parameters()[0].value(), "p");
    assert_eq!(error.parameters()[1].value(), data_type.to_string());
    assert!(matches!(
        error
            .source()
            .unwrap()
            .downcast_ref::<KernelError>()
            .unwrap()
            .without_backtrace(),
        KernelError::Generic(_)
    ));
    Ok(())
}
