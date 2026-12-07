//! IcebergCompat integration tests for the CreateTable API.

use delta_kernel::KernelResult;
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::schema::{
    ArrayType, ColumnMetadataKey, DataType, MapType, MetadataValue, StructField, schema, schema_ref,
};
use delta_kernel::snapshot::Snapshot;
use delta_kernel::table_features::{ColumnMappingMode, TableFeature};
use delta_kernel::transaction::create_table::create_table;
use rstest::rstest;
use serde_json::json;
use test_utils::rstest_reuse::apply;
use test_utils::transaction::prelude::*;
use test_utils::{assert_result_error_with_message, commit_modes, test_table_setup};

/// V3 create-table negative paths: enabling V3 alongside an incompatible property must fail at
/// `.build(...)` with a clear error.
///
/// `cm_mode_none` and `row_tracking_disabled` are blocked by V3's dependency check
/// (`maybe_enable_iceberg_compat_v3_dependencies`); `iceberg_compat_v2_active` is blocked by
/// V2/V3 mutual exclusion in `maybe_enable_iceberg_compat_v2_dependencies`; and
/// `iceberg_compat_v1_active` is blocked earlier because the table-property registry lists
/// `delta.enableIcebergCompatV1` as `recognized(...)`, which CREATE TABLE does not accept. Keep it
/// here so that in the future when we support that property for create table, we will remember to
/// update this test.
#[apply(commit_modes)]
#[case::cm_mode_none(
    &[("delta.columnMapping.mode", "none")],
    "to be 'name' or 'id', got 'none'",
)]
#[case::row_tracking_disabled(
    &[("delta.enableRowTracking", "false")],
    "to be 'true', got 'false'",
)]
#[case::iceberg_compat_v1_active(
    &[("delta.enableIcebergCompatV1", "true")],
    "Setting delta property 'delta.enableIcebergCompatV1' is not supported",
)]
#[case::iceberg_compat_v2_active(
    &[("delta.enableIcebergCompatV2", "true")],
    "IcebergCompatV2 cannot be enabled together with 'delta.enableIcebergCompatV3'",
)]
fn v3_create_table_rejects_incompatible_props(
    txn_mode: CommitMode<impl TransactionTestHelper>,
    #[case] extra_props: &[(&str, &str)],
    #[case] err_substring: &str,
) -> KernelResult<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let mut props: Vec<(&str, &str)> = vec![("delta.enableIcebergCompatV3", "true")];
    props.extend_from_slice(extra_props);

    let err = create_table(&table_path, super::simple_schema()?, "Test/1.0", true)
        .with_table_properties(props)
        .build_in(
            &txn_mode,
            engine.as_ref(),
            Box::new(FileSystemCommitter::new()),
        )
        .unwrap_err()
        .to_string();
    assert!(
        err.contains(err_substring),
        "expected error containing {err_substring:?}, got: {err}",
    );
    Ok(())
}

/// Void columns are legal in table metadata, but icebergCompatV3 omits void from its type
/// allowlist (delta-spark cannot consume a void column), so enabling V3 alongside a void column
/// must fail at `.build(...)` regardless of where the void sits. `create_table` itself does not
/// reject void placements, so the V3 allowlist (#2587) is the sole rejection point here.
#[apply(commit_modes)]
#[case::top_level(StructField::nullable("maybe", DataType::VOID))]
#[case::in_struct(StructField::nullable(
    "s",
    schema! { nullable "x": VOID },
))]
#[case::in_array(StructField::nullable("arr", ArrayType::new(DataType::VOID, true),))]
#[case::in_map_value(StructField::nullable(
    "m",
    MapType::new(DataType::STRING, DataType::VOID, true),
))]
fn v3_create_table_rejects_void_column(
    txn_mode: CommitMode<impl TransactionTestHelper>,
    #[case] void_field: StructField,
) -> KernelResult<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let schema = schema_ref! {
        nullable "id": LONG,
        (void_field),
    };

    let err = create_table(&table_path, schema, "Test/1.0", true)
        .with_table_properties([("delta.enableIcebergCompatV3", "true")])
        .build_in(
            &txn_mode,
            engine.as_ref(),
            Box::new(FileSystemCommitter::new()),
        )
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("does not support type at column") && err.contains("(void)"),
        "expected V3 allowlist rejection of the void column, got: {err}",
    );
    Ok(())
}

/// IcebergV3 has no interval type, so icebergCompatV3 omits intervals from
/// its type allowlist. Enabling V3 alongside an interval column must fail at `.build(...)`.
#[apply(commit_modes)]
fn v3_create_table_rejects_interval_column(
    txn_mode: CommitMode<impl TransactionTestHelper>,
    #[values(DataType::INTERVAL_YEAR_MONTH, DataType::INTERVAL_DAY_TIME)] interval: DataType,
    #[values(false, true)] nested: bool,
) -> KernelResult<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let interval_field = if nested {
        StructField::nullable("nested", schema! { nullable "iv": (interval) })
    } else {
        StructField::nullable("iv", interval)
    };
    let schema = schema_ref! {
        nullable "id": LONG,
        (interval_field),
    };

    let err = create_table(&table_path, schema, "Test/1.0", true)
        .with_table_properties([("delta.enableIcebergCompatV3", "true")])
        .build_in(
            &txn_mode,
            engine.as_ref(),
            Box::new(FileSystemCommitter::new()),
        )
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("does not support type at column"),
        "expected V3 allowlist rejection of the interval column, got: {err}",
    );
    Ok(())
}

/// TODO(#3769): Stricter than the spec, which only requires column mapping to be supported when
/// IcebergCompatV3 is supported. CREATE runs the write path checks, which require the
/// requirements of every listed writer feature to hold.
#[apply(commit_modes)]

fn v3_supported_but_not_enabled_requires_column_mapping(
    txn_mode: CommitMode<impl TransactionTestHelper>,
) -> KernelResult<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let schema = schema_ref! {
        nullable "data": { INTEGER => nullable [nullable INTEGER] },
    };

    assert_result_error_with_message(
        create_table(&table_path, schema, "Test/1.0", true)
            .with_table_properties([("delta.feature.icebergCompatV3", "supported")])
            .build_in(
                &txn_mode,
                engine.as_ref(),
                Box::new(FileSystemCommitter::new()),
            ),
        "Feature 'icebergCompatV3' requires 'columnMapping' to be enabled",
    );
    Ok(())
}

/// End-to-end create through the public builder: `delta.enableIcebergCompatV2=true` produces a
/// loadable table that lists IcebergCompatV2 + ColumnMapping, defaults column mapping to `name`,
/// and — critically — assigns `delta.columnMapping.nested.ids` to a Map column (regression guard
/// for the nested-id gate that previously keyed only on V3).
#[apply(commit_modes)]

fn v2_create_table_enables_column_mapping_and_nested_ids(
    txn_mode: CommitMode<impl TransactionTestHelper>,
) -> delta_kernel::Result<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let schema = schema_ref! {
        nullable "id": LONG,
        nullable "data": { STRING => nullable [nullable INTEGER] },
    };

    let _ = create_table(&table_path, schema, "Test/1.0", true)
        .with_table_properties([("delta.enableIcebergCompatV2", "true")])
        .build_in(
            &txn_mode,
            engine.as_ref(),
            Box::new(FileSystemCommitter::new()),
        )?
        .commit_in(&txn_mode, engine.as_ref())?;
    let snapshot = Snapshot::builder_for(&table_path).build(engine.as_ref())?;

    // 1. IcebergCompatV2 and ColumnMapping are in the protocol; V2 did not pull in RowTracking.
    let writer_features = snapshot
        .table_configuration()
        .protocol()
        .writer_features()
        .expect("writerFeatures present");
    assert!(
        writer_features.contains(&TableFeature::IcebergCompatV2)
            && writer_features.contains(&TableFeature::ColumnMapping),
        "expected icebergCompatV2 + columnMapping in writerFeatures, got: {writer_features:?}",
    );
    assert!(
        !writer_features.contains(&TableFeature::RowTracking),
        "V2 must not enable rowTracking, got: {writer_features:?}",
    );

    // 2. Column mapping defaulted to `name`.
    assert_eq!(
        snapshot.table_configuration().column_mapping_mode(),
        ColumnMappingMode::Name,
    );

    // 3. The Map column carries nested-id metadata (the V2 nested-id requirement).
    let loaded_schema = snapshot.schema();
    let data_field = loaded_schema.field("data").expect("data field present");
    assert!(
        data_field
            .metadata
            .contains_key(ColumnMetadataKey::ColumnMappingNestedIds.as_ref()),
        "expected delta.columnMapping.nested.ids on data, got: {:?}",
        data_field.metadata,
    );
    Ok(())
}

#[apply(commit_modes)]

fn v2_create_table_rejects_active_deletion_vectors(
    txn_mode: CommitMode<impl TransactionTestHelper>,
) -> KernelResult<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;

    let err = create_table(&table_path, super::simple_schema()?, "Test/1.0", true)
        .with_table_properties([
            ("delta.enableIcebergCompatV2", "true"),
            ("delta.enableDeletionVectors", "true"),
        ])
        .build_in(
            &txn_mode,
            engine.as_ref(),
            Box::new(FileSystemCommitter::new()),
        )
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("IcebergCompatV2") && err.contains("delta.enableDeletionVectors"),
        "expected V2/deletion-vector conflict, got: {err}",
    );
    Ok(())
}

#[apply(commit_modes)]

fn v2_create_table_allows_supported_inactive_deletion_vectors(
    txn_mode: CommitMode<impl TransactionTestHelper>,
) -> KernelResult<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;

    create_table(&table_path, super::simple_schema()?, "Test/1.0", true)
        .with_table_properties([
            ("delta.enableIcebergCompatV2", "true"),
            ("delta.feature.deletionVectors", "supported"),
        ])
        .build_in(
            &txn_mode,
            engine.as_ref(),
            Box::new(FileSystemCommitter::new()),
        )
        .unwrap();
    Ok(())
}

#[apply(commit_modes)]

fn v2_create_table_rejects_unsupported_type_change(
    txn_mode: CommitMode<impl TransactionTestHelper>,
) -> KernelResult<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let widened = StructField::nullable("value", DataType::DOUBLE).add_metadata([(
        ColumnMetadataKey::TypeChanges.as_ref(),
        MetadataValue::Other(json!([{
            "fromType": "integer",
            "toType": "double",
            "tableVersion": 0,
        }])),
    )]);
    let schema = schema_ref! { (widened) };

    let result = create_table(&table_path, schema, "Test/1.0", true)
        .with_table_properties([
            ("delta.enableIcebergCompatV2", "true"),
            ("delta.enableTypeWidening", "true"),
        ])
        .build_in(
            &txn_mode,
            engine.as_ref(),
            Box::new(FileSystemCommitter::new()),
        );
    let err = result.expect_err("V2 CREATE should reject the type change");
    assert!(
        err.to_string()
            .contains("icebergCompatV2 does not support type change"),
        "unexpected error: {err}",
    );
    Ok(())
}
