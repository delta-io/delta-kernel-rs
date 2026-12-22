//! Builder for creating new Delta tables.
//!
//! This module contains [`CreateTableTransactionBuilder`], which validates and constructs a
//! [`CreateTableTransaction`] from user-provided schema, properties, and data layout options.
//!
//! Use [`create_table()`](super::super::create_table::create_table) as the entry point rather
//! than constructing the builder directly.

use std::collections::{HashMap, HashSet};
use std::marker::PhantomData;
use std::sync::Arc;

use delta_kernel_derive::internal_api;
use itertools::Itertools;
use url::Url;
use uuid::Uuid;

use super::TransactionBuilder;
use super::state::TransactionBuilderState;
use crate::actions::{DomainMetadata, Metadata, Protocol};
use crate::clustering::{create_clustering_domain_metadata, validate_clustering_columns};
use crate::expressions::ColumnName;
#[cfg(feature = "geo-type-in-dev")]
use crate::schema::PrimitiveType;
use crate::schema::collation_utils::schema_has_collations;
use crate::schema::file_utils::schema_contains_file_type;
use crate::schema::validation::validate_schema;
use crate::schema::variant_utils::schema_contains_variant_type;
use crate::schema::{
    DataType, SchemaRef, StructType, normalize_column_names_to_schema_casing,
    schema_contains_non_null_fields,
};
use crate::table_configuration::TableConfiguration;
#[cfg(feature = "geo-type-in-dev")]
use crate::table_features::schema_contains_geospatial;
use crate::table_features::{
    ColumnMappingMode, SET_TABLE_FEATURE_SUPPORTED_VALUE, TableFeature, add_feature_to_lists,
    assign_column_mapping_metadata, auto_enable_property_driven_features,
    ensure_domain_metadata_dependency, find_max_column_id_in_schema,
    get_any_level_column_physical_name, get_column_mapping_mode_from_properties,
    schema_contains_timestamp_ntz, strip_stray_column_mapping_metadata,
};
use crate::table_properties::{
    CHECKPOINT_POLICY, COLUMN_MAPPING_MAX_COLUMN_ID, COLUMN_MAPPING_MODE, CheckpointPolicy,
    ENABLE_CHANGE_DATA_FEED, ENABLE_DELETION_VECTORS, ENABLE_ICEBERG_COMPAT_V1,
    ENABLE_ICEBERG_COMPAT_V2, ENABLE_ICEBERG_COMPAT_V3, ENABLE_ICEBERG_NATIVE_V4,
    ENABLE_IN_COMMIT_TIMESTAMPS, ENABLE_ROW_TRACKING, MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME,
    MATERIALIZED_ROW_ID_COLUMN_NAME, ROW_TRACKING_SUSPENDED, TableProperties,
    canonicalize_property_batch_for_create, is_table_feature_signal_key,
    strip_table_feature_signal_prefix, validate_log_and_deleted_file_retention,
    validate_property_values_for_create,
};
use crate::transaction::create_table::CreateTableTransaction;
use crate::transaction::data_layout::DataLayout;
use crate::transaction::{CommitOperation, CreateTable, ExecutionMode, Imperative, Transaction};
use crate::utils::{current_time_ms, try_parse_uri};
use crate::{DeltaError, Engine, KernelError, KernelResult, Result, StorageHandler};

const PARTITIONED_BY_OPERATION: &str = "PARTITIONED BY";

/// Table features allowed to be enabled via `delta.feature.*=supported` during CREATE TABLE.
///
/// Feature signals (`delta.feature.X=supported`) are validated against this list.
/// Only features in this list can be enabled via feature signals.
const ALLOWED_DELTA_FEATURES: &[TableFeature] = &[
    // DomainMetadata is required for clustering and other system domain operations
    TableFeature::DomainMetadata,
    // ColumnMapping enables column mapping (name/id mode)
    TableFeature::ColumnMapping,
    // InCommitTimestamp enables in-commit timestamps (writer-only)
    TableFeature::InCommitTimestamp,
    // VacuumProtocolCheck ensures consistent protocol checks during VACUUM
    TableFeature::VacuumProtocolCheck,
    // CatalogManaged enables catalog-managed table support
    TableFeature::CatalogManaged,
    // Note: Clustering is NOT included here. Users should not enable clustering via
    // `delta.feature.clustering = supported`. Instead, clustering is enabled by
    // specifying clustering columns via `with_data_layout()`.
    TableFeature::DeletionVectors,
    TableFeature::V2Checkpoint,
    // Simple protocol-only features: enabling these only updates the protocol action.
    // They can also be auto-enabled via their enablement properties (e.g. delta.appendOnly=true)
    // through `maybe_auto_enable_property_driven_features`.
    TableFeature::AppendOnly,
    TableFeature::ChangeDataFeed,
    TableFeature::TypeWidening,
    TableFeature::RowTracking,
    TableFeature::VariantType,
    TableFeature::VariantShredding,
    // Geospatial is auto-enabled by `maybe_enable_geospatial` when the schema has geometry or
    // geography columns. Allowing explicit `delta.feature.geospatial=supported` lets users
    // pre-enable the feature so a later geospatial column does not need a protocol upgrade.
    #[cfg(feature = "geo-type-in-dev")]
    TableFeature::GeospatialType,
    // Invariants is auto-enabled by `maybe_enable_invariants` when the schema has non-null
    // fields. Allowing explicit `delta.feature.invariants=supported` lets users pre-enable
    // the feature on an all-nullable table so a later ALTER TABLE ADD COLUMN NOT NULL does
    // not need a protocol upgrade.
    TableFeature::Invariants,
    // MaterializePartitionColumns keeps partition columns in the data files instead of
    // dropping them on write. There is no `delta.*` enablement property; the only opt-in at
    // create time is the explicit feature signal
    // `delta.feature.materializePartitionColumns=supported`.
    TableFeature::MaterializePartitionColumns,
    TableFeature::Collations,
    // IcebergCompatV2 is a writer-only feature that gates Iceberg V2 conversion compatibility.
    // Dependent features (ColumnMapping) are auto-added during create table.
    TableFeature::IcebergCompatV2,
    // IcebergCompatV3 is a writer-only feature that gates Iceberg V3 conversion compatibility.
    // Dependent features (ColumnMapping, RowTracking, DomainMetadata) are auto-added during
    // create table.
    TableFeature::IcebergCompatV3,
    #[cfg(feature = "adaptive-metadata-in-dev")]
    TableFeature::IcebergNativeV4Preview,
];

/// Ensures that no Delta table exists at the given path.
///
/// This function checks the `_delta_log` directory to determine if a table already exists.
/// It handles various storage backend behaviors gracefully:
/// - If the directory doesn't exist (FileNotFound), returns Ok (new table can be created)
/// - If the directory exists but is empty, returns Ok (new table can be created)
/// - If the directory contains files, returns an error (table already exists)
/// - For other errors (permissions, network), propagates the error
///
/// # Arguments
/// * `storage` - The storage handler to use for listing
/// * `delta_log_url` - URL to the `_delta_log` directory
/// * `table_path` - Original table path (for error messages)
fn ensure_table_does_not_exist(
    storage: &dyn StorageHandler,
    delta_log_url: &Url,
    table_path: &str,
) -> Result<()> {
    match storage.list_from(delta_log_url, None) {
        Ok(mut files) => {
            // files.next() returns Option<KernelResult<FileMeta>>
            // - Some(Ok(_)) means a file exists -> table exists
            // - Some(Err(FileNotFound)) means path doesn't exist -> OK for new table
            // - Some(Err(other)) means real error -> propagate
            // - None means empty iterator -> OK for new table
            match files.next() {
                Some(Ok(_)) => Err(DeltaError::table_already_exists(
                    table_path,
                    Some(Box::new(KernelError::TableAlreadyExistsAtPath(
                        table_path.to_string(),
                    ))),
                )
                .into()),
                Some(Err(KernelError::FileNotFound(_))) | None => {
                    // Path doesn't exist or empty - OK for new table
                    Ok(())
                }
                Some(Err(e)) => {
                    // Real error (permissions, network, etc.) - propagate
                    Err(e.into())
                }
            }
        }
        Err(KernelError::FileNotFound(_)) => {
            // Directory doesn't exist - this is expected for a new table.
            // The storage layer will create the full path (including _delta_log/)
            // when the commit writes the first log file via write_json_file().
            Ok(())
        }
        Err(e) => {
            // Real error - propagate
            Err(e.into())
        }
    }
}

/// Result of validating and transforming table properties.
struct ValidatedTableProperties {
    /// Table properties with feature signals removed (to be stored in metadata)
    properties: HashMap<String, String>,
    /// Reader features extracted from feature signals (for ReaderWriter features)
    reader_features: Vec<TableFeature>,
    /// Writer features extracted from feature signals (for all features)
    writer_features: Vec<TableFeature>,
}

impl ValidatedTableProperties {
    /// Returns whether the already-validated boolean property is enabled.
    fn is_property_true(&self, key: &str) -> bool {
        self.properties
            .get(key)
            .is_some_and(|value| value.eq_ignore_ascii_case("true"))
    }

    /// Requires `delta.columnMapping.mode` to be one of `allowed` for `feature_name`, and sets it
    /// to `default` when absent.
    fn require_column_mapping_mode(
        &mut self,
        feature_name: &str,
        default: ColumnMappingMode,
        allowed: &[ColumnMappingMode],
    ) -> KernelResult<()> {
        let value = self
            .properties
            .entry(COLUMN_MAPPING_MODE.to_string())
            .or_insert_with(|| default.to_string());
        match value.parse::<ColumnMappingMode>() {
            Ok(mode) if allowed.contains(&mode) => Ok(()),
            _ => {
                let allowed = allowed
                    .iter()
                    .map(|mode| format!("'{mode}'"))
                    .collect::<Vec<_>>()
                    .join(" or ");
                Err(KernelError::generic(format!(
                    "{feature_name} requires '{COLUMN_MAPPING_MODE}' to be {allowed}, got \
                     '{value}'"
                )))
            }
        }
    }
}

/// Test-only helper for clustering support during table creation.
///
/// Validates clustering columns, selects `ClusteredTable` and its `DomainMetadata` dependency,
/// and creates the domain metadata action.
#[cfg(test)]
fn validate_clustering_and_make_domain_metadata(
    logical_schema: &SchemaRef,
    logical_columns: &[ColumnName],
    reader_features: &mut Vec<TableFeature>,
    writer_features: &mut Vec<TableFeature>,
) -> Result<DomainMetadata> {
    validate_clustering_columns(logical_schema, logical_columns)?;

    add_feature_to_lists(
        TableFeature::ClusteredTable,
        reader_features,
        writer_features,
    );
    ensure_domain_metadata_dependency(reader_features, writer_features);

    Ok(create_clustering_domain_metadata(logical_columns))
}

/// Result of applying data layout configuration during table creation.
///
/// Contains all outputs needed by `build()` from the data layout processing step.
#[derive(Debug, Default)]
struct DataLayoutResult {
    /// Domain metadata actions (clustering stores `delta.clustering` domain metadata).
    system_domain_metadata: Vec<DomainMetadata>,
    /// Clustering columns for stats schema (physical names, `None` if not clustered).
    clustering_columns: Option<Vec<ColumnName>>,
    /// Partition columns (logical names, `None` if not partitioned).
    partition_columns: Option<Vec<ColumnName>>,
}

/// Validates partition columns against the table schema.
///
/// Similar to [`validate_clustering_columns`] (duplicate check, schema lookup), but with
/// stricter constraints: partition columns must be top-level and primitive-typed, while
/// clustering columns may be nested and accept all stats-eligible types.
///
/// Partition columns must be:
/// 1. Top-level columns (nested paths are not supported)
/// 2. Present in the schema
/// 3. Not duplicated
/// 4. Of a supported primitive type (Struct, Array, Map, Geometry, and Geography are rejected
///    because the Delta protocol does not define their partition-value serialization)
/// 5. A strict subset of the schema columns (at least one non-partition column required)
fn validate_partition_columns(schema: &StructType, partition_columns: &[ColumnName]) -> Result<()> {
    if partition_columns.is_empty() {
        return Err(KernelError::generic("Partitioning requires at least one column").into());
    }
    if partition_columns.len() >= schema.fields().len() {
        return Err(
            KernelError::generic("Table must have at least one non-partition column").into(),
        );
    }

    let mut seen = HashSet::new();
    for col in partition_columns {
        let path = col.path();
        if path.len() != 1 {
            // TODO(#3421): Remove the generic error following the migration.
            let source = KernelError::generic(format!(
                "Partition column '{}' must be a top-level column (nested paths are not supported)",
                col
            ));
            return Err(DeltaError::unsupported_nested_field_in_operation(
                PARTITIONED_BY_OPERATION,
                &col.to_string(),
                Some(Box::new(source)),
            )
            .into());
        }

        // Safety: path.len() == 1 is enforced by the top-level check above
        let col_name = &path[0];
        if !seen.insert(col) {
            // TODO(#3421): Remove the generic error following the migration.
            let source = KernelError::generic(format!("Duplicate partition column: '{col}'"));
            return Err(
                DeltaError::duplicate_partition_column(col_name, Some(Box::new(source))).into(),
            );
        }

        let field = schema.field(col_name).ok_or_else(|| {
            // TODO(#3421): Remove the generic error following the migration.
            let source =
                KernelError::generic(format!("Partition column '{col}' not found in schema"));
            DeltaError::partition_column_not_found(col_name, schema, Some(Box::new(source)))
        })?;

        #[cfg(feature = "geo-type-in-dev")]
        if let DataType::Primitive(PrimitiveType::Geometry(_) | PrimitiveType::Geography(_)) =
            field.data_type()
        {
            return Err(KernelError::generic(format!(
                "Partition column '{col}' has geospatial type '{}'. \
                 Geospatial columns cannot be partition columns.",
                field.data_type()
            ))
            .into());
        }

        let DataType::Primitive(_) = field.data_type() else {
            // TODO(#3421): Remove the generic error following the migration.
            let source = KernelError::generic(format!(
                "Partition column '{col}' has non-primitive type '{}'. \
                 Partition columns must have primitive types.",
                field.data_type()
            ));
            return Err(DeltaError::invalid_partition_column_type(
                col_name,
                field.data_type(),
                Some(Box::new(source)),
            )
            .into());
        };
    }
    Ok(())
}

/// Applies data layout configuration for table creation.
///
/// Handles all [`DataLayout`] variants:
///
/// - **None**: Returns defaults (no domain metadata, no clustering/partition columns).
/// - **Clustered**: Validates clustering columns, resolves to physical names, adds the
///   `ClusteredTable` feature, creates clustering domain metadata.
/// - **Partitioned**: Validates partition columns and stores logical names. No domain metadata or
///   special features are needed (partitioning is a core Delta feature).
fn apply_data_layout(
    data_layout: &DataLayout,
    effective_schema: &SchemaRef,
    column_mapping_mode: ColumnMappingMode,
    validated: &mut ValidatedTableProperties,
) -> Result<DataLayoutResult> {
    match data_layout {
        DataLayout::None => Ok(DataLayoutResult::default()),

        DataLayout::Clustered { columns } => {
            // Normalize clustering column names to match schema casing. This allows users
            // to specify clustering columns case-insensitively (e.g. schema has columns
            // "A", "B", "C" and user clusters by "c", "a").
            let normalized = normalize_column_names_to_schema_casing(effective_schema, columns);
            validate_clustering_columns(effective_schema, &normalized)?;

            let physical_columns: Vec<ColumnName> = normalized
                .iter()
                .map(|c| {
                    get_any_level_column_physical_name(effective_schema, c, column_mapping_mode)
                })
                .try_collect()?;

            add_feature_to_lists(
                TableFeature::ClusteredTable,
                &mut validated.reader_features,
                &mut validated.writer_features,
            );

            let dm = create_clustering_domain_metadata(&physical_columns);

            Ok(DataLayoutResult {
                system_domain_metadata: vec![dm],
                clustering_columns: Some(physical_columns),
                partition_columns: None,
            })
        }

        DataLayout::Partitioned { columns } => {
            let normalized = normalize_column_names_to_schema_casing(effective_schema, columns);
            validate_partition_columns(effective_schema, &normalized)?;

            Ok(DataLayoutResult {
                system_domain_metadata: vec![],
                clustering_columns: None,
                partition_columns: Some(normalized),
            })
        }
    }
}

/// Conditionally adds the `variantType` feature to the protocol when the schema contains Variant
/// columns anywhere in the schema tree (top-level, nested structs, arrays, maps).
fn maybe_enable_variant_type(schema: &SchemaRef, validated: &mut ValidatedTableProperties) {
    if schema_contains_variant_type(schema) {
        add_feature_to_lists(
            TableFeature::VariantType,
            &mut validated.reader_features,
            &mut validated.writer_features,
        );
    }
}

/// Conditionally adds the `fileType-preview` feature to the protocol when the schema contains File
/// columns anywhere in the schema tree (top-level, nested structs, arrays, maps).
///
/// The stable `fileType` feature is deliberately not written: the protocol change is still only
/// proposed, and a stable feature name is permanent once it is in a table's protocol.
fn maybe_enable_file_type_preview(schema: &SchemaRef, validated: &mut ValidatedTableProperties) {
    if schema_contains_file_type(schema) {
        add_feature_to_lists(
            TableFeature::FileTypePreview,
            &mut validated.reader_features,
            &mut validated.writer_features,
        );
    }
}

/// Conditionally adds the `timestampNtz` feature to the protocol when the schema contains
/// TimestampNTZ columns anywhere in the schema tree (top-level, nested structs, arrays, maps).
fn maybe_enable_timestamp_ntz(schema: &SchemaRef, validated: &mut ValidatedTableProperties) {
    if schema_contains_timestamp_ntz(schema) {
        add_feature_to_lists(
            TableFeature::TimestampWithoutTimezone,
            &mut validated.reader_features,
            &mut validated.writer_features,
        );
    }
}

/// Adds the stable collation feature for annotated schemas.
fn maybe_enable_collations(schema: &SchemaRef, validated: &mut ValidatedTableProperties) {
    if schema_has_collations(schema) {
        add_feature_to_lists(
            TableFeature::Collations,
            &mut validated.reader_features,
            &mut validated.writer_features,
        );
    }
}

/// Conditionally adds the `geospatial` feature to the protocol when the schema contains geometry
/// or geography columns anywhere in the schema tree (top-level, nested structs, arrays, maps).
#[cfg(feature = "geo-type-in-dev")]
fn maybe_enable_geospatial(schema: &SchemaRef, validated: &mut ValidatedTableProperties) {
    if schema_contains_geospatial(schema) {
        add_feature_to_lists(
            TableFeature::GeospatialType,
            &mut validated.reader_features,
            &mut validated.writer_features,
        );
    }
}

/// Conditionally adds the `invariants` writer feature to the protocol when the schema contains
/// any non-null column (`nullable: false`) anywhere in the tree.
///
/// Delta-Spark treats `nullable: false` as an implicit column invariant and requires the
/// `invariants` writer feature to be listed in the protocol's `writerFeatures` to read/write
/// such tables. Auto-enabling ensures kernel-created tables with non-null columns are
/// compatible with Spark readers/writers.
///
/// Explicit `delta.invariants` metadata annotations are rejected by
/// `validate_schema`, so this only flips on the feature for nullability-driven
/// invariants. Kernel does not itself enforce the null mask at write time -- it relies on
/// the engine's `ParquetHandler` to do so. Kernel's default `ParquetHandler` uses
/// `arrow-rs`, whose `RecordBatch::try_new` rejects null values in fields marked
/// `nullable: false`. Other engine implementations must provide an equivalent guarantee
/// in their write path.
fn maybe_enable_invariants(schema: &SchemaRef, validated: &mut ValidatedTableProperties) {
    if schema_contains_non_null_fields(schema) {
        add_feature_to_lists(
            TableFeature::Invariants,
            &mut validated.reader_features,
            &mut validated.writer_features,
        );
    }
}

/// Auto-enables allowed property-driven features from the table properties (see
/// [`auto_enable_property_driven_features`]).
fn maybe_auto_enable_property_driven_features(
    validated: &mut ValidatedTableProperties,
) -> Result<()> {
    let table_properties = TableProperties::new(validated.properties.clone());
    auto_enable_property_driven_features(
        ALLOWED_DELTA_FEATURES,
        &table_properties,
        &mut validated.reader_features,
        &mut validated.writer_features,
    )?;
    Ok(())
}

/// Sets materialized column name properties when row tracking is enabled.
///
/// Writes `delta.rowTracking.materializedRowIdColumnName` and
/// `delta.rowTracking.materializedRowCommitVersionColumnName` into the table
/// properties using UUID-based column names (`_row-id-col-{uuid}` and
/// `_row-commit-version-col-{uuid}`). These names record which physical columns
/// store materialized row IDs and commit versions.
///
/// Only fires when `delta.enableRowTracking=true` is set. Feature-signal-only tables
/// (`delta.feature.rowTracking=supported` without the enablement property) do not get
/// these properties because the materialized columns are part of the "enabled" state, not
/// the "supported" state.
fn maybe_set_materialized_row_tracking_column_name_properties(
    validated: &mut ValidatedTableProperties,
) {
    if !validated.is_property_true(ENABLE_ROW_TRACKING) {
        return;
    }
    validated.properties.insert(
        MATERIALIZED_ROW_ID_COLUMN_NAME.to_string(),
        format!("_row-id-col-{}", Uuid::new_v4()),
    );
    validated.properties.insert(
        MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME.to_string(),
        format!("_row-commit-version-col-{}", Uuid::new_v4()),
    );
}

/// Ensures that `inCommitTimestamp` is enabled when `catalogManaged` is present. Adds the ICT
/// feature to the protocol and sets the enablement property if not already present.
fn maybe_enable_ict_for_catalog_managed(
    validated: &mut ValidatedTableProperties,
) -> KernelResult<()> {
    let has_catalog_managed = validated
        .writer_features
        .contains(&TableFeature::CatalogManaged);
    if has_catalog_managed {
        if validated
            .properties
            .contains_key(ENABLE_IN_COMMIT_TIMESTAMPS)
            && !validated.is_property_true(ENABLE_IN_COMMIT_TIMESTAMPS)
        {
            return Err(KernelError::generic(format!(
                "Catalog-managed tables require '{ENABLE_IN_COMMIT_TIMESTAMPS}=true', \
                 but it was explicitly set to '{}'",
                validated.properties[ENABLE_IN_COMMIT_TIMESTAMPS]
            )));
        }
        add_feature_to_lists(
            TableFeature::InCommitTimestamp,
            &mut validated.reader_features,
            &mut validated.writer_features,
        );
        validated
            .properties
            .entry(ENABLE_IN_COMMIT_TIMESTAMPS.to_string())
            .or_insert_with(|| "true".to_string());
    }
    Ok(())
}

fn maybe_enable_v2_checkpoint_for_policy(validated: &mut ValidatedTableProperties) {
    let is_v2_policy = validated
        .properties
        .get(CHECKPOINT_POLICY)
        .and_then(|v| CheckpointPolicy::try_from(v.as_str()).ok())
        == Some(CheckpointPolicy::V2);
    if is_v2_policy {
        add_feature_to_lists(
            TableFeature::V2Checkpoint,
            &mut validated.reader_features,
            &mut validated.writer_features,
        );
    }
}

/// Column mapping modes IcebergCompatV2 and IcebergCompatV3 accept.
const ICEBERG_COMPAT_COLUMN_MAPPING_MODES: &[ColumnMappingMode] =
    &[ColumnMappingMode::Name, ColumnMappingMode::Id];

/// Adds Column Mapping protocol support whenever IcebergCompatV2 is supported. When
/// `delta.enableIcebergCompatV2=true`, also enables and validates V2's property dependencies.
///
/// Specifically:
///   * Set `delta.columnMapping.mode` to `name` when absent, reject if it's `none`.
///   * Reject if `delta.enableIcebergCompatV1`, `delta.enableIcebergCompatV3`, or
///     `delta.enableDeletionVectors` is `true`.
fn maybe_enable_iceberg_compat_v2_dependencies(
    validated: &mut ValidatedTableProperties,
) -> Result<()> {
    let enabled = validated.is_property_true(ENABLE_ICEBERG_COMPAT_V2);
    if !enabled
        && !validated
            .writer_features
            .contains(&TableFeature::IcebergCompatV2)
    {
        return Ok(());
    }

    add_feature_to_lists(
        TableFeature::ColumnMapping,
        &mut validated.reader_features,
        &mut validated.writer_features,
    );
    if !enabled {
        return Ok(());
    }

    validated.require_column_mapping_mode(
        "IcebergCompatV2",
        ColumnMappingMode::Name,
        ICEBERG_COMPAT_COLUMN_MAPPING_MODES,
    )?;

    // V1/V3 and deletion vectors must not be active.
    for key in [
        ENABLE_ICEBERG_COMPAT_V1,
        ENABLE_ICEBERG_COMPAT_V3,
        ENABLE_DELETION_VECTORS,
    ] {
        if validated.is_property_true(key) {
            // TODO(#3421): Remove the legacy Generic source after the error migration.
            let source = KernelError::generic(format!(
                "IcebergCompatV2 cannot be enabled together with '{key}'"
            ));
            let error = if key == ENABLE_DELETION_VECTORS {
                DeltaError::iceberg_compat_deletion_vectors_should_be_disabled(
                    2,
                    Some(Box::new(source)),
                )
            } else {
                DeltaError::iceberg_compat_versions_mutually_exclusive(2, Some(Box::new(source)))
            };
            return Err(error.into());
        }
    }

    Ok(())
}

/// When `delta.enableIcebergCompatV3=true` is set, auto-enables V3's required dependencies in
/// `validated.properties` (defaulting them when absent, rejecting conflicting values).
///
/// Specifically:
///   * Set `delta.columnMapping.mode` to `name` when absent, reject if it's `none`.
///   * Set `delta.enableRowTracking` to `true` when absent, reject if it's `false`.
///   * Reject if `delta.rowTrackingSuspended` is `true`.
///   * Reject if `delta.enableIcebergCompatV1` or `delta.enableIcebergCompatV2` is `true`.
fn maybe_enable_iceberg_compat_v3_dependencies(
    validated: &mut ValidatedTableProperties,
) -> Result<()> {
    if !validated.is_property_true(ENABLE_ICEBERG_COMPAT_V3) {
        return Ok(());
    }

    validated.require_column_mapping_mode(
        "IcebergCompatV3",
        ColumnMappingMode::Name,
        ICEBERG_COMPAT_COLUMN_MAPPING_MODES,
    )?;

    // Row tracking must not be suspended (suspension cannot coexist with row tracking actively
    // enabled, which V3 requires).
    if validated.is_property_true(ROW_TRACKING_SUSPENDED) {
        // TODO(#3421): Remove the legacy Generic source after the error migration.
        let source = KernelError::generic(format!(
            "IcebergCompatV3 cannot be enabled while '{ROW_TRACKING_SUSPENDED}' is 'true'"
        ));
        return Err(DeltaError::iceberg_compat_wrong_required_table_property(
            3,
            ROW_TRACKING_SUSPENDED,
            "false",
            "true",
            Some(Box::new(source)),
        )
        .into());
    }

    // Row tracking enablement: require `true`; default to `true`.
    match validated
        .properties
        .get(ENABLE_ROW_TRACKING)
        .map(String::as_str)
    {
        None => {
            validated
                .properties
                .insert(ENABLE_ROW_TRACKING.to_string(), "true".to_string());
        }
        Some("true") => {}
        Some(other) => {
            // TODO(#3421): Remove the legacy Generic source after the error migration.
            let source = KernelError::generic(format!(
                "IcebergCompatV3 requires '{ENABLE_ROW_TRACKING}' to be 'true', got '{other}'"
            ));
            return Err(DeltaError::iceberg_compat_wrong_required_table_property(
                3,
                ENABLE_ROW_TRACKING,
                "true",
                other,
                Some(Box::new(source)),
            )
            .into());
        }
    }

    // V1/V2 must not be active.
    for key in [ENABLE_ICEBERG_COMPAT_V1, ENABLE_ICEBERG_COMPAT_V2] {
        if validated.is_property_true(key) {
            // TODO(#3421): Remove the legacy Generic source after the error migration.
            let source = KernelError::generic(format!(
                "IcebergCompatV3 cannot be enabled together with '{key}'"
            ));
            return Err(DeltaError::iceberg_compat_versions_mutually_exclusive(
                3,
                Some(Box::new(source)),
            )
            .into());
        }
    }

    Ok(())
}

/// Adds IcebergNativeV4 dependencies when `delta.enableIcebergNativeV4=true`.
///
/// - Sets required props (`columnMapping.mode=id`, row tracking, DVs, ICT). CM *feature* is added
///   later in `maybe_apply_column_mapping_for_table_create` when mode is name/id.
/// - Adds AMT, V4, and domainMetadata features here (V4 depends on AMT directly).
#[cfg(feature = "adaptive-metadata-in-dev")]
fn maybe_enable_iceberg_native_v4_dependencies(
    validated: &mut ValidatedTableProperties,
) -> KernelResult<()> {
    // TODO(#3769): Replace per-feature dependency wiring with a general CREATE dependency resolver.
    if !validated.is_property_true(ENABLE_ICEBERG_NATIVE_V4) {
        return Ok(());
    }

    // Incompatible properties
    if validated.is_property_true(ROW_TRACKING_SUSPENDED) {
        return Err(KernelError::generic(format!(
            "IcebergNativeV4 cannot be enabled while '{ROW_TRACKING_SUSPENDED}' is 'true'"
        )));
    }

    for key in [
        ENABLE_ICEBERG_COMPAT_V1,
        ENABLE_ICEBERG_COMPAT_V2,
        ENABLE_ICEBERG_COMPAT_V3,
    ] {
        if validated.is_property_true(key) {
            return Err(KernelError::generic(format!(
                "IcebergNativeV4 cannot be enabled together with '{key}'"
            )));
        }
    }

    // Required table properties
    validated.require_column_mapping_mode(
        "IcebergNativeV4",
        ColumnMappingMode::Id,
        &[ColumnMappingMode::Id],
    )?;
    for (key, required) in [
        (ENABLE_ROW_TRACKING, "true"),
        (ENABLE_DELETION_VECTORS, "true"),
        (ENABLE_IN_COMMIT_TIMESTAMPS, "true"),
    ] {
        let value = validated
            .properties
            .entry(key.to_string())
            .or_insert_with(|| required.to_string());
        if value.as_str() != required {
            return Err(KernelError::generic(format!(
                "IcebergNativeV4 requires '{key}' to be '{required}', got '{value}'"
            )));
        }
    }

    // Required table features
    for feature in [
        TableFeature::AdaptiveMetadataPreview,
        TableFeature::IcebergNativeV4Preview,
        TableFeature::DomainMetadata,
    ] {
        add_feature_to_lists(
            feature,
            &mut validated.reader_features,
            &mut validated.writer_features,
        );
    }
    Ok(())
}

/// Conditionally applies column mapping for table creation based on the mode in properties.
///
/// If `delta.columnMapping.mode` is set to `name` or `id`, this function:
/// 1. Adds the ColumnMapping feature to the protocol
/// 2. Transforms the schema to assign IDs and physical names to all fields
/// 3. Sets `delta.columnMapping.maxColumnId` in properties
/// 4. Returns the transformed schema
///
/// If mode is `none` or not set, returns the original schema unchanged.
///
/// # Arguments
///
/// * `schema` - The table schema to potentially transform
/// * `validated` - The validated table properties (may be modified to add maxColumnId)
///
/// # Returns
///
/// A tuple of (effective_schema, column_mapping_mode).
fn maybe_apply_column_mapping_for_table_create(
    schema: &SchemaRef,
    validated: &mut ValidatedTableProperties,
) -> KernelResult<(SchemaRef, ColumnMappingMode)> {
    let column_mapping_mode = get_column_mapping_mode_from_properties(&validated.properties)?;

    let effective_schema = match column_mapping_mode {
        ColumnMappingMode::Name | ColumnMappingMode::Id => {
            // Add ColumnMapping feature to protocol (it's a ReaderWriter feature)
            add_feature_to_lists(
                TableFeature::ColumnMapping,
                &mut validated.reader_features,
                &mut validated.writer_features,
            );

            // Transform schema: preserve any pre-populated `delta.columnMapping.id` /
            // `delta.columnMapping.physicalName` annotations on input fields, fill in any
            // missing piece of that pair, and assign fresh metadata to bare fields (matches
            // delta-spark's `DeltaColumnMapping.assignColumnIdAndPhysicalName`). Seed
            // `max_id` from the schema's existing max so newly assigned IDs cannot collide
            // with preserved ones. When an Iceberg compat feature is enabled, also
            // allocate nested ids for `Array.element` and `Map.key`/`Map.value` and store them
            // under `delta.columnMapping.nested.ids` on the nearest ancestor `StructField`.
            let assign_nested_field_ids = validated.is_property_true(ENABLE_ICEBERG_COMPAT_V2)
                || validated.is_property_true(ENABLE_ICEBERG_COMPAT_V3)
                || validated.is_property_true(ENABLE_ICEBERG_NATIVE_V4);
            let mut max_id = find_max_column_id_in_schema(schema).unwrap_or(0);
            let transformed_schema =
                assign_column_mapping_metadata(schema, &mut max_id, assign_nested_field_ids)?;

            // Add maxColumnId to properties
            validated
                .properties
                .insert(COLUMN_MAPPING_MAX_COLUMN_ID.to_string(), max_id.to_string());

            Arc::new(transformed_schema)
        }
        ColumnMappingMode::None => schema.clone(),
    };

    Ok((effective_schema, column_mapping_mode))
}

/// Merges CREATE property batches into canonical properties and explicit protocol features.
///
/// Delta keys match case-insensitively. Duplicates within a batch are rejected; later batches win.
/// Values and retention compatibility are checked after merging. `delta.columnMapping.mode` is
/// then stored as its lowercase protocol value, so later CREATE steps and the committed metadata
/// see a single spelling.
/// Feature signals are omitted from stored properties.
///
/// Note: This function does not auto-set enablement properties. A feature signal like
/// `delta.feature.deletionVectors=supported` adds the feature to the protocol but does
/// not insert `delta.enableDeletionVectors=true` into the properties. Property-driven
/// auto-enablement is handled separately by [`maybe_auto_enable_property_driven_features`]
/// called after validation.
fn validate_extract_table_features_and_properties(
    property_batches: Vec<Vec<(String, String)>>,
) -> Result<ValidatedTableProperties> {
    let mut reader_features = Vec::new();
    let mut writer_features = Vec::new();

    // Feature signals (delta.feature.X=supported) are not stored in metadata. Signals and
    // properties are both canonicalized within each call, then merged in call order so a later
    // call overrides an earlier one regardless of key spelling.
    let mut feature_signals: HashMap<TableFeature, (String, String)> = HashMap::new();
    let mut normalized = HashMap::new();
    for batch in property_batches {
        let (signals, properties): (Vec<_>, Vec<_>) = batch
            .into_iter()
            .partition(|(k, _)| is_table_feature_signal_key(k));
        feature_signals.extend(canonicalize_feature_signals(signals)?);
        normalized.extend(canonicalize_property_batch_for_create(properties)?);
    }

    for (feature, (key, value)) in feature_signals {
        if value != SET_TABLE_FEATURE_SUPPORTED_VALUE {
            // TODO(#3421): Remove the generic error following the migration.
            let source = KernelError::generic(format!(
                "Invalid value '{value}' for '{key}'. Only '{SET_TABLE_FEATURE_SUPPORTED_VALUE}' is allowed."
            ));
            return Err(DeltaError::unsupported_feature_status(
                feature.as_ref(),
                &value,
                Some(Box::new(source)),
            )
            .into());
        }

        // VariantShredding requires VariantType as a dependency
        if feature == TableFeature::VariantShredding {
            add_feature_to_lists(
                TableFeature::VariantType,
                &mut reader_features,
                &mut writer_features,
            );
        }

        add_feature_to_lists(feature, &mut reader_features, &mut writer_features);
    }

    validate_property_values_for_create(&normalized)?;
    validate_log_and_deleted_file_retention(&normalized)?;
    if let Some(mode) = normalized.get_mut(COLUMN_MAPPING_MODE)
        && let Ok(parsed) = mode.parse::<ColumnMappingMode>()
    {
        *mode = parsed.to_string();
    }

    Ok(ValidatedTableProperties {
        properties: normalized,
        reader_features,
        writer_features,
    })
}

/// Maps the `delta.feature.*` entries of one `with_table_properties` call to the
/// [`TableFeature`]s they name, keeping each entry's original key and value for error messages.
/// Prefix and feature name match case-insensitively, so `DELTA.FEATURE.DeletionVectors` and
/// `delta.feature.deletionVectors` both map to [`TableFeature::DeletionVectors`]. Two entries
/// that map to the same feature in one call are rejected.
fn canonicalize_feature_signals(
    signals: Vec<(String, String)>,
) -> KernelResult<HashMap<TableFeature, (String, String)>> {
    let mut resolved = HashMap::new();
    for (key, value) in signals {
        let Some(feature_name) = strip_table_feature_signal_prefix(&key) else {
            continue;
        };
        let Some(feature) = ALLOWED_DELTA_FEATURES
            .iter()
            .find(|feature| feature.as_ref().eq_ignore_ascii_case(feature_name))
            .cloned()
        else {
            return Err(KernelError::generic(format!(
                "Enabling feature '{feature_name}' via '{key}' is not supported during CREATE TABLE"
            )));
        };
        if let Some((existing, _)) = resolved.insert(feature, (key.clone(), value)) {
            return Err(KernelError::generic(format!(
                "Conflicting spellings of feature signal '{existing}' and '{key}' in the same \
                 request"
            )));
        }
    }
    Ok(resolved)
}

/// Builder for configuring a new Delta table.
///
/// Use this to configure table properties before building a [`CreateTableTransaction`].
/// If the table build fails, no transaction will be created.
///
/// Created via [`create_table()`](super::super::create_table::create_table).
///
/// cbindgen:ignore
pub type CreateTableTransactionBuilder<MODE = Imperative> = TransactionBuilder<CreateTable, MODE>;

/// Opaque state collected by create-table-specific builder setters.
#[doc(hidden)]
pub struct CreateTableBuilderState {
    path: String,
    schema: SchemaRef,
    /// One entry per `with_table_properties` call, in call order.
    table_properties: Vec<Vec<(String, String)>>,
    data_layout: DataLayout,
}

impl TransactionBuilder<CreateTable> {
    /// Creates a new CreateTableTransactionBuilder.
    ///
    /// This is typically called via
    /// [`create_table()`](super::super::create_table::create_table) rather than directly.
    #[internal_api]
    pub(crate) fn new(
        path: impl AsRef<str>,
        schema: SchemaRef,
        engine_info: impl Into<String>,
        data_change: bool,
    ) -> Self {
        Self {
            common_state: TransactionBuilderState::new(engine_info.into(), data_change),
            local_state: CreateTableBuilderState {
                path: path.as_ref().to_string(),
                schema,
                table_properties: Vec::new(),
                data_layout: DataLayout::None,
            },
            _mode: PhantomData,
        }
    }
}

impl<MODE: ExecutionMode> TransactionBuilder<CreateTable, MODE> {
    /// Sets table properties for the new Delta table.
    ///
    /// Custom application properties (those not starting with `delta.`) are always allowed.
    /// Delta properties (`delta.*`) are validated during [`build()`] by the shared table-property
    /// registry: keys match case-insensitively and are stored in their canonical spelling, and
    /// values must be valid for the property. Feature flags (`delta.feature.*=supported`) are
    /// supported for the subset of features listed in `ALLOWED_DELTA_FEATURES`.
    ///
    /// This method can be called multiple times. If a property key already exists from a
    /// previous call, the new value will overwrite the old one. For `delta.*` keys this holds
    /// across spellings (`DELTA.checkpointInterval` overrides `delta.checkpointInterval`). Within a
    /// single call, two entries for the same `delta.*` key are rejected at [`build()`].
    ///
    /// # Arguments
    ///
    /// * `properties` - A map of table property names to their values
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # use delta_kernel::transaction::create_table::create_table;
    /// # use delta_kernel::schema::{StructType, DataType, StructField};
    /// # use std::sync::Arc;
    /// # fn example() -> delta_kernel::KernelResult<()> {
    /// # let schema = Arc::new(StructType::try_new(vec![StructField::nullable("id", DataType::INTEGER)])?);
    /// let builder = create_table("/path/to/table", schema, "MyApp/1.0", /* data_change */ true)
    ///     .with_table_properties([
    ///         ("myapp.version", "1.0"),
    ///         ("myapp.author", "test"),
    ///     ]);
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// [`build()`]: CreateTableTransactionBuilder::build
    #[internal_api]
    pub(crate) fn with_table_properties<I, K, V>(mut self, properties: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        let batch: Vec<(String, String)> = properties
            .into_iter()
            .map(|(k, v)| (k.into(), v.into()))
            .collect();
        if !batch.is_empty() {
            self.local_state.table_properties.push(batch);
        }
        self
    }

    /// Sets the data layout for the new Delta table.
    ///
    /// The data layout determines how data files are organized within the table:
    ///
    /// - [`DataLayout::None`]: No special organization (default)
    /// - [`DataLayout::Clustered`]: Data files are optimized for queries on clustering columns
    /// - [`DataLayout::Partitioned`]: Data files are organized into directories by partition column
    ///   values
    ///
    /// Partitioning and clustering are mutually exclusive.
    ///
    /// Calling this method multiple times replaces the previous layout. Only the last
    /// `with_data_layout()` call takes effect.
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # use delta_kernel::transaction::create_table::create_table;
    /// # use delta_kernel::transaction::data_layout::DataLayout;
    /// # use delta_kernel::schema::{StructType, DataType, StructField};
    /// # use std::sync::Arc;
    /// # fn example() -> delta_kernel::KernelResult<()> {
    /// # let schema = Arc::new(StructType::try_new(vec![
    /// #     StructField::nullable("id", DataType::INTEGER),
    /// #     StructField::nullable("date", DataType::STRING),
    /// # ])?);
    /// // Clustered layout:
    /// let builder = create_table(
    ///     "/path/to/table", schema.clone(), "MyApp/1.0", /* data_change */ true,
    /// )
    ///     .with_data_layout(DataLayout::clustered(["id"]));
    ///
    /// // Partitioned layout:
    /// let builder = create_table("/path/to/table", schema, "MyApp/1.0", /* data_change */ true)
    ///     .with_data_layout(DataLayout::partitioned(["date"]));
    /// # Ok(())
    /// # }
    /// ```
    #[internal_api]
    pub(crate) fn with_data_layout(mut self, layout: DataLayout) -> Self {
        self.local_state.data_layout = layout;
        self
    }

    /// Builds a [`CreateTableTransaction`] that can be committed to create the table.
    ///
    /// The returned [`CreateTableTransaction`] only exposes operations that are valid for
    /// table creation. Operations like removing files, removing domain metadata, or updating
    /// deletion vectors are not available, preventing misuse at compile time.
    ///
    /// The caller-supplied `data_change` is preserved, including when no files are staged.
    ///
    /// This method performs validation:
    /// - Checks that the table path is valid
    /// - Verifies the table doesn't already exist
    /// - Validates the schema and metadata annotations
    /// - Validates the data layout is valid
    /// - Validates table property keys and values
    ///
    /// Non-null columns (`nullable: false`) are allowed. The `invariants` writer feature is
    /// auto-added to the protocol when the schema has any non-null column.
    ///
    /// Empty schemas are accepted. The resulting table cannot be read or blind-appended to
    /// until columns are added via `ALTER TABLE ADD COLUMN`.
    ///
    /// # Arguments
    ///
    /// * `engine` - The engine instance to use for validation
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The table path is invalid
    /// - A table already exists at the given path
    /// - Schema or metadata annotation validation fails
    /// - The data layout is invalid
    /// - Unsupported delta properties or feature flags are specified
    /// - A delta property has an invalid value
    /// - A single `with_table_properties` call sets the same delta property or feature flag more
    ///   than once, including through different key spellings
    /// - `delta.logRetentionDuration` is shorter in whole milliseconds than
    ///   `delta.deletedFileRetentionDuration`
    /// - The value of `delta.parquet.compression.codec` is not a recognized codec
    /// - Connector commit information does not contain exactly one row
    /// - An application transaction identifier occurs more than once
    ///
    /// Invalid retention intervals return [`KernelError::ParseIntervalError`], preserving the
    /// property name, raw value, and parser reason.
    #[internal_api]
    pub(crate) fn build(self, engine: &dyn Engine) -> Result<CreateTableTransaction<MODE>> {
        self.common_state.validate()?;

        // Validate path
        let table_url = try_parse_uri(&self.local_state.path)?;

        // Check if table already exists by looking for _delta_log directory
        let delta_log_url = table_url.join("_delta_log/").map_err(KernelError::from)?;
        let storage = engine.storage_handler();
        ensure_table_does_not_exist(storage.as_ref(), &delta_log_url, &self.local_state.path)?;

        // Validate and transform table properties
        // - Extracts and validates feature signals
        // - Removes feature signals from properties (they shouldn't be stored in metadata)
        // - Returns reader/writer features to add to protocol
        let mut validated =
            validate_extract_table_features_and_properties(self.local_state.table_properties)?;

        // Run before the IcebergCompat steps so that compat conflicts report against V4.
        // Run before column mapping so that the defaults apply.
        #[cfg(feature = "adaptive-metadata-in-dev")]
        maybe_enable_iceberg_native_v4_dependencies(&mut validated)?;

        // When IcebergCompatV2 is enabled, fill in / validate required dependencies before column
        // mapping is applied so the CM mode is in place. This must run before
        // `maybe_apply_column_mapping_for_table_create`,
        // `maybe_auto_enable_property_driven_features`, and
        // `maybe_set_materialized_row_tracking_column_name_properties`.
        maybe_enable_iceberg_compat_v2_dependencies(&mut validated)?;

        // When IcebergCompatV3 is enabled, fill in and validate its column-mapping and row-tracking
        // dependencies. This must run before `maybe_apply_column_mapping_for_table_create`,
        // `maybe_auto_enable_property_driven_features`, and
        // `maybe_set_materialized_row_tracking_column_name_properties`.
        maybe_enable_iceberg_compat_v3_dependencies(&mut validated)?;

        // Apply column mapping if mode is name or id (must happen BEFORE data layout)
        let (mut effective_schema, column_mapping_mode) =
            maybe_apply_column_mapping_for_table_create(&self.local_state.schema, &mut validated)?;

        // Validate the schema and metadata annotations.
        // Empty schemas are intentionally allowed.
        validate_schema(
            &effective_schema,
            column_mapping_mode,
            validated.is_property_true(ENABLE_CHANGE_DATA_FEED),
        )?;

        // Strip CM metadata in `None` mode: a new table has no prior schema (passed as `None`), so
        // any annotation the caller supplied is newly introduced (see
        // `strip_stray_column_mapping_metadata`).
        if column_mapping_mode == ColumnMappingMode::None {
            // A new table has no prior schema, so nothing was carried in (`current_has_cm =
            // false`).
            if let Some(stripped) = strip_stray_column_mapping_metadata(false, &effective_schema) {
                effective_schema = Arc::new(stripped);
            }
        }

        // Validate data layout and resolve column names (physical for clustering, logical
        // for partitioning). Adds required table features for clustering.
        let data_layout_result = apply_data_layout(
            &self.local_state.data_layout,
            &effective_schema,
            column_mapping_mode,
            &mut validated,
        )?;

        // Schema-driven auto-enablement: detect types or annotations that require a feature
        maybe_enable_variant_type(&effective_schema, &mut validated);
        maybe_enable_file_type_preview(&effective_schema, &mut validated);
        maybe_enable_timestamp_ntz(&effective_schema, &mut validated);
        maybe_enable_collations(&effective_schema, &mut validated);
        #[cfg(feature = "geo-type-in-dev")]
        maybe_enable_geospatial(&effective_schema, &mut validated);
        maybe_enable_invariants(&effective_schema, &mut validated);

        // Property-driven auto-enablement: check enablement properties
        maybe_auto_enable_property_driven_features(&mut validated)?;

        // Auto-enable inCommitTimestamp for catalogManaged tables
        maybe_enable_ict_for_catalog_managed(&mut validated)?;

        // Auto-enable v2Checkpoint when checkpointPolicy=v2
        maybe_enable_v2_checkpoint_for_policy(&mut validated);

        // Set materialized row tracking column names when row tracking is enabled.
        maybe_set_materialized_row_tracking_column_name_properties(&mut validated);

        ensure_domain_metadata_dependency(
            &mut validated.reader_features,
            &mut validated.writer_features,
        );
        // Create Protocol action with table features support
        let protocol =
            Protocol::try_new_modern(validated.reader_features, validated.writer_features)?;

        // Create Metadata action with filtered properties (feature signals removed)
        // Use effective_schema which includes column mapping annotations if enabled
        // Partition columns are validated to be top-level, so each ColumnName has
        // exactly one path component. Extract it with remove(0).
        let partition_columns: Vec<String> = data_layout_result
            .partition_columns
            .map(|cols| cols.into_iter().map(|c| c.into_inner().remove(0)).collect())
            .unwrap_or_default();
        let metadata = Metadata::try_new(
            None, // name
            None, // description
            effective_schema.clone(),
            partition_columns,
            current_time_ms()?,
            validated.properties,
        )?;

        // Build TableConfiguration directly for the new table
        let table_configuration = TableConfiguration::try_new(metadata, protocol, table_url, 0)?;
        // TODO(#3695): Support creating tables with generated columns.
        if table_configuration.has_generation_expressions() {
            return Err(KernelError::unsupported(
                "Setting `delta.generationExpression` column metadata is not supported during \
                 CREATE TABLE",
            )
            .into());
        }

        // Create Transaction<CreateTable> with the effective table configuration
        let transaction = try_new_create_table(
            table_configuration,
            data_layout_result.system_domain_metadata,
            data_layout_result.clustering_columns,
            self.common_state,
        )?;
        transaction.validate_domain_metadata_operations()?;
        Ok(transaction)
    }
}

fn try_new_create_table<MODE: ExecutionMode>(
    effective_table_config: TableConfiguration,
    system_domain_metadata: Vec<DomainMetadata>,
    clustering_columns: Option<Vec<ColumnName>>,
    common_state: TransactionBuilderState,
) -> Result<Transaction<CreateTable, MODE>> {
    // Run the same checks as the write path so the created table is writable.
    effective_table_config.ensure_write_supported()?;

    let span = tracing::info_span!(
        "txn",
        path = %effective_table_config.table_root(),
        operation = "CREATE",
    );
    let commit_timestamp = current_time_ms()?;
    Ok(Transaction {
        should_emit_protocol: true,
        should_emit_metadata: true,
        system_domain_metadata_additions: system_domain_metadata,
        physical_clustering_columns: clustering_columns,
        ..Transaction::new(
            common_state,
            effective_table_config,
            CommitOperation::CreateTable,
            span,
            commit_timestamp,
        )
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rstest::rstest;

    use super::*;
    use crate::arrow::array::StringArray;
    use crate::arrow::datatypes::Schema as ArrowSchema;
    use crate::arrow::record_batch::RecordBatch;
    use crate::committer::FileSystemCommitter;
    use crate::engine::arrow_conversion::TryIntoArrow;
    use crate::engine::arrow_data::ArrowEngineData;
    use crate::engine::sync::SyncEngine;
    use crate::expressions::{ColumnName, column_name};
    use crate::metrics::MetricEvent;
    use crate::scan::data_skipping::stats_schema::StripFieldMetadataTransform;
    use crate::schema::{
        ColumnMetadataKey, DataType, MetadataValue, StructField, schema, schema_ref, try_schema,
    };
    use crate::table_features::FeatureType;
    use crate::table_properties::{
        APPEND_ONLY, CHECKPOINT_INTERVAL, CHECKPOINT_POLICY, COLUMN_MAPPING_MAX_COLUMN_ID,
        DATA_SKIPPING_NUM_INDEXED_COLS, DATA_SKIPPING_STATS_COLUMNS,
        DELETED_FILE_RETENTION_DURATION, ENABLE_EXPIRED_LOG_CLEANUP, ENABLE_ICEBERG_COMPAT_V1,
        ENABLE_ICEBERG_COMPAT_V2, ENABLE_ICEBERG_COMPAT_V3, ENABLE_TYPE_WIDENING,
        LOG_RETENTION_DURATION, PARQUET_FORMAT_VERSION,
    };
    use crate::transforms::SchemaTransform;
    use crate::unit_test_utils::{
        CapturingReporter, assert_result_error_with_message, build_complex_nested_kernel_schema,
        field_with_generation_expression, install_thread_local_metrics_reporter,
    };
    use crate::{Error, KernelError, Result};

    /// Validates `properties` as a single `with_table_properties` call.
    fn validate_properties(
        properties: HashMap<String, String>,
    ) -> Result<ValidatedTableProperties> {
        validate_extract_table_features_and_properties(vec![properties.into_iter().collect()])
    }

    fn test_schema() -> SchemaRef {
        schema_ref! { not_null "id": INTEGER }
    }

    #[test]
    fn test_basic_builder_creation() {
        let schema = test_schema();
        let builder = CreateTableTransactionBuilder::new(
            "/path/to/table",
            schema.clone(),
            "TestApp/1.0",
            true,
        );

        assert_eq!(builder.local_state.path, "/path/to/table");
        assert_eq!(builder.common_state.engine_info, "TestApp/1.0");
        assert!(builder.local_state.table_properties.is_empty());
    }

    #[rstest]
    fn common_builder_state_preserves_data_change_through_empty_commit(
        #[values(false, true)] expected_data_change: bool,
        #[values(false, true)] skip_dedup_validation: bool,
    ) -> Result<()> {
        let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
        let table_path = tempdir.path().join("table");
        std::fs::create_dir(&table_path).map_err(KernelError::from)?;
        let engine = SyncEngine::new();
        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());

        let mut builder = CreateTableTransactionBuilder::new(
            table_path.to_string_lossy(),
            test_schema(),
            "test-engine",
            expected_data_change,
        )
        .with_correlation_id("test-correlation")
        .with_operation_parameters([("mode", Some("Create"))])
        .with_transaction_id("app", 7);
        if skip_dedup_validation {
            builder = builder.without_dedup_validation();
        }
        let transaction = builder.build(&engine)?;

        assert_eq!(transaction.skip_dedup_validation, skip_dedup_validation);
        assert_eq!(transaction.engine_info, "test-engine");
        assert_eq!(
            transaction.correlation_id.as_deref(),
            Some("test-correlation")
        );
        assert_eq!(
            transaction.operation_parameters.as_ref().unwrap()["mode"].as_deref(),
            Some("Create")
        );
        assert_eq!(transaction.set_transactions[0].app_id, "app");
        assert_eq!(transaction.set_transactions[0].version, 7);
        assert_eq!(
            transaction.set_transactions[0].last_updated,
            Some(transaction.commit_timestamp)
        );
        assert_eq!(transaction.data_change, expected_data_change);
        let committed = transaction
            .commit(&engine, &FileSystemCommitter)?
            .unwrap_committed();
        assert_eq!(committed.commit_version(), 0);
        let metrics = reporter
            .events()
            .into_iter()
            .find_map(|event| match event {
                MetricEvent::TransactionCommitSuccess(metrics) => Some(metrics),
                _ => None,
            })
            .expect("create-table commit metrics");
        assert_eq!(metrics.data_change, expected_data_change);
        assert_eq!(metrics.num_add_files, 0);
        assert_eq!(metrics.num_remove_files, 0);
        Ok(())
    }

    #[rstest]
    #[case(0)]
    #[case(2)]
    fn builder_rejects_non_single_row_commit_info(#[case] row_count: usize) -> KernelResult<()> {
        let tempdir = tempfile::tempdir()?;
        let table_path = tempdir.path().join("table");
        std::fs::create_dir(&table_path)?;
        let commit_info_schema = schema_ref! { nullable "tag": STRING };
        let arrow_schema: ArrowSchema = commit_info_schema.as_ref().try_into_arrow()?;
        let commit_info = Box::new(ArrowEngineData::new(RecordBatch::try_new(
            Arc::new(arrow_schema),
            vec![Arc::new(StringArray::from(vec![Some("value"); row_count]))],
        )?));

        let error = CreateTableTransactionBuilder::new(
            table_path.to_string_lossy(),
            test_schema(),
            "test-engine",
            true,
        )
        .with_commit_info(commit_info, commit_info_schema)
        .build(&SyncEngine::new())
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Connector commit info must contain exactly one row"),
            "{error}"
        );
        Ok(())
    }

    #[test]
    fn duplicate_transaction_ids_are_rejected() -> KernelResult<()> {
        let tempdir = tempfile::tempdir()?;
        let table_path = tempdir.path().join("table");
        std::fs::create_dir(&table_path)?;
        let error = CreateTableTransactionBuilder::new(
            table_path.to_string_lossy(),
            test_schema(),
            "test-engine",
            true,
        )
        .with_transaction_id("app", 1)
        .with_transaction_id("app", 2)
        .build(&SyncEngine::new())
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("app_id app appears more than once"),
            "{error}"
        );
        Ok(())
    }

    #[rstest]
    #[case::missing_feature("app.config", None, "DomainMetadataTableFeature")]
    #[case::reserved_domain(
        "delta.custom",
        Some(("delta.feature.domainMetadata", "supported")),
        "system controlled"
    )]
    fn invalid_domain_metadata_is_rejected_during_build(
        #[case] domain: &str,
        #[case] property: Option<(&str, &str)>,
        #[case] expected: &str,
    ) -> KernelResult<()> {
        // GIVEN: domain metadata with either missing feature support or a reserved domain name.
        let tempdir = tempfile::tempdir()?;
        let table_path = tempdir.path().join("table");
        std::fs::create_dir(&table_path)?;
        let mut builder = CreateTableTransactionBuilder::new(
            table_path.to_string_lossy(),
            test_schema(),
            "test-engine",
            true,
        )
        .with_domain_metadata(domain, "{}");
        if let Some(property) = property {
            builder = builder.with_table_properties([property]);
        }

        // WHEN: the create-table transaction is built.
        let error = builder.build(&SyncEngine::new()).unwrap_err();
        // THEN: missing support preserves the Kernel cause, while reserved names stay Kernel
        // errors.
        assert!(error.to_string().contains(expected), "{error}");
        if property.is_none() {
            let crate::Error::Delta(error) = error else {
                panic!("expected Delta error")
            };
            assert_eq!(error.name(), "DELTA_DOMAIN_METADATA_NOT_SUPPORTED");
            assert_eq!(error.parameters()[0].value(), domain);
            assert!(matches!(
                std::error::Error::source(&error)
                    .unwrap()
                    .downcast_ref::<KernelError>()
                    .unwrap()
                    .without_backtrace(),
                KernelError::Unsupported(_)
            ));
        } else {
            assert!(
                matches!(error, crate::Error::Kernel(source) if matches!(source.without_backtrace(), KernelError::Generic(_)))
            );
        }
        Ok(())
    }

    #[test]
    fn user_domain_cannot_conflict_with_generated_clustering_domain() -> KernelResult<()> {
        let tempdir = tempfile::tempdir()?;
        let table_path = tempdir.path().join("table");
        std::fs::create_dir(&table_path)?;
        let error = CreateTableTransactionBuilder::new(
            table_path.to_string_lossy(),
            test_schema(),
            "test-engine",
            true,
        )
        .with_data_layout(DataLayout::clustered(["id"]))
        .with_domain_metadata("delta.clustering", "{}")
        .build(&SyncEngine::new())
        .unwrap_err();

        assert!(error.to_string().contains("system controlled"), "{error}");
        Ok(())
    }

    #[test]
    fn test_nested_path_builder_creation() {
        let schema = test_schema();
        let builder = CreateTableTransactionBuilder::new(
            "/path/to/table/nested",
            schema.clone(),
            "TestApp/1.0",
            true,
        );

        assert_eq!(builder.local_state.path, "/path/to/table/nested");
    }

    #[test]
    fn test_with_table_properties() {
        let schema = test_schema();

        let builder =
            CreateTableTransactionBuilder::new("/path/to/table", schema, "TestApp/1.0", true)
                .with_table_properties([("key1", "value1")]);

        assert_eq!(
            builder.local_state.table_properties,
            vec![vec![("key1".to_string(), "value1".to_string())]]
        );
    }

    #[test]
    fn test_with_multiple_table_properties() {
        let schema = test_schema();

        let builder =
            CreateTableTransactionBuilder::new("/path/to/table", schema, "TestApp/1.0", true)
                .with_table_properties([("key1", "value1")])
                .with_table_properties([("key2", "value2")]);

        assert_eq!(
            builder.local_state.table_properties,
            vec![
                vec![("key1".to_string(), "value1".to_string())],
                vec![("key2".to_string(), "value2".to_string())],
            ]
        );
    }

    #[rstest]
    // Names a user would expect.
    #[case::lowercase_prefix("delta.constraints.positive")]
    // Unusual names, rejected like any other CHECK constraint key.
    #[case::bare_prefix("delta.constraints.")]
    fn create_table_rejects_check_constraint_properties(#[case] key: &str) {
        let properties = HashMap::from([(key.to_string(), "amount > 0".to_string())]);
        let result = validate_properties(properties);
        assert_result_error_with_message(result, "Setting CHECK constraint property");
    }

    #[test]
    fn create_table_rejects_generation_expressions() -> KernelResult<()> {
        let tempdir = tempfile::tempdir()?;
        let table_path = tempdir.path().join("table");
        std::fs::create_dir(&table_path)?;
        let schema = schema_ref! {
            nullable "event_time": TIMESTAMP,
            (field_with_generation_expression("event_year", DataType::INTEGER, "YEAR(event_time)")),
        };

        let result = CreateTableTransactionBuilder::new(
            table_path.to_string_lossy(),
            schema,
            "test-engine",
            true,
        )
        .build(&SyncEngine::new());

        let is_unsupported = matches!(&result, Err(Error::Kernel(KernelError::Unsupported(_))));
        assert!(is_unsupported);
        assert_result_error_with_message(result, "delta.generationExpression");
        Ok(())
    }

    #[test]
    fn test_validate_supported_properties() {
        // Empty properties are allowed
        let properties = HashMap::new();
        let result = validate_properties(properties);
        assert!(result.is_ok());
        let validated = result.unwrap();
        assert!(validated.properties.is_empty());
        assert!(validated.reader_features.is_empty());
        assert!(validated.writer_features.is_empty());

        // User/application properties are allowed and preserved
        let mut properties = HashMap::new();
        properties.insert("myapp.version".to_string(), "1.0".to_string());
        properties.insert("custom.setting".to_string(), "value".to_string());
        let result = validate_properties(properties);
        assert!(result.is_ok());
        let validated = result.unwrap();
        assert_eq!(validated.properties.len(), 2);
        assert_eq!(
            validated.properties.get("myapp.version"),
            Some(&"1.0".to_string())
        );
        assert_eq!(
            validated.properties.get("custom.setting"),
            Some(&"value".to_string())
        );
    }

    #[test]
    fn test_parquet_format_version_accepted() {
        let properties =
            HashMap::from([(PARQUET_FORMAT_VERSION.to_string(), "2.12.0".to_string())]);
        let validated = validate_properties(properties).unwrap();
        assert_eq!(
            validated.properties.get(PARQUET_FORMAT_VERSION),
            Some(&"2.12.0".to_string()),
        );
        assert!(validated.reader_features.is_empty());
        assert!(validated.writer_features.is_empty());
    }

    #[rstest::rstest]
    #[case::num_indexed_cols_cap(DATA_SKIPPING_NUM_INDEXED_COLS, "16")]
    #[case::num_indexed_cols_all(DATA_SKIPPING_NUM_INDEXED_COLS, "-1")]
    #[case::stats_columns_multi(DATA_SKIPPING_STATS_COLUMNS, "a,b,c")]
    #[case::stats_columns_single(DATA_SKIPPING_STATS_COLUMNS, "a")]
    fn test_data_skipping_properties_accepted(#[case] key: &str, #[case] value: &str) {
        let properties = HashMap::from([(key.to_string(), value.to_string())]);
        let validated = validate_properties(properties).unwrap();
        assert_eq!(validated.properties.get(key), Some(&value.to_string()));
        assert!(validated.reader_features.is_empty());
        assert!(validated.writer_features.is_empty());
    }

    #[test]
    fn test_metadata_maintenance_properties_accepted() {
        // Log/checkpoint maintenance configs are metadata-only: accepted at CREATE, stored
        // verbatim, and enable no table feature.
        let properties = HashMap::from([
            (
                LOG_RETENTION_DURATION.to_string(),
                "interval 30 days".to_string(),
            ),
            (
                DELETED_FILE_RETENTION_DURATION.to_string(),
                "interval 7 days".to_string(),
            ),
            (ENABLE_EXPIRED_LOG_CLEANUP.to_string(), "true".to_string()),
            (CHECKPOINT_INTERVAL.to_string(), "10".to_string()),
        ]);
        let validated = validate_properties(properties).unwrap();
        assert_eq!(
            validated.properties.get(LOG_RETENTION_DURATION),
            Some(&"interval 30 days".to_string()),
        );
        assert_eq!(
            validated.properties.get(DELETED_FILE_RETENTION_DURATION),
            Some(&"interval 7 days".to_string()),
        );
        assert_eq!(
            validated.properties.get(ENABLE_EXPIRED_LOG_CLEANUP),
            Some(&"true".to_string()),
        );
        assert_eq!(
            validated.properties.get(CHECKPOINT_INTERVAL),
            Some(&"10".to_string()),
        );
        assert!(validated.reader_features.is_empty());
        assert!(validated.writer_features.is_empty());
    }

    #[rstest::rstest]
    #[case::v2(&[(CHECKPOINT_POLICY, "v2")], true)]
    #[case::classic(&[(CHECKPOINT_POLICY, "classic")], false)]
    fn test_checkpoint_policy_feature_enablement(
        #[case] properties: &[(&str, &str)],
        #[case] expect_v2_checkpoint_feature: bool,
    ) {
        let properties: HashMap<String, String> = properties
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        let mut validated = validate_properties(properties).unwrap();

        maybe_enable_v2_checkpoint_for_policy(&mut validated);

        assert_eq!(
            validated
                .reader_features
                .contains(&TableFeature::V2Checkpoint),
            expect_v2_checkpoint_feature,
        );
        assert_eq!(
            validated
                .writer_features
                .contains(&TableFeature::V2Checkpoint),
            expect_v2_checkpoint_feature,
        );
        assert!(validated.properties.contains_key(CHECKPOINT_POLICY));
    }

    #[test]
    fn test_create_canonicalizes_case_insensitive_delta_keys() {
        let properties =
            HashMap::from([("DELTA.checkpointInterval".to_string(), "10".to_string())]);
        let validated = validate_properties(properties).unwrap();
        assert_eq!(
            validated.properties.get(CHECKPOINT_INTERVAL),
            Some(&"10".to_string())
        );
        assert!(
            !validated
                .properties
                .contains_key("DELTA.checkpointInterval")
        );
    }

    #[rstest]
    #[case::mixed_prefix("DELTA.feature.deletionVectors")]
    #[case::upper_suffix("delta.feature.DELETIONVECTORS")]
    #[case::all_upper("DELTA.FEATURE.DELETIONVECTORS")]
    fn test_create_accepts_mixed_case_feature_signal(#[case] key: &str) {
        let properties = HashMap::from([(key.to_string(), "supported".to_string())]);
        let validated = validate_properties(properties).unwrap();
        assert!(
            validated
                .reader_features
                .contains(&TableFeature::DeletionVectors)
        );
        assert!(
            validated
                .writer_features
                .contains(&TableFeature::DeletionVectors)
        );
        assert!(
            !validated
                .properties
                .keys()
                .any(|stored| stored.eq_ignore_ascii_case(key))
        );
    }

    #[test]
    fn test_create_later_call_overrides_earlier_call_across_key_spellings() {
        let validated = validate_extract_table_features_and_properties(vec![
            vec![("DELTA.checkpointInterval".to_string(), "10".to_string())],
            vec![("delta.checkpointInterval".to_string(), "20".to_string())],
        ])
        .unwrap();
        assert_eq!(validated.properties[CHECKPOINT_INTERVAL], "20");
        assert_eq!(validated.properties.len(), 1);
    }

    #[test]
    fn test_create_rejects_conflicting_spellings_within_one_call() {
        assert_result_error_with_message(
            validate_extract_table_features_and_properties(vec![vec![
                ("DELTA.checkpointInterval".to_string(), "10".to_string()),
                ("delta.checkpointInterval".to_string(), "20".to_string()),
            ]]),
            "Conflicting spellings of table property 'delta.checkpointInterval'",
        );
    }

    #[test]
    fn test_create_later_call_replaces_invalid_value_from_earlier_call() {
        let validated = validate_extract_table_features_and_properties(vec![
            vec![(
                "delta.parquet.compression.codec".to_string(),
                "invalid".to_string(),
            )],
            vec![(
                "DELTA.parquet.compression.codec".to_string(),
                "snappy".to_string(),
            )],
        ])
        .unwrap();
        assert_eq!(
            validated.properties["delta.parquet.compression.codec"],
            "snappy"
        );
    }

    #[test]
    fn test_create_later_feature_signal_overrides_earlier_across_spellings() {
        let validated = validate_extract_table_features_and_properties(vec![
            vec![(
                "DELTA.FEATURE.DELETIONVECTORS".to_string(),
                "unsupported".to_string(),
            )],
            vec![(
                "delta.feature.deletionVectors".to_string(),
                "supported".to_string(),
            )],
        ])
        .unwrap();
        assert!(
            validated
                .writer_features
                .contains(&TableFeature::DeletionVectors)
        );
    }

    #[test]
    fn test_create_rejects_invalid_feature_signal_value_in_final_call() {
        assert_result_error_with_message(
            validate_extract_table_features_and_properties(vec![
                vec![(
                    "delta.feature.deletionVectors".to_string(),
                    "supported".to_string(),
                )],
                vec![(
                    "DELTA.feature.DELETIONVECTORS".to_string(),
                    "unsupported".to_string(),
                )],
            ]),
            "Expecting the status for table feature deletionVectors to be \"supported\", \
             but got \"unsupported\".",
        );
    }

    #[test]
    fn test_create_rejects_conflicting_feature_signal_spellings_within_one_call() {
        assert_result_error_with_message(
            validate_extract_table_features_and_properties(vec![vec![
                (
                    "DELTA.FEATURE.DELETIONVECTORS".to_string(),
                    "supported".to_string(),
                ),
                (
                    "delta.feature.deletionVectors".to_string(),
                    "supported".to_string(),
                ),
            ]]),
            "Conflicting spellings of feature signal",
        );
    }

    #[rstest]
    #[case::nonzero_calendar_interval(
        DELETED_FILE_RETENTION_DURATION,
        "interval 7 days 1 month",
        "Invalid value 'interval 7 days 1 month' for table property 'delta.deletedFileRetentionDuration'"
    )]
    #[case::trailing_garbage(
        LOG_RETENTION_DURATION,
        "interval 30 days foo",
        "Invalid value 'interval 30 days foo' for table property 'delta.logRetentionDuration'"
    )]
    fn test_create_rejects_invalid_retention_intervals(
        #[case] key: &str,
        #[case] value: &str,
        #[case] expected: &str,
    ) {
        assert_result_error_with_message(
            validate_properties(HashMap::from([(key.to_string(), value.to_string())])),
            expected,
        );
    }

    #[test]
    fn test_create_rejects_invalid_property_values() {
        assert_result_error_with_message(
            validate_properties(HashMap::from([(
                CHECKPOINT_INTERVAL.to_string(),
                "abc".to_string(),
            )])),
            "Invalid value 'abc' for 'delta.checkpointInterval'",
        );
    }

    #[rstest]
    #[case::single_component("interval 1 days", "interval 7 days")]
    #[case::compound("interval 7 days", "interval 7 days 24 hours")]
    fn test_create_rejects_incompatible_retention_durations(
        #[case] log: &str,
        #[case] deleted: &str,
    ) {
        let result = validate_properties(HashMap::from([
            (LOG_RETENTION_DURATION.to_string(), log.to_string()),
            (
                DELETED_FILE_RETENTION_DURATION.to_string(),
                deleted.to_string(),
            ),
        ]));
        let Err(Error::Kernel(error)) = result else {
            panic!("expected retention compatibility error");
        };
        assert!(
            matches!(
                error.without_backtrace(),
                KernelError::Generic(message)
                if message.contains("needs to be greater than or equal to")
            ),
            "error={error}"
        );
    }

    #[test]
    fn test_validate_unsupported_properties() {
        // Delta properties CREATE does not accept are rejected
        let mut properties = HashMap::new();
        properties.insert(ENABLE_ICEBERG_COMPAT_V1.to_string(), "true".to_string());
        assert_result_error_with_message(
            validate_properties(properties),
            "Setting delta property 'delta.enableIcebergCompatV1' is not supported",
        );

        // Feature signals for features not in ALLOWED_DELTA_FEATURES are rejected
        let properties = HashMap::from([(
            "delta.feature.identityColumns".to_string(),
            "supported".to_string(),
        )]);
        assert_result_error_with_message(
            validate_properties(properties),
            "Enabling feature 'identityColumns' via 'delta.feature.identityColumns' is not supported",
        );

        // Clustering feature signal is rejected - users must use with_clustering_columns() instead
        let properties = HashMap::from([(
            "delta.feature.clustering".to_string(),
            "supported".to_string(),
        )]);
        assert_result_error_with_message(
            validate_properties(properties),
            "Enabling feature 'clustering' via 'delta.feature.clustering' is not supported",
        );

        // Mixed properties with unsupported delta property are rejected
        let mut properties = HashMap::new();
        properties.insert("myapp.version".to_string(), "1.0".to_string());
        properties.insert(ENABLE_ICEBERG_COMPAT_V1.to_string(), "true".to_string());
        assert_result_error_with_message(
            validate_properties(properties),
            "Setting delta property 'delta.enableIcebergCompatV1' is not supported",
        );
    }

    #[test]
    fn test_clustering_support_valid() {
        use crate::clustering::CLUSTERING_DOMAIN_NAME;
        use crate::expressions::column_name;

        let schema = schema_ref! {
            not_null "id": INTEGER,
            nullable "name": STRING,
        };

        let mut reader_features = vec![];
        let mut writer_features = vec![];

        let dm = validate_clustering_and_make_domain_metadata(
            &schema,
            &[column_name!("id")],
            &mut reader_features,
            &mut writer_features,
        )
        .unwrap();

        assert_eq!(dm.domain(), CLUSTERING_DOMAIN_NAME);
        assert!(writer_features.contains(&TableFeature::DomainMetadata));
        assert!(writer_features.contains(&TableFeature::ClusteredTable));
        // DomainMetadata is a writer-only feature, ClusteredTable is also writer-only
        // So reader_features should be empty
        assert!(reader_features.is_empty());
    }

    #[test]
    fn test_clustering_support_multiple_columns() {
        use crate::expressions::column_name;

        let schema = schema_ref! {
            not_null "id": INTEGER,
            nullable "date": STRING,
            nullable "region": STRING,
        };

        let mut reader_features = vec![];
        let mut writer_features = vec![];

        let dm = validate_clustering_and_make_domain_metadata(
            &schema,
            &[column_name!("id"), column_name!("date")],
            &mut reader_features,
            &mut writer_features,
        )
        .unwrap();

        // Verify domain metadata contains both columns with correct names
        let config: serde_json::Value = serde_json::from_str(dm.configuration()).unwrap();
        let clustering_cols = config["clusteringColumns"].as_array().unwrap();
        assert_eq!(clustering_cols.len(), 2);
        assert_eq!(clustering_cols[0], serde_json::json!(["id"]));
        assert_eq!(clustering_cols[1], serde_json::json!(["date"]));
    }

    #[test]
    fn test_clustering_column_not_in_schema() {
        use crate::expressions::column_name;

        let schema = schema_ref! { not_null "id": INTEGER };

        let mut reader_features = vec![];
        let mut writer_features = vec![];

        let result = validate_clustering_and_make_domain_metadata(
            &schema,
            &[column_name!("nonexistent")],
            &mut reader_features,
            &mut writer_features,
        );

        assert_result_error_with_message(result, "not found in schema");
    }

    #[test]
    fn test_clustering_nested_column_accepted() {
        use crate::clustering::CLUSTERING_DOMAIN_NAME;
        use crate::expressions::column_name;

        let schema = schema_ref! {
            not_null "id": INTEGER,
            nullable "address": {
                nullable "city": STRING,
                nullable "zip": STRING,
            },
        };

        let mut reader_features = vec![];
        let mut writer_features = vec![];

        let nested_col = column_name!("address.city");
        let dm = validate_clustering_and_make_domain_metadata(
            &schema,
            &[nested_col],
            &mut reader_features,
            &mut writer_features,
        )
        .unwrap();

        assert_eq!(dm.domain(), CLUSTERING_DOMAIN_NAME);
        assert!(writer_features.contains(&TableFeature::ClusteredTable));
    }

    #[rstest::rstest]
    #[case::clustered(DataLayout::clustered(["id"]), true, false)]
    #[case::partitioned(DataLayout::partitioned(["id"]), false, true)]
    #[case::none(DataLayout::default(), false, false)]
    fn test_with_data_layout(
        #[case] layout: DataLayout,
        #[case] expect_clustered: bool,
        #[case] expect_partitioned: bool,
    ) {
        let schema = test_schema();

        let builder =
            CreateTableTransactionBuilder::new("/path/to/table", schema, "TestApp/1.0", true)
                .with_data_layout(layout);

        assert_eq!(
            builder.local_state.data_layout.is_clustered(),
            expect_clustered
        );
        assert_eq!(
            builder.local_state.data_layout.is_partitioned(),
            expect_partitioned
        );
    }

    #[rstest::rstest]
    #[case::variant_top_level(
        schema_ref! { not_null "id": INTEGER, nullable "v": (DataType::unshredded_variant()) },
        &[TableFeature::VariantType],
    )]
    #[case::variant_nested(
        schema_ref! {
            not_null "id": INTEGER,
            nullable "nested": { nullable "inner_v": (DataType::unshredded_variant()) },
        },
        &[TableFeature::VariantType],
    )]
    #[case::ntz_top_level(
        schema_ref! { not_null "id": INTEGER, nullable "ts": TIMESTAMP_NTZ },
        &[TableFeature::TimestampWithoutTimezone],
    )]
    #[case::ntz_nested(
        schema_ref! {
            not_null "id": INTEGER,
            nullable "nested": { nullable "inner_ts": TIMESTAMP_NTZ },
        },
        &[TableFeature::TimestampWithoutTimezone],
    )]
    #[case::both_variant_and_ntz(
        schema_ref! {
            not_null "id": INTEGER,
            nullable "v": unshredded_variant(),
            nullable "ts": TIMESTAMP_NTZ,
        },
        &[TableFeature::VariantType, TableFeature::TimestampWithoutTimezone],
    )]
    #[case::no_special_types(
        test_schema(),
        &[],
    )]
    fn test_schema_driven_feature_auto_enablement(
        #[case] schema: SchemaRef,
        #[case] expected_features: &[TableFeature],
    ) {
        let mut validated = ValidatedTableProperties {
            properties: HashMap::new(),
            reader_features: vec![],
            writer_features: vec![],
        };

        maybe_enable_variant_type(&schema, &mut validated);
        maybe_enable_file_type_preview(&schema, &mut validated);
        maybe_enable_timestamp_ntz(&schema, &mut validated);

        for feature in expected_features {
            assert!(
                validated.reader_features.contains(feature),
                "Expected {feature:?} in reader_features"
            );
            assert!(
                validated.writer_features.contains(feature),
                "Expected {feature:?} in writer_features"
            );
        }
        assert_eq!(
            validated.reader_features.len(),
            expected_features.len(),
            "Unexpected extra reader features: {:?}",
            validated.reader_features
        );
        assert_eq!(
            validated.writer_features.len(),
            expected_features.len(),
            "Unexpected extra writer features: {:?}",
            validated.writer_features
        );
    }

    #[rstest::rstest]
    #[case::all_nullable(
        schema_ref! { nullable "id": INTEGER, nullable "name": STRING },
        false,
    )]
    #[case::top_level_non_null(
        schema_ref! { not_null "id": INTEGER, nullable "name": STRING },
        true,
    )]
    #[case::nested_non_null(
        schema_ref! { nullable "parent": { not_null "child": INTEGER } },
        true,
    )]
    #[case::variant_only(
        schema_ref! { nullable "id": INTEGER, nullable "v": (DataType::unshredded_variant()) },
        false,
    )]
    fn test_maybe_enable_invariants(#[case] schema: SchemaRef, #[case] expect_invariants: bool) {
        let mut validated = ValidatedTableProperties {
            properties: HashMap::new(),
            reader_features: vec![],
            writer_features: vec![],
        };

        maybe_enable_invariants(&schema, &mut validated);

        assert_eq!(
            validated
                .writer_features
                .contains(&TableFeature::Invariants),
            expect_invariants,
            "Expected Invariants feature presence = {expect_invariants}"
        );
        assert!(
            validated.reader_features.is_empty(),
            "Invariants is writer-only; reader_features should be empty"
        );
    }

    #[rstest::rstest]
    #[case::property_true(&[("delta.enableInCommitTimestamps", "true")], true, true)]
    #[case::property_false(&[("delta.enableInCommitTimestamps", "false")], false, true)]
    #[case::property_absent(&[], false, false)]
    #[case::feature_signal(&[("delta.feature.inCommitTimestamp", "supported")], true, false)]
    fn test_ict_support_and_enablement(
        #[case] properties: &[(&str, &str)],
        #[case] expect_in_writer_features: bool,
        #[case] expect_property_preserved: bool,
    ) {
        let properties: HashMap<String, String> = properties
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        let mut validated = validate_properties(properties).unwrap();

        maybe_auto_enable_property_driven_features(&mut validated).unwrap();

        assert_eq!(
            validated
                .writer_features
                .contains(&TableFeature::InCommitTimestamp),
            expect_in_writer_features,
        );
        assert_eq!(
            validated
                .properties
                .contains_key(ENABLE_IN_COMMIT_TIMESTAMPS),
            expect_property_preserved,
        );
        assert!(
            validated.reader_features.is_empty(),
            "InCommitTimestamp is writer-only, reader_features should always be empty"
        );
    }

    #[rstest::rstest]
    #[case::vacuum_protocol_check(TableFeature::VacuumProtocolCheck, "vacuumProtocolCheck")]
    #[case::domain_metadata(TableFeature::DomainMetadata, "domainMetadata")]
    #[case::column_mapping(TableFeature::ColumnMapping, "columnMapping")]
    #[case::in_commit_timestamp(TableFeature::InCommitTimestamp, "inCommitTimestamp")]
    #[case::deletion_vectors(TableFeature::DeletionVectors, "deletionVectors")]
    #[case::v2_checkpoint(TableFeature::V2Checkpoint, "v2Checkpoint")]
    #[case::append_only(TableFeature::AppendOnly, "appendOnly")]
    #[case::change_data_feed(TableFeature::ChangeDataFeed, "changeDataFeed")]
    #[case::type_widening(TableFeature::TypeWidening, "typeWidening")]
    #[case::collations(TableFeature::Collations, "collations")]
    #[case::variant_type(TableFeature::VariantType, "variantType")]
    #[case::variant_shredding(TableFeature::VariantShredding, "variantShredding")]
    #[case::catalog_managed(TableFeature::CatalogManaged, "catalogManaged")]
    #[case::invariants(TableFeature::Invariants, "invariants")]
    fn test_feature_signal_accepted(#[case] feature: TableFeature, #[case] feature_name: &str) {
        let key = format!("delta.feature.{feature_name}");
        let properties = HashMap::from([(key, "supported".to_string())]);
        let validated = validate_properties(properties).unwrap();

        assert!(
            validated.properties.is_empty(),
            "Feature signal should be removed from properties"
        );
        assert!(
            validated.writer_features.contains(&feature),
            "{feature:?} should be in writer_features"
        );
        match feature.feature_type() {
            FeatureType::ReaderWriter => assert!(
                validated.reader_features.contains(&feature),
                "{feature:?} is ReaderWriter but missing from reader_features"
            ),
            _ => assert!(
                validated.reader_features.is_empty(),
                "{feature:?} is WriterOnly but reader_features is not empty"
            ),
        }
    }

    #[rstest::rstest]
    fn test_preview_feature_signals_rejected(
        #[values(
            "collations-preview",
            "typeWidening-preview",
            "variantType-preview",
            "variantShredding-preview",
            "catalogOwned-preview",
            "adaptiveMetadata-preview"
        )]
        feature_name: &str,
    ) {
        let key = format!("delta.feature.{feature_name}");
        let properties = HashMap::from([(key.clone(), "supported".to_string())]);
        assert_result_error_with_message(
            validate_properties(properties),
            &format!(
                "Enabling feature '{feature_name}' via '{key}' is not supported during CREATE TABLE"
            ),
        );
    }

    #[test]
    fn test_variant_shredding_feature_signal_adds_variant_type_dependency() {
        let properties = HashMap::from([(
            "delta.feature.variantShredding".to_string(),
            "supported".to_string(),
        )]);
        let validated = validate_properties(properties).unwrap();

        assert!(
            validated
                .reader_features
                .contains(&TableFeature::VariantType)
        );
        assert!(
            validated
                .reader_features
                .contains(&TableFeature::VariantShredding)
        );
        assert!(
            validated
                .writer_features
                .contains(&TableFeature::VariantType)
        );
        assert!(
            validated
                .writer_features
                .contains(&TableFeature::VariantShredding)
        );
    }

    fn multi_column_schema() -> SchemaRef {
        schema_ref! {
            not_null "id": INTEGER,
            nullable "name": STRING,
            nullable "date": DATE,
        }
    }

    struct DataLayoutExpectation {
        layout: DataLayout,
        has_domain_metadata: bool,
        has_clustering_columns: bool,
        expected_partition_columns: Option<Vec<ColumnName>>,
        expected_writer_features: Vec<TableFeature>,
    }

    #[rstest::rstest]
    #[case::none(DataLayoutExpectation {
        layout: DataLayout::default(),
        has_domain_metadata: false,
        has_clustering_columns: false,
        expected_partition_columns: None,
        expected_writer_features: vec![],
    })]
    #[case::clustered(DataLayoutExpectation {
        layout: DataLayout::clustered(["id"]),
        has_domain_metadata: true,
        has_clustering_columns: true,
        expected_partition_columns: None,
        expected_writer_features: vec![TableFeature::ClusteredTable],
    })]
    #[case::partitioned_single(DataLayoutExpectation {
        layout: DataLayout::partitioned(["date"]),
        has_domain_metadata: false,
        has_clustering_columns: false,
        expected_partition_columns: Some(vec![column_name!("date")]),
        expected_writer_features: vec![],
    })]
    #[case::partitioned_multiple(DataLayoutExpectation {
        layout: DataLayout::partitioned(["id", "date"]),
        has_domain_metadata: false,
        has_clustering_columns: false,
        expected_partition_columns: Some(vec![column_name!("id"), column_name!("date")]),
        expected_writer_features: vec![],
    })]
    fn test_apply_data_layout(#[case] expectation: DataLayoutExpectation) {
        let schema = multi_column_schema();
        let mut validated = ValidatedTableProperties {
            properties: HashMap::new(),
            reader_features: vec![],
            writer_features: vec![],
        };

        let result = apply_data_layout(
            &expectation.layout,
            &schema,
            ColumnMappingMode::None,
            &mut validated,
        )
        .unwrap();

        assert_eq!(
            !result.system_domain_metadata.is_empty(),
            expectation.has_domain_metadata
        );
        assert_eq!(
            result.clustering_columns.is_some(),
            expectation.has_clustering_columns
        );
        assert_eq!(
            result.partition_columns,
            expectation.expected_partition_columns
        );

        for feature in &expectation.expected_writer_features {
            assert!(
                validated.writer_features.contains(feature),
                "Expected {feature:?} in writer_features"
            );
        }
    }

    #[rstest::rstest]
    #[case::clustered_invalid_col(DataLayout::clustered(["nonexistent"]), "not found in schema")]
    #[case::partitioned_invalid_col(
        DataLayout::partitioned(["nonexistent"]),
        "Partition column nonexistent not found in schema",
    )]
    #[case::partitioned_duplicate(DataLayout::partitioned(["id", "id"]), "The duplicate was found in the partition columns.")]
    #[case::partitioned_empty(DataLayout::Partitioned { columns: vec![] }, "at least one column")]
    #[case::partitioned_all_columns(DataLayout::partitioned(["id", "name", "date"]), "at least one non-partition column")]
    fn test_apply_data_layout_validation_errors(
        #[case] layout: DataLayout,
        #[case] expected_error: &str,
    ) {
        let schema = multi_column_schema();
        let mut validated = ValidatedTableProperties {
            properties: HashMap::new(),
            reader_features: vec![],
            writer_features: vec![],
        };

        let result = apply_data_layout(&layout, &schema, ColumnMappingMode::None, &mut validated);
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains(expected_error),
            "Expected error containing '{expected_error}'"
        );
    }

    #[test]
    fn test_validate_partition_columns_nested_rejected() {
        let schema = schema! {
            not_null "id": INTEGER,
            nullable "address": { nullable "city": STRING },
        };

        let columns = vec![column_name!("address.city")];
        let result = validate_partition_columns(&schema, &columns);
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), crate::Error::Delta(error)
            if error.name() == "DELTA_UNSUPPORTED_NESTED_FIELD_IN_OPERATION"));
    }

    #[rstest]
    #[case::simple("id")]
    #[case::space("my col")]
    #[case::leading_digit("1col")]
    fn duplicate_partition_columns_report_raw_names(#[case] col_name: &str) {
        let schema = schema! {
            not_null col_name: INTEGER,
            nullable "value": STRING,
            nullable "other": STRING,
        };
        let column = ColumnName::new([col_name]);
        let error = validate_partition_columns(&schema, &[column.clone(), column]).unwrap_err();
        let crate::Error::Delta(error) = error else {
            panic!("expected Delta error")
        };
        assert_eq!(
            error.name(),
            "DELTA_DUPLICATE_COLUMNS_FOUND.PARTITION_COLUMNS"
        );
        assert_eq!(error.parameters()[0].name(), "duplicateCols");
        assert_eq!(error.parameters()[0].value(), col_name);
    }

    #[rstest::rstest]
    #[case::struct_type(
        "struct_col",
        DataType::from(schema! { not_null "inner": STRING }),
    )]
    #[case::array_type(
        "array_col",
        DataType::from(crate::schema::ArrayType::new(DataType::INTEGER, false))
    )]
    #[case::map_type(
        "map_col",
        DataType::from(crate::schema::MapType::new(DataType::STRING, DataType::INTEGER, false))
    )]
    fn test_validate_partition_columns_complex_types_rejected(
        #[case] col_name: &str,
        #[case] data_type: DataType,
    ) {
        let schema = schema! {
            not_null "id": INTEGER,
            not_null col_name: (data_type),
        };
        let columns = vec![ColumnName::new([col_name])];
        let result = validate_partition_columns(&schema, &columns);
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), crate::Error::Delta(error)
            if error.name() == "DELTA_INVALID_PARTITION_COLUMN_TYPE"));
    }

    #[cfg(feature = "geo-type-in-dev")]
    #[rstest::rstest]
    #[case::geometry(crate::unit_test_utils::geometry_type("OGC:CRS84"))]
    #[case::geography(crate::unit_test_utils::geography_type(
        "OGC:CRS84",
        crate::schema::EdgeInterpolationAlgorithm::Spherical
    ))]
    fn test_validate_partition_columns_geospatial_types_rejected(#[case] data_type: DataType) {
        let schema = schema! {
            not_null "id": INTEGER,
            nullable "geo": (data_type),
        };

        let error = validate_partition_columns(&schema, &[column_name!("geo")])
            .expect_err("geospatial partition columns must be rejected")
            .to_string();
        assert!(error.contains("Geospatial columns cannot be partition columns"));
    }

    #[rstest::rstest]
    fn test_validate_partition_columns_nested_interval_types_rejected(
        #[values(DataType::INTERVAL_YEAR_MONTH, DataType::INTERVAL_DAY_TIME)] data_type: DataType,
    ) {
        let schema = schema! {
            not_null "id": INTEGER,
            not_null "nested": { not_null "col": (data_type) },
        };

        let error = validate_partition_columns(&schema, &[column_name!("nested.col")])
            .expect_err("nested partition columns must be rejected");
        assert!(matches!(error, crate::Error::Delta(error)
            if error.name() == "DELTA_UNSUPPORTED_NESTED_FIELD_IN_OPERATION"));
    }

    #[rstest::rstest]
    #[case::integer(DataType::INTEGER)]
    #[case::string(DataType::STRING)]
    #[case::date(DataType::DATE)]
    #[case::timestamp(DataType::TIMESTAMP)]
    #[case::boolean(DataType::BOOLEAN)]
    #[case::long(DataType::LONG)]
    #[case::interval_year_month(DataType::INTERVAL_YEAR_MONTH)]
    #[case::interval_day_time(DataType::INTERVAL_DAY_TIME)]
    fn test_validate_partition_columns_primitive_types_accepted(#[case] data_type: DataType) {
        let schema = schema! {
            not_null "id": INTEGER,
            not_null "col": (data_type),
        };
        let columns = vec![column_name!("col")];
        assert!(validate_partition_columns(&schema, &columns).is_ok());
    }

    #[test]
    fn test_catalog_managed_auto_enables_ict() {
        let properties = HashMap::from([(
            "delta.feature.catalogManaged".to_string(),
            "supported".to_string(),
        )]);
        let mut validated = validate_properties(properties).unwrap();
        maybe_auto_enable_property_driven_features(&mut validated).unwrap();
        maybe_enable_ict_for_catalog_managed(&mut validated).unwrap();

        assert!(
            validated
                .writer_features
                .contains(&TableFeature::InCommitTimestamp),
            "ICT should be auto-added to writer_features"
        );
        assert_eq!(
            validated.properties.get(ENABLE_IN_COMMIT_TIMESTAMPS),
            Some(&"true".to_string()),
            "delta.enableInCommitTimestamps should be set to true"
        );
    }

    #[rstest::rstest]
    fn test_catalog_managed_with_ict_true_succeeds(#[values("true", "TRUE", "TrUe")] value: &str) {
        // GIVEN: catalog-managed creation supplies an explicitly enabled ICT property.
        let properties = HashMap::from([
            (
                "delta.feature.catalogManaged".to_string(),
                "supported".to_string(),
            ),
            (
                "delta.enableInCommitTimestamps".to_string(),
                value.to_string(),
            ),
        ]);
        // WHEN: CREATE derives feature state from the authored values.
        let mut validated = validate_properties(properties).unwrap();
        maybe_auto_enable_property_driven_features(&mut validated).unwrap();
        maybe_enable_ict_for_catalog_managed(&mut validated).unwrap();

        // THEN: ICT is supported and the authored spelling is preserved.
        assert!(
            validated
                .writer_features
                .contains(&TableFeature::InCommitTimestamp)
        );
        assert_eq!(
            validated.properties.get(ENABLE_IN_COMMIT_TIMESTAMPS),
            Some(&value.to_string()),
        );
    }

    #[rstest::rstest]
    #[case::enablement_property(
        HashMap::from([(ENABLE_ROW_TRACKING.to_string(), "true".to_string())]),
        true, // enablement property is set
    )]
    #[case::uppercase_enablement_property(
        HashMap::from([(ENABLE_ROW_TRACKING.to_string(), "TRUE".to_string())]),
        true,
    )]
    #[case::feature_signal(
        HashMap::from([("delta.feature.rowTracking".to_string(), "supported".to_string())]),
        false, // enablement property is NOT set
    )]
    fn test_row_tracking_activation_selects_feature(
        #[case] properties: HashMap<String, String>,
        #[case] expect_enablement_property: bool,
    ) {
        // GIVEN: row tracking is requested through a property or a feature signal.
        let mut validated = validate_properties(properties).unwrap();
        // WHEN: CREATE selects property-driven features.
        maybe_auto_enable_property_driven_features(&mut validated).unwrap();

        // THEN: row tracking is selected without eagerly resolving domain dependencies.
        assert!(
            validated
                .writer_features
                .contains(&TableFeature::RowTracking),
            "Expected RowTracking in writer_features"
        );
        assert!(
            !validated
                .writer_features
                .contains(&TableFeature::DomainMetadata),
            "Feature selection must leave domain dependency resolution to build"
        );
        assert_eq!(
            validated.properties.contains_key(ENABLE_ROW_TRACKING),
            expect_enablement_property,
            "delta.enableRowTracking presence mismatch"
        );
        // WHEN: CREATE prepares the materialized row-tracking names.
        maybe_set_materialized_row_tracking_column_name_properties(&mut validated);
        // THEN: enablement creates both names, while a support-only signal creates neither.
        assert_eq!(
            validated
                .properties
                .contains_key(MATERIALIZED_ROW_ID_COLUMN_NAME),
            expect_enablement_property,
        );
        assert_eq!(
            validated
                .properties
                .contains_key(MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME),
            expect_enablement_property,
        );
    }

    #[rstest::rstest]
    #[case::deletion_vectors(
        "DELTA.enableDeletionVectors",
        "true",
        ENABLE_DELETION_VECTORS,
        TableFeature::DeletionVectors,
        true
    )]
    #[case::uppercase_deletion_vectors(
        "DELTA.enableDeletionVectors",
        "TRUE",
        ENABLE_DELETION_VECTORS,
        TableFeature::DeletionVectors,
        true
    )]
    #[case::mixed_case_row_tracking(
        "DELTA.enableRowTracking",
        "TrUe",
        ENABLE_ROW_TRACKING,
        TableFeature::RowTracking,
        false
    )]
    #[case::column_mapping(
        "DELTA.columnMapping.mode",
        "name",
        COLUMN_MAPPING_MODE,
        TableFeature::ColumnMapping,
        true
    )]
    #[case::row_tracking(
        "DELTA.enableRowTracking",
        "true",
        ENABLE_ROW_TRACKING,
        TableFeature::RowTracking,
        false
    )]
    fn test_create_mixed_case_enablement_adds_protocol_feature(
        #[case] input_key: &str,
        #[case] value: &str,
        #[case] canonical_key: &str,
        #[case] feature: TableFeature,
        #[case] expected_reader: bool,
    ) {
        let mut validated =
            validate_properties(HashMap::from([(input_key.to_string(), value.to_string())]))
                .unwrap();
        maybe_auto_enable_property_driven_features(&mut validated).unwrap();

        assert!(validated.writer_features.contains(&feature));
        assert_eq!(
            validated.reader_features.contains(&feature),
            expected_reader
        );
        assert_eq!(
            validated.properties.get(canonical_key).map(String::as_str),
            Some(value)
        );
        assert!(
            !validated.properties.contains_key(input_key),
            "non-canonical key must not be stored"
        );
    }

    #[test]
    fn test_catalog_managed_with_ict_false_fails() {
        let properties = HashMap::from([
            (
                "delta.feature.catalogManaged".to_string(),
                "supported".to_string(),
            ),
            (
                "delta.enableInCommitTimestamps".to_string(),
                "false".to_string(),
            ),
        ]);
        let mut validated = validate_properties(properties).unwrap();
        maybe_auto_enable_property_driven_features(&mut validated).unwrap();
        let err = maybe_enable_ict_for_catalog_managed(&mut validated).unwrap_err();
        assert!(
            err.to_string().contains("enableInCommitTimestamps"),
            "expected ICT conflict error, got: {err}"
        );
    }

    /// Builds the Iceberg compatibility create-table test schema:
    ///
    /// ```json
    /// {
    ///   "type": "struct",
    ///   "fields": [
    ///     {
    ///       "name": "top",
    ///       "type": {
    ///         "type": "map",
    ///         "keyType":   {"type": "array", "elementType": "integer"},
    ///         "valueType": {"type": "struct", "fields": [{
    ///           "name": "inner",
    ///           "type": {"type": "map", "keyType": "integer",
    ///                    "valueType": {"type": "array", "elementType": "integer"}}
    ///         }]}
    ///       }
    ///     },
    ///     {"name": "region", "type": "string"}
    ///   ]
    /// }
    /// ```
    fn build_iceberg_compat_test_schema() -> SchemaRef {
        let with_metadata =
            build_complex_nested_kernel_schema(ColumnMetadataKey::ColumnMappingNestedIds.as_ref());
        let complex = StripFieldMetadataTransform
            .transform_struct(&with_metadata)
            .into_owned();
        Arc::new(
            try_schema! {
                ..(complex.fields()),
                nullable "region": STRING,
            }
            .unwrap(),
        )
    }

    /// V3 create-table flow with the same schema for minimum and maximum feature sets.
    /// Validates selected features, CM id assignments, and nested-id JSON contents.
    #[rstest]
    #[case::v3_only(
        /* extra_props */ &[],
        /* expected_features */ &[
            TableFeature::IcebergCompatV3,
            TableFeature::ColumnMapping,
            TableFeature::RowTracking,
        ],
    )]
    #[case::v3_with_cross_features(
        /* extra_props */ &[
            (ENABLE_DELETION_VECTORS, "true"),
            (ENABLE_IN_COMMIT_TIMESTAMPS, "true"),
            (ENABLE_TYPE_WIDENING, "true"),
            (APPEND_ONLY, "true"),
            (ENABLE_CHANGE_DATA_FEED, "true"),
        ],
        /* expected_features */ &[
            TableFeature::IcebergCompatV3,
            TableFeature::ColumnMapping,
            TableFeature::RowTracking,
            TableFeature::DeletionVectors,
            TableFeature::InCommitTimestamp,
            TableFeature::TypeWidening,
            TableFeature::AppendOnly,
            TableFeature::ChangeDataFeed,
        ],
    )]
    fn test_create_table_iceberg_compat_v3(
        #[case] extra_props: &[(&str, &str)],
        #[case] expected_features: &[TableFeature],
    ) {
        let schema = build_iceberg_compat_test_schema();
        let mut props: HashMap<String, String> =
            HashMap::from([(ENABLE_ICEBERG_COMPAT_V3.to_string(), "true".to_string())]);
        for (k, v) in extra_props {
            props.insert(k.to_string(), v.to_string());
        }
        let mut validated = validate_properties(props).unwrap();

        // === V3 dependency defaults ===
        maybe_enable_iceberg_compat_v3_dependencies(&mut validated).unwrap();
        assert_eq!(
            validated
                .properties
                .get(COLUMN_MAPPING_MODE)
                .map(String::as_str),
            Some("name"),
        );
        assert_eq!(
            validated
                .properties
                .get(ENABLE_ROW_TRACKING)
                .map(String::as_str),
            Some("true"),
        );

        // === Column mapping + nested-id assignment ===
        let (effective_schema, mode) =
            maybe_apply_column_mapping_for_table_create(&schema, &mut validated).unwrap();
        assert_eq!(mode, ColumnMappingMode::Name);

        // Spark-aligned two-pass numbering:
        //   Pass 1 (CM ids, DFS over StructFields): top=1, inner=2, region=3.
        //   Pass 2 (nested ids, per StructField, starting from max=3):
        //     top:   {key:4, key.element:5, value:6}
        //     inner: {key:7, value:8, value.element:9}
        let top = effective_schema.field("top").expect("missing top");
        let top_physical = expect_field_id_and_physical_name(top, 1);
        assert_eq!(
            extract_nested_ids(top),
            serde_json::json!({
                format!("{top_physical}.key"): 4,
                format!("{top_physical}.key.element"): 5,
                format!("{top_physical}.value"): 6,
            }),
            "top's nested-ids JSON",
        );

        let DataType::Map(top_map) = top.data_type() else {
            panic!("top must be a map");
        };
        let DataType::Struct(value_struct) = top_map.value_type() else {
            panic!("top's value must be a struct");
        };
        let inner = value_struct.fields().next().expect("missing inner");
        let inner_physical = expect_field_id_and_physical_name(inner, 2);
        assert_eq!(
            extract_nested_ids(inner),
            serde_json::json!({
                format!("{inner_physical}.key"): 7,
                format!("{inner_physical}.value"): 8,
                format!("{inner_physical}.value.element"): 9,
            }),
            "inner's nested-ids JSON",
        );

        let region = effective_schema.field("region").expect("missing region");
        let _ = expect_field_id_and_physical_name(region, 3);
        assert!(
            !region
                .metadata
                .contains_key(ColumnMetadataKey::ColumnMappingNestedIds.as_ref())
        );

        // maxColumnId tracks the largest assigned CM id, including nested ids.
        assert_eq!(
            validated
                .properties
                .get(COLUMN_MAPPING_MAX_COLUMN_ID)
                .map(String::as_str),
            Some("9"),
        );

        // === Property-driven feature enablement + Invariants ===
        maybe_enable_invariants(&effective_schema, &mut validated);
        maybe_auto_enable_property_driven_features(&mut validated).unwrap();

        for f in expected_features {
            assert!(
                validated.writer_features.contains(f) || validated.reader_features.contains(f),
                "expected {f:?} in protocol features (writer={:?}, reader={:?})",
                validated.writer_features,
                validated.reader_features,
            );
        }
        // V3 implies partition materialization without adding the MaterializePartitionColumns flag.
        assert!(
            !validated
                .writer_features
                .contains(&TableFeature::MaterializePartitionColumns),
            "MaterializePartitionColumns flag should not be auto-added by V3",
        );
    }

    /// Property combinations that violate V3's dependency requirements must be rejected by
    /// `maybe_enable_iceberg_compat_v3_dependencies`. Some of these properties (e.g.
    /// `delta.rowTrackingSuspended`, `delta.enableIcebergCompatV1`) can't be set through CREATE
    /// TABLE, so we construct `ValidatedTableProperties` directly to bypass property validation.
    #[rstest]
    #[case::cm_mode_none(
        &[(COLUMN_MAPPING_MODE, "none")],
        "delta.columnMapping.mode",
        None,
        &[],
    )]
    #[case::row_tracking_false(
        &[(ENABLE_ROW_TRACKING, "false")],
        "delta.enableRowTracking",
        Some("DELTA_ICEBERG_COMPAT_VIOLATION.WRONG_REQUIRED_TABLE_PROPERTY"),
        &[
            ("version", "3"),
            ("key", ENABLE_ROW_TRACKING),
            ("requiredValue", "true"),
            ("actualValue", "false"),
        ],
    )]
    #[case::row_tracking_suspended(
        &[("delta.rowTrackingSuspended", "true")],
        "delta.rowTrackingSuspended",
        Some("DELTA_ICEBERG_COMPAT_VIOLATION.WRONG_REQUIRED_TABLE_PROPERTY"),
        &[
            ("version", "3"),
            ("key", ROW_TRACKING_SUSPENDED),
            ("requiredValue", "false"),
            ("actualValue", "true"),
        ],
    )]
    #[case::v1_concurrent(
        &[(ENABLE_ICEBERG_COMPAT_V1, "true")],
        "delta.enableIcebergCompatV1",
        Some("DELTA_ICEBERG_COMPAT_VIOLATION.VERSION_MUTUAL_EXCLUSIVE"),
        &[("version", "3")],
    )]
    #[case::v2_concurrent(
        &[("delta.enableIcebergCompatV2", "true")],
        "delta.enableIcebergCompatV2",
        Some("DELTA_ICEBERG_COMPAT_VIOLATION.VERSION_MUTUAL_EXCLUSIVE"),
        &[("version", "3")],
    )]
    fn test_v3_dependencies_rejects_invalid_combinations(
        #[case] extra_props: &[(&str, &str)],
        #[case] expected_substring: &str,
        #[case] expected_condition: Option<&str>,
        #[case] expected_parameters: &[(&str, &str)],
    ) {
        // GIVEN: V3 is enabled with an incompatible dependency property.
        let mut properties: HashMap<String, String> =
            HashMap::from([(ENABLE_ICEBERG_COMPAT_V3.to_string(), "true".to_string())]);
        for (k, v) in extra_props {
            properties.insert(k.to_string(), v.to_string());
        }
        let mut validated = ValidatedTableProperties {
            properties,
            reader_features: Vec::new(),
            writer_features: Vec::new(),
        };
        // WHEN: dependency validation rejects the combination.
        let err = maybe_enable_iceberg_compat_v3_dependencies(&mut validated).unwrap_err();
        // THEN: the error has the expected classification, parameters, and diagnostic source.
        let source = match (expected_condition, err) {
            (Some(condition), Error::Delta(delta)) => {
                assert_eq!(delta.name(), condition);
                let parameters: Vec<_> = delta
                    .parameters()
                    .iter()
                    .map(|parameter| (parameter.name(), parameter.value()))
                    .collect();
                assert_eq!(parameters, expected_parameters);
                delta.try_into_kernel_error().unwrap()
            }
            (None, Error::Kernel(source)) => source,
            (_, err) => panic!("unexpected error classification: {err}"),
        };
        assert!(matches!(
            source.without_backtrace(),
            KernelError::Generic(_)
        ));
        assert!(source.to_string().contains(expected_substring), "{source}");
    }

    /// `assign_column_mapping_metadata` rejects schemas where any field has pre-populated
    /// nested-ids metadata under either the canonical or the legacy key.
    #[rstest]
    #[case::canonical_key(ColumnMetadataKey::ColumnMappingNestedIds.as_ref())]
    #[case::legacy_key(ColumnMetadataKey::ParquetFieldNestedIds.as_ref())]
    fn test_create_table_v3_rejects_pre_existing_nested_ids(#[case] nested_ids_meta_key: &str) {
        // The fixture's kernel schema already carries the chosen nested-ids key on the
        // `top` and `inner` StructFields, so feeding it through the V3 create path must
        // surface the pre-population error.
        let schema = Arc::new(build_complex_nested_kernel_schema(nested_ids_meta_key));
        let mut validated = validate_properties(HashMap::from([(
            ENABLE_ICEBERG_COMPAT_V3.to_string(),
            "true".to_string(),
        )]))
        .unwrap();
        maybe_enable_iceberg_compat_v3_dependencies(&mut validated).unwrap();
        let err = maybe_apply_column_mapping_for_table_create(&schema, &mut validated).unwrap_err();
        assert!(
            err.to_string().contains("has pre-populated"),
            "expected pre-populated metadata error, got: {err}",
        );
    }

    /// Listing IcebergCompatV3 in writerFeatures (i.e. "supported") without setting
    /// `delta.enableIcebergCompatV3=true` does NOT activate V3 behavior: column mapping is
    /// applied per the explicit property, but no nested ids are set on Array/Map fields.
    #[test]
    fn test_create_table_v3_supported_but_not_enabled_skips_nested_ids() {
        let schema = build_iceberg_compat_test_schema();
        let mut validated = validate_properties(HashMap::from([
            (
                "delta.feature.icebergCompatV3".to_string(),
                "supported".to_string(),
            ),
            (COLUMN_MAPPING_MODE.to_string(), "name".to_string()),
        ]))
        .unwrap();
        assert!(
            validated
                .writer_features
                .contains(&TableFeature::IcebergCompatV3),
            "V3 must be in writerFeatures (supported) for this test to be meaningful",
        );
        maybe_enable_iceberg_compat_v3_dependencies(&mut validated).unwrap();
        let (effective_schema, mode) =
            maybe_apply_column_mapping_for_table_create(&schema, &mut validated).unwrap();
        assert_eq!(mode, ColumnMappingMode::Name);

        // Top-level Map field gets CM id + physicalName but no nested-ids metadata under
        // either the canonical or the legacy key.
        let top = effective_schema.field("top").expect("missing field top");
        assert!(
            !top.metadata()
                .contains_key(ColumnMetadataKey::ColumnMappingNestedIds.as_ref()),
            "top should not carry delta.columnMapping.nested.ids when V3 is not enabled",
        );
        assert!(
            !top.metadata()
                .contains_key(ColumnMetadataKey::ParquetFieldNestedIds.as_ref()),
            "top should not carry parquet.field.nested.ids when V3 is not enabled",
        );
    }

    /// V2 create-table flow: IcebergCompatV2 must assign nested ids for Array/Map fields.
    #[test]
    fn test_create_table_iceberg_compat_v2() {
        let schema = build_iceberg_compat_test_schema();
        let props: HashMap<String, String> =
            HashMap::from([(ENABLE_ICEBERG_COMPAT_V2.to_string(), "true".to_string())]);
        let mut validated = validate_properties(props).unwrap();

        maybe_enable_iceberg_compat_v2_dependencies(&mut validated).unwrap();
        assert_eq!(
            validated
                .properties
                .get(COLUMN_MAPPING_MODE)
                .map(String::as_str),
            Some("name"),
        );
        assert_eq!(validated.properties.get(ENABLE_ROW_TRACKING), None);

        // Column mapping + nested-id assignment
        let (effective_schema, mode) =
            maybe_apply_column_mapping_for_table_create(&schema, &mut validated).unwrap();
        assert_eq!(mode, ColumnMappingMode::Name);

        let top = effective_schema.field("top").expect("missing top");
        let top_physical = expect_field_id_and_physical_name(top, 1);
        assert_eq!(
            extract_nested_ids(top),
            serde_json::json!({
                format!("{top_physical}.key"): 4,
                format!("{top_physical}.key.element"): 5,
                format!("{top_physical}.value"): 6,
            }),
            "top's nested-ids JSON",
        );

        let DataType::Map(top_map) = top.data_type() else {
            panic!("top must be a map");
        };
        let DataType::Struct(value_struct) = top_map.value_type() else {
            panic!("top's value must be a struct");
        };
        let inner = value_struct.fields().next().expect("missing inner");
        let inner_physical = expect_field_id_and_physical_name(inner, 2);
        assert_eq!(
            extract_nested_ids(inner),
            serde_json::json!({
                format!("{inner_physical}.key"): 7,
                format!("{inner_physical}.value"): 8,
                format!("{inner_physical}.value.element"): 9,
            }),
            "inner's nested-ids JSON",
        );

        // IcebergCompatV2 + ColumnMapping only
        maybe_enable_invariants(&effective_schema, &mut validated);
        maybe_auto_enable_property_driven_features(&mut validated).unwrap();
        for f in [TableFeature::IcebergCompatV2, TableFeature::ColumnMapping] {
            assert!(
                validated.writer_features.contains(&f) || validated.reader_features.contains(&f),
                "expected {f:?} in protocol features (writer={:?}, reader={:?})",
                validated.writer_features,
                validated.reader_features,
            );
        }
        assert!(
            !validated
                .writer_features
                .contains(&TableFeature::RowTracking),
            "V2 must not auto-add RowTracking",
        );
    }

    /// V2 dependency resolution defaults `delta.columnMapping.mode` to `name` when absent and
    /// accepts an explicit `name`/`id`.
    #[rstest]
    #[case::default_to_name(&[], Some("name"))]
    #[case::name_ok(&[(COLUMN_MAPPING_MODE, "name")], Some("name"))]
    #[case::id_ok(&[(COLUMN_MAPPING_MODE, "id")], Some("id"))]
    fn test_v2_dependencies_sets_column_mapping(
        #[case] extra_props: &[(&str, &str)],
        #[case] expected_cm: Option<&str>,
    ) {
        let mut properties: HashMap<String, String> =
            HashMap::from([(ENABLE_ICEBERG_COMPAT_V2.to_string(), "true".to_string())]);
        for (k, v) in extra_props {
            properties.insert(k.to_string(), v.to_string());
        }
        let mut validated = ValidatedTableProperties {
            properties,
            reader_features: Vec::new(),
            writer_features: Vec::new(),
        };
        maybe_enable_iceberg_compat_v2_dependencies(&mut validated).unwrap();
        assert_eq!(
            validated
                .properties
                .get(COLUMN_MAPPING_MODE)
                .map(String::as_str),
            expected_cm,
        );
        assert!(
            validated
                .reader_features
                .contains(&TableFeature::ColumnMapping)
                && validated
                    .writer_features
                    .contains(&TableFeature::ColumnMapping)
        );
    }

    #[test]
    fn test_v2_support_adds_column_mapping_support_without_enabling_mode() {
        let mut validated = ValidatedTableProperties {
            properties: HashMap::new(),
            reader_features: Vec::new(),
            writer_features: vec![TableFeature::IcebergCompatV2],
        };

        maybe_enable_iceberg_compat_v2_dependencies(&mut validated).unwrap();

        assert!(
            validated
                .reader_features
                .contains(&TableFeature::ColumnMapping)
                && validated
                    .writer_features
                    .contains(&TableFeature::ColumnMapping)
        );
        assert!(!validated.properties.contains_key(COLUMN_MAPPING_MODE));
    }

    /// Property combinations that violate V2's dependency requirements must be rejected by
    /// `maybe_enable_iceberg_compat_v2_dependencies`.
    #[rstest]
    #[case::cm_mode_none(
        &[(COLUMN_MAPPING_MODE, "none")], "delta.columnMapping.mode", None, &[],
    )]
    #[case::v1_concurrent(
        &[(ENABLE_ICEBERG_COMPAT_V1, "true")],
        "delta.enableIcebergCompatV1",
        Some("DELTA_ICEBERG_COMPAT_VIOLATION.VERSION_MUTUAL_EXCLUSIVE"),
        &[("version", "2")],
    )]
    #[case::v3_concurrent(
        &[(ENABLE_ICEBERG_COMPAT_V3, "true")],
        "delta.enableIcebergCompatV3",
        Some("DELTA_ICEBERG_COMPAT_VIOLATION.VERSION_MUTUAL_EXCLUSIVE"),
        &[("version", "2")],
    )]
    #[case::deletion_vectors_enabled(
        &[(ENABLE_DELETION_VECTORS, "true")],
        "delta.enableDeletionVectors",
        Some("DELTA_ICEBERG_COMPAT_VIOLATION.DELETION_VECTORS_SHOULD_BE_DISABLED"),
        &[("version", "2")],
    )]
    fn test_v2_dependencies_rejects_invalid_combinations(
        #[case] extra_props: &[(&str, &str)],
        #[case] expected_substring: &str,
        #[case] expected_condition: Option<&str>,
        #[case] expected_parameters: &[(&str, &str)],
    ) {
        // GIVEN: V2 is enabled with an incompatible dependency property.
        let mut properties: HashMap<String, String> =
            HashMap::from([(ENABLE_ICEBERG_COMPAT_V2.to_string(), "true".to_string())]);
        for (k, v) in extra_props {
            properties.insert(k.to_string(), v.to_string());
        }
        let mut validated = ValidatedTableProperties {
            properties,
            reader_features: Vec::new(),
            writer_features: Vec::new(),
        };
        // WHEN: dependency validation rejects the combination.
        let err = maybe_enable_iceberg_compat_v2_dependencies(&mut validated).unwrap_err();
        // THEN: the error has the expected classification, parameters, and diagnostic source.
        let source = match (expected_condition, err) {
            (Some(condition), Error::Delta(delta)) => {
                assert_eq!(delta.name(), condition);
                let parameters: Vec<_> = delta
                    .parameters()
                    .iter()
                    .map(|parameter| (parameter.name(), parameter.value()))
                    .collect();
                assert_eq!(parameters, expected_parameters);
                delta.try_into_kernel_error().unwrap()
            }
            (None, Error::Kernel(source)) => source,
            (_, err) => panic!("unexpected error classification: {err}"),
        };
        assert!(matches!(
            source.without_backtrace(),
            KernelError::Generic(_)
        ));
        assert!(source.to_string().contains(expected_substring), "{source}");
    }

    fn build_create_table_txn(
        schema: SchemaRef,
        properties: &[(&str, &str)],
    ) -> Result<CreateTableTransaction> {
        let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
        let table_path = tempdir.path().join("table");
        std::fs::create_dir(&table_path).map_err(KernelError::from)?;
        CreateTableTransactionBuilder::new(
            table_path.to_string_lossy(),
            schema,
            "test-engine",
            true,
        )
        .with_table_properties(properties.iter().copied())
        .build(&SyncEngine::new())
    }

    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[test]
    fn test_create_table_iceberg_native_v4_assigns_nested_ids() {
        let txn = build_create_table_txn(
            build_iceberg_compat_test_schema(),
            &[(ENABLE_ICEBERG_NATIVE_V4, "true")],
        )
        .unwrap();
        let config = &txn.effective_table_config;
        assert_eq!(config.column_mapping_mode(), ColumnMappingMode::Id);
        assert_eq!(
            config
                .metadata()
                .configuration()
                .get_raw(COLUMN_MAPPING_MAX_COLUMN_ID),
            Some("9"),
        );
        let schema = config.logical_schema();
        let top = schema.field("top").unwrap();
        assert!(
            top.metadata()
                .contains_key(ColumnMetadataKey::ColumnMappingNestedIds.as_ref())
        );
    }

    /// CREATE parses `delta.columnMapping.mode` case-insensitively, including in the Iceberg
    /// dependency checks, and commits the lowercase protocol value.
    #[rstest]
    #[case::plain_name(None, "Name", ColumnMappingMode::Name)]
    #[case::plain_id_upper(None, "ID", ColumnMappingMode::Id)]
    #[case::plain_none(None, "NONE", ColumnMappingMode::None)]
    #[case::v2_name(Some(ENABLE_ICEBERG_COMPAT_V2), "Name", ColumnMappingMode::Name)]
    #[case::v2_id(Some(ENABLE_ICEBERG_COMPAT_V2), "Id", ColumnMappingMode::Id)]
    #[case::v3_name(Some(ENABLE_ICEBERG_COMPAT_V3), "NAME", ColumnMappingMode::Name)]
    #[case::v3_id(Some(ENABLE_ICEBERG_COMPAT_V3), "Id", ColumnMappingMode::Id)]
    #[cfg_attr(
        feature = "adaptive-metadata-in-dev",
        case::v4_id(Some(ENABLE_ICEBERG_NATIVE_V4), "Id", ColumnMappingMode::Id)
    )]
    #[cfg_attr(
        feature = "adaptive-metadata-in-dev",
        case::v4_id_upper(Some(ENABLE_ICEBERG_NATIVE_V4), "ID", ColumnMappingMode::Id)
    )]
    fn test_create_table_mixed_case_column_mapping_mode_is_canonicalized(
        #[case] iceberg_key: Option<&str>,
        #[case] mode: &str,
        #[case] expected: ColumnMappingMode,
    ) {
        let mut properties = vec![(COLUMN_MAPPING_MODE, mode)];
        properties.extend(iceberg_key.map(|key| (key, "true")));
        let txn = build_create_table_txn(build_iceberg_compat_test_schema(), &properties).unwrap();
        let config = &txn.effective_table_config;
        assert_eq!(config.column_mapping_mode(), expected);
        assert_eq!(
            config
                .metadata()
                .configuration()
                .get_raw(COLUMN_MAPPING_MODE),
            Some(expected.to_string().as_str()),
        );
        if expected != ColumnMappingMode::None {
            assert!(
                config
                    .is_feature_enabled(&TableFeature::ColumnMapping)
                    .unwrap()
            );
        }
    }

    /// IcebergCompat rejects a `none` column mapping mode in any casing.
    #[rstest]
    #[case::v2_none_upper(ENABLE_ICEBERG_COMPAT_V2, "NONE")]
    #[case::v3_none_capitalized(ENABLE_ICEBERG_COMPAT_V3, "None")]
    fn test_iceberg_compat_rejects_mixed_case_none_mode(#[case] key: &str, #[case] mode: &str) {
        let result = build_create_table_txn(
            build_iceberg_compat_test_schema(),
            &[(key, "true"), (COLUMN_MAPPING_MODE, mode)],
        );
        assert_result_error_with_message(result, "to be 'name' or 'id'");
    }

    /// Builds `ValidatedTableProperties` directly because CREATE TABLE does not accept some of
    /// these properties.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[rstest]
    #[case::cm_mode_name(COLUMN_MAPPING_MODE, "name")]
    #[case::cm_mode_name_capitalized(COLUMN_MAPPING_MODE, "Name")]
    #[case::cm_mode_invalid(COLUMN_MAPPING_MODE, "custom")]
    #[case::row_tracking_suspended(ROW_TRACKING_SUSPENDED, "true")]
    #[case::v1_concurrent(ENABLE_ICEBERG_COMPAT_V1, "true")]
    fn test_iceberg_native_v4_dependencies_rejects_invalid_combinations(
        #[case] key: &str,
        #[case] value: &str,
    ) {
        let mut validated = ValidatedTableProperties {
            properties: HashMap::from([
                (ENABLE_ICEBERG_NATIVE_V4.to_string(), "true".to_string()),
                (key.to_string(), value.to_string()),
            ]),
            reader_features: Vec::new(),
            writer_features: Vec::new(),
        };
        let err = maybe_enable_iceberg_native_v4_dependencies(&mut validated)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("IcebergNativeV4") && err.contains(key),
            "expected error mentioning 'IcebergNativeV4' and '{key}', got: {err}",
        );
    }

    #[rstest]
    #[case::v2(ENABLE_ICEBERG_COMPAT_V2, /* version */ "2", "icebergCompatV2")]
    #[case::v3(ENABLE_ICEBERG_COMPAT_V3, /* version */ "3", "icebergCompatV3")]
    fn create_rejects_unsupported_iceberg_schema(
        #[case] property: &str,
        #[case] version: &str,
        #[case] feature: &str,
    ) {
        // GIVEN: the schema is valid for Delta but cannot be represented by Iceberg.
        let schema = schema_ref! { nullable "maybe": VOID };

        // WHEN: CREATE enables Iceberg compatibility.
        let result = build_create_table_txn(schema, &[(property, "true")]);

        // THEN: validation rejects authoring with the Delta condition and original type error.
        let Error::Delta(error) = result.unwrap_err() else {
            panic!("expected Delta error");
        };
        assert_eq!(
            error.name(),
            "DELTA_ICEBERG_COMPAT_VIOLATION.UNSUPPORTED_DATA_TYPE"
        );
        assert_eq!(error.parameters()[0].value(), version);
        assert_eq!(error.parameters()[1].value(), "void");
        let source = error.try_into_kernel_error().unwrap();
        assert!(matches!(
            source.without_backtrace(),
            KernelError::Generic(_)
        ));
        assert!(
            source.to_string().contains(&format!(
                "{feature} does not support type at column: maybe (void)"
            )),
            "{source}"
        );
    }

    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[rstest]
    #[case::checkpoint_policy_v2(
        schema_ref! { nullable "id": INTEGER },
        &[(ENABLE_ICEBERG_NATIVE_V4, "true"), (CHECKPOINT_POLICY, "v2")],
        "'v2Checkpoint'"
    )]
    #[case::byte_column(
        schema_ref! { nullable "b": BYTE },
        &[(ENABLE_ICEBERG_NATIVE_V4, "true")],
        "icebergNativeV4-preview does not support type at column: b (byte)"
    )]
    #[case::enabled_iceberg_compat_v2(
        schema_ref! { nullable "id": INTEGER },
        &[(ENABLE_ICEBERG_NATIVE_V4, "true"), (ENABLE_ICEBERG_COMPAT_V2, "true")],
        "IcebergNativeV4 cannot be enabled together with 'delta.enableIcebergCompatV2'"
    )]
    // TODO(#3769): Stricter than the RFC, which places no requirements on a supported but not
    // enabled icebergNativeV4. The write path checks every listed writer feature.
    #[case::supported_but_not_enabled(
        schema_ref! { nullable "id": INTEGER },
        &[("delta.feature.icebergNativeV4-preview", "supported")],
        "Feature 'icebergNativeV4-preview' requires 'adaptiveMetadata-preview' to be enabled"
    )]
    // TODO(#3769): Stricter than the RFC, which allows an inactive icebergCompatV2 alongside
    // icebergNativeV4. The write path checks requirements for every listed writer feature.
    #[case::supported_iceberg_compat_v2(
        schema_ref! { nullable "id": INTEGER },
        &[(ENABLE_ICEBERG_NATIVE_V4, "true"), ("delta.feature.icebergCompatV2", "supported")],
        "Feature 'icebergCompatV2' requires 'deletionVectors' to not be enabled"
    )]
    fn test_create_table_iceberg_native_v4_rejects(
        #[case] schema: SchemaRef,
        #[case] properties: &[(&str, &str)],
        #[case] expected_substring: &str,
    ) {
        assert_result_error_with_message(
            build_create_table_txn(schema, properties),
            expected_substring,
        );
    }

    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[test]
    fn test_create_table_iceberg_native_v4_accepts_non_null_column() {
        let txn = build_create_table_txn(
            schema_ref! { not_null "id": INTEGER },
            &[(ENABLE_ICEBERG_NATIVE_V4, "true")],
        )
        .unwrap();
        let config = &txn.effective_table_config;
        assert!(
            config
                .is_feature_enabled(&TableFeature::IcebergNativeV4Preview)
                .unwrap()
        );
        assert!(config.is_feature_supported(&TableFeature::Invariants));
        assert!(
            !config
                .is_feature_enabled(&TableFeature::Invariants)
                .unwrap()
        );
    }

    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[rstest]
    #[case::variant_type(TableFeature::VariantType)]
    #[case::catalog_managed(TableFeature::CatalogManaged)]
    #[case::iceberg_compat_v3(TableFeature::IcebergCompatV3)]
    fn test_create_table_iceberg_native_v4_accepts_allowed_feature(#[case] feature: TableFeature) {
        let feature_key = format!("delta.feature.{feature}");
        let txn = build_create_table_txn(
            schema_ref! { nullable "id": INTEGER },
            &[
                (ENABLE_ICEBERG_NATIVE_V4, "true"),
                (feature_key.as_str(), "supported"),
            ],
        )
        .unwrap();
        let config = &txn.effective_table_config;
        assert!(
            config
                .is_feature_enabled(&TableFeature::IcebergNativeV4Preview)
                .unwrap()
        );
        assert!(config.is_feature_supported(&feature));
    }

    /// Asserts the field has CM id == `expected_id` and a `col-` prefixed physical name; returns
    /// the physical name for further use.
    fn expect_field_id_and_physical_name(field: &StructField, expected_id: i64) -> String {
        assert_eq!(
            field
                .metadata
                .get(ColumnMetadataKey::ColumnMappingId.as_ref()),
            Some(&MetadataValue::Number(expected_id)),
            "field '{}' CM id mismatch",
            field.name(),
        );
        let MetadataValue::String(physical_name) = field
            .metadata
            .get(ColumnMetadataKey::ColumnMappingPhysicalName.as_ref())
            .unwrap_or_else(|| panic!("field '{}' missing physicalName", field.name()))
        else {
            panic!("field '{}' physicalName must be a String", field.name());
        };
        assert!(
            physical_name.starts_with("col-"),
            "field '{}' physicalName '{physical_name}' must start with 'col-'",
            field.name(),
        );
        physical_name.clone()
    }

    /// Extracts the `delta.columnMapping.nested.ids` JSON object from a field, panicking if
    /// it's missing or wrongly typed.
    fn extract_nested_ids(field: &StructField) -> serde_json::Value {
        let MetadataValue::Other(value) = field
            .metadata
            .get(ColumnMetadataKey::ColumnMappingNestedIds.as_ref())
            .unwrap_or_else(|| panic!("field '{}' missing nested-ids", field.name()))
        else {
            panic!("field '{}' nested-ids must be a JSON object", field.name());
        };
        value.clone()
    }
}
