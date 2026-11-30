//! Builds the `add` and `remove` actions that the commit paths write, and checks staged adds.
//!
//! The imperative and declarative paths use the same builders, so they write the same action for
//! the same file. Both paths also check that a table allows deletion vector writes in the same way.

use std::sync::LazyLock;

#[cfg(feature = "declarative-plans")]
use super::imperative::write_validation;
#[cfg(feature = "declarative-plans")]
use crate::EngineData;
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::actions::BackReference;
use crate::expressions::{
    Expression, ExpressionStructPatch, ExpressionStructPatchBuilder, Predicate, UnaryExpressionOp,
    col, lit, null_lit,
};
use crate::scan::log_replay::{
    BASE_ROW_ID_NAME, DEFAULT_ROW_COMMIT_VERSION_NAME, FILE_CONSTANT_VALUES_NAME,
    PARTITION_VALUES_NAME, PARTITION_VALUES_PARSED_NAME, SIZE_NAME, STATS_PARSED_NAME, TAGS_NAME,
};
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::schema::ToSchema;
use crate::schema::{DataType, SchemaRef, StructField, StructType};
use crate::struct_patch::ProjectionStructPatchBuilder;
use crate::table_configuration::TableConfiguration;
use crate::table_features::TableFeature;
use crate::{KernelError, KernelResult};

static DATA_CHANGE_COLUMN: LazyLock<StructField> =
    LazyLock::new(|| StructField::not_null("dataChange", DataType::BOOLEAN));

/// Builds the projection for converting add file metadata into commit-ready Add actions.
pub(in crate::transaction) fn build_add_action_projection(
    input_schema: &StructType,
    data_change: bool,
) -> KernelResult<(SchemaRef, Expression)> {
    let (output_schema, patch) = ProjectionStructPatchBuilder::new(input_schema)
        .insert_after(
            "modificationTime",
            DATA_CHANGE_COLUMN.clone(),
            lit(data_change),
        )
        .replace(
            "stats",
            StructField::nullable("stats", DataType::STRING),
            Expression::unary(UnaryExpressionOp::TO_JSON, col!("stats")),
        )
        .build()?;
    let patch = Expression::struct_from([patch]);
    Ok((output_schema, patch))
}

/// Checks the partition keys of one batch of staged adds. The other add-file rules are not run.
#[cfg(feature = "declarative-plans")]
pub(in crate::transaction) fn validate_add_file_partition_keys(
    batch: &dyn EngineData,
    physical_partition_columns: impl IntoIterator<Item = String>,
) -> KernelResult<()> {
    write_validation::validate_partition_keys_batch(batch, physical_partition_columns)
}

/// Runs the mandatory remove-file rules, including the row-tracking fields, on one batch of
/// removes.
#[cfg(feature = "declarative-plans")]
pub(in crate::transaction) fn validate_remove_file_batch(
    batch: &dyn EngineData,
    row_tracking_enablement: write_validation::RowTrackingEnablement,
) -> KernelResult<()> {
    write_validation::validate_remove_file_rows(batch, row_tracking_enablement)
}

/// Checks that the table allows deletion vector writes: the feature is supported in both the
/// reader and the writer features, and the `delta.enableDeletionVectors` property is `true`.
pub(in crate::transaction) fn ensure_deletion_vectors_enabled(
    table_config: &TableConfiguration,
) -> KernelResult<()> {
    if !table_config.is_feature_enabled(&TableFeature::DeletionVectors) {
        return Err(KernelError::unsupported(
            "Deletion vector writes require reader version 3, writer version 7, the \
             'deletionVectors' feature in both reader and writer features, and the \
             `delta.enableDeletionVectors` table property set to `true`",
        ));
    }
    Ok(())
}

/// Requires non-null, non-negative row IDs for a file of a table with row tracking. Callers check
/// that row tracking is enabled.
#[cfg(feature = "declarative-plans")]
pub(in crate::transaction) fn validate_file_row_ids(
    path: &str,
    base_row_id: Option<i64>,
    default_row_commit_version: Option<i64>,
) -> KernelResult<()> {
    write_validation::validate_row_tracking_metadata(path, base_row_id, default_row_commit_version)
}

/// Builds the struct patch for converting scan row metadata into a Remove action.
///
/// Handles two "parsed" columns that predicate-based scans add to scan metadata:
///
/// - `stats_parsed`: when `coalesce_stats_with_parsed` is true, the `stats` field is replaced with
///   `COALESCE(stats, TO_JSON(stats_parsed))` and `stats_parsed` is dropped. The coalesce handles
///   cases where `stats` is null (e.g., V2 checkpoints with `writeStatsAsJson=false`) by
///   reconstructing the JSON from the parsed representation.
/// - `partitionValues_parsed`: dropped if present. Unlike stats, no reconstruction is needed: the
///   Remove action's `partitionValues` is sourced from `fileConstantValues.partitionValues`, which
///   scans always populate from `add.partitionValues`.
///
/// When `adaptive_metadata_enabled` is set, the RFC requires `deletionTimestamp` to be null
/// (cleanup uses tree reachability, not timestamp expiry), so it is emitted as a fixed literal
/// rather than derived from the input.
pub(crate) fn build_remove_struct_patch(
    commit_timestamp: i64,
    data_change: bool,
    columns_to_drop: &[&str],
    coalesce_stats_with_parsed: bool,
    adaptive_metadata_enabled: bool,
) -> KernelResult<ExpressionStructPatch> {
    let deletion_timestamp = if adaptive_metadata_enabled {
        null_lit(DataType::LONG)
    } else {
        lit(commit_timestamp)
    };
    // Note: The Delta protocol requires `partitionValues`, `size`, and `tags` when
    // `extendedFileMetadata` is true. We require only `partitionValues` and `size` to match Spark.
    // With adaptiveMetadata, `size` and `partitionValues` are always present.
    let extended_file_metadata = Expression::from_pred(Predicate::and(
        col!(SIZE_NAME).is_not_null(),
        col!(FILE_CONSTANT_VALUES_NAME, PARTITION_VALUES_NAME).is_not_null(),
    ));
    let mut patch = ExpressionStructPatchBuilder::new()
        // deletionTimestamp
        .insert_after("path", deletion_timestamp)
        // dataChange
        .insert_after("path", lit(data_change))
        // extended_file_metadata
        .insert_after("path", extended_file_metadata)
        .insert_after(
            "path",
            col!(FILE_CONSTANT_VALUES_NAME, PARTITION_VALUES_NAME),
        );

    if coalesce_stats_with_parsed {
        // Replace stats with COALESCE(stats, TO_JSON(stats_parsed)) and drop stats_parsed.
        let coalesce_stats = Expression::coalesce([
            col!("stats"),
            Expression::unary(UnaryExpressionOp::TO_JSON, col!(STATS_PARSED_NAME)),
        ]);
        patch = patch
            .replace("stats", coalesce_stats)
            .drop(STATS_PARSED_NAME);
    }

    patch = patch
        .insert_after("stats", col!(FILE_CONSTANT_VALUES_NAME, TAGS_NAME))
        .insert_after(
            "deletionVector",
            col!(FILE_CONSTANT_VALUES_NAME, BASE_ROW_ID_NAME),
        )
        .insert_after(
            "deletionVector",
            col!(FILE_CONSTANT_VALUES_NAME, DEFAULT_ROW_COMMIT_VERSION_NAME),
        )
        .drop(FILE_CONSTANT_VALUES_NAME)
        .drop("modificationTime")
        // Added to scan output when the predicate touches a partition column.
        .drop_if_exists(PARTITION_VALUES_PARSED_NAME);

    // Kernel does not populate adaptive-metadata-tree back references on writes, so emit a null to
    // keep the produced struct aligned with the `backReference` field of LOG_REMOVE_SCHEMA.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    {
        patch = patch.append(null_lit(BackReference::to_schema()));
    }

    for column_to_drop in columns_to_drop {
        patch = patch.drop(*column_to_drop);
    }

    patch.build()
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::actions::ADD_SCHEMA;
    use crate::scan::log_replay::CLUSTERING_PROVIDER_NAME;
    use crate::transaction::{add_files_schema_with, with_row_tracking_cols};

    /// Verifies the Remove projection's `deletionTimestamp` and `extendedFileMetadata` fields.
    /// `extendedFileMetadata` is always a presence predicate; `deletionTimestamp` derives from the
    /// input outside adaptiveMetadata and is fixed to null under it per the RFC.
    #[rstest]
    #[case::standard(false)]
    #[case::adaptive_metadata(true)]
    fn test_remove_action_projection_deletion_timestamp_and_extended_metadata(
        #[case] adaptive_metadata_enabled: bool,
    ) -> KernelResult<()> {
        let commit_timestamp = 123;
        let patch = build_remove_struct_patch(
            commit_timestamp,
            true,  /* data_change */
            &[],   /* columns_to_drop */
            false, /* coalesce_stats_with_parsed */
            adaptive_metadata_enabled,
        )?;
        let path_patch = patch
            .field_patches
            .get("path")
            .expect("path should have inserted fields");
        // Insertions preserve `insert_after` call order: deletionTimestamp, dataChange,
        // extendedFileMetadata, partitionValues.
        let deletion_timestamp = path_patch
            .insertions
            .first()
            .expect("deletionTimestamp should be the first inserted field");
        let extended_file_metadata = path_patch
            .insertions
            .get(2)
            .expect("extendedFileMetadata should follow deletionTimestamp and dataChange");

        let expected_deletion_timestamp = if adaptive_metadata_enabled {
            null_lit(DataType::LONG)
        } else {
            lit(commit_timestamp)
        };
        let expected_extended_file_metadata = Expression::from_pred(Predicate::and(
            col!(SIZE_NAME).is_not_null(),
            col!(FILE_CONSTANT_VALUES_NAME, PARTITION_VALUES_NAME).is_not_null(),
        ));
        assert_eq!(deletion_timestamp.as_ref(), &expected_deletion_timestamp);
        assert_eq!(
            extended_file_metadata.as_ref(),
            &expected_extended_file_metadata
        );
        Ok(())
    }

    #[rstest]
    fn test_add_action_projection_schema(
        #[values(false, true)] row_tracking: bool,
        #[values(false, true)] tags: bool,
        #[values(false, true)] clustering_provider: bool,
    ) -> KernelResult<()> {
        let add_files_schema = add_files_schema_with(tags, clustering_provider);
        let input_schema = if row_tracking {
            with_row_tracking_cols(add_files_schema)?
        } else {
            add_files_schema.clone()
        };
        let (schema, _) = build_add_action_projection(input_schema.as_ref(), true)?;
        let field_names: Vec<_> = schema.fields().map(|f| f.name().as_str()).collect();
        let mut expected_field_names = vec![
            "path",
            "partitionValues",
            "size",
            "modificationTime",
            "dataChange",
            "stats",
        ];
        if tags {
            expected_field_names.push("tags");
        }
        if clustering_provider {
            expected_field_names.push("clusteringProvider");
        }
        if row_tracking {
            expected_field_names.extend(["baseRowId", "defaultRowCommitVersion"]);
        }
        assert_eq!(field_names, expected_field_names);
        assert_eq!(schema.field("dataChange"), Some(&*DATA_CHANGE_COLUMN));
        assert_eq!(
            schema.field("stats").unwrap().data_type(),
            &DataType::STRING
        );
        for name in [TAGS_NAME, CLUSTERING_PROVIDER_NAME] {
            assert_eq!(schema.field(name), input_schema.field(name));
            if let Some(field) = schema.field(name) {
                assert_eq!(Some(field), ADD_SCHEMA.field(name));
            }
        }
        Ok(())
    }
}
