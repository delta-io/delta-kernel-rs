//! Shared projections from staged file metadata to Delta log actions.

use std::sync::LazyLock;

use crate::KernelResult;
use crate::actions::{ADD_SCHEMA, REMOVE_SCHEMA};
use crate::expressions::{
    Expression, ExpressionRef, Predicate, UnaryExpressionOp, col, lit, null_lit,
};
use crate::scan::log_replay::{
    BASE_ROW_ID_NAME, CLUSTERING_PROVIDER_NAME, DEFAULT_ROW_COMMIT_VERSION_NAME,
    FILE_CONSTANT_VALUES_NAME, PARTITION_VALUES_NAME, SIZE_NAME, STATS_PARSED_NAME, TAGS_NAME,
};
use crate::schema::{DataType, SchemaRef, StructField, StructType};
use crate::struct_patch::ProjectionStructPatchBuilder;

static DATA_CHANGE_COLUMN: LazyLock<StructField> =
    LazyLock::new(|| StructField::not_null("dataChange", DataType::BOOLEAN));

/// Builds the projection for converting add file metadata into commit-ready Add actions.
///
/// Serializes `stats` as JSON and sets `dataChange`.
pub(super) fn build_add_action_projection(
    input_schema: &StructType,
    data_change: bool,
) -> KernelResult<(SchemaRef, ExpressionRef)> {
    ProjectionStructPatchBuilder::new(input_schema)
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
        .build()
}

/// Reconstructs the Add action for an existing file with a replacement deletion vector.
pub(super) fn build_dv_add_projection(
    data_change: bool,
    deletion_vector: Expression,
    stats: Expression,
) -> Expression {
    Expression::struct_from(
        ADD_SCHEMA
            .fields()
            .map(|field| match field.name().as_str() {
                "deletionVector" => deletion_vector.clone(),
                "stats" => stats.clone(),
                "dataChange" => lit(data_change),
                name @ (PARTITION_VALUES_NAME
                | TAGS_NAME
                | BASE_ROW_ID_NAME
                | DEFAULT_ROW_COMMIT_VERSION_NAME
                | CLUSTERING_PROVIDER_NAME) => {
                    Expression::column([FILE_CONSTANT_VALUES_NAME, name])
                }
                "backReference" => null_lit(field.data_type().clone()),
                name => Expression::column([name]),
            }),
    )
}

/// Builds the projection for converting scan row metadata into a Remove action.
///
/// Handles two parsed columns that predicate-based scans add to scan metadata:
///
/// - `stats_parsed`: when `has_parsed_stats` is true, emits `COALESCE(stats,
///   TO_JSON(stats_parsed))`. This reconstructs JSON from parsed stats when `stats` is null, such
///   as on V2 checkpoints with `writeStatsAsJson=false`.
/// - `partitionValues_parsed`: omitted. Remove actions take `partitionValues` from
///   `fileConstantValues.partitionValues`, which scans populate from `add.partitionValues`.
pub(super) fn build_remove_action_projection(
    commit_timestamp: i64,
    data_change: bool,
    has_parsed_stats: bool,
    adaptive_metadata_enabled: bool,
) -> Expression {
    let stats = if has_parsed_stats {
        Expression::coalesce([
            col!("stats"),
            Expression::unary(UnaryExpressionOp::TO_JSON, col!(STATS_PARSED_NAME)),
        ])
    } else {
        col!("stats")
    };
    build_remove_projection(
        commit_timestamp,
        data_change,
        adaptive_metadata_enabled,
        stats,
        col!("deletionVector"),
    )
}

/// Constructs a Remove with the supplied statistics and deletion vector for the original file.
///
/// Reads `path` and `size` from the scan row and partition values, tags, and row-tracking fields
/// from `fileConstantValues`. When adaptive metadata is enabled, `deletionTimestamp` is null
/// because cleanup uses tree reachability.
pub(super) fn build_remove_projection(
    commit_timestamp: i64,
    data_change: bool,
    adaptive_metadata_enabled: bool,
    stats: Expression,
    deletion_vector: Expression,
) -> Expression {
    let deletion_timestamp = if adaptive_metadata_enabled {
        null_lit(DataType::LONG)
    } else {
        lit(commit_timestamp)
    };
    // The protocol also requires tags for extended metadata. Kernel matches Spark by checking
    // only size and partition values.
    let extended_file_metadata = Expression::from_pred(Predicate::and(
        col!(SIZE_NAME).is_not_null(),
        col!(FILE_CONSTANT_VALUES_NAME, PARTITION_VALUES_NAME).is_not_null(),
    ));
    // A struct patch follows input field order. Emit fields in Remove schema order so the
    // projection accepts scan metadata with reordered columns.
    Expression::struct_from(
        REMOVE_SCHEMA
            .fields()
            .map(|field| match field.name().as_str() {
                "deletionTimestamp" => deletion_timestamp.clone(),
                "dataChange" => lit(data_change),
                "extendedFileMetadata" => extended_file_metadata.clone(),
                "deletionVector" => deletion_vector.clone(),
                "stats" => stats.clone(),
                "partitionValues" => col!(FILE_CONSTANT_VALUES_NAME, PARTITION_VALUES_NAME),
                "tags" => col!(FILE_CONSTANT_VALUES_NAME, TAGS_NAME),
                "baseRowId" => col!(FILE_CONSTANT_VALUES_NAME, BASE_ROW_ID_NAME),
                "defaultRowCommitVersion" => {
                    col!(FILE_CONSTANT_VALUES_NAME, DEFAULT_ROW_COMMIT_VERSION_NAME)
                }
                #[cfg(feature = "adaptive-metadata-in-dev")]
                "backReference" => null_lit(field.data_type().clone()),
                name => Expression::column([name]),
            }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scan::scan_row_schema;

    #[test]
    fn dv_add_projection_reads_existing_scan_columns() -> KernelResult<()> {
        let schema = scan_row_schema();
        let add = build_dv_add_projection(true, col!("deletionVector"), col!("stats"));
        for column in add.references() {
            schema.field_at(column)?;
        }
        Ok(())
    }
}
