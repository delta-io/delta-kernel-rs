use delta_kernel_derive::{ToSchema, TryFromStructData};

use super::{CheckResults, StagedDataCheck, invalid_summary};
use crate::actions::deletion_vector::{DeletionVectorDescriptor, DeletionVectorStorageType};
use crate::actions::{MAX_VALUES, MIN_VALUES, NULL_COUNT};
use crate::expressions::{ColumnName, Expression, Predicate, col, column_name, lit, null_lit};
use crate::plans::ir::nodes::{Agg, Aggregate, AggregateBuilder};
use crate::schema::{DataType, SchemaRef, ToSchema as _};
use crate::transaction::stats_verifier::{self, column_types_for};
use crate::utils::require;
use crate::{DeltaError, Error, KernelError, KernelResult, Result};

// TODO: Return structured DeltaError conditions for validation failures instead of generic
// KernelError::InvalidTransactionState messages.

/// Requires every staged add to have a nonempty path, a non-negative size, and a modification time.
/// The materialized error contains `path`, `size`, and `modification_time` from a failing row,
/// including nulls for missing fields.
pub(in crate::transaction::declarative) struct AddFileFieldsCheck;

/// The file fields retained when an add fails validation.
#[derive(ToSchema, TryFromStructData)]
pub(in crate::transaction::declarative) struct AddFileFieldsError {
    path: Option<String>,
    size: Option<i64>,
    modification_time: Option<i64>,
}

impl StagedDataCheck for AddFileFieldsCheck {
    type ErrorInfo = AddFileFieldsError;

    const NAME: &'static str = "addFields";

    fn slot(results: &CheckResults) -> Option<&Self::ErrorInfo> {
        results.add_fields.as_ref()
    }

    fn project_error(&self) -> Expression {
        let is_failed = Predicate::and(
            Predicate::is_not_null(col!("add")),
            Predicate::or_from([
                Predicate::is_null(col!("add.path")),
                Predicate::eq(col!("add.path"), lit("")),
                Predicate::is_null(col!("add.size")),
                Predicate::lt(col!("add.size"), lit(0i64)),
                Predicate::is_null(col!("add.modificationTime")),
            ]),
        );
        Expression::struct_with_nullability_from(
            [
                col!("add.path"),
                col!("add.size"),
                col!("add.modificationTime"),
            ],
            Expression::from(is_failed),
        )
    }

    fn build_error(sample: &Self::ErrorInfo) -> Result<Error> {
        let context = file_context(sample.path.as_deref());
        let Some(path) = sample.path.as_deref() else {
            return Ok(KernelError::invalid_transaction_state(format!(
                "AddFile {context} is missing required field 'path'"
            ))
            .into());
        };
        if path.is_empty() {
            return Ok(KernelError::invalid_transaction_state(format!(
                "AddFile {context} has an empty path"
            ))
            .into());
        }
        let Some(size) = sample.size else {
            return Ok(KernelError::invalid_transaction_state(format!(
                "AddFile {context} is missing required field 'size'"
            ))
            .into());
        };
        if size < 0 {
            return Ok(KernelError::invalid_transaction_state(format!(
                "AddFile {context} has negative size {size}; size must be non-negative"
            ))
            .into());
        }
        if sample.modification_time.is_none() {
            return Ok(KernelError::invalid_transaction_state(format!(
                "AddFile {context} is missing required field 'modificationTime'"
            ))
            .into());
        }
        Err(invalid_summary("Field sample satisfies its check").into())
    }
}

/// Requires every staged remove to have a nonempty path and a non-negative size.
/// The materialized error contains `path` and `size` from a failing row, including nulls for
/// missing fields.
pub(in crate::transaction::declarative) struct RemoveFileFieldsCheck;

/// The file fields retained when a remove fails validation.
#[derive(ToSchema, TryFromStructData)]
pub(in crate::transaction::declarative) struct RemoveFileFieldsError {
    path: Option<String>,
    size: Option<i64>,
}

impl StagedDataCheck for RemoveFileFieldsCheck {
    type ErrorInfo = RemoveFileFieldsError;

    const NAME: &'static str = "removeFields";

    fn slot(results: &CheckResults) -> Option<&Self::ErrorInfo> {
        results.remove_fields.as_ref()
    }

    fn project_error(&self) -> Expression {
        let is_failed = Predicate::and(
            Predicate::is_not_null(col!("remove")),
            Predicate::or_from([
                Predicate::is_null(col!("remove.path")),
                Predicate::eq(col!("remove.path"), lit("")),
                Predicate::is_null(col!("remove.size")),
                Predicate::lt(col!("remove.size"), lit(0i64)),
            ]),
        );
        Expression::struct_with_nullability_from(
            [col!("remove.path"), col!("remove.size")],
            Expression::from(is_failed),
        )
    }

    fn build_error(sample: &Self::ErrorInfo) -> Result<Error> {
        let context = file_context(sample.path.as_deref());
        let Some(path) = sample.path.as_deref() else {
            return Ok(KernelError::invalid_transaction_state(format!(
                "RemoveFile {context} is missing required field 'path'"
            ))
            .into());
        };
        if path.is_empty() {
            return Ok(KernelError::invalid_transaction_state(format!(
                "RemoveFile {context} has an empty path"
            ))
            .into());
        }
        let Some(size) = sample.size else {
            return Ok(KernelError::invalid_transaction_state(format!(
                "RemoveFile {context} is missing required field 'size'"
            ))
            .into());
        };
        if size < 0 {
            return Ok(KernelError::invalid_transaction_state(format!(
                "RemoveFile {context} has negative size {size}; size must be non-negative"
            ))
            .into());
        }
        Err(invalid_summary("Field sample satisfies its check").into())
    }
}

/// Validates DV storage types, non-negative values, and inline DV offsets.
pub(in crate::transaction::declarative) struct DeletionVectorFieldsCheck;

/// The file and reason its descriptor failed the DV field check.
#[derive(ToSchema, TryFromStructData)]
pub(in crate::transaction::declarative) struct DeletionVectorFieldsError {
    path: Option<String>,
    message: String,
}

impl StagedDataCheck for DeletionVectorFieldsCheck {
    type ErrorInfo = DeletionVectorFieldsError;

    const NAME: &'static str = "deletionVectorFields";

    fn slot(results: &CheckResults) -> Option<&Self::ErrorInfo> {
        results.deletion_vector_fields.as_ref()
    }

    // With dv = COALESCE(add.deletionVector, remove.deletionVector), the failure predicate is:
    // dv.storageType IS NOT NULL AND (
    //   dv.storageType NOT IN ('u', 'i', 'p') OR
    //   dv.sizeInBytes < 0 OR dv.cardinality < 0 OR dv.offset < 0 OR
    //   (dv.storageType = 'i' AND dv.offset IS NOT NULL)
    // )
    // The allowed storage types also include 'r' when adaptive-metadata-in-dev is enabled.
    fn project_error(&self) -> Expression {
        let storage_type = Expression::coalesce([
            col!("add.deletionVector.storageType"),
            col!("remove.deletionVector.storageType"),
        ]);
        let offset = Expression::coalesce([
            col!("add.deletionVector.offset"),
            col!("remove.deletionVector.offset"),
        ]);
        // Persisted path validation needs z85 decoding and URL parsing support in expressions.
        let message = Expression::case_when(
            [
                (
                    Predicate::not(Predicate::or_from([
                        storage_type
                            .clone()
                            .eq(lit(DeletionVectorStorageType::PersistedRelative)),
                        storage_type
                            .clone()
                            .eq(lit(DeletionVectorStorageType::Inline)),
                        storage_type
                            .clone()
                            .eq(lit(DeletionVectorStorageType::PersistedAbsolute)),
                        #[cfg(feature = "adaptive-metadata-in-dev")]
                        storage_type
                            .clone()
                            .eq(lit(DeletionVectorStorageType::PersistedUnencodedRelative)),
                    ])),
                    lit("unsupported storageType"),
                ),
                (
                    Expression::coalesce([
                        col!("add.deletionVector.sizeInBytes"),
                        col!("remove.deletionVector.sizeInBytes"),
                    ])
                    .lt(lit(0i32)),
                    lit("size_in_bytes must be non-negative"),
                ),
                (
                    Expression::coalesce([
                        col!("add.deletionVector.cardinality"),
                        col!("remove.deletionVector.cardinality"),
                    ])
                    .lt(lit(0i64)),
                    lit("cardinality must be non-negative"),
                ),
                (
                    offset.clone().lt(lit(0i32)),
                    lit("offset must be non-negative"),
                ),
                (
                    Predicate::and(
                        storage_type
                            .clone()
                            .eq(lit(DeletionVectorStorageType::Inline)),
                        offset.is_not_null(),
                    ),
                    lit("inline deletion vectors must not carry an offset"),
                ),
            ],
            null_lit(DataType::STRING),
        );
        let failed = Predicate::and(storage_type.is_not_null(), message.clone().is_not_null());
        Expression::struct_with_nullability_from([col!("path"), message], Expression::from(failed))
    }

    fn build_error(sample: &Self::ErrorInfo) -> Result<Error> {
        Ok(KernelError::deletion_vector(format!(
            "DeletionVector {}: {}",
            file_context(sample.path.as_deref()),
            sample.message,
        ))
        .into())
    }
}

/// Rejects repeated add/remove paths and an add/remove pair with the same file identity.
/// File identity includes the DV's storage type, path or inline data, and optional offset.
pub(in crate::transaction::declarative) struct FileActionUniquenessCheck;

/// One failing path's action counts and deletion vector descriptors.
#[derive(ToSchema, TryFromStructData)]
pub(in crate::transaction::declarative) struct FileActionUniquenessError {
    path: Option<String>,
    num_adds: i64,
    num_removes: i64,
    add_dv: Option<DeletionVectorDescriptor>,
    remove_dv: Option<DeletionVectorDescriptor>,
}

impl StagedDataCheck for FileActionUniquenessCheck {
    type ErrorInfo = FileActionUniquenessError;

    const NAME: &'static str = "fileActionUniqueness";

    fn slot(results: &CheckResults) -> Option<&Self::ErrorInfo> {
        results.file_action_uniqueness.as_ref()
    }

    fn aggregate(&self, input_schema: SchemaRef) -> Option<AggregateBuilder> {
        Some(
            Aggregate::group_by(input_schema, [column_name!("path")])
                .aggregate_as(Agg::count(column_name!("add.path")), "numAdds")
                .aggregate_as(Agg::count(column_name!("remove.path")), "numRemoves")
                .aggregate_as(
                    Agg::first_non_null(column_name!("add.deletionVector")),
                    "addDv",
                )
                .aggregate_as(
                    Agg::first_non_null(column_name!("remove.deletionVector")),
                    "removeDv",
                ),
        )
    }

    // The failure predicate is:
    // numAdds > 1 OR numRemoves > 1 OR (
    //   numAdds > 0 AND numRemoves > 0 AND (
    //     (addDv.storageType IS NULL AND removeDv.storageType IS NULL) OR
    //     (addDv.storageType = removeDv.storageType AND
    //      addDv.pathOrInlineDv = removeDv.pathOrInlineDv AND
    //      addDv.offset IS NOT DISTINCT FROM removeDv.offset)
    //   )
    // )
    fn project_error(&self) -> Expression {
        let no_dvs = Predicate::and(
            col!("addDv.storageType").is_null(),
            col!("removeDv.storageType").is_null(),
        );
        let matching_dvs = Predicate::and_from([
            col!("addDv.storageType").eq(col!("removeDv.storageType")),
            col!("addDv.pathOrInlineDv").eq(col!("removeDv.pathOrInlineDv")),
            Predicate::not(col!("addDv.offset").distinct(col!("removeDv.offset"))),
        ]);
        let same_identity = Predicate::and_from([
            col!("numAdds").gt(lit(0i64)),
            col!("numRemoves").gt(lit(0i64)),
            Predicate::or(no_dvs, matching_dvs),
        ]);
        let failed = Predicate::or_from([
            col!("numAdds").gt(lit(1i64)),
            col!("numRemoves").gt(lit(1i64)),
            same_identity,
        ]);
        Expression::struct_with_nullability_from(
            [
                col!("path"),
                col!("numAdds"),
                col!("numRemoves"),
                project_deletion_vector("addDv"),
                project_deletion_vector("removeDv"),
            ],
            Expression::from(failed),
        )
    }

    fn build_error(sample: &Self::ErrorInfo) -> Result<Error> {
        let path = sample
            .path
            .as_deref()
            .ok_or_else(|| invalid_summary("Duplicate file action has no path"))?;
        let message = if sample.num_adds > 1 {
            format!("Transaction contains multiple AddFile actions with the same path '{path}'")
        } else if sample.num_removes > 1 {
            format!("Transaction contains multiple RemoveFile actions with the same path '{path}'")
        } else {
            format!(
                "Transaction contains AddFile and RemoveFile actions for path '{path}' \
                 with the same DV identity (including both without a deletion vector): \
                 add DV {:?}, remove DV {:?}",
                sample.add_dv, sample.remove_dv,
            )
        };
        let action_type = if sample.num_adds > 1 { "add" } else { "remove" };
        Ok(DeltaError::duplicate_file_actions(
            action_type,
            path,
            path,
            Some(Box::new(KernelError::invalid_transaction_state(message))),
        )
        .into())
    }
}

// Map DVs with invalid field values to NULL so FileActionUniquenessCheck does not hit a descriptor
// decode error that would hide the row-level DV check's diagnostic.
fn project_deletion_vector(column: &str) -> Expression {
    let storage_type = Expression::column([column, "storageType"]);
    let offset = Expression::column([column, "offset"]);
    let valid_fields = Predicate::and_from([
        Predicate::or_from([
            storage_type
                .clone()
                .eq(lit(DeletionVectorStorageType::PersistedRelative)),
            storage_type
                .clone()
                .eq(lit(DeletionVectorStorageType::Inline)),
            storage_type
                .clone()
                .eq(lit(DeletionVectorStorageType::PersistedAbsolute)),
            #[cfg(feature = "adaptive-metadata-in-dev")]
            storage_type
                .clone()
                .eq(lit(DeletionVectorStorageType::PersistedUnencodedRelative)),
        ]),
        Expression::column([column, "sizeInBytes"]).ge(lit(0i32)),
        Expression::column([column, "cardinality"]).ge(lit(0i64)),
        Predicate::or(
            offset.clone().is_null(),
            Predicate::and(
                offset.ge(lit(0i32)),
                storage_type.ne(lit(DeletionVectorStorageType::Inline)),
            ),
        ),
    ]);
    Expression::case_when(
        [(valid_fields, Expression::column([column]))],
        null_lit(DeletionVectorDescriptor::to_schema()),
    )
}

/// Rejects every staged remove when selected for an append-only, data-changing transaction.
/// The materialized error contains the remove `path`, which may be null.
pub(in crate::transaction::declarative) struct AppendOnlyCheck;

/// The removed file rejected by an append-only check.
#[derive(ToSchema, TryFromStructData)]
pub(in crate::transaction::declarative) struct AppendOnlyError {
    path: Option<String>,
}

impl StagedDataCheck for AppendOnlyCheck {
    type ErrorInfo = AppendOnlyError;

    const NAME: &'static str = "appendOnly";

    fn slot(results: &CheckResults) -> Option<&Self::ErrorInfo> {
        results.append_only.as_ref()
    }

    fn project_error(&self) -> Expression {
        Expression::struct_with_nullability_from(
            [col!("remove.path")],
            Expression::from(Predicate::is_not_null(col!("remove"))),
        )
    }

    fn build_error(sample: &Self::ErrorInfo) -> Result<Error> {
        Ok(KernelError::invalid_transaction_state(format!(
            "Append-only table cannot remove file {} when data_change is true",
            file_context(sample.path.as_deref())
        ))
        .into())
    }
}

/// Requires every staged add to have a non-null, non-negative `stats.numRecords` value.
/// The materialized error contains the add `path` and the invalid `num_records` value.
pub(in crate::transaction::declarative) struct NumRecordsCheck;

/// The file and record count retained when record-count validation fails.
#[derive(ToSchema, TryFromStructData)]
pub(in crate::transaction::declarative) struct NumRecordsError {
    path: Option<String>,
    num_records: Option<i64>,
}

impl StagedDataCheck for NumRecordsCheck {
    type ErrorInfo = NumRecordsError;

    const NAME: &'static str = "numRecords";

    fn slot(results: &CheckResults) -> Option<&Self::ErrorInfo> {
        results.num_records.as_ref()
    }

    fn project_error(&self) -> Expression {
        let is_failed = Predicate::and(
            Predicate::is_not_null(col!("add")),
            Predicate::or(
                Predicate::is_null(col!("add.stats.numRecords")),
                Predicate::lt(col!("add.stats.numRecords"), lit(0i64)),
            ),
        );
        Expression::struct_with_nullability_from(
            [col!("add.path"), col!("add.stats.numRecords")],
            Expression::from(is_failed),
        )
    }

    fn build_error(sample: &Self::ErrorInfo) -> Result<Error> {
        match sample.num_records {
            None => Ok(KernelError::invalid_transaction_state(format!(
                "AddFile {} is missing required statistics 'numRecords'",
                file_context(sample.path.as_deref())
            ))
            .into()),
            Some(count) if count < 0 => Ok(KernelError::invalid_transaction_state(format!(
                "AddFile {} has negative numRecords {count}; numRecords must be non-negative",
                file_context(sample.path.as_deref())
            ))
            .into()),
            Some(_) => Err(invalid_summary("Record count is non-negative").into()),
        }
    }
}

/// Requires `nullCount` for every physical clustering column on each staged add. When `numRecords`
/// is missing or differs from `nullCount`, it also requires both `minValues` and `maxValues`.
/// The error retains one failing file/column pair: `path`, `num_records`, the physical `column`
/// name, `null_count`, and `has_min` and `has_max` Booleans. It does not retain the bound values.
pub(in crate::transaction::declarative) struct ClusteringStatsCheck {
    columns: Vec<ColumnName>,
}

/// The failing file and physical column, with counts and bound-presence flags.
#[derive(ToSchema, TryFromStructData)]
pub(in crate::transaction::declarative) struct ClusteringStatsError {
    path: Option<String>,
    num_records: Option<i64>,
    column: String,
    null_count: Option<i64>,
    has_min: bool,
    has_max: bool,
}

impl ClusteringStatsCheck {
    /// Creates a check for physical columns and their types, rejecting unsupported stats types.
    pub(in crate::transaction::declarative) fn new(
        columns: impl IntoIterator<Item = (ColumnName, DataType)>,
    ) -> KernelResult<Self> {
        let columns = columns
            .into_iter()
            .map(|(column, data_type)| {
                column_types_for(&data_type)?;
                Ok(column)
            })
            .collect::<KernelResult<Vec<_>>>()?;
        if columns.is_empty() {
            return Err(KernelError::internal_error(
                "Clustering statistics validation requires columns",
            ));
        }
        Ok(Self { columns })
    }

    fn project_column_error(column: &ColumnName) -> Expression {
        let stat = |category| {
            let path = stats_verifier::build_stat_path(column, category);
            Expression::column(ColumnName::new(
                std::iter::once("add").chain(path.iter().map(String::as_str)),
            ))
        };
        // A missing record count requires both bounds, just like unequal non-null counts.
        // Explicit null tests make the failure guard Boolean even when comparison yields NULL.
        let needs_bounds = Predicate::or(
            Predicate::is_null(col!("add.stats.numRecords")),
            Predicate::ne(col!("add.stats.numRecords"), stat(NULL_COUNT)),
        );
        let missing_bounds = Predicate::or(
            Predicate::is_null(stat(MIN_VALUES)),
            Predicate::is_null(stat(MAX_VALUES)),
        );
        let is_failed = Predicate::and(
            Predicate::is_not_null(col!("add")),
            Predicate::or(
                Predicate::is_null(stat(NULL_COUNT)),
                Predicate::and(needs_bounds, missing_bounds),
            ),
        );
        Expression::struct_with_nullability_from(
            [
                col!("add.path"),
                col!("add.stats.numRecords"),
                lit(column.to_string()),
                stat(NULL_COUNT),
                Predicate::is_not_null(stat(MIN_VALUES)).into(),
                Predicate::is_not_null(stat(MAX_VALUES)).into(),
            ],
            Expression::from(is_failed),
        )
    }
}

impl StagedDataCheck for ClusteringStatsCheck {
    type ErrorInfo = ClusteringStatsError;

    const NAME: &'static str = "clusteringStats";

    fn slot(results: &CheckResults) -> Option<&Self::ErrorInfo> {
        results.clustering_stats.as_ref()
    }

    fn project_error(&self) -> Expression {
        // All columns share one fixed error shape, with the failing column carried as data.
        Expression::coalesce(self.columns.iter().map(Self::project_column_error))
    }

    fn build_error(sample: &Self::ErrorInfo) -> Result<Error> {
        let nr = sample.num_records;
        let nc = sample.null_count;
        let column = &sample.column;
        let mut missing = Vec::new();
        if nc.is_none() {
            missing.push("nullCount");
        }
        let needs_bounds = nr.is_none() || nc.is_none() || nr != nc;
        if needs_bounds && !sample.has_min {
            missing.push("minValues");
        }
        if needs_bounds && !sample.has_max {
            missing.push("maxValues");
        }
        if missing.is_empty() {
            return Err(invalid_summary("Clustering sample has all required statistics").into());
        }
        Ok(KernelError::invalid_transaction_state(format!(
            "AddFile {} is missing statistics [{}] for physical column '{}'",
            file_context(sample.path.as_deref()),
            missing.join(", "),
            column,
        ))
        .into())
    }
}

/// Rejects staged adds that set `clusteringProvider` on a table without the `clustering` writer
/// feature. The materialized error contains the add `path`, which may be null.
pub(in crate::transaction::declarative) struct NoClusteringProviderCheck;

/// The rejected add's path.
#[derive(ToSchema, TryFromStructData)]
pub(in crate::transaction::declarative) struct NoClusteringProviderError {
    path: Option<String>,
}

impl StagedDataCheck for NoClusteringProviderCheck {
    type ErrorInfo = NoClusteringProviderError;

    const NAME: &'static str = "noClusteringProvider";

    fn slot(results: &CheckResults) -> Option<&Self::ErrorInfo> {
        results.no_clustering_provider.as_ref()
    }

    /// Fails an add that sets a `clusteringProvider` on a table without the `clustering` writer
    /// feature. On such tables the provider must be NULL, so the failure condition is:
    ///
    /// ```text
    /// add IS NOT NULL AND add.clusteringProvider IS NOT NULL
    /// ```
    ///
    /// `add IS NOT NULL` selects add rows, because remove rows have a NULL `add`. A NULL or absent
    /// provider passes.
    fn project_error(&self) -> Expression {
        let is_failed = Predicate::and(
            Predicate::is_not_null(col!("add")),
            Predicate::is_not_null(col!("add.clusteringProvider")),
        );
        Expression::struct_with_nullability_from([col!("add.path")], Expression::from(is_failed))
    }

    fn build_error(sample: &Self::ErrorInfo) -> Result<Error> {
        Ok(KernelError::invalid_transaction_state(format!(
            "AddFile {} sets clusteringProvider, which requires the 'clustering' writer feature",
            file_context(sample.path.as_deref())
        ))
        .into())
    }
}

/// Requires every staged add to have a non-null `partitionValues` map with the table's physical
/// partition columns as keys. A key with a NULL value still counts as present. The materialized
/// error contains the add `path` and the expected partition column names.
pub(in crate::transaction::declarative) struct PartitionValuesCheck {
    columns: Vec<String>,
}

/// The rejected add's path and the expected physical partition column names.
#[derive(ToSchema, TryFromStructData)]
pub(in crate::transaction::declarative) struct PartitionValuesError {
    path: Option<String>,
    expected_columns: Option<String>,
}

impl PartitionValuesCheck {
    /// Creates a check for the table's physical partition column names, which may be empty.
    pub(in crate::transaction::declarative) fn new(
        columns: impl IntoIterator<Item = String>,
    ) -> KernelResult<Self> {
        let columns: Vec<String> = columns.into_iter().collect();
        require!(
            i32::try_from(columns.len()).is_ok(),
            KernelError::internal_error(
                "Too many partition columns for partition values validation"
            )
        );
        Ok(Self { columns })
    }
}

impl StagedDataCheck for PartitionValuesCheck {
    type ErrorInfo = PartitionValuesError;

    const NAME: &'static str = "partitionValues";

    fn slot(results: &CheckResults) -> Option<&Self::ErrorInfo> {
        results.partition_values.as_ref()
    }

    /// Fails an add when its `partitionValues` map is NULL, has a different number of entries than
    /// the table has partition columns, or is missing one of the partition columns as a key:
    ///
    /// ```text
    /// add IS NOT NULL AND OR(
    ///     add.partitionValues IS NULL,
    ///     MAP_LEN(add.partitionValues) != N,
    ///     NOT MAP_HAS_KEY(add.partitionValues, column_1), ...)
    /// ```
    ///
    /// A map with exactly N entries that contains all N columns has no other keys, so this also
    /// rejects extra and duplicate keys.
    fn project_error(&self) -> Expression {
        let partition_values = || col!("add.partitionValues");
        // `new` checks that the column count fits in an i32.
        let num_columns = self.columns.len() as i32;
        let mut mismatches = vec![
            // `MAP_LEN` and `MAP_HAS_KEY` return NULL for a NULL map.
            Predicate::is_null(partition_values()),
            Predicate::ne(partition_values().map_len(), lit(num_columns)),
        ];
        for column in &self.columns {
            mismatches.push(Predicate::not(Predicate::map_has_key(
                partition_values(),
                lit(column.as_str()),
            )));
        }
        let is_failed = Predicate::and(
            Predicate::is_not_null(col!("add")),
            Predicate::or_from(mismatches),
        );
        Expression::struct_with_nullability_from(
            [col!("add.path"), lit(self.columns.join(", "))],
            Expression::from(is_failed),
        )
    }

    fn build_error(sample: &PartitionValuesError) -> Result<Error> {
        let context = file_context(sample.path.as_deref());
        let expected = sample.expected_columns.as_deref().unwrap_or("");
        Ok(KernelError::invalid_partition_values(format!(
            "AddFile {context} has partitionValues that do not match the table's physical \
             partition columns [{expected}]"
        ))
        .into())
    }
}

fn file_context(path: Option<&str>) -> String {
    path.map(|p| format!("for '{p}'"))
        .unwrap_or_else(|| "with missing path".to_owned())
}
