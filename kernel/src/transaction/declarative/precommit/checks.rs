use std::collections::HashMap;

use delta_kernel_derive::{ToSchema, TryFromStructData};

use super::{CheckResults, StagedDataCheck, invalid_summary};
use crate::actions::{MAX_VALUES, MIN_VALUES, NULL_COUNT};
use crate::expressions::{ColumnName, Expression, Predicate, col, column_name, lit};
use crate::plans::ir::nodes::Agg;
use crate::schema::DataType;
use crate::transaction::stats_verifier::{self, column_types_for};
use crate::utils::require;
use crate::{KernelError, KernelResult};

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

    fn build_error(sample: &Self::ErrorInfo) -> KernelResult<KernelError> {
        let context = file_context(sample.path.as_deref());
        let Some(path) = sample.path.as_deref() else {
            return Ok(KernelError::invalid_transaction_state(format!(
                "AddFile {context} is missing required field 'path'"
            )));
        };
        if path.is_empty() {
            return Ok(KernelError::invalid_transaction_state(
                "AddFile path must not be empty",
            ));
        }
        let Some(size) = sample.size else {
            return Ok(KernelError::invalid_transaction_state(format!(
                "AddFile {context} is missing required field 'size'"
            )));
        };
        if size < 0 {
            return Ok(KernelError::invalid_transaction_state(format!(
                "AddFile {context} has negative size {size}; size must be non-negative"
            )));
        }
        if sample.modification_time.is_none() {
            return Ok(KernelError::invalid_transaction_state(format!(
                "AddFile {context} is missing required field 'modificationTime'"
            )));
        }
        Err(invalid_summary("Field sample satisfies its check"))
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

    fn build_error(sample: &Self::ErrorInfo) -> KernelResult<KernelError> {
        let context = file_context(sample.path.as_deref());
        let Some(path) = sample.path.as_deref() else {
            return Ok(KernelError::invalid_transaction_state(format!(
                "RemoveFile {context} is missing required field 'path'"
            )));
        };
        if path.is_empty() {
            return Ok(KernelError::invalid_transaction_state(
                "RemoveFile path must not be empty",
            ));
        }
        let Some(size) = sample.size else {
            return Ok(KernelError::invalid_transaction_state(format!(
                "RemoveFile {context} is missing required field 'size'"
            )));
        };
        if size < 0 {
            return Ok(KernelError::invalid_transaction_state(format!(
                "RemoveFile {context} has negative size {size}; size must be non-negative"
            )));
        }
        Err(invalid_summary("Field sample satisfies its check"))
    }
}

/// Rejects duplicate adds, duplicate removes, and an add/remove pair with the same file identity.
pub(in crate::transaction::declarative) struct FileActionUniquenessCheck;

#[derive(ToSchema, TryFromStructData)]
pub(in crate::transaction::declarative) struct FileActionUniquenessError {
    path: String,
    adds: i64,
    removes: i64,
    remove_dv_has_path: Option<bool>,
}

impl StagedDataCheck for FileActionUniquenessCheck {
    type ErrorInfo = FileActionUniquenessError;

    const NAME: &'static str = "fileActionUniqueness";

    fn slot(results: &CheckResults) -> Option<&Self::ErrorInfo> {
        results.file_action_uniqueness.as_ref()
    }

    fn path_aggregates(&self) -> Vec<(&'static str, Agg)> {
        vec![
            ("updates", Agg::count(column_name!("newDvStorageType"))),
            ("adds", Agg::count(column_name!("add.path"))),
            ("removes", Agg::count(column_name!("remove.path"))),
            (
                "removeDvHasPath",
                Agg::first_non_null(column_name!("removeDvHasPath")),
            ),
        ]
    }

    fn project_error(&self) -> Expression {
        // Plain staged adds have no deletion vector. They can replace a remove with a DV.
        let same_identity = Predicate::and_from([
            col!("adds").gt(lit(0i64)),
            col!("removes").gt(lit(0i64)),
            col!("removeDvHasPath").is_null(),
            col!("updates").eq(lit(0i64)),
        ]);
        let failed = Predicate::or_from([
            col!("adds").gt(lit(1i64)),
            col!("removes").gt(lit(1i64)),
            same_identity,
            col!("removeDvHasPath").eq(lit(false)),
        ]);
        Expression::struct_with_nullability_from(
            [
                col!("path"),
                col!("adds"),
                col!("removes"),
                col!("removeDvHasPath"),
            ],
            Expression::from(failed),
        )
    }

    fn build_error(sample: &Self::ErrorInfo) -> KernelResult<KernelError> {
        if sample.remove_dv_has_path == Some(false) {
            return Ok(KernelError::missing_data(
                "DeletionVector is missing required field 'pathOrInlineDv'",
            ));
        }
        let path = &sample.path;
        let message = if sample.adds > 1 {
            format!("Transaction contains multiple AddFile actions for path '{path}'")
        } else if sample.removes > 1 {
            format!("Transaction contains multiple RemoveFile actions for path '{path}'")
        } else {
            format!(
                "Transaction contains AddFile and RemoveFile actions for path '{path}' without a deletion vector"
            )
        };
        Ok(KernelError::invalid_transaction_state(message))
    }
}

/// Requires the existing row IDs and default commit version on removes and DV replacements.
pub(in crate::transaction::declarative) struct RowTrackingFieldsCheck;

#[derive(ToSchema, TryFromStructData)]
pub(in crate::transaction::declarative) struct RowTrackingFieldsError {
    path: Option<String>,
    base_row_id: Option<i64>,
    default_row_commit_version: Option<i64>,
}

impl StagedDataCheck for RowTrackingFieldsCheck {
    type ErrorInfo = RowTrackingFieldsError;
    const NAME: &'static str = "rowTrackingFields";

    fn slot(results: &CheckResults) -> Option<&Self::ErrorInfo> {
        results.row_tracking_fields.as_ref()
    }

    fn project_error(&self) -> Expression {
        let invalid =
            |value: Expression| Predicate::or(value.clone().is_null(), value.lt(lit(0i64)));
        let failed = Predicate::and(
            col!("remove").is_not_null(),
            Predicate::or(
                invalid(col!("baseRowId")),
                invalid(col!("defaultRowCommitVersion")),
            ),
        );
        Expression::struct_with_nullability_from(
            [
                col!("remove.path"),
                col!("baseRowId"),
                col!("defaultRowCommitVersion"),
            ],
            Expression::from(failed),
        )
    }

    fn build_error(sample: &Self::ErrorInfo) -> KernelResult<KernelError> {
        let path = sample.path.as_deref().unwrap_or("<null>");
        for (name, value) in [
            ("baseRowId", sample.base_row_id),
            ("defaultRowCommitVersion", sample.default_row_commit_version),
        ] {
            match value {
                None => {
                    return Ok(KernelError::missing_data(format!(
                        "File '{path}' is missing required row-tracking field '{name}' when row tracking is enabled"
                    )));
                }
                Some(v) if v < 0 => {
                    return Ok(KernelError::invalid_transaction_state(format!(
                        "File '{path}' has negative row-tracking field '{name}': {v}; {name} must be non-negative"
                    )));
                }
                _ => (),
            }
        }
        Err(invalid_summary("Row-tracking fields passed their check"))
    }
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

    fn build_error(sample: &Self::ErrorInfo) -> KernelResult<KernelError> {
        Ok(KernelError::invalid_transaction_state(format!(
            "Append-only tables cannot remove files or update deletion vectors when data_change is true: file {}",
            file_context(sample.path.as_deref())
        )))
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
            Predicate::and(
                col!("add").is_not_null(),
                col!("newDvStorageType").is_null(),
            ),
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

    fn build_error(sample: &Self::ErrorInfo) -> KernelResult<KernelError> {
        match sample.num_records {
            None => Ok(KernelError::invalid_transaction_state(format!(
                "'stats.numRecords' is required for this table but is missing {}",
                file_context(sample.path.as_deref())
            ))),
            Some(count) if count < 0 => Ok(KernelError::invalid_transaction_state(format!(
                "AddFile {} has negative numRecords {count}; numRecords must be non-negative",
                file_context(sample.path.as_deref())
            ))),
            Some(_) => Err(invalid_summary("Record count is non-negative")),
        }
    }
}

/// Rejects a non-null clustering provider when the clustering writer feature is absent.
pub(in crate::transaction::declarative) struct ClusteringProviderCheck;

#[derive(ToSchema, TryFromStructData)]
pub(in crate::transaction::declarative) struct ClusteringProviderError {
    provider: String,
}

impl StagedDataCheck for ClusteringProviderCheck {
    type ErrorInfo = ClusteringProviderError;

    const NAME: &'static str = "clusteringProviderError";

    fn slot(results: &CheckResults) -> Option<&Self::ErrorInfo> {
        results.clustering_provider_error.as_ref()
    }

    fn project_error(&self) -> Expression {
        Expression::struct_with_nullability_from(
            [col!("clusteringProvider")],
            Expression::from(col!("clusteringProvider").is_not_null()),
        )
    }

    fn build_error(sample: &Self::ErrorInfo) -> KernelResult<KernelError> {
        Ok(KernelError::invalid_transaction_state(format!(
            "clusteringProvider requires the 'clustering' writer feature; got '{}'",
            sample.provider
        )))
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
            Predicate::and(
                col!("add").is_not_null(),
                col!("newDvStorageType").is_null(),
            ),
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

    fn build_error(sample: &Self::ErrorInfo) -> KernelResult<KernelError> {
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
            return Err(invalid_summary(
                "Clustering sample has all required statistics",
            ));
        }
        Ok(KernelError::invalid_transaction_state(format!(
            "AddFile {} is missing statistics [{}] for physical column '{}'",
            file_context(sample.path.as_deref()),
            missing.join(", "),
            column,
        )))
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
    partition_values: Option<HashMap<String, Option<String>>>,
    num_entries: Option<i32>,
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
            [
                col!("add.path"),
                partition_values(),
                partition_values().map_len(),
                lit(self.columns.join(", ")),
            ],
            Expression::from(is_failed),
        )
    }

    fn build_error(sample: &PartitionValuesError) -> KernelResult<KernelError> {
        let context = file_context(sample.path.as_deref());
        let expected = sample.expected_columns.as_deref().unwrap_or("");
        let Some(values) = &sample.partition_values else {
            return Ok(KernelError::invalid_partition_values(format!(
                "AddFile {context} is missing required field 'partitionValues'"
            )));
        };
        // Decoding the map into a HashMap collapses duplicate keys. The plan counts all entries.
        let count = sample
            .num_entries
            .and_then(|n| usize::try_from(n).ok())
            .ok_or_else(|| invalid_summary("Missing partition map length"))?;
        let reason = if count != values.len() {
            "has duplicate partition column names in partitionValues"
        } else {
            "has partitionValues keys that do not match the table"
        };
        Ok(KernelError::invalid_partition_values(format!(
            "AddFile {context} {reason}; expected physical partition columns [{expected}]"
        )))
    }
}

fn file_context(path: Option<&str>) -> String {
    path.map(|p| format!("for '{p}'"))
        .unwrap_or_else(|| "with missing path".to_owned())
}
