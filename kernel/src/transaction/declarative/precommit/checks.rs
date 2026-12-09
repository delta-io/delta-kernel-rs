use delta_kernel_derive::{ToSchema, TryFromStructData};

use super::{CheckPlan, CheckResults, StagedDataCheck, invalid_summary};
use crate::actions::{MAX_VALUES, MIN_VALUES, NULL_COUNT};
use crate::expressions::{ColumnName, Expression, Predicate, col, column_name, lit, null_lit};
use crate::plans::PlanBuilder;
use crate::plans::ir::nodes::Agg;
use crate::schema::{DataType, ToSchema as _, schema_ref};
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

    fn check_plan(&self, _: &PlanBuilder) -> KernelResult<CheckPlan> {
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
        Ok(CheckPlan::PerRow(Expression::struct_with_nullability_from(
            [
                col!("add.path"),
                col!("add.size"),
                col!("add.modificationTime"),
            ],
            Expression::from(is_failed),
        )))
    }

    fn build_error(sample: &Self::ErrorInfo) -> KernelResult<KernelError> {
        let context = file_context(sample.path.as_deref());
        let Some(path) = sample.path.as_deref() else {
            return Ok(KernelError::invalid_transaction_state(format!(
                "AddFile {context} is missing required field 'path'"
            )));
        };
        if path.is_empty() {
            return Ok(KernelError::invalid_transaction_state(format!(
                "AddFile {context} has an empty path"
            )));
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

    fn check_plan(&self, _: &PlanBuilder) -> KernelResult<CheckPlan> {
        let is_failed = Predicate::and(
            Predicate::is_not_null(col!("remove")),
            Predicate::or_from([
                Predicate::is_null(col!("remove.path")),
                Predicate::eq(col!("remove.path"), lit("")),
                Predicate::is_null(col!("remove.size")),
                Predicate::lt(col!("remove.size"), lit(0i64)),
            ]),
        );
        Ok(CheckPlan::PerRow(Expression::struct_with_nullability_from(
            [col!("remove.path"), col!("remove.size")],
            Expression::from(is_failed),
        )))
    }

    fn build_error(sample: &Self::ErrorInfo) -> KernelResult<KernelError> {
        let context = file_context(sample.path.as_deref());
        let Some(path) = sample.path.as_deref() else {
            return Ok(KernelError::invalid_transaction_state(format!(
                "RemoveFile {context} is missing required field 'path'"
            )));
        };
        if path.is_empty() {
            return Ok(KernelError::invalid_transaction_state(format!(
                "RemoveFile {context} has an empty path"
            )));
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

    fn check_plan(&self, _: &PlanBuilder) -> KernelResult<CheckPlan> {
        Ok(CheckPlan::PerRow(Expression::struct_with_nullability_from(
            [col!("remove.path")],
            Expression::from(Predicate::is_not_null(col!("remove"))),
        )))
    }

    fn build_error(sample: &Self::ErrorInfo) -> KernelResult<KernelError> {
        Ok(KernelError::invalid_transaction_state(format!(
            "Append-only table cannot remove file {} when data_change is true",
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

    fn check_plan(&self, _: &PlanBuilder) -> KernelResult<CheckPlan> {
        let is_failed = Predicate::and(
            Predicate::is_not_null(col!("add")),
            Predicate::or(
                Predicate::is_null(col!("add.stats.numRecords")),
                Predicate::lt(col!("add.stats.numRecords"), lit(0i64)),
            ),
        );
        Ok(CheckPlan::PerRow(Expression::struct_with_nullability_from(
            [col!("add.path"), col!("add.stats.numRecords")],
            Expression::from(is_failed),
        )))
    }

    fn build_error(sample: &Self::ErrorInfo) -> KernelResult<KernelError> {
        match sample.num_records {
            None => Ok(KernelError::invalid_transaction_state(format!(
                "AddFile {} is missing required statistics 'numRecords'",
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

    fn check_plan(&self, _: &PlanBuilder) -> KernelResult<CheckPlan> {
        // All columns share one fixed error shape, with the failing column carried as data.
        Ok(CheckPlan::PerRow(Expression::coalesce(
            self.columns.iter().map(Self::project_column_error),
        )))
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
    fn check_plan(&self, _: &PlanBuilder) -> KernelResult<CheckPlan> {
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
        Ok(CheckPlan::PerRow(Expression::struct_with_nullability_from(
            [col!("add.path"), lit(self.columns.join(", "))],
            Expression::from(is_failed),
        )))
    }

    fn build_error(sample: &PartitionValuesError) -> KernelResult<KernelError> {
        let context = file_context(sample.path.as_deref());
        let expected = sample.expected_columns.as_deref().unwrap_or("");
        Ok(KernelError::invalid_partition_values(format!(
            "AddFile {context} has partitionValues that do not match the table's physical \
             partition columns [{expected}]"
        )))
    }
}

/// Rejects staging two adds or two removes with one path for one commit. This matches the
/// duplicate action check of the Delta Spark connector.
pub(in crate::transaction::declarative) struct DuplicateFileActionCheck;

/// The duplicated path and whether an add or a remove repeats it.
#[derive(ToSchema, TryFromStructData)]
pub(in crate::transaction::declarative) struct DuplicateFileActionError {
    path: Option<String>,
    is_add: bool,
}

impl StagedDataCheck for DuplicateFileActionCheck {
    type ErrorInfo = DuplicateFileActionError;

    const NAME: &'static str = "duplicateFileActions";

    fn check_plan(&self, input: &PlanBuilder) -> KernelResult<CheckPlan> {
        Ok(CheckPlan::Grouped(self.duplicate_actions(input)?))
    }

    fn build_error(sample: &Self::ErrorInfo) -> KernelResult<KernelError> {
        let context = file_context(sample.path.as_deref());
        let message = if sample.is_add {
            format!("Duplicate AddFile {context}")
        } else {
            format!("Duplicate RemoveFile {context}")
        };
        Ok(KernelError::invalid_transaction_state(message))
    }

    fn slot(results: &CheckResults) -> Option<&Self::ErrorInfo> {
        results.duplicate_file_actions.as_ref()
    }
}

impl DuplicateFileActionCheck {
    /// Streams one result per path staged by two adds or by two removes.
    fn duplicate_actions(&self, input: &PlanBuilder) -> KernelResult<PlanBuilder> {
        // Every staged row holds either an add or a remove, so the non-null side marks an add.
        let is_add = Expression::from(Predicate::is_not_null(col!("add")));
        input
            .clone()
            .project(
                Expression::struct_from([action_path(), is_add]),
                schema_ref! {
                    nullable "path": STRING,
                    not_null "isAdd": BOOLEAN,
                },
            )?
            .aggregate_by([column_name!("path"), column_name!("isAdd")], |aggs| {
                aggs.aggregate_as(Agg::count_star(), "numActions")
            })?
            .filter(Predicate::gt(col!("numActions"), lit(1i64)))?
            .project(
                Expression::struct_from([col!("path"), col!("isAdd")]),
                DuplicateFileActionError::to_schema(),
            )
    }
}

/// Rejects staging an add and a remove with one path and one deletion vector identity for one
/// commit. This matches the duplicate action check of the Delta Spark connector, which compares
/// deletion vectors by their raw descriptor fields and treats adds as having no deletion vector.
pub(in crate::transaction::declarative) struct AddRemoveDeletionVectorCheck;

/// The path of an add and a remove that share one deletion vector identity.
#[derive(ToSchema, TryFromStructData)]
pub(in crate::transaction::declarative) struct AddRemoveDeletionVectorError {
    path: Option<String>,
}

impl StagedDataCheck for AddRemoveDeletionVectorCheck {
    type ErrorInfo = AddRemoveDeletionVectorError;

    const NAME: &'static str = "addRemoveDeletionVectors";

    fn check_plan(&self, input: &PlanBuilder) -> KernelResult<CheckPlan> {
        // Adds carry no deletion vector, so their identity is the no-DV identity and matches only
        // removes without one. A NULL storageType means the same, so the other identity fields
        // read as NULL too. Counting each side's path gives the adds and removes per identity
        // group.
        // TODO: Group on the add side deletion vector fields too when adds can carry them.
        let storage_type = col!("remove.deletionVector.storageType");
        let has_no_dv = Predicate::is_null(storage_type.clone());
        let identity = input
            .clone()
            .project(
                Expression::struct_from([
                    action_path(),
                    col!("add.path"),
                    col!("remove.path"),
                    storage_type,
                    Expression::case_when(
                        [(has_no_dv.clone(), null_lit(DataType::STRING))],
                        col!("remove.deletionVector.pathOrInlineDv"),
                    ),
                    Expression::case_when(
                        [(has_no_dv, null_lit(DataType::INTEGER))],
                        col!("remove.deletionVector.offset"),
                    ),
                ]),
                schema_ref! {
                    nullable "path": STRING,
                    nullable "addPath": STRING,
                    nullable "removePath": STRING,
                    nullable "storageType": STRING,
                    nullable "pathOrInlineDv": STRING,
                    nullable "offset": INTEGER,
                },
            )?
            .aggregate_by(
                [
                    column_name!("path"),
                    column_name!("storageType"),
                    column_name!("pathOrInlineDv"),
                    column_name!("offset"),
                ],
                |aggs| {
                    aggs.aggregate_as(Agg::count(column_name!("addPath")), "numAdds")
                        .aggregate_as(Agg::count(column_name!("removePath")), "numRemoves")
                },
            )?
            .filter(Predicate::and(
                Predicate::gt(col!("numAdds"), lit(0i64)),
                Predicate::gt(col!("numRemoves"), lit(0i64)),
            ))?
            .project(
                Expression::struct_from([col!("path")]),
                AddRemoveDeletionVectorError::to_schema(),
            )?;
        Ok(CheckPlan::Grouped(identity))
    }

    fn build_error(sample: &Self::ErrorInfo) -> KernelResult<KernelError> {
        Ok(KernelError::invalid_transaction_state(format!(
            "AddFile and RemoveFile {} have the same path and deletion vector identity",
            file_context(sample.path.as_deref())
        )))
    }

    fn slot(results: &CheckResults) -> Option<&Self::ErrorInfo> {
        results.add_remove_deletion_vectors.as_ref()
    }
}

/// The path of a staged row: the add's path, or the remove's path when the row stages a remove.
fn action_path() -> Expression {
    Expression::coalesce([col!("add.path"), col!("remove.path")])
}

fn file_context(path: Option<&str>) -> String {
    path.map(|p| format!("for '{p}'"))
        .unwrap_or_else(|| "with missing path".to_owned())
}
