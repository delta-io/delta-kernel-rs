use delta_kernel_derive::{ToSchema, TryFromStructData};

use super::{StagedDataCheck, invalid_summary};
use crate::actions::{MAX_VALUES, MIN_VALUES, NULL_COUNT, NUM_RECORDS};
use crate::expressions::{ColumnName, Expression, Predicate, col, lit};
use crate::schema::DataType;
use crate::transaction::declarative::{
    ADD_CHANGE, DV_UPDATE_CHANGE, FILE_ID_NAME, REMOVE_CHANGE, staging_call,
};
use crate::transaction::stats_verifier::{self, column_types_for};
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

    const NAME: &'static str = "add_fields";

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

    fn build_error(&self, sample: AddFileFieldsError) -> KernelResult<KernelError> {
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

/// Requires every row of a remove or DV-update relation to name a file with a nonempty `file_id`
/// (`path` for DV updates). A DV update also needs its `deletionVector`. The materialized error
/// contains the row's `file_id`, `change` and `has_value`.
pub(in crate::transaction::declarative) struct StagedFileFieldsCheck;

/// The staged row retained when a file change fails validation.
#[derive(ToSchema, TryFromStructData)]
pub(in crate::transaction::declarative) struct StagedFileFieldsError {
    file_id: Option<String>,
    change: Option<String>,
    has_value: Option<bool>,
}

impl StagedDataCheck for StagedFileFieldsCheck {
    type ErrorInfo = StagedFileFieldsError;

    const NAME: &'static str = "staged_file_fields";

    fn project_error(&self) -> Expression {
        let is_failed = Predicate::and(
            Predicate::is_not_null(col!("staged_file")),
            Predicate::or_from([
                Predicate::is_null(col!("staged_file.file_id")),
                Predicate::eq(col!("staged_file.file_id"), lit("")),
                Predicate::eq(col!("staged_file.has_value"), lit(false)),
            ]),
        );
        Expression::struct_with_nullability_from(
            [
                col!("staged_file.file_id"),
                col!("staged_file.change"),
                col!("staged_file.has_value"),
            ],
            Expression::from(is_failed),
        )
    }

    fn build_error(&self, sample: StagedFileFieldsError) -> KernelResult<KernelError> {
        let change = sample.change.as_deref();
        let call = staging_call(change)?;
        let id_field = if change == Some(DV_UPDATE_CHANGE) {
            "path"
        } else {
            FILE_ID_NAME
        };
        let Some(file_id) = sample.file_id.as_deref() else {
            return Ok(KernelError::invalid_transaction_state(format!(
                "A row of {call} is missing required field '{id_field}'"
            )));
        };
        if file_id.is_empty() {
            return Ok(KernelError::invalid_transaction_state(format!(
                "A row of {call} has an empty '{id_field}'"
            )));
        }
        if sample.has_value == Some(false) {
            return Ok(KernelError::invalid_transaction_state(format!(
                "The row of {call} {} has a null 'deletionVector'",
                file_context(Some(file_id))
            )));
        }
        Err(invalid_summary("Staged file sample satisfies its check"))
    }
}

/// Requires each file to have at most one row in each relation kind: adds, removes and DV updates.
/// Two change kinds for one file fail, so a file has at most one change kind. The materialized
/// error contains the `file_id` and its row count in each relation kind.
pub(in crate::transaction::declarative) struct StagedFileOnceCheck;

/// The row counts of a file that is staged more than once.
#[derive(ToSchema, TryFromStructData)]
pub(in crate::transaction::declarative) struct StagedFileOnceError {
    file_id: Option<String>,
    adds: Option<i64>,
    removes: Option<i64>,
    dv_updates: Option<i64>,
}

impl StagedDataCheck for StagedFileOnceCheck {
    type ErrorInfo = StagedFileOnceError;

    const NAME: &'static str = "staged_file_once";

    fn project_error(&self) -> Expression {
        let counts = [
            col!("staged_file_count.adds"),
            col!("staged_file_count.removes"),
            col!("staged_file_count.dv_updates"),
        ];
        let repeated = counts
            .iter()
            .map(|count| Predicate::gt(count.clone(), lit(1i64)));
        let present = |i: usize| Predicate::gt(counts[i].clone(), lit(0i64));
        // Every pair of kinds fails, so an add with any other staged change also fails.
        let in_two_kinds = (0..counts.len())
            .flat_map(|a| ((a + 1)..counts.len()).map(move |b| (a, b)))
            .map(|(a, b)| Predicate::and(present(a), present(b)));
        let is_failed = Predicate::and(
            Predicate::is_not_null(col!("staged_file_count")),
            Predicate::or_from(repeated.chain(in_two_kinds)),
        );
        Expression::struct_with_nullability_from(
            [
                col!("staged_file_count.file_id"),
                col!("staged_file_count.adds"),
                col!("staged_file_count.removes"),
                col!("staged_file_count.dv_updates"),
            ],
            Expression::from(is_failed),
        )
    }

    fn build_error(&self, sample: StagedFileOnceError) -> KernelResult<KernelError> {
        let context = file_context(sample.file_id.as_deref());
        let counts = [
            (ADD_CHANGE, sample.adds),
            (REMOVE_CHANGE, sample.removes),
            (DV_UPDATE_CHANGE, sample.dv_updates),
        ];
        if let Some((change, _)) = counts.iter().find(|(_, count)| count.unwrap_or(0) > 1) {
            if *change == ADD_CHANGE {
                return Ok(KernelError::invalid_transaction_state(format!(
                    "Transaction contains multiple AddFile actions for path '{}'",
                    sample.file_id.as_deref().unwrap_or_default()
                )));
            }
            return Ok(KernelError::invalid_transaction_state(format!(
                "{} stages the file {context} more than once",
                staging_call(Some(change))?
            )));
        }
        if sample.adds.unwrap_or(0) > 0 {
            return Ok(KernelError::invalid_transaction_state(format!(
                "Transaction contains AddFile and a staged change for path '{}': the file \
                 {context} is also staged by remove_files_ref or update_deletion_vectors_ref",
                sample.file_id.as_deref().unwrap_or_default()
            )));
        }
        Ok(KernelError::invalid_transaction_state(format!(
            "The file {context} is staged by more than one of remove_files_ref and \
             update_deletion_vectors_ref"
        )))
    }
}

/// Requires each new deletion vector of an `update_deletion_vectors_ref` call to have exactly one
/// row for its file in the existing data files of the same call. The materialized error contains
/// the `file_id` and its row count.
pub(in crate::transaction::declarative) struct DvUpdateFileCheck;

/// The new deletion vector whose file has no row, or more than one row, in its call's existing
/// data files.
#[derive(ToSchema, TryFromStructData)]
pub(in crate::transaction::declarative) struct DvUpdateFileError {
    file_id: Option<String>,
    existing_rows: Option<i64>,
}

impl StagedDataCheck for DvUpdateFileCheck {
    type ErrorInfo = DvUpdateFileError;

    const NAME: &'static str = "dv_update_file";

    fn project_error(&self) -> Expression {
        Expression::struct_with_nullability_from(
            [
                col!("dv_update_file.file_id"),
                col!("dv_update_file.existing_rows"),
            ],
            Expression::from(Predicate::is_not_null(col!("dv_update_file"))),
        )
    }

    fn build_error(&self, sample: DvUpdateFileError) -> KernelResult<KernelError> {
        let context = file_context(sample.file_id.as_deref());
        let rows = sample.existing_rows.unwrap_or(0);
        if rows > 1 {
            return Ok(KernelError::invalid_transaction_state(format!(
                "update_deletion_vectors_ref has {rows} existing data file rows {context}, but one \
                 row is required"
            )));
        }
        Ok(KernelError::invalid_transaction_state(format!(
            "update_deletion_vectors_ref has no existing data file row {context}"
        )))
    }
}

/// Requires no clustering provider on an add when the table does not support clustering. The
/// materialized error contains the `path` of a failing add, which may be null.
pub(in crate::transaction::declarative) struct UnclusteredAddCheck;

/// The add rejected because it sets a clustering provider.
#[derive(ToSchema, TryFromStructData)]
pub(in crate::transaction::declarative) struct UnclusteredAddError {
    path: Option<String>,
}

impl StagedDataCheck for UnclusteredAddCheck {
    type ErrorInfo = UnclusteredAddError;

    const NAME: &'static str = "clustering_provider";

    fn project_error(&self) -> Expression {
        let is_failed = Predicate::and(
            Predicate::is_not_null(col!("add_clustering")),
            Predicate::is_not_null(col!("add_clustering.clusteringProvider")),
        );
        Expression::struct_with_nullability_from(
            [col!("add_clustering.path")],
            Expression::from(is_failed),
        )
    }

    fn build_error(&self, sample: UnclusteredAddError) -> KernelResult<KernelError> {
        Ok(KernelError::invalid_transaction_state(format!(
            "AddFile {} sets clusteringProvider, which requires the 'clustering' writer feature",
            file_context(sample.path.as_deref())
        )))
    }
}

/// Rejects every staged remove and DV update when selected for an append-only, data-changing
/// transaction. The materialized error contains the row's `file_id`, which may be null, and its
/// `change`.
pub(in crate::transaction::declarative) struct AppendOnlyCheck;

/// The staged file change rejected by an append-only check.
#[derive(ToSchema, TryFromStructData)]
pub(in crate::transaction::declarative) struct AppendOnlyError {
    file_id: Option<String>,
    change: Option<String>,
}

impl StagedDataCheck for AppendOnlyCheck {
    type ErrorInfo = AppendOnlyError;

    const NAME: &'static str = "append_only_no_removes";

    fn project_error(&self) -> Expression {
        Expression::struct_with_nullability_from(
            [col!("staged_file.file_id"), col!("staged_file.change")],
            Expression::from(Predicate::is_not_null(col!("staged_file"))),
        )
    }

    fn build_error(&self, sample: AppendOnlyError) -> KernelResult<KernelError> {
        let action = if sample.change.as_deref() == Some(REMOVE_CHANGE) {
            "remove file"
        } else {
            "change the deletion vector of file"
        };
        Ok(KernelError::invalid_transaction_state(format!(
            "Append-only table cannot {action} {} when data_change is true",
            file_context(sample.file_id.as_deref())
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

    const NAME: &'static str = "add_num_records_present";

    fn stats_leaves(&self) -> Vec<ColumnName> {
        vec![ColumnName::new([NUM_RECORDS])]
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

    fn build_error(&self, sample: NumRecordsError) -> KernelResult<KernelError> {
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

    const NAME: &'static str = "add_clustering_stats";

    fn stats_leaves(&self) -> Vec<ColumnName> {
        let per_column = self.columns.iter().flat_map(|column| {
            [NULL_COUNT, MIN_VALUES, MAX_VALUES].map(|category| {
                ColumnName::new(std::iter::once(category.to_string()).chain(column.iter().cloned()))
            })
        });
        std::iter::once(ColumnName::new([NUM_RECORDS]))
            .chain(per_column)
            .collect()
    }

    fn project_error(&self) -> Expression {
        // All columns share one fixed error shape, with the failing column carried as data.
        Expression::coalesce(self.columns.iter().map(Self::project_column_error))
    }

    fn build_error(&self, sample: ClusteringStatsError) -> KernelResult<KernelError> {
        let nr = sample.num_records;
        let nc = sample.null_count;
        let column = sample.column;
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

fn file_context(path: Option<&str>) -> String {
    path.map(|p| format!("for '{p}'"))
        .unwrap_or_else(|| "with missing path".to_owned())
}
