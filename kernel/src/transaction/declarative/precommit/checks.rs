use delta_kernel_derive::{ToSchema, TryFromStructData};

use super::{CheckResults, DynStagedDataCheck, StagedDataCheck, invalid_summary};
use crate::actions::deletion_vector::{DeletionVectorDescriptor, DeletionVectorStorageType};
use crate::actions::{MAX_VALUES, MIN_VALUES, NULL_COUNT};
use crate::expressions::{ColumnName, Expression, Predicate, col, column_name, lit, null_lit};
use crate::plans::ir::nodes::{Agg, Aggregate, AggregateBuilder};
use crate::scan::data_skipping::has_min_max_stats;
use crate::schema::{DataType, SchemaRef};
use crate::transaction::stats_verifier::{self, column_types_for};
use crate::transaction::{APPEND_ONLY_ERROR_PREFIX, validate_row_tracking_metadata};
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

/// Requires every staged removal to have a nonempty path and a non-negative size.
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

    /// Fails a removal with a missing or invalid path or size.
    ///
    /// ```text
    /// remove IS NOT NULL AND (
    ///     remove.path IS NULL OR remove.path = '' OR
    ///     remove.size IS NULL OR remove.size < 0
    /// )
    /// ```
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

/// Requires non-null, non-negative `baseRowId` and `defaultRowCommitVersion` on ordinary Adds.
/// Versions cannot exceed the committing version and must equal it for blind appends. Fresh
/// bases must exceed the snapshot's high-water mark. Nonempty ranges must fit in LONG and
/// recommitted ranges must end at or below the mark. DV replacements have a separate check
/// (see [`DvRowTrackingCheck`]).
pub(in crate::transaction::declarative) struct AddRowTrackingCheck {
    pub(in crate::transaction::declarative) commit_version: i64,
    pub(in crate::transaction::declarative) blind_append: bool,
    pub(in crate::transaction::declarative) watermark: i64,
}

#[derive(ToSchema, TryFromStructData)]
pub(in crate::transaction::declarative) struct AddRowTrackingError {
    path: Option<String>,
    message: String,
    base_row_id: Option<i64>,
    default_row_commit_version: Option<i64>,
    num_records: Option<i64>,
    commit_version: i64,
    watermark: i64,
}

impl StagedDataCheck for AddRowTrackingCheck {
    type ErrorInfo = AddRowTrackingError;
    const NAME: &'static str = "addRowTracking";

    fn slot(results: &CheckResults) -> Option<&Self::ErrorInfo> {
        results.add_row_tracking.as_ref()
    }

    fn project_error(&self) -> Expression {
        #[expect(
            non_snake_case,
            reason = "Match the Delta field names in the predicates"
        )]
        let (baseRowId, defaultRowCommitVersion, numRecords) = (
            col!("add.baseRowId"),
            col!("add.defaultRowCommitVersion"),
            col!("add.stats.numRecords"),
        );
        let fresh = defaultRowCommitVersion.clone().eq(lit(self.commit_version));
        // Compare the base against the remaining space to avoid overflowing the range end.
        // NumRecordsCheck rejects invalid counts, but both checks run on the same input.
        let offset = Expression::case_when(
            [(numRecords.clone().gt(lit(0i64)), numRecords.clone())],
            lit(1i64),
        ) - lit(1i64);
        let message = Expression::case_when(
            [
                (
                    Predicate::or(baseRowId.clone().is_null(), baseRowId.clone().lt(lit(0i64))),
                    lit("requires a non-null, non-negative baseRowId"),
                ),
                (
                    Predicate::or(
                        defaultRowCommitVersion.clone().is_null(),
                        defaultRowCommitVersion.clone().lt(lit(0i64)),
                    ),
                    lit("requires a non-null, non-negative defaultRowCommitVersion"),
                ),
                (
                    defaultRowCommitVersion.gt(lit(self.commit_version)),
                    lit("has a defaultRowCommitVersion above the commit version"),
                ),
                (
                    Predicate::and(
                        Predicate::literal(self.blind_append),
                        Predicate::not(fresh.clone()),
                    ),
                    lit("requires the committing defaultRowCommitVersion for a blind append"),
                ),
                (
                    Predicate::and(fresh.clone(), baseRowId.clone().le(lit(self.watermark))),
                    lit("requires a fresh baseRowId above the row ID high-water mark"),
                ),
                (
                    baseRowId.clone().gt(lit(i64::MAX) - offset.clone()),
                    lit("has a row ID range that would overflow LONG"),
                ),
                (
                    Predicate::and_from([
                        Predicate::not(fresh),
                        numRecords.gt(lit(0i64)),
                        baseRowId.gt(lit(self.watermark) - offset),
                    ]),
                    lit("defaultRowCommitVersion implies a recommit above the high-water mark"),
                ),
            ],
            null_lit(DataType::STRING),
        );
        let failed = Predicate::and_from([
            col!("add").is_not_null(),
            col!("replacedDv").is_null(),
            message.clone().is_not_null(),
        ]);
        Expression::struct_with_nullability_from(
            [
                col!("path"),
                message,
                col!("add.baseRowId"),
                col!("add.defaultRowCommitVersion"),
                col!("add.stats.numRecords"),
                lit(self.commit_version),
                lit(self.watermark),
            ],
            Expression::from(failed),
        )
    }

    fn build_error(sample: &Self::ErrorInfo) -> KernelResult<KernelError> {
        let value = |v: Option<i64>| v.map_or_else(|| "NULL".to_owned(), |n| n.to_string());
        Ok(KernelError::invalid_transaction_state(format!(
            "AddFile {} {} (baseRowId={}, defaultRowCommitVersion={}, numRecords={}, \
             commitVersion={}, rowIdHighWaterMark={})",
            file_context(sample.path.as_deref()),
            sample.message,
            value(sample.base_row_id),
            value(sample.default_row_commit_version),
            value(sample.num_records),
            sample.commit_version,
            sample.watermark,
        )))
    }
}

/// Requires non-null, non-negative `baseRowId` and `defaultRowCommitVersion` on ordinary
/// removals when row tracking is enabled.
pub(in crate::transaction::declarative) struct RemoveRowTrackingCheck;

#[derive(ToSchema, TryFromStructData)]
pub(in crate::transaction::declarative) struct RemoveRowTrackingError {
    path: Option<String>,
    base_row_id: Option<i64>,
    default_row_commit_version: Option<i64>,
}

impl StagedDataCheck for RemoveRowTrackingCheck {
    type ErrorInfo = RemoveRowTrackingError;

    const NAME: &'static str = "removeRowTracking";

    fn slot(results: &CheckResults) -> Option<&Self::ErrorInfo> {
        results.remove_row_tracking.as_ref()
    }

    /// DV replacements validate the same scan metadata on the paired Add.
    ///
    /// ```text
    /// remove IS NOT NULL AND replacedDv IS NULL AND (
    ///     remove.baseRowId IS NULL OR remove.baseRowId < 0 OR
    ///     remove.defaultRowCommitVersion IS NULL OR remove.defaultRowCommitVersion < 0
    /// )
    /// ```
    fn project_error(&self) -> Expression {
        let base = col!("remove.baseRowId");
        let version = col!("remove.defaultRowCommitVersion");
        let is_failed = Predicate::and_from([
            col!("remove").is_not_null(),
            col!("replacedDv").is_null(),
            invalid_row_tracking(base.clone(), version.clone()),
        ]);
        Expression::struct_with_nullability_from(
            [col!("remove.path"), base, version],
            Expression::from(is_failed),
        )
    }

    fn build_error(sample: &Self::ErrorInfo) -> KernelResult<KernelError> {
        let path = sample
            .path
            .as_deref()
            .ok_or_else(|| invalid_summary("Removal has no path"))?;
        validate_row_tracking_metadata(path, sample.base_row_id, sample.default_row_commit_version)
            .err()
            .map(|error| match error.without_backtrace() {
                KernelError::MissingData(message) => {
                    KernelError::invalid_transaction_state(message)
                }
                _ => error,
            })
            .ok_or_else(|| invalid_summary("Row-tracking sample satisfies its check"))
    }
}

/// Validates required DV fields, storage types, non-negative values, and inline DV offsets.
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

    /// Fails an invalid deletion vector (`dv`) or a replacement Add with no deletion vector.
    /// A replacement Add has both `add` and `replacedDv` set.
    ///
    /// ```text
    /// (dv IS NOT NULL OR isReplacementAdd) AND (
    ///     dv.storageType IS NULL OR dv.pathOrInlineDv IS NULL OR
    ///     dv.sizeInBytes IS NULL OR dv.cardinality IS NULL OR
    ///     dv.storageType NOT IN ('u', 'i', 'p') OR
    ///     dv.sizeInBytes < 0 OR dv.cardinality < 0 OR dv.offset < 0 OR
    ///     (isReplacementAdd AND dv.cardinality < COALESCE(replacedDv.cardinality, 0)) OR
    ///     (dv.storageType = 'i' AND dv.offset IS NOT NULL)
    /// )
    /// ```
    ///
    /// The allowed storage types also include `'r'` when `adaptive-metadata-in-dev` is enabled.
    fn project_error(&self) -> Expression {
        // Persisted path validation needs z85 decoding and URL parsing support in expressions.
        let message = Expression::case_when(
            [
                (
                    col!("deletionVector.storageType").is_null(),
                    lit("missing required field 'storageType'"),
                ),
                (
                    col!("deletionVector.pathOrInlineDv").is_null(),
                    lit("missing required field 'pathOrInlineDv'"),
                ),
                (
                    col!("deletionVector.sizeInBytes").is_null(),
                    lit("missing required field 'sizeInBytes'"),
                ),
                (
                    col!("deletionVector.cardinality").is_null(),
                    lit("missing required field 'cardinality'"),
                ),
                (
                    Predicate::not(Predicate::or_from([
                        col!("deletionVector.storageType")
                            .eq(lit(DeletionVectorStorageType::PersistedRelative)),
                        col!("deletionVector.storageType")
                            .eq(lit(DeletionVectorStorageType::Inline)),
                        col!("deletionVector.storageType")
                            .eq(lit(DeletionVectorStorageType::PersistedAbsolute)),
                        #[cfg(feature = "adaptive-metadata-in-dev")]
                        col!("deletionVector.storageType")
                            .eq(lit(DeletionVectorStorageType::PersistedUnencodedRelative)),
                    ])),
                    lit("unsupported storageType"),
                ),
                (
                    col!("deletionVector.sizeInBytes").lt(lit(0i32)),
                    lit("size_in_bytes must be non-negative"),
                ),
                (
                    col!("deletionVector.cardinality").lt(lit(0i64)),
                    lit("cardinality must be non-negative"),
                ),
                (
                    Predicate::and(
                        is_dv_update_add(),
                        col!("deletionVector.cardinality").lt(Expression::coalesce([
                            col!("replacedDv.cardinality"),
                            lit(0i64),
                        ])),
                    ),
                    lit("replacement deletion vector cardinality must not decrease"),
                ),
                (
                    col!("deletionVector.offset").lt(lit(0i32)),
                    lit("offset must be non-negative"),
                ),
                (
                    Predicate::and(
                        col!("deletionVector.storageType")
                            .eq(lit(DeletionVectorStorageType::Inline)),
                        col!("deletionVector.offset").is_not_null(),
                    ),
                    lit("inline deletion vectors must not carry an offset"),
                ),
            ],
            null_lit(DataType::STRING),
        );
        let failed = Predicate::and(
            Predicate::or(col!("deletionVector").is_not_null(), is_dv_update_add()),
            message.clone().is_not_null(),
        );
        Expression::struct_with_nullability_from([col!("path"), message], Expression::from(failed))
    }

    fn build_error(sample: &Self::ErrorInfo) -> KernelResult<KernelError> {
        Ok(KernelError::deletion_vector(format!(
            "DeletionVector {}: {}",
            file_context(sample.path.as_deref()),
            sample.message,
        )))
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

    /// Fails a path with duplicate actions or an Add and Remove for the same file identity.
    ///
    /// ```text
    /// numAdds > 1 OR numRemoves > 1 OR (
    ///     numAdds > 0 AND numRemoves > 0 AND (
    ///         (addDv.storageType IS NULL AND removeDv.storageType IS NULL) OR
    ///         (addDv.storageType = removeDv.storageType AND
    ///          addDv.pathOrInlineDv = removeDv.pathOrInlineDv AND
    ///          addDv.offset IS NOT DISTINCT FROM removeDv.offset)
    ///     )
    /// )
    /// ```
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
                col!("addDv"),
                col!("removeDv"),
            ],
            Expression::from(failed),
        )
    }

    fn build_error(sample: &Self::ErrorInfo) -> KernelResult<KernelError> {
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
        Ok(KernelError::invalid_transaction_state(message))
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
            "{APPEND_ONLY_ERROR_PREFIX}: RemoveFile {}",
            file_context(sample.path.as_deref())
        )))
    }
}

/// Requires a non-negative record count on replacement Adds or on all Adds when required.
/// The materialized error contains the add `path` and the invalid `num_records` value.
pub(in crate::transaction::declarative) struct NumRecordsCheck {
    pub(in crate::transaction::declarative) include_adds: bool,
    pub(in crate::transaction::declarative) include_dvs: bool,
}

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
        let required = Expression::case_when(
            [(col!("replacedDv").is_not_null(), lit(self.include_dvs))],
            lit(self.include_adds),
        );
        let is_failed = Predicate::and_from([
            col!("add").is_not_null(),
            Predicate::from_expr(required),
            Predicate::or(
                Predicate::is_null(col!("add.stats.numRecords")),
                Predicate::lt(col!("add.stats.numRecords"), lit(0i64)),
            ),
        ]);
        Expression::struct_with_nullability_from(
            [col!("add.path"), col!("add.stats.numRecords")],
            Expression::from(is_failed),
        )
    }

    fn build_error(sample: &Self::ErrorInfo) -> KernelResult<KernelError> {
        match sample.num_records {
            None => Ok(KernelError::stats_validation(format!(
                "'stats.numRecords' is required but missing on AddFile {}",
                file_context(sample.path.as_deref())
            ))),
            Some(count) if count < 0 => Ok(KernelError::stats_validation(format!(
                "numRecords must be non-negative, found {count}: AddFile {}",
                file_context(sample.path.as_deref())
            ))),
            Some(_) => Err(invalid_summary("Record count is non-negative")),
        }
    }
}

/// Requires `nullCount` for every physical clustering column on each newly written Add. When
/// `numRecords` is missing or differs from `nullCount`, it also requires both `minValues` and
/// `maxValues`. For types without min/max statistics, bounds are treated as null, so the column
/// passes only when `nullCount` equals `numRecords`.
///
/// The error retains one failing file/column pair: `path`, `num_records`, the physical `column`
/// name, `null_count`, and `has_min` and `has_max` Booleans. It does not retain the bound values.
pub(in crate::transaction::declarative) struct ClusteringStatsCheck {
    columns: Vec<(ColumnName, DataType)>,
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
                Ok((column, data_type))
            })
            .collect::<KernelResult<Vec<_>>>()?;
        if columns.is_empty() {
            return Err(KernelError::internal_error(
                "Clustering statistics validation requires columns",
            ));
        }
        Ok(Self { columns })
    }

    fn project_column_error((column, data_type): &(ColumnName, DataType)) -> Expression {
        let stat = |category| {
            // An omitted bound is NULL for validation, not a column the executor can resolve.
            if category != NULL_COUNT && !has_min_max_stats(data_type) {
                return null_lit(data_type.clone());
            }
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
        // TODO(#4631): Validate carried-over clustering stats using the original DV and bounds.
        let is_failed = Predicate::and_from([
            col!("add").is_not_null(),
            col!("replacedDv").is_null(),
            Predicate::or(
                Predicate::is_null(stat(NULL_COUNT)),
                Predicate::and(needs_bounds, missing_bounds),
            ),
        ]);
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

    fn build_error(sample: &Self::ErrorInfo) -> KernelResult<KernelError> {
        Ok(KernelError::invalid_transaction_state(format!(
            "AddFile {} sets clusteringProvider, which requires the 'clustering' writer feature",
            file_context(sample.path.as_deref())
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

    fn build_error(sample: &PartitionValuesError) -> KernelResult<KernelError> {
        let context = file_context(sample.path.as_deref());
        let expected = sample.expected_columns.as_deref().unwrap_or("");
        Ok(KernelError::invalid_partition_values(format!(
            "AddFile {context} has partitionValues that do not match the table's physical \
             partition columns [{expected}]"
        )))
    }
}

/// Requires replacement Adds to carry the existing file's row-tracking metadata.
pub(in crate::transaction::declarative) struct DvRowTrackingCheck;

#[derive(ToSchema, TryFromStructData)]
pub(in crate::transaction::declarative) struct DvRowTrackingError {
    path: Option<String>,
}

impl StagedDataCheck for DvRowTrackingCheck {
    type ErrorInfo = DvRowTrackingError;
    const NAME: &'static str = "dvRowTracking";

    fn slot(results: &CheckResults) -> Option<&Self::ErrorInfo> {
        results.dv_row_tracking.as_ref()
    }

    /// Fails a DV replacement Add with missing or negative row-tracking fields.
    ///
    /// ```text
    /// replacedDv IS NOT NULL AND add IS NOT NULL AND (
    ///     add.baseRowId IS NULL OR add.baseRowId < 0 OR
    ///     add.defaultRowCommitVersion IS NULL OR add.defaultRowCommitVersion < 0
    /// )
    /// ```
    fn project_error(&self) -> Expression {
        let invalid =
            invalid_row_tracking(col!("add.baseRowId"), col!("add.defaultRowCommitVersion"));
        Expression::struct_with_nullability_from(
            [col!("path")],
            Expression::from(Predicate::and(is_dv_update_add(), invalid)),
        )
    }

    fn build_error(sample: &Self::ErrorInfo) -> KernelResult<KernelError> {
        Ok(KernelError::invalid_transaction_state(format!(
            "DV update {} requires preserving pre-existing baseRowId and defaultRowCommitVersion",
            file_context(sample.path.as_deref())
        )))
    }
}

/// Counts matched DV updates for post-commit reporting.
pub(in crate::transaction::declarative) struct ComputeNumDvUpdates;

impl DynStagedDataCheck for ComputeNumDvUpdates {
    fn name(&self) -> &'static str {
        "numDvUpdates"
    }

    fn aggregate(&self, input_schema: SchemaRef) -> Option<AggregateBuilder> {
        Some(
            Aggregate::ungrouped(input_schema)
                .aggregate_as(Agg::count(column_name!("replacedDv")), "numDvActions"),
        )
    }

    fn project_error(&self) -> Expression {
        // Each match contributes exactly two marked rows, one Add and one Remove.
        col!("numDvActions") / lit(2i64)
    }

    fn error(&self, _: &CheckResults) -> KernelResult<Option<KernelError>> {
        Ok(None)
    }
}

fn invalid_row_tracking(
    base_row_id: Expression,
    default_row_commit_version: Expression,
) -> Predicate {
    Predicate::or_from(
        [base_row_id, default_row_commit_version]
            .into_iter()
            .flat_map(|value| [value.clone().is_null(), value.lt(lit(0i64))]),
    )
}

fn is_dv_update_add() -> Predicate {
    Predicate::and(col!("add").is_not_null(), col!("replacedDv").is_not_null())
}

pub(super) fn file_context(path: Option<&str>) -> String {
    path.map(|p| format!("for '{p}'"))
        .unwrap_or_else(|| "with missing path".to_owned())
}
