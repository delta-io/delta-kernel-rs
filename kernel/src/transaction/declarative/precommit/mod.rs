//! Validates staged file actions for a declarative transaction.
//!
//! Each selected [`StagedDataCheck`] projects a nullable error struct. Row checks operate on
//! the union of staged adds and removes. Checks that supply [`StagedDataCheck::path_aggregates`]
//! operate on groups of actions with the same path. When grouping is needed the plan carries the
//! first non-null row error for each check through the grouped aggregate.
//!
//! An ungrouped aggregate selects one failure per check in a single [`CheckResults`] row.
//! [`validate_result`] returns the first failure in the transaction's selected-check order.

mod checks;

use std::sync::{Arc, LazyLock};

pub(super) use checks::{
    AddFileFieldsCheck, AppendOnlyCheck, ClusteringProviderCheck, ClusteringStatsCheck,
    FileActionUniquenessCheck, NumRecordsCheck, PartitionValuesCheck, RemoveFileFieldsCheck,
    RowTrackingFieldsCheck,
};
use checks::{
    AddFileFieldsError, AppendOnlyError, ClusteringProviderError, ClusteringStatsError,
    FileActionUniquenessError, NumRecordsError, PartitionValuesError, RemoveFileFieldsError,
    RowTrackingFieldsError,
};
use delta_kernel_derive::{ToSchema, TryFromStructData};

use super::dv::MatchValidation;
use crate::expressions::{
    ColumnName, Expression, StructData, TryFromStructRows, col, column_name, null_lit,
};
use crate::plans::ir::nodes::{Agg, Aggregate};
use crate::plans::{PlanBuilder, PlanExecutor, PlanExecutorExt, RelationRef};
use crate::schema::compare::SchemaComparison;
use crate::schema::{DataType, SchemaRef, StructField, StructType, ToSchema, lazy_schema_ref};
use crate::struct_patch::StructPatchBuilder;
use crate::{KernelError, KernelResult};

/// Checks selected from the transaction's effective configuration, in validation order.
pub(super) type CheckList = Vec<Box<dyn DynStagedDataCheck>>;

const TOTAL_ADD_RECORDS: &str = "totalAddRecords";

/// One optional failure per check and the physical record total for fresh row ID assignment.
#[derive(ToSchema, TryFromStructData)]
pub(super) struct CheckResults {
    add_fields: Option<AddFileFieldsError>,
    remove_fields: Option<RemoveFileFieldsError>,
    partition_values: Option<PartitionValuesError>,
    file_action_uniqueness: Option<FileActionUniquenessError>,
    append_only: Option<AppendOnlyError>,
    clustering_provider_error: Option<ClusteringProviderError>,
    row_tracking_fields: Option<RowTrackingFieldsError>,
    num_records: Option<NumRecordsError>,
    clustering_stats: Option<ClusteringStatsError>,
    pub(super) total_add_records: Option<i64>,
}

/// Defines a pre-commit rule over the shared input schema.
///
/// Each check projects a null error struct if the check passed, or a present error struct if the
/// check failed, even when all error fields are null.
///
/// A check's inputs must be present in [`INPUT_SCHEMA`]. Its [`NAME`](Self::NAME) must match its
/// camelCase schema field in [`CheckResults`].
pub(super) trait StagedDataCheck {
    /// Typed details from a failing row, with conversion and schema derived from its fields.
    type ErrorInfo: TryFrom<StructData, Error = KernelError> + ToSchema;

    /// The camelCase schema field name in [`CheckResults`].
    const NAME: &'static str;
    /// Named aggregates evaluated for each file path before projecting the error. An empty list
    /// selects row-level evaluation on the common input.
    fn path_aggregates(&self) -> Vec<(&'static str, Agg)> {
        vec![]
    }
    /// Returns a null error struct for a passing row or a present error struct for a failing row.
    fn project_error(&self) -> Expression;
    /// Constructs an error from this check's typed failure payload.
    fn build_error(sample: &Self::ErrorInfo) -> KernelResult<KernelError>;
    /// Selects this check's typed failure payload.
    fn slot(results: &CheckResults) -> Option<&Self::ErrorInfo>;
}

/// Provides a dyn-compatible interface for selecting and projecting typed checks.
pub(super) trait DynStagedDataCheck {
    /// Returns this check's camelCase schema field name in [`CheckResults`].
    fn name(&self) -> &'static str;
    fn path_aggregates(&self) -> Vec<(&'static str, Agg)>;
    /// Returns an expression which projects a null error struct if the check passed, or a present
    /// error struct if the check failed.
    fn project_error(&self) -> Expression;
    /// Builds an error from this check's selected payload.
    fn error(&self, results: &CheckResults) -> KernelResult<Option<KernelError>>;
}

impl<C: StagedDataCheck> DynStagedDataCheck for C {
    fn name(&self) -> &'static str {
        C::NAME
    }

    fn path_aggregates(&self) -> Vec<(&'static str, Agg)> {
        StagedDataCheck::path_aggregates(self)
    }

    fn project_error(&self) -> Expression {
        StagedDataCheck::project_error(self)
    }

    fn error(&self, results: &CheckResults) -> KernelResult<Option<KernelError>> {
        C::slot(results).map(C::build_error).transpose()
    }
}

/// Builds a declarative plan with a single-row summary containing results from the given `checks`.
/// `stats_schema` comes from the transaction's table configuration, independently of the checks.
pub(super) fn build_plan(
    adds: &[RelationRef],
    removes: &[RelationRef],
    dv_matches: Option<&PlanBuilder>,
    checks: &[Box<dyn DynStagedDataCheck>],
    stats_schema: &StructType,
    count_add_records: bool,
) -> KernelResult<PlanBuilder> {
    if checks.is_empty() {
        return Err(KernelError::internal_error(
            "Pre-commit validation requires checks",
        ));
    }
    let input = build_input(adds, removes, dv_matches, stats_schema)?;

    let schema = CheckResults::schema_ref();
    for check in checks {
        schema
            .field_at(&ColumnName::new([check.name()]))
            .map_err(|_| invalid_summary(format!("Unknown check: {:?}", check.name())))?;
    }
    let mut row_errors = Vec::new();
    let mut path_aggregates = Vec::new();
    let mut summary_fields = Vec::new();
    for field in schema.fields().filter(|f| f.name() != TOTAL_ADD_RECORDS) {
        let Some(check) = checks.iter().find(|check| check.name() == field.name()) else {
            summary_fields.push(null_lit(field.data_type().clone()));
            continue;
        };
        let aggregates = check.path_aggregates();
        if aggregates.is_empty() {
            row_errors.push((field.clone(), check.project_error()));
            summary_fields.push(Expression::column([field.name()]));
        } else {
            path_aggregates.extend(aggregates);
            summary_fields.push(check.project_error());
        }
    }
    let mut input = input.project_patch(|mut patch| {
        for (field, error) in &row_errors {
            patch = patch.append(field.clone(), error.clone());
        }
        patch
    })?;
    let mut record_count = col!("add.stats.numRecords");
    if !path_aggregates.is_empty() {
        if count_add_records {
            path_aggregates.push((
                TOTAL_ADD_RECORDS,
                Agg::sum(column_name!("add.stats.numRecords")),
            ));
            record_count = col!(TOTAL_ADD_RECORDS);
        }
        input = input.project_patch(|patch| {
            patch.append(
                StructField::nullable("path", DataType::STRING),
                Expression::coalesce([col!("add.path"), col!("remove.path")]),
            )
        })?;
        input = input.aggregate_by([column_name!("path")], |mut aggregate| {
            for (field, _) in &row_errors {
                aggregate = aggregate.first_non_null(ColumnName::new([field.name()]));
            }
            for (name, agg) in path_aggregates {
                aggregate = aggregate.aggregate_as(agg, name);
            }
            aggregate
        })?;
    }
    summary_fields.push(if count_add_records {
        record_count
    } else {
        null_lit(DataType::LONG)
    });
    let input = input.project(Expression::struct_from(summary_fields), schema.clone())?;

    let mut aggregate = Aggregate::ungrouped(schema.clone());
    for field in schema.fields() {
        let name = field.name();
        let column = ColumnName::new([name]);
        let agg = if name == TOTAL_ADD_RECORDS {
            Agg::sum(column)
        } else {
            Agg::first_non_null(column)
        };
        aggregate = aggregate.aggregate_as(agg, name);
    }
    input.aggregate(aggregate)
}

/// Reads the check summary and verifies the original counts of matched DV files in one execution.
pub(super) fn execute(
    executor: &dyn PlanExecutor,
    checks: PlanBuilder,
    matches: Option<&PlanBuilder>,
    check_uniqueness: bool,
) -> KernelResult<(CheckResults, u64)> {
    let Some(matches) = matches else {
        return Ok((executor.execute_plan_into(checks.build()?)?, 0));
    };
    let schema = ValidationRow::schema_ref();
    let check_fields = Expression::struct_from(
        checks
            .schema()
            .fields()
            .map(|f| Expression::column([f.name()])),
    );
    let checks = checks.project(
        Expression::struct_from([
            check_fields,
            null_lit(MatchValidation::schema_ref().clone()),
        ]),
        schema.clone(),
    )?;
    let matches = matches.clone().project(
        Expression::struct_from([
            null_lit(CheckResults::schema_ref().clone()),
            MatchValidation::project(check_uniqueness),
        ]),
        schema.clone(),
    )?;
    let result: ValidationResult =
        executor.execute_plan_into(PlanBuilder::union_all([checks, matches])?.build()?)?;
    Ok((result.checks, result.dv_count))
}

#[derive(ToSchema, TryFromStructData)]
struct ValidationRow {
    checks: Option<CheckResults>,
    dv: Option<MatchValidation>,
}

struct ValidationResult {
    checks: CheckResults,
    dv_count: u64,
}

// Validate each source count as it arrives so the driver keeps only the summary.
impl TryFromStructRows for ValidationResult {
    type Row = ValidationRow;
    type State = (Option<CheckResults>, u64);

    fn new_state() -> Self::State {
        (None, 0)
    }

    fn push((checks, count): &mut Self::State, row: StructData) -> KernelResult<()> {
        let row = ValidationRow::try_from(row)?;
        match (row.checks, row.dv) {
            (Some(summary), None) if checks.is_none() => *checks = Some(summary),
            (None, Some(dv)) => {
                dv.validate()?;
                *count += 1;
            }
            _ => {
                return Err(invalid_summary(
                    "Expected a single check summary or a DV match",
                ));
            }
        }
        Ok(())
    }

    fn finish((checks, dv_count): Self::State) -> KernelResult<Self> {
        Ok(Self {
            checks: CheckResults::finish(checks)?,
            dv_count,
        })
    }
}

/// Returns the first failing check in selection order.
pub(super) fn validate_result(
    result: &CheckResults,
    checks: &[Box<dyn DynStagedDataCheck>],
) -> KernelResult<()> {
    for check in checks {
        if let Some(error) = check.error(result)? {
            return Err(error);
        }
    }
    Ok(())
}

fn build_input(
    adds: &[RelationRef],
    removes: &[RelationRef],
    dv_matches: Option<&PlanBuilder>,
    stats_schema: &StructType,
) -> KernelResult<PlanBuilder> {
    let schema = Arc::new(
        StructPatchBuilder::<StructField>::new()
            .replace_at(
                ["add"],
                "stats",
                StructField::nullable("stats", stats_schema.clone()),
            )
            .build(&INPUT_SCHEMA)?,
    );
    let add_type = schema.field_at(&ColumnName::new(["add"]))?.data_type();
    let remove_type = schema.field_at(&ColumnName::new(["remove"]))?.data_type();
    let add_values = Expression::struct_from([
        col!("path"),
        col!("partitionValues"),
        col!("size"),
        col!("modificationTime"),
        col!("stats"),
    ]);
    let remove_values = Expression::struct_from([col!("path"), col!("size")]);
    let mut inputs = Vec::new();
    for (relations, is_add, data_type) in [(adds, true, add_type), (removes, false, remove_type)] {
        let DataType::Struct(required) = data_type else {
            return Err(KernelError::internal_error("Expected an action struct"));
        };
        let required = required.leaves(None);
        let (columns, types) = required.as_ref();
        for relation in relations {
            for (column, expected) in columns.iter().zip(types) {
                let actual = relation.schema().field_at(column)?.data_type();
                // Reading without widening accepts non-nullable map values where the input
                // schema expects nullable values.
                if actual.can_read_as_without_type_widening(expected).is_err() {
                    return Err(KernelError::schema(format!(
                        "Unexpected input type at {column}; expected {expected}, got {actual}"
                    )));
                }
            }
            let row = if is_add {
                Expression::struct_from([
                    add_values.clone(),
                    null_lit(remove_type.clone()),
                    null_lit(DataType::BOOLEAN),
                    if relation.schema().contains("clusteringProvider") {
                        col!("clusteringProvider")
                    } else {
                        null_lit(DataType::STRING)
                    },
                    null_lit(DataType::STRING),
                    null_lit(DataType::LONG),
                    null_lit(DataType::LONG),
                ])
            } else {
                let dv_has_path = if relation.schema().contains("deletionVector") {
                    remove_dv_has_path(
                        col!("deletionVector.storageType"),
                        col!("deletionVector.pathOrInlineDv"),
                    )
                } else {
                    null_lit(DataType::BOOLEAN)
                };
                let file_constant = |field| {
                    if relation.schema().contains("fileConstantValues") {
                        Expression::column(["fileConstantValues", field])
                    } else {
                        null_lit(DataType::LONG)
                    }
                };
                Expression::struct_from([
                    null_lit(add_type.clone()),
                    remove_values.clone(),
                    dv_has_path,
                    null_lit(DataType::STRING),
                    null_lit(DataType::STRING),
                    file_constant("baseRowId"),
                    file_constant("defaultRowCommitVersion"),
                ])
            };
            inputs
                .push(PlanBuilder::relation_source(relation.clone()).project(row, schema.clone())?);
        }
    }
    if let Some(matches) = dv_matches {
        let add = Expression::struct_from([
            col!("file.path"),
            col!("file.fileConstantValues.partitionValues"),
            col!("file.size"),
            col!("file.modificationTime"),
            null_lit(stats_schema.clone()),
        ]);
        let remove = Expression::struct_from([col!("file.path"), col!("file.size")]);
        let row = Expression::struct_from([
            add,
            remove,
            remove_dv_has_path(
                col!("file.deletionVector.storageType"),
                col!("file.deletionVector.pathOrInlineDv"),
            ),
            null_lit(DataType::STRING),
            col!("newDv.storageType"),
            col!("file.fileConstantValues.baseRowId"),
            col!("file.fileConstantValues.defaultRowCommitVersion"),
        ]);
        inputs.push(matches.clone().project(row, schema.clone())?);
    }
    if inputs.is_empty() {
        PlanBuilder::values(schema, vec![])
    } else {
        PlanBuilder::union_all(inputs)
    }
}

// A null storage type identifies a file without a DV. A present DV must supply its path.
fn remove_dv_has_path(storage_type: Expression, path: Expression) -> Expression {
    Expression::case_when(
        [(
            storage_type.is_not_null(),
            Expression::from(path.is_not_null()),
        )],
        null_lit(DataType::BOOLEAN),
    )
}

fn invalid_summary(message: impl AsRef<str>) -> KernelError {
    KernelError::internal_error(format!(
        "Invalid pre-commit validation result: {}",
        message.as_ref()
    ))
}

/// Common action fields. Plan construction replaces `add.stats` with the table's statistics schema.
static INPUT_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    nullable "add": {
        nullable "path": STRING,
        nullable "partitionValues": { STRING => nullable STRING },
        nullable "size": LONG,
        nullable "modificationTime": LONG,
        nullable "stats": { nullable "numRecords": LONG },
    },
    nullable "remove": {
        nullable "path": STRING,
        nullable "size": LONG,
    },
    nullable "removeDvHasPath": BOOLEAN,
    nullable "clusteringProvider": STRING,
    nullable "newDvStorageType": STRING,
    nullable "baseRowId": LONG,
    nullable "defaultRowCommitVersion": LONG,
};

#[cfg(test)]
mod tests;
