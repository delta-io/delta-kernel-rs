//! Validates staged file actions for a declarative transaction.
//!
//! The main components of this module are:
//!
//! 1. A shared plan builder ([`build_plan`]) which unions staged inputs and feeds them to checks.
//! 2. Checks ([`StagedDataCheck`]) which read staged rows or aggregates and project results into
//!    fixed result slots declared in [`CheckResults`].
//! 3. A shared validation function ([`validate_result`]) which interprets the typed summary using
//!    the selected checks.
//!
//! ## Core Plan Shape
//!
//! The pre-commit validation plan has the following shape:
//!
//! 1. Project staged adds and removes into the shared input schema, then UNION them with both sides
//!    of the matched DV updates.
//! 2. Evaluate row checks together on the shared input. Each aggregate check branches from that
//!    input with its own grouping keys and aggregates before projecting its result.
//! 3. PROJECT each branch into the common result schema, with nulls for checks from other branches
//!    and disabled checks, then UNION the branches.
//! 4. AGGREGATE into a single summary row, taking the FIRST_NON_NULL result for each check.
//!
//! [`CheckResults`] contains both statistics (such as the matched DV update count) and validation
//! results. For validation checks a null struct means success and a present struct means failure,
//! even when all its fields are null. [`validate_result`]
//! examines the summary in selected-check order and returns the first failing check's error.
//! After these checks pass, [`validate_fresh_ranges`] checks for overlaps across connector Adds.
//! Invalid DV descriptors in failure payloads can fail decoding before check order is applied.

mod checks;

use std::sync::{Arc, LazyLock};

pub(super) use checks::{
    AddFileFieldsCheck, AddRowTrackingCheck, AppendOnlyCheck, ClusteringStatsCheck,
    ComputeNumDvUpdates, DeletionVectorFieldsCheck, DvRowTrackingCheck, FileActionUniquenessCheck,
    NoClusteringProviderCheck, NumRecordsCheck, PartitionValuesCheck, RemoveFileFieldsCheck,
    RemoveRowTrackingCheck,
};
use checks::{
    AddFileFieldsError, AddRowTrackingError, AppendOnlyError, ClusteringStatsError,
    DeletionVectorFieldsError, DvRowTrackingError, FileActionUniquenessError,
    NoClusteringProviderError, NumRecordsError, PartitionValuesError, RemoveFileFieldsError,
    RemoveRowTrackingError,
};
use delta_kernel_derive::{ToSchema, TryFromStructData};

use crate::actions::deletion_vector::DeletionVectorDescriptor;
use crate::actions::{ADD_SCHEMA, NUM_RECORDS, REMOVE_SCHEMA};
use crate::expressions::{
    ColumnName, Expression, ExpressionStructPatchBuilder, Predicate, StructData, col, lit, null_lit,
};
use crate::plans::ir::nodes::{Agg, Aggregate, AggregateBuilder};
use crate::plans::{Plan, PlanBuilder, PlanExecutor, PlanExecutorExt as _, RelationRef};
use crate::scan::data_skipping::stats_schema::schema_with_all_fields_nullable;
use crate::scan::log_replay::{BASE_ROW_ID_NAME, DEFAULT_ROW_COMMIT_VERSION_NAME};
use crate::schema::compare::SchemaComparison;
use crate::schema::{DataType, SchemaRef, StructField, StructType, ToSchema, lazy_schema_ref};
use crate::struct_patch::{StructPatchBuilder, project_struct_preserving_nulls};
use crate::transaction::actions::build_remove_projection;
use crate::transaction::{
    BASE_ADD_FILES_SCHEMA, optional_add_files_field_names, optional_remove_files_field_names,
};
use crate::{KernelError, KernelResult};

/// Checks selected from the transaction's effective configuration, in validation order.
pub(super) type CheckList = Vec<Box<dyn DynStagedDataCheck>>;

/// Selected checks' failure details and transaction statistics.
#[derive(ToSchema, TryFromStructData)]
pub(super) struct CheckResults {
    num_dv_updates: Option<i64>,
    dv_row_tracking: Option<DvRowTrackingError>,
    add_fields: Option<AddFileFieldsError>,
    remove_fields: Option<RemoveFileFieldsError>,
    remove_row_tracking: Option<RemoveRowTrackingError>,
    add_row_tracking: Option<AddRowTrackingError>,
    partition_values: Option<PartitionValuesError>,
    deletion_vector_fields: Option<DeletionVectorFieldsError>,
    file_action_uniqueness: Option<FileActionUniquenessError>,
    no_clustering_provider: Option<NoClusteringProviderError>,
    append_only: Option<AppendOnlyError>,
    num_records: Option<NumRecordsError>,
    clustering_stats: Option<ClusteringStatsError>,
}

impl CheckResults {
    /// Returns the number of matched DV updates, or zero when the count was not requested.
    pub(super) fn num_dv_updates(&self) -> KernelResult<u64> {
        u64::try_from(self.num_dv_updates.unwrap_or_default())
            .map_err(|_| KernelError::internal_error("Negative DV update count"))
    }
}

#[derive(ToSchema, TryFromStructData)]
struct FreshRowRange {
    path: Option<String>,
    base_row_id: i64,
    last_id: i64,
}

/// Returns the highest fresh ID, rejecting overlaps across all staged Add relations.
pub(super) fn validate_fresh_ranges(
    executor: &dyn PlanExecutor,
    adds: &[RelationRef],
    commit_version: i64,
) -> KernelResult<Option<i64>> {
    // Pre-commit checks ensure each range fits in LONG. Subtract first so a single row
    // starting at LONG_MAX remains representable.
    let num_records = col!("stats", NUM_RECORDS);
    let last_id = col!(BASE_ROW_ID_NAME) + (num_records.clone() - lit(1i64));
    let plan = PlanBuilder::union_all(adds.iter().cloned().map(PlanBuilder::relation_source))?
        .filter(Predicate::and(
            col!(DEFAULT_ROW_COMMIT_VERSION_NAME).eq(lit(commit_version)),
            num_records.gt(lit(0i64)),
        ))?
        .project(
            Expression::struct_from([col!("path"), col!(BASE_ROW_ID_NAME), last_id]),
            FreshRowRange::schema_ref().clone(),
        )?
        .build()?;

    // The plan API has no ordered window operator. Sort the inclusive ranges in Kernel
    // after the shared plan has validated each individual Add.
    let mut ranges: Vec<FreshRowRange> = executor.execute_plan_into(plan)?;
    ranges.sort_unstable_by_key(|range| range.base_row_id);
    for [left, right] in ranges.array_windows() {
        if right.base_row_id <= left.last_id {
            return Err(KernelError::invalid_transaction_state(format!(
                "Connector assigned overlapping fresh row ID ranges [{}..={}] {} and [{}..={}] {}",
                left.base_row_id,
                left.last_id,
                checks::file_context(left.path.as_deref()),
                right.base_row_id,
                right.last_id,
                checks::file_context(right.path.as_deref()),
            )));
        }
    }
    Ok(ranges.last().map(|range| range.last_id))
}

/// Defines a pre-commit rule over staged rows or aggregates of the shared input.
///
/// Each check projects a null error struct if the check passed, or a present error struct if the
/// check failed, even when all error fields are null.
///
/// By default, `project_error` reads the [pre-commit input schema](precommit_input_schema). A check
/// may supply an [`aggregate`](Self::aggregate) to evaluate its error expression on grouped or
/// global results instead. Aggregate checks have independent namespaces and share the same input
/// plan DAG. A check's [`NAME`](Self::NAME) must match its camelCase schema field in
/// [`CheckResults`].
pub(super) trait StagedDataCheck {
    /// Typed details from a failing row, with conversion and schema derived from its fields.
    type ErrorInfo: TryFrom<StructData, Error = KernelError> + ToSchema;

    /// The camelCase schema field name in [`CheckResults`].
    const NAME: &'static str;
    /// Optionally aggregates the common input before evaluating `project_error`.
    ///
    /// Build from `input_schema` using [`Aggregate::group_by`] for grouped checks or
    /// [`Aggregate::ungrouped`] for transaction-wide checks such as total counts. The error
    /// expression must reference the aggregate's output columns. `None` evaluates staged rows.
    fn aggregate(&self, _input_schema: SchemaRef) -> Option<AggregateBuilder> {
        None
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
    /// Returns an optional aggregation to run before projecting this check's errors.
    fn aggregate(&self, input_schema: SchemaRef) -> Option<AggregateBuilder>;
    /// Projects this check's slot in [`CheckResults`], either a statistic or a nullable error
    /// struct.
    fn project_error(&self) -> Expression;
    /// Builds an error from this check's selected payload.
    fn error(&self, results: &CheckResults) -> KernelResult<Option<KernelError>>;
}

impl<C: StagedDataCheck> DynStagedDataCheck for C {
    fn name(&self) -> &'static str {
        C::NAME
    }

    fn aggregate(&self, input_schema: SchemaRef) -> Option<AggregateBuilder> {
        StagedDataCheck::aggregate(self, input_schema)
    }

    fn project_error(&self) -> Expression {
        StagedDataCheck::project_error(self)
    }

    fn error(&self, results: &CheckResults) -> KernelResult<Option<KernelError>> {
        C::slot(results).map(C::build_error).transpose()
    }
}

/// Builds a declarative plan with a single-row summary containing results from the given `checks`.
/// `stats_schema` is the stats schema for newly staged Adds.
pub(super) fn build_plan(
    adds: &[RelationRef],
    removes: &[RelationRef],
    checks: &[Box<dyn DynStagedDataCheck>],
    stats_schema: &StructType,
    dv_updates: Option<&RelationRef>,
) -> KernelResult<Plan> {
    if checks.is_empty() {
        return Err(KernelError::internal_error(
            "Pre-commit validation requires checks",
        ));
    }
    let input = build_input(adds, removes, stats_schema, dv_updates)?;

    let schema = CheckResults::schema_ref();
    for check in checks {
        schema
            .field_at(&ColumnName::new([check.name()]))
            .map_err(|_| invalid_summary(format!("Unknown check: {:?}", check.name())))?;
    }
    let mut branches = Vec::new();
    let mut row_errors = Vec::new();
    for check in checks {
        let error = (check.name(), check.project_error());
        if let Some(aggregate) = check.aggregate(input.schema().clone()) {
            branches.push(project_errors(
                input.clone().aggregate(aggregate)?,
                &[error],
            )?);
        } else {
            row_errors.push(error);
        }
    }
    if !row_errors.is_empty() {
        branches.push(project_errors(input, &row_errors)?);
    }
    let input = PlanBuilder::union_all(branches)?;

    let mut aggregate = Aggregate::ungrouped(schema.clone());
    for field in schema.fields() {
        let name = field.name();
        aggregate = aggregate.aggregate_as(Agg::first_non_null(ColumnName::new([name])), name);
    }
    input.aggregate(aggregate)?.build()
}

/// Returns the first failing check in selection order.
pub(super) fn validate_result(
    result: CheckResults,
    checks: &[Box<dyn DynStagedDataCheck>],
) -> KernelResult<()> {
    for check in checks {
        if let Some(error) = check.error(&result)? {
            return Err(error);
        }
    }
    Ok(())
}

// Converts (error name, error expression) pairs into CheckResults' schema: one column per error
// struct, with NULL for checks not represented by this branch.
fn project_errors(input: PlanBuilder, errors: &[(&str, Expression)]) -> KernelResult<PlanBuilder> {
    let schema = CheckResults::schema_ref();
    let expressions = schema.fields().map(|field| {
        errors
            .iter()
            .find(|(name, _)| *name == field.name())
            .map(|(_, expression)| expression.clone())
            .unwrap_or_else(|| null_lit(field.data_type().clone()))
    });
    input.project(Expression::struct_from(expressions), schema.clone())
}

/// Builds the shared file action fields with the supplied structured stats type.
pub(super) fn precommit_input_schema(stats_schema: &StructType) -> KernelResult<SchemaRef> {
    let stats = StructField::nullable("stats", schema_with_all_fields_nullable(stats_schema));
    Ok(Arc::new(
        StructPatchBuilder::<StructField>::new()
            .replace_at(["add"], "stats", stats.clone())
            .replace_at(["remove"], "stats", stats)
            .build(&INPUT_SCHEMA)?,
    ))
}

fn build_input(
    adds: &[RelationRef],
    removes: &[RelationRef],
    stats_schema: &StructType,
    dv_updates: Option<&RelationRef>,
) -> KernelResult<PlanBuilder> {
    let schema = precommit_input_schema(stats_schema)?;
    let add_type = schema.field_at(&ColumnName::new(["add"]))?.data_type();
    let remove_type = schema.field_at(&ColumnName::new(["remove"]))?.data_type();
    let dv_field = schema.field_at(&ColumnName::new(["deletionVector"]))?;
    let (DataType::Struct(add_fields), DataType::Struct(remove_fields)) = (add_type, remove_type)
    else {
        return Err(KernelError::internal_error("Expected an action struct"));
    };
    let no_replacement = null_lit(dv_field.data_type().clone());
    let optional_add_fields = optional_add_files_field_names();
    let add_columns: Vec<_> = BASE_ADD_FILES_SCHEMA
        .field_names()
        .map(String::as_str)
        .chain(optional_add_fields)
        .collect();
    let add_input = add_fields.project_as_struct(&add_columns)?;
    let remove_input = remove_fields.project_as_struct(&["path", "size", "deletionVector"])?;
    let mut inputs = Vec::new();
    for relation in adds {
        let row = Expression::struct_from([
            project_add(relation, &add_input, add_fields),
            null_lit(remove_type.clone()),
            col!("path"),
            project_field(relation, dv_field),
            no_replacement.clone(),
        ]);
        inputs.push(relation_input(
            relation,
            row,
            &add_input,
            &optional_add_fields,
            &schema,
        )?);
    }
    // Remove checks need neither the commit fields nor the original file's statistics.
    let no_stats = null_lit(
        remove_fields
            .field_at(&ColumnName::new(["stats"]))?
            .data_type()
            .clone(),
    );
    for relation in removes {
        let dv = project_field(relation, dv_field);
        let row = Expression::struct_from([
            null_lit(add_type.clone()),
            build_remove_projection(
                null_lit(DataType::LONG),
                null_lit(DataType::BOOLEAN),
                no_stats.clone(),
                dv.clone(),
            ),
            col!("path"),
            dv,
            no_replacement.clone(),
        ]);
        inputs.push(relation_input(
            relation,
            row,
            &remove_input,
            &optional_remove_files_field_names(),
            &schema,
        )?);
    }
    if let Some(dv_updates) = dv_updates {
        // The only scan statistic checked on replacements is numRecords. The commit reads
        // the original stats from the retained DV relation.
        let add_stats = Expression::struct_with_nullability_from(
            stats_schema.fields().map(|field| {
                if field.name() == NUM_RECORDS {
                    col!("add.stats.numRecords")
                } else {
                    null_lit(field.data_type().clone())
                }
            }),
            Expression::from(col!("add.stats").is_not_null()),
        );
        let with_stats = |action: &str, stats: Expression| {
            Expression::struct_patch(
                ExpressionStructPatchBuilder::new_nested([action]).replace("stats", stats),
            )
        };
        let row = Expression::struct_from([
            with_stats("add", add_stats)?,
            with_stats("remove", no_stats)?,
            col!("path"),
            col!("deletionVector"),
            col!("replacedDv"),
        ]);
        inputs.push(PlanBuilder::relation_source(dv_updates.clone()).project(row, schema.clone())?);
    }
    if inputs.is_empty() {
        PlanBuilder::values(schema, vec![])
    } else {
        PlanBuilder::union_all(inputs)
    }
}

/// Fills Add fields outside the staged schema with typed nulls.
fn project_add(relation: &RelationRef, input: &StructType, output: &StructType) -> Expression {
    Expression::struct_from(output.fields().map(|field| {
        if input.contains(field.name()) {
            project_field(relation, field)
        } else {
            null_lit(field.data_type().clone())
        }
    }))
}

fn project_field(relation: &RelationRef, field: &StructField) -> Expression {
    let name = field.name();
    let Some(source) = relation.schema().field(name) else {
        return null_lit(field.data_type().clone());
    };
    // Project names its outputs by position. Select children by name before the union so
    // wider or reordered structs cannot shift values into the wrong fields.
    if let (DataType::Struct(source), DataType::Struct(target)) =
        (source.data_type(), field.data_type())
        && !crate::schema::compare::schemas_identical(source, target)
    {
        return project_struct_preserving_nulls([name], target);
    }
    Expression::column([name])
}

/// Validates a relation's action columns against the input schema and projects its action row.
fn relation_input(
    relation: &RelationRef,
    row: Expression,
    action: &StructType,
    optional_fields: &[&str],
    schema: &SchemaRef,
) -> KernelResult<PlanBuilder> {
    let leaves = action.leaves(None);
    let (columns, types) = leaves.as_ref();
    for (column, expected) in columns.iter().zip(types) {
        if column.path().first().is_some_and(|name| {
            optional_fields.contains(&name.as_str()) && !relation.schema().contains(name)
        }) {
            continue;
        }
        let actual = relation.schema().field_at(column)?.data_type();
        // Reading without widening accepts non-nullable map values where the input schema
        // expects nullable values.
        if actual.can_read_as_without_type_widening(expected).is_err() {
            return Err(KernelError::schema(format!(
                "Unexpected input type at {column}; expected {expected}, got {actual}"
            )));
        }
    }
    PlanBuilder::relation_source(relation.clone()).project(row, schema.clone())
}

fn invalid_summary(message: impl AsRef<str>) -> KernelError {
    KernelError::internal_error(format!(
        "Invalid pre-commit validation result: {}",
        message.as_ref()
    ))
}

/// Common action fields. [`precommit_input_schema`] supplies structured stats for both file
/// actions.
static INPUT_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    nullable "add": (schema_with_all_fields_nullable(&ADD_SCHEMA)),
    nullable "remove": (schema_with_all_fields_nullable(&REMOVE_SCHEMA)),
    // build_input derives these inputs from the add/remove/dv_update.
    nullable "path": STRING,
    nullable "deletionVector": (schema_with_all_fields_nullable(DeletionVectorDescriptor::schema_ref())),
    // A present struct marks both actions of a DV update, including a file's first DV.
    nullable "replacedDv": (schema_with_all_fields_nullable(DeletionVectorDescriptor::schema_ref())),
};

#[cfg(test)]
mod tests;
