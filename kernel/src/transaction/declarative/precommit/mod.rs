//! Validates staged file actions for a declarative transaction.
//!
//! The main components of this module are:
//!
//! 1. A shared plan builder (`build_plan`) which unions all staged inputs and feeds them to a set
//!    of checks.
//! 2. A row-level check framework (see `StagedDataCheck` trait) whose checks read the shared input
//!    schema and project errors into fixed result slots declared in `schemas`.
//! 3. A shared validation function (see `validate_result`) which validates the result of the plan
//!    against the set of checks.
//!
//! ## Core Plan Shape
//!
//! The overall pre-commit validation plan has the following shape:
//!
//! 1. Validate staged schemas and select common input fields plus the table's statistics subtree,
//!    then UNION into a single input stream: staged adds, staged file changes (removes and DV
//!    updates), the row counts of each staged file (an AGGREGATE by `file_id`), and the new
//!    deletion vectors without an existing data file row (an ANTI JOIN).
//! 2. PROJECT the input stream into rows containing a single column for each check (dictated by the
//!    check's `project_error` expression).
//! 3. AGGREGATE into a single row containing a single column for each check (taking the
//!    FIRST_NON_NULL value for each check).
//! 4. PROJECT the aggregate row into two columns per check:
//!    - a non-null `is_valid` Boolean indicating whether the check passed or failed
//!    - a nullable error struct (derived from the check's error type) containing error information
//!      for the failed check
//!
//! The single-row output of the plan is then visited by the `validate_result` function, which
//! returns an error with the first failing check.
//! Disabled checks retain their result slots with `is_valid = true` and a null error struct.

mod checks;
mod schemas;

use std::cell::Cell;
use std::sync::Arc;

pub(super) use checks::{
    AddFileFieldsCheck, AppendOnlyCheck, ClusteringStatsCheck, DvUpdateFileCheck, NumRecordsCheck,
    StagedFileFieldsCheck, StagedFileOnceCheck, UnclusteredAddCheck,
};
use schemas::{
    DV_UPDATE_FILES_INPUT_SCHEMA, DV_UPDATE_INPUT_SCHEMA, ERROR_SCHEMA, ERROR_SUFFIX, INPUT_SCHEMA,
    IS_VALID_SUFFIX, RESULT_COLUMNS, RESULT_SCHEMA, STAGED_FILE_IDS_SCHEMA,
};

use super::{DV_UPDATE_CHANGE, FILE_ID_SCHEMA, REMOVE_CHANGE, null_except};
use crate::engine_data::{GetData, RowVisitor};
use crate::expressions::{
    ColumnName, Expression, Predicate, Scalar, StructData, col, column_name, lit, null_lit,
};
use crate::plans::ir::nodes::{Agg, Aggregate};
use crate::plans::{Plan, PlanBuilder, RelationRef};
use crate::scan::log_replay::STATS_NAME;
use crate::schema::{DataType, SchemaRef, StructField, StructType, ToSchema};
use crate::struct_patch::StructPatchBuilder;
use crate::transaction::add_files_schema_with;
use crate::{EngineData, KernelError, KernelResult, KernelResultIterator};

/// Checks selected from the transaction's effective configuration, in validation order.
pub(super) type CheckList = Vec<Box<dyn DynStagedDataCheck>>;

/// The staged relations that the pre-commit plan validates.
pub(super) struct StagedInputs<'a> {
    pub(super) adds: &'a [RelationRef],
    pub(super) removes: &'a [RelationRef],
    /// Pairs of new deletion vectors and existing data files.
    pub(super) dv_updates: &'a [(RelationRef, RelationRef)],
}

/// Defines a row-level pre-commit rule over the shared input schema.
///
/// Each check projects a null error struct if the check passed, or a present error struct if the
/// check failed, even when all error fields are null.
///
/// Each check must ensure that its required inputs are present in [`schemas::INPUT_SCHEMA`] and
/// it is registered in `schemas::CHECK_SCHEMAS` to include its output in the shared schemas.
pub(super) trait StagedDataCheck {
    /// Typed details from a failing row, with conversion and schema derived from its fields.
    type ErrorInfo: TryFrom<StructData, Error = KernelError> + ToSchema;

    /// The fixed name used to prefix this check's result columns.
    const NAME: &'static str;
    /// Returns an expression which projects a null error struct if the check passed, or a present
    /// error struct if the check failed, matching the schema of `ErrorInfo`.
    fn project_error(&self) -> Expression;
    /// Constructs an error from the typed details of a failing row.
    fn build_error(&self, sample: Self::ErrorInfo) -> KernelResult<KernelError>;
    /// The leaves of each add's `stats` that this check reads, as paths under `stats`. The
    /// pre-commit input carries only these leaves, because a commit writes the stats as given.
    fn stats_leaves(&self) -> Vec<ColumnName> {
        Vec::new()
    }
}

/// Wrapper around [`StagedDataCheck`] which provides a dyn compatible interface.
/// Auto-implemented for any struct which implements [`StagedDataCheck`].
pub(super) trait DynStagedDataCheck {
    /// Returns the fixed name used to prefix this check's result columns.
    fn name(&self) -> &'static str;
    /// Returns the schema derived from this check's error payload type.
    fn output_schema(&self) -> SchemaRef;
    /// Returns the check's error projection.
    fn project_error(&self) -> Expression;
    /// Returns the leaves of each add's `stats` that this check reads.
    fn stats_leaves(&self) -> Vec<ColumnName>;
    /// Converts the projected fields into the check's typed payload and constructs its error.
    fn decode_error(&self, sample: StructData) -> KernelResult<KernelError>;
}

impl<C: StagedDataCheck> DynStagedDataCheck for C {
    fn name(&self) -> &'static str {
        C::NAME
    }

    fn output_schema(&self) -> SchemaRef {
        Arc::new(C::ErrorInfo::to_schema())
    }

    fn project_error(&self) -> Expression {
        StagedDataCheck::project_error(self)
    }

    fn stats_leaves(&self) -> Vec<ColumnName> {
        StagedDataCheck::stats_leaves(self)
    }

    fn decode_error(&self, sample: StructData) -> KernelResult<KernelError> {
        self.build_error(C::ErrorInfo::try_from(sample)?)
    }
}

/// Builds a declarative plan that resolves down to a single-row summary containing results from the
/// given `checks`. See the module documentation for more details on the plan shape.
/// `stats_schema` comes from the transaction's table configuration, independently of the checks.
pub(super) fn build_plan(
    inputs: &StagedInputs<'_>,
    checks: &[Box<dyn DynStagedDataCheck>],
    stats_schema: &StructType,
) -> KernelResult<Plan> {
    if checks.is_empty() {
        return Err(KernelError::internal_error(
            "Pre-commit validation requires checks",
        ));
    }
    let stats_read: Vec<ColumnName> = checks
        .iter()
        .flat_map(|check| check.stats_leaves())
        .collect();
    let input = build_input(inputs, stats_schema, &stats_read)?;

    // Project the input with each of the check's error expressions.
    // The resulting schema is a struct with one field per check, each field named as
    // "<check_name>_err"
    let expressions = ERROR_SCHEMA.fields().map(|field| {
        checks
            .iter()
            .find(|check| field.name().strip_suffix(ERROR_SUFFIX) == Some(check.name()))
            .map(|check| check.project_error())
            .unwrap_or_else(|| null_lit(field.data_type().clone()))
    });
    let input = input.project(Expression::struct_from(expressions), ERROR_SCHEMA.clone())?;

    // Aggregate the results into a single row containing a single column for each check (taking the
    // FIRST_NON_NULL value for each check).
    let mut aggregate = Aggregate::ungrouped(ERROR_SCHEMA.clone());
    for field in ERROR_SCHEMA.fields() {
        let name = field.name();
        aggregate = aggregate.aggregate_as(Agg::first_non_null(ColumnName::new([name])), name);
    }

    // The final result must include a `<check_name>_is_valid` column in addition to the
    // `<check_name>_err` column because RowVisitors only access leaf values and cannot
    // differentiate between a null struct and a struct with all null leaf values. Adding an
    // is_valid column allows us to directly verify the result of a check without relying on
    // decoding the error struct.
    let summary_exprs = ERROR_SCHEMA.fields().flat_map(|field| {
        let error = Expression::column([field.name()]);
        [Predicate::is_null(error.clone()).into(), error]
    });
    input
        .aggregate(aggregate)?
        .project(
            Expression::struct_from(summary_exprs),
            RESULT_SCHEMA.clone(),
        )?
        .build()
}

/// Validates the resolved output of running the pre-commit validation plan (from `build_plan`)
/// using the given `checks`.
/// Empty batches are ignored, but the stream must contain exactly one row in total. Stream errors
/// are propagated even when they occur after the summary row.
pub(super) fn validate_result(
    results: impl KernelResultIterator<Box<dyn EngineData>>,
    checks: &[Box<dyn DynStagedDataCheck>],
) -> KernelResult<()> {
    let mut summary = None;
    let mut row_count = 0usize;
    for batch in results {
        let batch = batch?;
        if batch.is_empty() {
            continue;
        }
        row_count = row_count.saturating_add(batch.len());
        if row_count == 1 {
            summary = Some(batch);
        }
    }
    if row_count != 1 {
        return Err(invalid_summary(format!(
            "Expected exactly one pre-commit validation row, but got {}",
            row_count,
        )));
    }
    let batch = summary.ok_or_else(|| invalid_summary("Missing pre-commit validation row"))?;
    CheckResultVisitor { checks }.visit_rows_of(batch.as_ref())
}

/// Fails with a schema error unless `relation` has every leaf column of `required`, with the same
/// type. A path through a field that is not a struct fails with the error of the path walk.
pub(super) fn ensure_input_columns(
    relation: &RelationRef,
    required: &StructType,
) -> KernelResult<()> {
    let required = required.leaves(None);
    let (columns, types) = required.as_ref();
    for (column, expected) in columns.iter().zip(types) {
        let actual = input_column_type(relation, column)?;
        if actual != expected {
            return Err(KernelError::schema(format!(
                "Unexpected input type at {column}; expected {expected}, got {actual}"
            )));
        }
    }
    Ok(())
}

/// Returns the type of `column` in `relation`. A missing field on the path fails with a schema
/// error that names the column and the relation. Any other error of the path walk is returned as
/// is.
fn input_column_type<'a>(
    relation: &'a RelationRef,
    column: &ColumnName,
) -> KernelResult<&'a DataType> {
    let missing = Cell::new(false);
    let mut leaf = None;
    let walk = relation.schema().visit_fields_of_path_by(
        column,
        |schema, name| {
            let field = schema.field(name);
            missing.set(field.is_none());
            field
        },
        |field| leaf = Some(field),
    );
    match (walk, leaf) {
        (Ok(()), Some(field)) => Ok(field.data_type()),
        (Ok(()), None) => Err(KernelError::internal_error(format!(
            "The path of input column {column} is empty"
        ))),
        (Err(_), _) if missing.get() => Err(KernelError::schema(format!(
            "Input relation '{}' has no column {column}",
            relation.id()
        ))),
        (Err(error), _) => Err(error),
    }
}

/// Builds the `stats` of one add, shaped as `table`. A leaf in `read` takes its value from the
/// add's own stats at the same path, and every other leaf is null. `path` holds the names of
/// the fields above `table`, relative to the add's stats.
fn read_stats(
    stats: &StructType,
    table: &StructType,
    read: &[ColumnName],
    path: &mut Vec<String>,
) -> KernelResult<Expression> {
    let mut children = Vec::new();
    for field in table.fields() {
        path.push(field.name().to_string());
        let child = if read.iter().any(|leaf| leaf_path_is(leaf, path)) {
            read_leaf(stats, field, path)?
        } else if let DataType::Struct(inner) = field.data_type()
            && read.iter().any(|leaf| leaf_is_below(leaf, path))
        {
            read_stats(stats, inner, read, path)?
        } else {
            null_lit(field.data_type().clone())
        };
        path.pop();
        children.push(child);
    }
    Ok(Expression::struct_from(children))
}

/// Reads one leaf of an add's stats. A leaf that the add lacks is null, so the check reports it.
/// A leaf with another type fails, and the error names the column.
fn read_leaf(stats: &StructType, field: &StructField, path: &[String]) -> KernelResult<Expression> {
    let expected = field.data_type();
    match stats_type_at(stats, path) {
        None => Ok(null_lit(expected.clone())),
        Some(actual) if actual == expected => {
            let column = std::iter::once(STATS_NAME.to_string()).chain(path.iter().cloned());
            Ok(Expression::column(ColumnName::new(column)))
        }
        Some(actual) => Err(KernelError::schema(format!(
            "Unexpected input type at stats.{}; expected {expected}, got {actual}",
            path.join(".")
        ))),
    }
}

/// Returns the type of the leaf or struct at `path` in `stats`, if the add has one.
fn stats_type_at<'a>(stats: &'a StructType, path: &[String]) -> Option<&'a DataType> {
    let (first, rest) = path.split_first()?;
    let field = stats.field(first)?;
    if rest.is_empty() {
        return Some(field.data_type());
    }
    match field.data_type() {
        DataType::Struct(inner) => stats_type_at(inner, rest),
        _ => None,
    }
}

/// Whether the read leaf `leaf` is the field at `path`.
fn leaf_path_is(leaf: &ColumnName, path: &[String]) -> bool {
    leaf.len() == path.len() && leaf.iter().zip(path).all(|(name, part)| name == part)
}

/// Whether the read leaf `leaf` lies below the struct at `path`.
fn leaf_is_below(leaf: &ColumnName, path: &[String]) -> bool {
    leaf.len() > path.len() && leaf.iter().zip(path).all(|(name, part)| name == part)
}

/// Builds the single input stream of the pre-commit plan.
///
/// A commit writes each add's `stats` as the connector gives them, so the input does not cast
/// `stats` to the table's stats schema. Each add contributes only the `stats` leaves in
/// `stats_read`, which the checks read. A missing leaf is null, so the check reports it with its
/// own message. A leaf with another type fails before any write.
fn build_input(
    inputs: &StagedInputs<'_>,
    stats_schema: &StructType,
    stats_read: &[ColumnName],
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
    let DataType::Struct(add_type) = schema.field_at(&ColumnName::new(["add"]))?.data_type() else {
        return Err(KernelError::internal_error("Expected an action struct"));
    };
    // The stats are read leaf by leaf, so the required-column check leaves them out.
    let add_without_stats = StructType::try_new(
        add_type
            .fields()
            .filter(|field| field.name() != STATS_NAME)
            .cloned(),
    )?;
    let add_columns = add_files_schema_with(true, true);
    let mut rows = Vec::new();
    for relation in inputs.adds {
        ensure_input_columns(relation, &add_without_stats)?;
        // The add action has only the columns of the add files schema. Any other column fails, so
        // that no staged value is lost.
        if let Some(field) = relation
            .schema()
            .fields()
            .find(|field| !add_columns.contains(field.name()))
        {
            return Err(KernelError::schema(format!(
                "Staged add relation has column '{}', which is not in the add files schema",
                field.name()
            )));
        }
        let relation_schema = relation.schema();
        let DataType::Struct(relation_stats) = relation_schema
            .field(STATS_NAME)
            .ok_or_else(|| KernelError::schema("Staged add relation has no stats column"))?
            .data_type()
        else {
            return Err(KernelError::schema("Staged add stats must be a struct"));
        };
        let stats = read_stats(relation_stats, stats_schema, stats_read, &mut Vec::new())?;
        let add_value =
            Expression::struct_from([col!("path"), col!("size"), col!("modificationTime"), stats]);
        let add = PlanBuilder::relation_source(relation.clone());
        rows.push(input_row(&schema, add.clone(), "add", add_value)?);

        // An add without a clustering provider column has no provider.
        let provider = if relation.schema().contains("clusteringProvider") {
            col!("clusteringProvider")
        } else {
            null_lit(DataType::STRING)
        };
        rows.push(input_row(
            &schema,
            add,
            "add_clustering",
            Expression::struct_from([col!("path"), provider]),
        )?);
    }

    // Each staged file change as (relation, `change`, file ID column, value column).
    let mut file_changes = Vec::new();
    for relation in inputs.removes {
        ensure_input_columns(relation, &FILE_ID_SCHEMA)?;
        file_changes.push((relation, REMOVE_CHANGE, "file_id", None));
    }
    for (new_dvs, files) in inputs.dv_updates {
        ensure_input_columns(new_dvs, &DV_UPDATE_INPUT_SCHEMA)?;
        ensure_input_columns(files, &DV_UPDATE_FILES_INPUT_SCHEMA)?;
        file_changes.push((new_dvs, DV_UPDATE_CHANGE, "path", Some("deletionVector")));
        let unmatched = PlanBuilder::relation_source(new_dvs.clone()).anti_join(
            PlanBuilder::relation_source(files.clone()),
            [column_name!("path")],
            [column_name!("path")],
        )?;
        rows.push(input_row(
            &schema,
            unmatched,
            "dv_update_file",
            Expression::struct_from([col!("path"), lit(0i64)]),
        )?);

        // Every row of a file that the call has in `files` counts, so that a file with two rows
        // fails. Each row sets both fields, so the aggregate reads one file ID with its count.
        let existing_rows = PlanBuilder::relation_source(files.clone())
            .semi_join(
                PlanBuilder::relation_source(new_dvs.clone()),
                [column_name!("path")],
                [column_name!("path")],
            )?
            .aggregate_by([column_name!("path")], |aggs| {
                aggs.aggregate_as(Agg::count_star(), "existing_rows")
            })?
            .filter(Predicate::gt(col!("existing_rows"), lit(1i64)))?;
        rows.push(input_row(
            &schema,
            existing_rows,
            "dv_update_file",
            Expression::struct_from([col!("path"), col!("existing_rows")]),
        )?);
    }

    let mut counts = Vec::new();
    for relation in inputs.adds {
        counts.push(PlanBuilder::relation_source(relation.clone()).project(
            Expression::struct_from([
                col!("path"),
                col!("path"),
                null_lit(DataType::STRING),
                null_lit(DataType::STRING),
            ]),
            STAGED_FILE_IDS_SCHEMA.clone(),
        )?);
    }
    for (relation, change, id, value) in file_changes {
        let file_id = Expression::column([id]);
        let has_value = value.map_or(lit(true), |value| {
            Expression::from(Predicate::is_not_null(Expression::column([value])))
        });
        let staged_file = Expression::struct_from([file_id.clone(), lit(change), has_value]);
        let source = PlanBuilder::relation_source(relation.clone());
        rows.push(input_row(
            &schema,
            source.clone(),
            "staged_file",
            staged_file,
        )?);
        // The row counts the file ID in the column of its own change kind only.
        let count_columns = [REMOVE_CHANGE, DV_UPDATE_CHANGE].map(|kind| {
            if kind == change {
                file_id.clone()
            } else {
                null_lit(DataType::STRING)
            }
        });
        counts.push(
            source.project(
                Expression::struct_from(
                    [file_id, null_lit(DataType::STRING)]
                        .into_iter()
                        .chain(count_columns),
                ),
                STAGED_FILE_IDS_SCHEMA.clone(),
            )?,
        );
    }
    if !counts.is_empty() {
        let counts =
            PlanBuilder::union_all(counts)?.aggregate_by([column_name!("file_id")], |aggs| {
                aggs.count(column_name!("adds"))
                    .count(column_name!("removes"))
                    .count(column_name!("dv_updates"))
            })?;
        let count = Expression::struct_from([
            col!("file_id"),
            col!("adds"),
            col!("removes"),
            col!("dv_updates"),
        ]);
        rows.push(input_row(&schema, counts, "staged_file_count", count)?);
    }

    if rows.is_empty() {
        PlanBuilder::values(schema, vec![])
    } else {
        PlanBuilder::union_all(rows)
    }
}

/// Projects `plan` to an input row whose `slot` field is `value`. All other fields are null.
fn input_row(
    schema: &SchemaRef,
    plan: PlanBuilder,
    slot: &str,
    value: Expression,
) -> KernelResult<PlanBuilder> {
    plan.project(null_except(schema, &[(slot, value)]), schema.clone())
}

fn invalid_summary(message: impl AsRef<str>) -> KernelError {
    KernelError::internal_error(format!(
        "Invalid pre-commit validation result: {}",
        message.as_ref()
    ))
}

/// Reads the fixed summary projection in one visit, checking rules in selection order.
// Only column metadata needs a static lifetime. Getters stay borrowed inside `visit`, where error
// fields are copied into owned Scalars before constructing the error.
struct CheckResultVisitor<'a> {
    checks: &'a [Box<dyn DynStagedDataCheck>],
}

impl CheckResultVisitor<'_> {
    fn read<'a>(getter: &'a dyn GetData<'a>, data_type: &DataType) -> KernelResult<Scalar> {
        let value = match *data_type {
            DataType::STRING => getter
                .get_str(0, "check result")?
                .map(|value| Scalar::String(value.to_owned())),
            DataType::LONG => getter.get_long(0, "check result")?.map(Scalar::Long),
            DataType::BOOLEAN => getter.get_bool(0, "check result")?.map(Scalar::Boolean),
            _ => return Err(invalid_summary("Unsupported error-info field type")),
        };
        Ok(value.unwrap_or_else(|| Scalar::Null(data_type.clone())))
    }
}

impl RowVisitor for CheckResultVisitor<'_> {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        RESULT_COLUMNS.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        if row_count != 1 {
            return Err(invalid_summary("Expected one check result row"));
        }
        if getters.len() != RESULT_COLUMNS.as_ref().0.len() {
            return Err(invalid_summary("Missing check result fields"));
        }
        let (columns, _) = RESULT_COLUMNS.as_ref();
        let read = |column: ColumnName, data_type: &DataType| {
            let index = columns
                .iter()
                .position(|name| *name == column)
                .ok_or_else(|| {
                    invalid_summary(format!("Missing check result column '{column}'"))
                })?;
            Self::read(getters[index], data_type)
        };
        for check in self.checks {
            let valid_column = ColumnName::new([format!("{}{IS_VALID_SUFFIX}", check.name())]);
            match read(valid_column, &DataType::BOOLEAN)? {
                Scalar::Boolean(true) => continue,
                Scalar::Boolean(false) => (),
                _ => return Err(invalid_summary("Missing check validity")),
            }
            let error_name = format!("{}{ERROR_SUFFIX}", check.name());
            let schema = check.output_schema();
            let values = schema
                .fields()
                .map(|field| {
                    read(
                        ColumnName::new([error_name.as_str(), field.name()]),
                        field.data_type(),
                    )
                })
                .collect::<KernelResult<Vec<_>>>()?;
            let sample = StructData::try_new(schema, values)?;
            return Err(check.decode_error(sample)?);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
