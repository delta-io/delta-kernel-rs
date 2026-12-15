//! Validates staged file actions for a declarative transaction.
//!
//! The main components of this module are:
//!
//! 1. A shared plan builder ([`build_plan`]) which unions staged inputs and feeds them to checks.
//! 2. Row-level checks ([`StagedDataCheck`]) which read the shared input schema and project errors
//!    into fixed result slots declared in [`CheckResults`].
//! 3. A shared validation function ([`validate_result`]) which interprets the typed summary using
//!    the selected checks.
//!
//! ## Core Plan Shape
//!
//! The pre-commit validation plan has the following shape:
//!
//! 1. Validate staged schemas and select common input fields plus the table's statistics subtree,
//!    then UNION staged adds and removes into a single input stream.
//! 2. PROJECT a nullable error struct for each check, using its `project_error` expression.
//!    Disabled checks retain their result slots with a null error struct.
//! 3. AGGREGATE into a single summary row, taking the FIRST_NON_NULL error struct for each check.
//!
//! The plan output is decoded into [`CheckResults`]. A null error struct means the check passed;
//! a present error struct means it failed, even when all its fields are null. [`validate_result`]
//! examines the summary in selected-check order and returns the first failing check's error.

mod checks;

use std::sync::{Arc, LazyLock};

pub(super) use checks::{
    AddFileFieldsCheck, AppendOnlyCheck, ClusteringStatsCheck, NoClusteringProviderCheck,
    NumRecordsCheck, PartitionValuesCheck, RemoveFileFieldsCheck,
};
use checks::{
    AddFileFieldsError, AppendOnlyError, ClusteringStatsError, NoClusteringProviderError,
    NumRecordsError, PartitionValuesError, RemoveFileFieldsError,
};
use delta_kernel_derive::{ToSchema, TryFromStructData};

use crate::expressions::{ColumnName, Expression, StructData, null_lit};
use crate::plans::ir::nodes::{Agg, Aggregate};
use crate::plans::{Plan, PlanBuilder, RelationRef};
use crate::scan::log_replay::CLUSTERING_PROVIDER_NAME;
use crate::schema::compare::SchemaComparison;
use crate::schema::{DataType, SchemaRef, StructField, StructType, ToSchema, lazy_schema_ref};
use crate::struct_patch::StructPatchBuilder;
use crate::transaction::optional_add_files_field_names;
use crate::{KernelError, KernelResult};

/// Checks selected from the transaction's effective configuration, in validation order.
pub(super) type CheckList = Vec<Box<dyn DynStagedDataCheck>>;

/// One optional failure per check; several checks may fail in the same summary.
#[derive(ToSchema, TryFromStructData)]
pub(super) struct CheckResults {
    add_fields: Option<AddFileFieldsError>,
    remove_fields: Option<RemoveFileFieldsError>,
    partition_values: Option<PartitionValuesError>,
    no_clustering_provider: Option<NoClusteringProviderError>,
    append_only: Option<AppendOnlyError>,
    num_records: Option<NumRecordsError>,
    clustering_stats: Option<ClusteringStatsError>,
}

/// Defines a row-level pre-commit rule over the shared input schema.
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
    checks: &[Box<dyn DynStagedDataCheck>],
    stats_schema: &StructType,
) -> KernelResult<Plan> {
    if checks.is_empty() {
        return Err(KernelError::internal_error(
            "Pre-commit validation requires checks",
        ));
    }
    let input = build_input(adds, removes, stats_schema)?;

    let schema = CheckResults::schema_ref();
    for check in checks {
        schema
            .field_at(&ColumnName::new([check.name()]))
            .map_err(|_| invalid_summary(format!("Unknown check: {:?}", check.name())))?;
    }
    let expressions = schema.fields().map(|field| {
        checks
            .iter()
            .find(|check| check.name() == field.name())
            .map(|check| check.project_error())
            .unwrap_or_else(|| null_lit(field.data_type().clone()))
    });
    let input = input.project(Expression::struct_from(expressions), schema.clone())?;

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

fn build_input(
    adds: &[RelationRef],
    removes: &[RelationRef],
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
    let (DataType::Struct(add_fields), DataType::Struct(remove_fields)) = (add_type, remove_type)
    else {
        return Err(KernelError::internal_error("Expected an action struct"));
    };
    let mut inputs = Vec::new();
    for relation in adds {
        let row = Expression::struct_from([
            project_action(relation, add_fields),
            null_lit(remove_type.clone()),
        ]);
        inputs.push(relation_input(
            relation,
            row,
            add_fields,
            &optional_add_files_field_names(),
            &schema,
        )?);
    }
    for relation in removes {
        let row = Expression::struct_from([
            null_lit(add_type.clone()),
            project_action(relation, remove_fields),
        ]);
        inputs.push(relation_input(relation, row, remove_fields, &[], &schema)?);
    }
    if inputs.is_empty() {
        PlanBuilder::values(schema, vec![])
    } else {
        PlanBuilder::union_all(inputs)
    }
}

/// Projects each action field from the relation. A field the relation omits projects NULL.
fn project_action(relation: &RelationRef, action: &StructType) -> Expression {
    Expression::struct_from(action.fields().map(|field| {
        if relation.schema().contains(field.name()) {
            Expression::column([field.name()])
        } else {
            null_lit(field.data_type().clone())
        }
    }))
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

/// Common action fields. Plan construction replaces `add.stats` with the table's statistics schema.
static INPUT_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    nullable "add": {
        nullable "path": STRING,
        nullable "partitionValues": { STRING => nullable STRING },
        nullable "size": LONG,
        nullable "modificationTime": LONG,
        nullable "stats": { nullable "numRecords": LONG },
        nullable CLUSTERING_PROVIDER_NAME: STRING,
    },
    nullable "remove": {
        nullable "path": STRING,
        nullable "size": LONG,
    },
};

#[cfg(test)]
mod tests;
