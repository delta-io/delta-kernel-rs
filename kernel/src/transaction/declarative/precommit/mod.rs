//! Validates staged file actions for a declarative transaction.
//!
//! The main components of this module are:
//!
//! 1. A shared plan builder ([`build_plan`]) which unions staged inputs and feeds them to checks.
//! 2. Checks ([`StagedDataCheck`]) which read the shared input schema and fill fixed result slots
//!    declared in [`CheckResults`]. A row-level check returns [`CheckPlan::PerRow`] with one error
//!    expression per row. A grouped check returns [`CheckPlan::Grouped`] with a stream of errors
//!    for row patterns spanning multiple staged rows.
//! 3. A shared validation function ([`validate_result`]) which interprets the typed summary using
//!    the selected checks.
//!
//! ## Core Plan Shape
//!
//! The pre-commit validation plan has the following shape:
//!
//! 1. Validate staged schemas and select common input fields plus the table's statistics subtree,
//!    then UNION staged adds and removes into a single input stream.
//! 2. PROJECT a nullable error struct for each row-level check, using its per-row expression. Each
//!    grouped check stream is projected into its own slot with a null error struct in every other
//!    slot. Disabled checks retain their result slots with a null error struct.
//! 3. UNION the per-row stream with the grouped streams.
//! 4. AGGREGATE into a single summary row, taking the FIRST_NON_NULL error struct for each check.
//!
//! The plan output is decoded into [`CheckResults`]. A null error struct means the check passed;
//! a present error struct means it failed, even when all its fields are null. [`validate_result`]
//! examines the summary in selected-check order and returns the first failing check's error.

mod checks;

use std::sync::{Arc, LazyLock};

pub(super) use checks::{
    AddFileFieldsCheck, AddRemoveDeletionVectorCheck, AppendOnlyCheck, ClusteringStatsCheck,
    DuplicateFileActionCheck, NumRecordsCheck, PartitionValuesCheck, RemoveFileFieldsCheck,
};
use checks::{
    AddFileFieldsError, AddRemoveDeletionVectorError, AppendOnlyError, ClusteringStatsError,
    DuplicateFileActionError, NumRecordsError, PartitionValuesError, RemoveFileFieldsError,
};
use delta_kernel_derive::{ToSchema, TryFromStructData};

use crate::expressions::{ColumnName, Expression, StructData, col, null_lit};
use crate::plans::ir::nodes::{Agg, Aggregate};
use crate::plans::{Plan, PlanBuilder, RelationRef};
use crate::schema::compare::SchemaComparison;
use crate::schema::{DataType, SchemaRef, StructField, StructType, ToSchema, lazy_schema_ref};
use crate::struct_patch::StructPatchBuilder;
use crate::{KernelError, KernelResult};

/// Checks selected from the transaction's effective configuration, in validation order.
pub(super) type CheckList = Vec<Box<dyn DynStagedDataCheck>>;

/// One optional failure per check; several checks may fail in the same summary.
#[derive(ToSchema, TryFromStructData)]
pub(super) struct CheckResults {
    add_fields: Option<AddFileFieldsError>,
    remove_fields: Option<RemoveFileFieldsError>,
    duplicate_file_actions: Option<DuplicateFileActionError>,
    add_remove_deletion_vectors: Option<AddRemoveDeletionVectorError>,
    partition_values: Option<PartitionValuesError>,
    append_only: Option<AppendOnlyError>,
    num_records: Option<NumRecordsError>,
    clustering_stats: Option<ClusteringStatsError>,
}

/// How a check contributes to the pre-commit summary over the shared input schema.
pub(super) enum CheckPlan {
    /// One error expression evaluated per input row.
    PerRow(Expression),
    /// One grouped result stream over the shared input, holding one row per offending group with
    /// the check's error struct fields at the top level. [`build_plan`] wraps the stream into the
    /// [`CheckResults`] layout.
    Grouped(PlanBuilder),
}

/// Defines a pre-commit rule over the shared input schema.
///
/// Every check fills one slot in [`CheckResults`], named by its [`NAME`](Self::NAME). A row-level
/// check projects a null error struct for a passing row and a present error struct for a failing
/// row, even when all error fields are null. A grouped check emits one present error struct per
/// offending group. The summary's FIRST_NON_NULL aggregate materializes one failing sample per
/// check either way.
///
/// A check's inputs must be present in [`INPUT_SCHEMA`].
pub(super) trait StagedDataCheck {
    /// Typed details from a failing row or group, with conversion and schema derived from its
    /// fields.
    type ErrorInfo: TryFrom<StructData, Error = KernelError> + ToSchema;

    /// The camelCase schema field name in [`CheckResults`].
    const NAME: &'static str;
    /// Builds this check's contribution to the summary over the shared input schema.
    fn check_plan(&self, input: &PlanBuilder) -> KernelResult<CheckPlan>;
    /// Constructs an error from this check's typed failure payload.
    fn build_error(sample: &Self::ErrorInfo) -> KernelResult<KernelError>;
    /// Selects this check's typed failure payload.
    fn slot(results: &CheckResults) -> Option<&Self::ErrorInfo>;
}

/// Provides a dyn-compatible interface for selecting and projecting typed checks.
pub(super) trait DynStagedDataCheck {
    /// Returns this check's camelCase schema field name in [`CheckResults`].
    fn name(&self) -> &'static str;
    /// Builds this check's contribution to the summary over the shared input schema.
    fn check_plan(&self, input: &PlanBuilder) -> KernelResult<CheckPlan>;
    /// Builds an error from this check's selected payload.
    fn error(&self, results: &CheckResults) -> KernelResult<Option<KernelError>>;
}

impl<C: StagedDataCheck> DynStagedDataCheck for C {
    fn name(&self) -> &'static str {
        C::NAME
    }

    fn check_plan(&self, input: &PlanBuilder) -> KernelResult<CheckPlan> {
        C::check_plan(self, input)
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
    let plans = checks
        .iter()
        .map(|check| Ok((check.name(), check.check_plan(&input)?)))
        .collect::<KernelResult<Vec<_>>>()?;
    let expressions =
        schema.fields().map(
            |field| match plans.iter().find(|(name, _)| *name == field.name()) {
                Some((_, CheckPlan::PerRow(expression))) => expression.clone(),
                Some((_, CheckPlan::Grouped(_))) | None => null_lit(field.data_type().clone()),
            },
        );
    let mut streams = vec![input.project(Expression::struct_from(expressions), schema.clone())?];
    for (name, plan) in plans {
        if let CheckPlan::Grouped(stream) = plan {
            streams.push(project_results(stream, name, schema)?);
        }
    }
    let input = PlanBuilder::union_all(streams)?;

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
    let add_row = Expression::struct_from([
        Expression::struct_from([
            col!("path"),
            col!("partitionValues"),
            col!("size"),
            col!("modificationTime"),
            col!("stats"),
        ]),
        null_lit(remove_type.clone()),
    ]);
    let remove_row = Expression::struct_from([
        null_lit(add_type.clone()),
        Expression::struct_from([
            col!("path"),
            col!("size"),
            Expression::struct_from([
                col!("deletionVector.storageType"),
                col!("deletionVector.pathOrInlineDv"),
                col!("deletionVector.offset"),
            ]),
        ]),
    ]);
    let mut inputs = Vec::new();
    for (relations, row, data_type) in [
        (adds, add_row, add_type),
        (removes, remove_row, remove_type),
    ] {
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
            inputs.push(
                PlanBuilder::relation_source(relation.clone())
                    .project(row.clone(), schema.clone())?,
            );
        }
    }
    if inputs.is_empty() {
        PlanBuilder::values(schema, vec![])
    } else {
        PlanBuilder::union_all(inputs)
    }
}

/// Projects a grouped result stream into the [`CheckResults`] layout, filling `name`'s slot with
/// the stream's error struct columns and leaving a null error struct in every other slot.
fn project_results(
    stream: PlanBuilder,
    name: &'static str,
    schema: &SchemaRef,
) -> KernelResult<PlanBuilder> {
    let Some(field) = schema.field(name) else {
        return Err(invalid_summary(format!("Unknown check: {name:?}")));
    };
    let DataType::Struct(error_type) = field.data_type() else {
        return Err(KernelError::internal_error("Expected an error struct slot"));
    };
    let error = Expression::struct_from(
        error_type
            .fields()
            .map(|child| Expression::column(ColumnName::new([child.name()]))),
    );
    let expressions = schema.fields().map(|slot| {
        if slot.name() == name {
            error.clone()
        } else {
            null_lit(slot.data_type().clone())
        }
    });
    stream.project(Expression::struct_from(expressions), schema.clone())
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
        // The identity fields are nullable because a null deletionVector materializes with null
        // children, and batch construction rejects nulls under non-nullable fields.
        nullable "deletionVector": {
            nullable "storageType": STRING,
            nullable "pathOrInlineDv": STRING,
            nullable "offset": INTEGER,
        },
    },
};

#[cfg(test)]
mod tests;
