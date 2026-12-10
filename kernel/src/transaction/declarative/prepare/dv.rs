//! Resolves each staged descriptor against the scan supplied by the same staging call.

use crate::KernelResult;
use crate::actions::{ADD_SCHEMA, REMOVE_SCHEMA, TIGHT_BOUNDS};
use crate::expressions::{
    ColumnName, Expression, Predicate, UnaryExpressionOp, col, column_name, lit, null_lit,
};
use crate::plans::{PlanBuilder, PlanExecutor, RelationRef};
use crate::scan::log_replay::{STATS_NAME, STATS_PARSED_NAME};
use crate::schema::{DataType, StructField, StructType, schema_ref};
use crate::transaction::actions::{build_dv_add_projection, build_remove_action_projection};
use crate::transaction::{Declarative, Transaction};

impl<S> Transaction<S, Declarative> {
    pub(in crate::transaction::declarative) fn prepare_dv_updates(
        &self,
        executor: &dyn PlanExecutor,
    ) -> KernelResult<Option<RelationRef>> {
        if self.staged_data_changes.dv_updates.is_empty() {
            return Ok(None);
        }
        self.ensure_deletion_vectors_enabled()?;
        let stats = DataType::from(self.stats_schema()?);
        let pairs = schema_ref! {
            nullable "add": (nullable_action(&ADD_SCHEMA)?),
            nullable "remove": (nullable_action(&REMOVE_SCHEMA)?),
            nullable "stats": (stats.clone()),
            nullable "matchError": STRING,
        };
        let mut branches = Vec::new();
        for (requests, files) in &self.staged_data_changes.dv_updates {
            let requests = PlanBuilder::relation_source(requests.clone());
            let files = PlanBuilder::relation_source(files.clone());
            let keys = [column_name!("path")];
            let invalid_path = Predicate::or(col!("path").is_null(), col!("path").eq(lit("")));
            let invalid_requests = requests.clone().filter(invalid_path.clone())?;
            let requests = requests.filter(Predicate::not(invalid_path))?;
            let selected = files.semi_join(requests.clone(), keys.clone(), keys.clone())?;
            let duplicates = PlanBuilder::union_all([
                duplicate_paths(requests.clone())?,
                duplicate_paths(selected.clone())?,
            ])?;
            let missing =
                requests
                    .clone()
                    .anti_join(selected.clone(), keys.clone(), keys.clone())?;
            for (invalid, reason) in [
                (
                    duplicates.clone(),
                    "Duplicate file path in deletion vector transaction",
                ),
                (missing, "Missing scan file for a deletion vector update"),
                (
                    invalid_requests,
                    "Invalid deletion vector descriptor or path",
                ),
            ] {
                branches.push(invalid.project(
                    Expression::struct_from(pairs.fields().map(|field| {
                        if field.name() == "matchError" {
                            lit(reason)
                        } else {
                            null_lit(field.data_type().clone())
                        }
                    })),
                    pairs.clone(),
                )?);
            }
            // InnerJoin has a uniqueness precondition. Keep ambiguous keys solely in the
            // diagnostic branch, including when an executor does not check that precondition.
            let selected = selected.anti_join(duplicates.clone(), keys.clone(), keys.clone())?;
            let requests = requests.anti_join(duplicates, keys.clone(), keys.clone())?;
            let build_schema = schema_ref! {
                nullable "requestPath": STRING,
                (StructField::nullable("newDeletionVector", requests.schema().field_at(&column_name!("deletionVector"))?.data_type().clone())),
            };
            let requests = requests.project(
                Expression::struct_from([col!("path"), col!("deletionVector")]),
                build_schema,
            )?;
            let joined = selected.inner_join(requests, keys, [column_name!("requestPath")])?;
            // Capture the Remove's original stats in the same projection that widens the Add.
            let to_json = || Expression::unary(UnaryExpressionOp::TO_JSON, col!(STATS_PARSED_NAME));
            let joined = joined.project_patch(|patch| {
                patch
                    .drop_if_exists(STATS_NAME)
                    .append(
                        StructField::nullable(STATS_NAME, DataType::STRING),
                        to_json(),
                    )
                    .drop_if_exists_at([STATS_PARSED_NAME], TIGHT_BOUNDS)
                    .append_at(
                        [STATS_PARSED_NAME],
                        StructField::nullable(TIGHT_BOUNDS, DataType::BOOLEAN),
                        lit(false),
                    )
            })?;
            let add =
                build_dv_add_projection(self.data_change, col!("newDeletionVector"), to_json());
            let remove = build_remove_action_projection(
                self.commit_timestamp,
                self.data_change,
                false,
                false,
            );
            let validation = validation_stats(
                column_name!(STATS_PARSED_NAME),
                joined
                    .schema()
                    .field(STATS_PARSED_NAME)
                    .map(StructField::data_type),
                &stats,
            );
            branches.push(joined.project(
                Expression::struct_from([add, remove, validation, null_lit(DataType::STRING)]),
                pairs.clone(),
            )?);
        }
        let plan = PlanBuilder::union_all(branches)?.build()?;
        executor.execute_and_retain("dv_updates", plan).map(Some)
    }
}

fn duplicate_paths(input: PlanBuilder) -> KernelResult<PlanBuilder> {
    input
        .aggregate_by([column_name!("path")], |agg| agg.count_star())?
        .filter(col!("count").gt(lit(1i64)))?
        .project(
            Expression::struct_from([col!("path")]),
            schema_ref! { nullable "path": STRING },
        )
}

fn nullable_action(schema: &StructType) -> KernelResult<StructType> {
    StructType::try_new(
        schema
            .fields()
            .map(|field| StructField::nullable(field.name(), field.data_type().clone())),
    )
}

// Staging calls may supply different physical stats schemas. Only the shared pre-commit checks
// need the transaction's field layout. Omitted statistics appear as NULL to those checks.
fn validation_stats(path: ColumnName, source: Option<&DataType>, target: &DataType) -> Expression {
    match (source, target) {
        (Some(DataType::Struct(source)), DataType::Struct(target)) => {
            let fields = target.fields().map(|field| {
                let child = path.join(&ColumnName::new([field.name()]));
                validation_stats(
                    child,
                    source.field(field.name()).map(StructField::data_type),
                    field.data_type(),
                )
            });
            Expression::struct_with_nullability_from(
                fields,
                Expression::from(Predicate::is_not_null(path.clone())),
            )
        }
        (Some(source), target) if source == target => Expression::from(path),
        _ => null_lit(target.clone()),
    }
}
