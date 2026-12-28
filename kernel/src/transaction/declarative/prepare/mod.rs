//! Prepares commit action relations for declarative transactions.

#[cfg(test)]
mod tests;

use delta_kernel_derive::{ToSchema, TryFromStructData};

use crate::actions::{
    ADD_NAME, ADD_SCHEMA, COMMIT_INFO_NAME, DOMAIN_METADATA_NAME, DomainMetadata, METADATA_NAME,
    NUM_RECORDS, PROTOCOL_NAME, REMOVE_NAME, SET_TRANSACTION_NAME, TIGHT_BOUNDS, get_commit_schema,
};
use crate::expressions::{
    Expression, ExpressionStructPatchBuilder, Predicate, Scalar, UnaryExpressionOp, col,
    column_name, lit, null_lit,
};
use crate::plans::ir::nodes::Agg;
use crate::plans::{PlanBuilder, PlanExecutor, PlanExecutorExt, RelationRef};
use crate::row_tracking::{ROW_TRACKING_INITIAL_HIGH_WATER_MARK, RowTrackingDomainMetadata};
use crate::scan::log_replay::{
    BASE_ROW_ID_NAME, DEFAULT_ROW_COMMIT_VERSION_NAME, STATS_NAME, STATS_PARSED_NAME,
};
use crate::schema::{DataType, StructField, schema_ref};
use crate::transaction::actions::build_remove_action_projection;
use crate::transaction::{Declarative, NonfileCommitActions, Transaction};
use crate::{Engine, KernelError, KernelResult, Version, version_as_i64};

/// Ordered commit action relations and the domain changes they contain.
pub(super) struct CommitBatches {
    pub(super) actions: Vec<RelationRef>,
    pub(super) domain_metadata_changes: Vec<DomainMetadata>,
}

impl<S> Transaction<S, Declarative> {
    /// Retains the ordered action relations and returns their domain metadata changes.
    pub(super) fn assemble_commit_batches(
        &self,
        engine: &dyn Engine,
        executor: &dyn PlanExecutor,
        nonfile: &NonfileCommitActions,
        dv_updates: Option<&RelationRef>,
    ) -> KernelResult<CommitBatches> {
        if self.is_adaptive_metadata_enabled() {
            return Err(KernelError::unsupported(
                "Declarative adaptive metadata actions",
            ));
        }
        if self.engine_commit_info.is_some() {
            return Err(KernelError::unsupported(
                "EngineData commit info in declarative transactions",
            ));
        }

        let (row_tracking_info, watermark) =
            self.prepare_row_tracking(engine, executor, nonfile.commit_version)?;

        // Convert all staged changes into action relations
        let mut action_plans = Vec::new();
        let staged_adds = &self.staged_data_changes.add_files;
        if !staged_adds.is_empty() {
            action_plans.push(prepare_add_files(
                staged_adds,
                self.data_change,
                row_tracking_info.as_ref(),
            )?);
        }
        let domain_metadata_changes = self.generate_domain_metadata_actions(engine, watermark)?;
        action_plans.extend([
            actions_as_values(PROTOCOL_NAME, nonfile.protocol.clone())?,
            actions_as_values(METADATA_NAME, nonfile.metadata.clone())?,
            actions_as_values(
                SET_TRANSACTION_NAME,
                nonfile.set_transactions.iter().cloned(),
            )?,
            actions_as_values(
                DOMAIN_METADATA_NAME,
                domain_metadata_changes.iter().cloned(),
            )?,
        ]);
        for relation in &self.staged_data_changes.remove_files {
            let remove = build_remove_action_projection(
                self.commit_timestamp,
                self.data_change,
                relation.schema().contains(STATS_PARSED_NAME),
                false, // adaptive_metadata_enabled
            );
            let remove_plan = project_to_actions(
                PlanBuilder::relation_source(relation.clone()),
                REMOVE_NAME,
                remove,
            )?;
            action_plans.push(remove_plan);
        }

        if let Some(dv_updates) = dv_updates {
            action_plans.push(prepare_adds_removes_from_dv_updates(dv_updates)?);
        }

        // UnionAll can reorder rows, so keep CommitInfo in its own relation to be written first.
        let other_actions = PlanBuilder::union_all(action_plans)?.build_opt()?;
        let commit_info =
            actions_as_values(COMMIT_INFO_NAME, [nonfile.kernel_commit_info.clone()])?.build()?;
        let mut actions = vec![executor.execute_and_retain(COMMIT_INFO_NAME, commit_info)?];
        if let Some(plan) = other_actions {
            actions.push(executor.execute_and_retain("commit_actions", plan)?);
        }
        Ok(CommitBatches {
            actions,
            domain_metadata_changes,
        })
    }

    /// Prepares Kernel assignment and the row tracking domain update, if needed.
    fn prepare_row_tracking(
        &self,
        engine: &dyn Engine,
        executor: &dyn PlanExecutor,
        commit_version: Version,
    ) -> KernelResult<(Option<RowTrackingInfo>, Option<RowTrackingDomainMetadata>)> {
        if !self
            .effective_table_config
            .should_assign_fresh_row_tracking_metadata()
        {
            return Ok((None, None));
        }

        // TODO: Move the high-water mark computation into the pre-commit plan.
        let (info, watermark) =
            self.compute_high_watermark(engine, executor, version_as_i64(commit_version)?)?;
        let domain = match watermark {
            Some(mark) => Some(RowTrackingDomainMetadata::new(mark)),
            None if self.is_create_table() => Some(RowTrackingDomainMetadata::initial()),
            None => None,
        };
        Ok((info, domain))
    }

    /// Counts physical rows for Kernel assignment or takes the maximum fresh row ID supplied
    /// by the connector. Only Kernel assignment needs a starting ID for the prefix sum.
    fn compute_high_watermark(
        &self,
        engine: &dyn Engine,
        executor: &dyn PlanExecutor,
        commit_version: i64,
    ) -> KernelResult<(Option<RowTrackingInfo>, Option<i64>)> {
        let staged_adds = &self.staged_data_changes.add_files;
        if staged_adds.is_empty() {
            return Ok((None, None));
        }
        let inputs = staged_adds
            .iter()
            .cloned()
            .map(PlanBuilder::relation_source);
        let adds = PlanBuilder::union_all(inputs)?;
        let aggregate = |input: PlanBuilder, op: Agg| -> KernelResult<Option<i64>> {
            let plan = input
                .aggregate_ungrouped(|agg| agg.count_star().aggregate_as(op, "value"))?
                .build()?;
            let RowTrackingAggregate { count, value } = executor.execute_plan_into(plan)?;
            if count == 0 {
                return Ok(None);
            }
            value
                .map(Some)
                .ok_or_else(|| KernelError::internal_error("Missing row tracking aggregate"))
        };

        let assign_row_ids = !self.has_staged_row_tracking_values();
        if assign_row_ids {
            let Some(num_records) = aggregate(adds, Agg::sum(column_name!("stats", NUM_RECORDS)))?
            else {
                return Ok((None, None));
            };
            // TODO: Read domain metadata through declarative plans.
            let previous = self
                .read_row_tracking_high_water_mark(engine)?
                .unwrap_or(ROW_TRACKING_INITIAL_HIGH_WATER_MARK);
            let info = RowTrackingInfo {
                first_row_id: previous.checked_add(1).ok_or_else(row_id_overflow)?,
                commit_version,
            };
            let watermark = previous
                .checked_add(num_records)
                .ok_or_else(row_id_overflow)?;
            Ok((Some(info), Some(watermark)))
        } else {
            // Only nonempty fresh ranges advance the mark. Subtract before adding so that a
            // single row with baseRowId = LONG_MAX is representable.
            let num_records = col!("stats", NUM_RECORDS);
            let last_id = col!(BASE_ROW_ID_NAME) + (num_records.clone() - lit(1i64));
            let ranges = adds
                .filter(Predicate::and(
                    col!(DEFAULT_ROW_COMMIT_VERSION_NAME).eq(lit(commit_version)),
                    num_records.gt(lit(0i64)),
                ))?
                .project(
                    Expression::struct_from([last_id]),
                    schema_ref! { nullable "lastId": LONG },
                )?;
            let watermark = aggregate(ranges, Agg::max(column_name!("lastId")))?;
            Ok((None, watermark))
        }
    }
}

// Converts scalar actions (with the given field name) into a Values plan
fn actions_as_values(
    name: &str,
    actions: impl IntoIterator<Item = impl Into<Scalar>>,
) -> KernelResult<PlanBuilder> {
    let schema = get_commit_schema();
    let index = schema.index_of(name).ok_or_else(|| {
        KernelError::internal_error(format!("Missing commit action field {name}"))
    })?;
    let null_row: Vec<_> = schema
        .fields()
        .map(|field| Scalar::null(field.data_type().clone()))
        .collect();
    let rows = actions
        .into_iter()
        .map(|action| {
            let mut row = null_row.clone();
            row[index] = action.into();
            row
        })
        .collect();
    PlanBuilder::values(schema.clone(), rows)
}

// Projects the input actions (with the given name) into the actions schema
fn project_to_actions(
    input: PlanBuilder,
    name: &str,
    action: Expression,
) -> KernelResult<PlanBuilder> {
    let schema = get_commit_schema();
    let columns = schema.fields().map(|field| {
        if field.name() == name {
            action.clone()
        } else {
            null_lit(field.data_type().clone())
        }
    });
    input.project(Expression::struct_from(columns), schema.clone())
}

#[derive(ToSchema, TryFromStructData)]
struct RowTrackingAggregate {
    count: i64,
    value: Option<i64>,
}

struct RowTrackingInfo {
    first_row_id: i64,
    commit_version: i64,
}

const ROW_OFFSET: &str = "rowIdOffset";

fn prepare_add_files(
    staged_adds: &[RelationRef],
    data_change: bool,
    row_tracking_info: Option<&RowTrackingInfo>,
) -> KernelResult<PlanBuilder> {
    // Assumes all staged actions have already been validated by pre-commit checks (e.g.
    // non-negative num_records, partition values, clusteringProvider, etc.).
    let inputs = staged_adds
        .iter()
        .cloned()
        .map(PlanBuilder::relation_source);
    let mut adds = PlanBuilder::union_all(inputs)?;
    let (base_row_id, commit_version) = match row_tracking_info {
        Some(info) => {
            adds = adds.prefix_sum(column_name!("stats", NUM_RECORDS), ROW_OFFSET, None)?;
            (
                lit(info.first_row_id) + col!(ROW_OFFSET),
                lit(info.commit_version),
            )
        }
        // Preserve the row tracking fields pre-assigned by the connector.
        None if adds.schema().contains(BASE_ROW_ID_NAME) => (
            col!(BASE_ROW_ID_NAME),
            col!(DEFAULT_ROW_COMMIT_VERSION_NAME),
        ),
        None => (null_lit(DataType::LONG), null_lit(DataType::LONG)),
    };
    let add = Expression::struct_from(ADD_SCHEMA.fields().map(
        |field| match field.name().as_str() {
            "dataChange" => lit(data_change),
            "stats" => Expression::unary(UnaryExpressionOp::TO_JSON, col!("stats")),
            "deletionVector" => null_lit(field.data_type().clone()),
            "baseRowId" => base_row_id.clone(),
            "defaultRowCommitVersion" => commit_version.clone(),
            name if adds.schema().contains(name) => Expression::column([name]),
            _ => null_lit(field.data_type().clone()),
        },
    ));
    project_to_actions(adds, ADD_NAME, add)
}

fn prepare_adds_removes_from_dv_updates(dv_updates: &RelationRef) -> KernelResult<PlanBuilder> {
    let widened = PlanBuilder::relation_source(dv_updates.clone()).project_patch(|patch| {
        patch
            .drop_if_exists_at([ADD_NAME, STATS_NAME], TIGHT_BOUNDS)
            .append_at(
                [ADD_NAME, STATS_NAME],
                StructField::nullable(TIGHT_BOUNDS, DataType::BOOLEAN),
                lit(false),
            )
    })?;
    let serialize_stats = |action: &str| {
        Expression::struct_patch(ExpressionStructPatchBuilder::new_nested([action]).replace(
            STATS_NAME,
            Expression::unary(
                UnaryExpressionOp::TO_JSON,
                Expression::column([action, STATS_NAME]),
            ),
        ))
    };
    let add = serialize_stats(ADD_NAME)?;
    let remove = serialize_stats(REMOVE_NAME)?;
    let schema = get_commit_schema();
    let columns = schema.fields().map(|field| match field.name().as_str() {
        ADD_NAME => add.clone(),
        REMOVE_NAME => remove.clone(),
        _ => null_lit(field.data_type().clone()),
    });
    widened.project(Expression::struct_from(columns), schema.clone())
}

fn row_id_overflow() -> KernelError {
    KernelError::invalid_transaction_state("Assigning fresh row IDs would overflow LONG")
}
