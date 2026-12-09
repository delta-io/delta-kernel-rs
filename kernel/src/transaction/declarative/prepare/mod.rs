//! Prepares commit action relations for declarative transactions.

#[cfg(test)]
mod tests;

use std::sync::Arc;

use delta_kernel_derive::{ToSchema, TryFromStructData};

use crate::actions::{
    ADD_NAME, ADD_SCHEMA, COMMIT_INFO_NAME, CommitInfo, DOMAIN_METADATA_NAME, DomainMetadata,
    METADATA_NAME, NUM_RECORDS, PROTOCOL_NAME, REMOVE_NAME, SET_TRANSACTION_NAME,
    get_commit_schema,
};
use crate::expressions::{Expression, Scalar, UnaryExpressionOp, col, column_name, lit, null_lit};
use crate::plans::ir::nodes::Agg;
use crate::plans::{PlanBuilder, PlanExecutorExt, RelationRef, ScopedPlanExecutor};
use crate::row_tracking::{ROW_TRACKING_INITIAL_HIGH_WATER_MARK, RowTrackingDomainMetadata};
use crate::scan::log_replay::STATS_PARSED_NAME;
use crate::schema::{DataType, SchemaRef, SchemaStructPatchBuilder, StructField, schema_ref};
use crate::transaction::actions::build_remove_action_projection;
use crate::transaction::commit_info::{
    commit_info_patch, merge_engine_tags, require_single_commit_info_row,
};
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
        executor: &dyn ScopedPlanExecutor,
        nonfile: &NonfileCommitActions,
    ) -> KernelResult<CommitBatches> {
        if !self.staged_data_changes.dv_updates.is_empty() {
            return Err(KernelError::unsupported("Declarative DV update actions"));
        }
        if self.is_adaptive_metadata_enabled() {
            return Err(KernelError::unsupported(
                "Declarative adaptive metadata actions",
            ));
        }
        if self.engine_commit_info.is_some() {
            return Err(KernelError::unsupported(
                "EngineData commit info from the transaction builder in declarative transactions",
            ));
        }

        // Prepare row tracking metadata
        let row_tracking_info =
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
        let domain_metadata_changes = self.generate_domain_metadata_actions(
            engine,
            row_tracking_info.map(|info| info.watermark),
        )?;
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

        // UnionAll can reorder rows, so keep CommitInfo in its own relation to be written first.
        let mut other_actions = PlanBuilder::union_all(action_plans)?;
        let (commit_info, action_schema) = self.prepare_commit_info(executor, nonfile)?;
        if self.staged_data_changes.commit_info.is_some() {
            let columns = action_schema.fields().map(|field| {
                if field.name() == COMMIT_INFO_NAME {
                    null_lit(field.data_type().clone())
                } else {
                    Expression::column([field.name().as_str()])
                }
            });
            other_actions =
                other_actions.project(Expression::struct_from(columns), action_schema)?;
        }
        let mut actions =
            vec![executor.execute_and_retain(COMMIT_INFO_NAME, commit_info.build()?)?];
        if let Some(plan) = other_actions.build_opt()? {
            actions.push(executor.execute_and_retain("commit_actions", plan)?);
        }
        Ok(CommitBatches {
            actions,
            domain_metadata_changes,
        })
    }

    fn prepare_commit_info(
        &self,
        executor: &dyn ScopedPlanExecutor,
        nonfile: &NonfileCommitActions,
    ) -> KernelResult<(PlanBuilder, SchemaRef)> {
        let Some(relation) = &self.staged_data_changes.commit_info else {
            let plan = actions_as_values(COMMIT_INFO_NAME, [nonfile.kernel_commit_info.clone()])?;
            return Ok((plan, get_commit_schema().clone()));
        };
        let mut commit_info = nonfile.kernel_commit_info.clone();
        read_commit_info_tags(executor, relation, &mut commit_info)?;
        let (info_schema, patch) = commit_info_patch(relation.schema(), commit_info)?;
        let action_schema = Arc::new(
            SchemaStructPatchBuilder::new()
                .replace(
                    COMMIT_INFO_NAME,
                    StructField::nullable(COMMIT_INFO_NAME, info_schema),
                )
                .build(get_commit_schema())?,
        );
        let columns = action_schema.fields().map(|field| {
            if field.name() == COMMIT_INFO_NAME {
                patch.clone()
            } else {
                Arc::new(null_lit(field.data_type().clone()))
            }
        });
        let plan = PlanBuilder::relation_source(relation.clone())
            .project(Expression::struct_from(columns), action_schema.clone())?;
        Ok((plan, action_schema))
    }

    fn prepare_row_tracking(
        &self,
        engine: &dyn Engine,
        executor: &dyn ScopedPlanExecutor,
        commit_version: Version,
    ) -> KernelResult<Option<RowTrackingInfo>> {
        if !self
            .effective_table_config
            .should_assign_fresh_row_tracking_metadata()
        {
            return Ok(None);
        }

        // TODO: Move the record-count aggregation into the pre-commit plan.
        let num_records = if let Some(num_records) =
            count_add_records(executor, &self.staged_data_changes.add_files)?
        {
            num_records
        } else if self.is_create_table() {
            // Initialize the row-tracking domain for an empty create.
            0
        } else {
            return Ok(None);
        };
        // TODO: Read domain metadata through declarative plans instead of imperative helper
        let watermark = self
            .read_row_tracking_high_water_mark(engine)?
            .unwrap_or(ROW_TRACKING_INITIAL_HIGH_WATER_MARK);
        let first_row_id = watermark.checked_add(1).ok_or_else(row_id_overflow)?;
        let new_watermark = watermark
            .checked_add(num_records)
            .ok_or_else(row_id_overflow)?;
        Ok(Some(RowTrackingInfo {
            first_row_id,
            commit_version: version_as_i64(commit_version)?,
            watermark: RowTrackingDomainMetadata::new(new_watermark),
        }))
    }
}

fn read_commit_info_tags(
    executor: &dyn ScopedPlanExecutor,
    relation: &RelationRef,
    commit_info: &mut CommitInfo,
) -> KernelResult<()> {
    let source = PlanBuilder::relation_source(relation.clone());
    let has_tags = relation.schema().contains("tags");
    let plan = if has_tags {
        let schema = schema_ref! {
            ..(relation.schema().fields().filter(|field| field.name() == "tags")),
        };
        source.project(Expression::struct_from([col!("tags")]), schema)?
    } else {
        source.project(
            Expression::struct_from([lit(1_i64)]),
            schema_ref! { not_null "row": LONG },
        )?
    };
    let mut row_count = 0usize;
    let mut single_row = None;
    for batch in executor.execute_plan(plan.build()?)?.into_data()? {
        let batch = batch?;
        row_count = row_count.saturating_add(batch.len());
        if has_tags && batch.len() == 1 && row_count == 1 {
            single_row = Some(batch);
        }
    }
    require_single_commit_info_row(row_count)?;
    if let Some(batch) = single_row {
        merge_engine_tags(commit_info, batch.as_ref(), relation.schema())?;
    }
    Ok(())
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

struct RowTrackingInfo {
    first_row_id: i64,
    commit_version: i64,
    watermark: RowTrackingDomainMetadata,
}

const ROW_OFFSET: &str = "rowIdOffset";

fn prepare_add_files(
    staged_adds: &[RelationRef],
    data_change: bool,
    row_tracking_info: Option<&RowTrackingInfo>,
) -> KernelResult<PlanBuilder> {
    // Assumes all staged actions have already been validated by pre-commit checks (e.g.
    // non-negative num_records, partition values, clusteringProvider, etc.).
    // TODO: Add additional pre-commit checks to cover all of the above.
    let inputs = staged_adds
        .iter()
        .cloned()
        .map(PlanBuilder::relation_source);
    let mut adds = PlanBuilder::union_all(inputs)?;
    let (base_row_id, commit_version) = match row_tracking_info {
        Some(info) => {
            // TODO(#4390): Preserve row-tracking metadata when recommitting an active file.
            adds = adds.prefix_sum(column_name!("stats", NUM_RECORDS), ROW_OFFSET, None)?;
            (
                lit(info.first_row_id) + col!(ROW_OFFSET),
                lit(info.commit_version),
            )
        }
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

/// Returns the total physical rows across all staged adds, or None when there are no adds.
fn count_add_records(
    executor: &dyn ScopedPlanExecutor,
    staged_adds: &[RelationRef],
) -> KernelResult<Option<i64>> {
    if staged_adds.is_empty() {
        return Ok(None);
    }
    let schema = schema_ref! { nullable NUM_RECORDS: LONG };
    let projection = Arc::new(Expression::struct_from([col!("stats", NUM_RECORDS)]));
    let inputs = staged_adds
        .iter()
        .map(|relation| {
            PlanBuilder::relation_source(relation.clone())
                .project(projection.clone(), schema.clone())
        })
        .collect::<KernelResult<Vec<_>>>()?;
    let plan = PlanBuilder::union_all(inputs)?
        .aggregate_ungrouped(|agg| {
            agg.count_star()
                .aggregate_as(Agg::sum(column_name!(NUM_RECORDS)), "totalRecords")
        })?
        .build()?;
    let AddRecordCount {
        count,
        total_records,
    } = executor.execute_plan_into(plan)?;
    if count == 0 {
        return Ok(None);
    }
    total_records
        .map(Some)
        .ok_or_else(|| KernelError::internal_error("Missing row tracking record total"))
}

#[derive(ToSchema, TryFromStructData)]
struct AddRecordCount {
    count: i64,
    total_records: Option<i64>,
}

fn row_id_overflow() -> KernelError {
    KernelError::invalid_transaction_state("Assigning fresh row IDs would overflow LONG")
}
