//! Prepares commit action relations for declarative transactions.

#[cfg(test)]
mod tests;

use std::sync::Arc;

use delta_kernel_derive::{ToSchema, TryFromStructData};

use crate::actions::{
    ADD_NAME, ADD_SCHEMA, COMMIT_INFO_NAME, DOMAIN_METADATA_NAME, DomainMetadata, METADATA_NAME,
    NUM_RECORDS, PROTOCOL_NAME, REMOVE_NAME, SET_TRANSACTION_NAME, get_commit_schema,
};
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::actions::{CHECKPOINT_ACTION_NAME, CheckpointAction};
use crate::expressions::{Expression, Scalar, UnaryExpressionOp, col, column_name, lit, null_lit};
use crate::plans::ir::nodes::Agg;
use crate::plans::{PlanBuilder, PlanExecutorExt, RelationRef, ScopedPlanExecutor};
use crate::row_tracking::{ROW_TRACKING_INITIAL_HIGH_WATER_MARK, RowTrackingDomainMetadata};
use crate::scan::log_replay::STATS_PARSED_NAME;
use crate::schema::{DataType, SchemaStructPatchBuilder, StructField, schema_ref};
use crate::transaction::actions::build_remove_action_projection;
use crate::transaction::commit_info::connector_commit_info_projection;
use crate::transaction::{
    ADD_FILE_CLUSTERING_PROVIDER_FIELD, ADD_FILE_TAGS_FIELD, Declarative, NonfileCommitActions,
    Transaction, mandatory_add_file_schema,
};
use crate::{Engine, KernelError, KernelResult, Version, version_as_i64};

/// Ordered commit action relations and the domain changes they contain.
pub(super) struct CommitBatches {
    pub(super) actions: Vec<RelationRef>,
    pub(super) domain_metadata_changes: Vec<DomainMetadata>,
    #[cfg(feature = "adaptive-metadata-in-dev")]
    pub(super) checkpoint_action: Option<CheckpointAction>,
}

impl<S> Transaction<S, Declarative> {
    /// Retains the ordered action relations and returns their domain metadata changes.
    pub(super) fn assemble_commit_batches(
        &self,
        engine: &dyn Engine,
        executor: &dyn ScopedPlanExecutor,
        nonfile: &NonfileCommitActions,
    ) -> KernelResult<CommitBatches> {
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
        if let Some(matches) = &self.staged_data_changes.dv_matches {
            action_plans.extend(super::dv::actions(
                matches,
                self.commit_timestamp,
                self.data_change,
                self.is_adaptive_metadata_enabled(),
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
        #[cfg(feature = "adaptive-metadata-in-dev")]
        let checkpoint_action = self.generate_checkpoint_action(
            engine,
            nonfile.commit_version,
            &domain_metadata_changes,
        )?;
        #[cfg(feature = "adaptive-metadata-in-dev")]
        if let Some(checkpoint) = &checkpoint_action {
            action_plans.push(actions_as_values(
                CHECKPOINT_ACTION_NAME,
                [checkpoint.clone().try_into_scalar()?],
            )?);
        }
        for relation in &self.staged_data_changes.remove_files {
            let remove = build_remove_action_projection(
                self.commit_timestamp,
                self.data_change,
                relation.schema().contains(STATS_PARSED_NAME),
                self.is_adaptive_metadata_enabled(),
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
        let commit_info = if let Some((data, schema)) = &self.engine_commit_info {
            let (info_schema, info_expr) = connector_commit_info_projection(
                data.as_ref(),
                schema,
                nonfile.kernel_commit_info.clone(),
            )?;
            let relation =
                executor.retain_data("connector_commit_info", schema.clone(), data.as_ref())?;
            let info_field = StructField::nullable(COMMIT_INFO_NAME, info_schema.clone());
            let action_schema = SchemaStructPatchBuilder::new()
                .replace(COMMIT_INFO_NAME, info_field.clone())
                .build(get_commit_schema())?;
            other_actions = other_actions.project_patch(|patch| {
                patch.replace(COMMIT_INFO_NAME, info_field, null_lit(info_schema))
            })?;
            let columns = action_schema.fields().map(|field| {
                if field.name() == COMMIT_INFO_NAME {
                    info_expr.as_ref().clone()
                } else {
                    null_lit(field.data_type().clone())
                }
            });
            PlanBuilder::relation_source(relation)
                .project(Expression::struct_from(columns), Arc::new(action_schema))?
        } else {
            actions_as_values(COMMIT_INFO_NAME, [nonfile.kernel_commit_info.clone()])?
        }
        .build()?;
        let other_actions = other_actions.build_opt()?;
        let mut actions = vec![executor.execute_and_retain(COMMIT_INFO_NAME, commit_info)?];
        if let Some(plan) = other_actions {
            actions.push(executor.execute_and_retain("commit_actions", plan)?);
        }
        Ok(CommitBatches {
            actions,
            domain_metadata_changes,
            #[cfg(feature = "adaptive-metadata-in-dev")]
            checkpoint_action,
        })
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
pub(super) fn project_to_actions(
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
    // Serialize each relation's stats in its own schema order before combining the adds.
    let schema = schema_ref! {
        ..(mandatory_add_file_schema().fields()),
        nullable "stats": STRING,
        (&ADD_FILE_TAGS_FIELD),
        (&ADD_FILE_CLUSTERING_PROVIDER_FIELD),
        nullable NUM_RECORDS: LONG,
    };
    let inputs = staged_adds
        .iter()
        .map(|relation| {
            let columns = schema.fields().map(|field| match field.name().as_str() {
                "stats" => Expression::unary(UnaryExpressionOp::TO_JSON, col!("stats")),
                NUM_RECORDS => col!("stats", NUM_RECORDS),
                name if relation.schema().contains(name) => Expression::column([name]),
                _ => null_lit(field.data_type().clone()),
            });
            PlanBuilder::relation_source(relation.clone())
                .project(Expression::struct_from(columns), schema.clone())
        })
        .collect::<KernelResult<Vec<_>>>()?;
    let mut adds = PlanBuilder::union_all(inputs)?;
    let (base_row_id, commit_version) = match row_tracking_info {
        Some(info) => {
            // TODO(#4390): Preserve row-tracking metadata when recommitting an active file.
            adds = adds.prefix_sum(column_name!(NUM_RECORDS), ROW_OFFSET, None)?;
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
