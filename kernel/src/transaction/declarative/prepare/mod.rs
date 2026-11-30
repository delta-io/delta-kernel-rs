//! Prepares commit action relations for declarative transactions.

#[cfg(test)]
mod tests;

use std::sync::Arc;

use delta_kernel_derive::{ToSchema, TryFromStructData};
use indexmap::IndexMap;

use crate::actions::{
    ADD_NAME, ADD_SCHEMA, COMMIT_INFO_NAME, DOMAIN_METADATA_NAME, DomainMetadata, METADATA_NAME,
    NUM_RECORDS, PROTOCOL_NAME, REMOVE_NAME, SET_TRANSACTION_NAME, get_commit_schema,
};
use crate::expressions::{Expression, Scalar, col, column_name, lit, null_lit};
use crate::plans::ir::nodes::Agg;
use crate::plans::{PlanBuilder, PlanExecutorExt, RelationRef, ScopedPlanExecutor};
use crate::row_tracking::{ROW_TRACKING_INITIAL_HIGH_WATER_MARK, RowTrackingDomainMetadata};
use crate::scan::log_replay::{
    BASE_ROW_ID_NAME, DEFAULT_ROW_COMMIT_VERSION_NAME, STATS_PARSED_NAME,
};
use crate::schema::compare::data_types_equal_ignoring_metadata;
use crate::schema::{DataType, StructField, StructType, schema_ref};
use crate::transaction::actions::{build_add_action_field, build_remove_action_projection};
use crate::transaction::{Declarative, NonfileCommitActions, Transaction, add_files_schema_with};
use crate::{Engine, KernelError, KernelResult, Version, version_as_i64};

/// Ordered commit action relations and the domain changes needed after commit.
#[cfg_attr(not(test), allow(dead_code))]
struct CommitBatches {
    actions: Vec<RelationRef>,
    dm_changes: Vec<DomainMetadata>,
}

impl<S> Transaction<S, Declarative> {
    #[cfg_attr(not(test), allow(dead_code))]
    fn assemble_commit_batches(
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
                "EngineData commit info in declarative transactions",
            ));
        }

        // Prepare row tracking metadata
        let assign_row_ids = self
            .effective_table_config
            .should_assign_fresh_row_tracking_metadata();
        let RowTrackingInfo {
            first_row_id,
            commit_version,
            watermark,
        } = if assign_row_ids {
            self.prepare_row_tracking(engine, executor, nonfile.commit_version)?
        } else {
            RowTrackingInfo::default()
        };

        // Convert all staged changes into action relations
        let dm_changes = self.generate_domain_metadata_actions(engine, watermark)?;
        let mut action_plans = vec![
            actions_as_values(PROTOCOL_NAME, nonfile.protocol.clone())?,
            actions_as_values(METADATA_NAME, nonfile.metadata.clone())?,
            actions_as_values(
                SET_TRANSACTION_NAME,
                nonfile.set_transactions.iter().cloned(),
            )?,
            actions_as_values(DOMAIN_METADATA_NAME, dm_changes.iter().cloned())?,
        ];
        let staged_adds = &self.staged_data_changes.add_files;
        let row_ids = first_row_id.zip(commit_version);
        if !staged_adds.is_empty() && (!assign_row_ids || row_ids.is_some()) {
            action_plans.push(prepare_add_files(staged_adds, self.data_change, row_ids)?);
        }
        for relation in &self.staged_data_changes.remove_files {
            let remove = build_remove_action_projection(
                self.commit_timestamp,
                self.data_change,
                relation.schema().contains(STATS_PARSED_NAME),
                false, // adaptive_metadata_enabled
            );
            action_plans.push(project_to_actions(
                PlanBuilder::relation_source(relation.clone()),
                REMOVE_NAME,
                remove,
            )?);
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
            dm_changes,
        })
    }

    fn prepare_row_tracking(
        &self,
        engine: &dyn Engine,
        executor: &dyn ScopedPlanExecutor,
        commit_version: Version,
    ) -> KernelResult<RowTrackingInfo> {
        // TODO: Move the record-count aggregation into the pre-commit plan.
        let num_records = match count_add_records(executor, &self.staged_data_changes.add_files)? {
            Some(num_records) => num_records,
            None => {
                return Ok(RowTrackingInfo {
                    watermark: self
                        .is_create_table()
                        .then(RowTrackingDomainMetadata::initial),
                    ..RowTrackingInfo::default()
                });
            }
        };
        // TODO: Read domain metadata through declarative plans instead of imperative helper
        let watermark = self
            .read_row_tracking_high_water_mark(engine)?
            .unwrap_or(ROW_TRACKING_INITIAL_HIGH_WATER_MARK);
        let first_row_id = watermark.checked_add(1).ok_or_else(row_id_overflow)?;
        let new_watermark = watermark
            .checked_add(num_records)
            .ok_or_else(row_id_overflow)?;
        Ok(RowTrackingInfo {
            first_row_id: Some(first_row_id),
            commit_version: Some(version_as_i64(commit_version)?),
            watermark: Some(RowTrackingDomainMetadata::new(new_watermark)),
        })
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

#[derive(Default)]
struct RowTrackingInfo {
    first_row_id: Option<i64>,
    commit_version: Option<i64>,
    watermark: Option<RowTrackingDomainMetadata>,
}

const ROW_OFFSET: &str = "rowIdOffset";

fn prepare_add_files(
    staged_adds: &[RelationRef],
    data_change: bool,
    row_ids: Option<(i64, i64)>,
) -> KernelResult<PlanBuilder> {
    let supported_schema = add_files_schema_with(true, true);
    let mut fields = IndexMap::new();
    let mut serialize_stats = false;
    for field in staged_adds
        .iter()
        .flat_map(|relation| relation.schema().fields())
    {
        if supported_schema.contains(field.name()) {
            let previous = fields.entry(field.name().clone()).or_insert(field.clone());
            if field.name() == "stats"
                && !data_types_equal_ignoring_metadata(previous.data_type(), field.data_type())
            {
                serialize_stats = true;
            }
        }
    }
    // Different stats schemas must be encoded before the union to preserve each file's stats.
    if serialize_stats {
        fields.insert(
            "stats".to_string(),
            StructField::nullable("stats", DataType::STRING),
        );
    }
    let mut schema = StructType::try_new(fields.into_values())?;
    if serialize_stats && row_ids.is_some() {
        schema = schema.add([StructField::nullable(NUM_RECORDS, DataType::LONG)])?;
    }
    let schema = Arc::new(schema);
    let inputs = staged_adds
        .iter()
        .map(|relation| {
            let input = PlanBuilder::relation_source(relation.clone());
            // StructType equality ignores field order, but UnionAll aligns columns by position.
            if relation.schema().fields().eq(schema.fields()) {
                return Ok(input);
            }
            let fields = schema.fields().map(|field| match field.name().as_str() {
                "stats" if serialize_stats => build_add_action_field("stats", data_change),
                NUM_RECORDS if serialize_stats => col!("stats", NUM_RECORDS),
                name if relation.schema().contains(name) => Expression::column([name]),
                _ => null_lit(field.data_type().clone()),
            });
            input.project(Expression::struct_from(fields), schema.clone())
        })
        .collect::<KernelResult<Vec<_>>>()?;
    let mut adds = PlanBuilder::union_all(inputs)?;
    if row_ids.is_some() {
        let num_records = if serialize_stats {
            column_name!(NUM_RECORDS)
        } else {
            column_name!("stats", NUM_RECORDS)
        };
        adds = adds.prefix_sum(num_records, ROW_OFFSET)?;
    }
    let fields = ADD_SCHEMA.fields().map(|field| {
        let name = field.name();
        match (name.as_str(), row_ids) {
            ("stats", _) if serialize_stats => col!("stats"),
            (name, Some((first_row_id, _))) if name == BASE_ROW_ID_NAME => {
                lit(first_row_id) + col!(ROW_OFFSET)
            }
            (name, Some((_, commit_version))) if name == DEFAULT_ROW_COMMIT_VERSION_NAME => {
                lit(commit_version)
            }
            (name, _) if name == "dataChange" || schema.contains(name) => {
                build_add_action_field(name, data_change)
            }
            _ => null_lit(field.data_type().clone()),
        }
    });
    project_to_actions(adds, ADD_NAME, Expression::struct_from(fields))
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
