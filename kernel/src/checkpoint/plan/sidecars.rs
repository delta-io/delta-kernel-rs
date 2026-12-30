use std::sync::Arc;

use super::{
    CheckpointInfo, CheckpointWriter, NUM_ACTIONS, NUM_ADDS, NUM_REMOVES, NUM_SIDECARS,
    SIDECAR_BYTES, checkpoint_schema_json, file_aggregates, project_checkpoint_result,
    root_aggregates,
};
use crate::action_reconciliation::plan::action_set::ActionSet;
use crate::actions::{
    CHECKPOINT_METADATA_FIELD, CHECKPOINT_NUM_ADD_FILES_TAG, SIDECAR_FIELD, SIDECAR_FILE_SCHEMA_TAG,
};
use crate::expressions::{
    ColumnName, Expression as Expr, Predicate, col, column_name, lit, null_lit,
};
use crate::file_namer::FileNamer;
use crate::metrics::CheckpointPlanningMetrics;
use crate::plans::PlanBuilder;
use crate::plans::ir::nodes::{Agg, WriteMultiFileParquet, WriteParquet};
use crate::schema::{DataType, MapType, SchemaRef, StructField, schema_ref};
use crate::{KernelError, KernelResult, Result};

impl CheckpointWriter {
    pub(super) fn sidecar_checkpoint_plan(
        &self,
        checkpoint_info: Option<Arc<CheckpointInfo>>,
        planning: &mut CheckpointPlanningMetrics,
    ) -> Result<(PlanBuilder, SchemaRef)> {
        let content = self.checkpoint_actions(
            ActionSet::live_adds_with_tombstones(),
            checkpoint_info.clone(),
            planning,
        )?;
        let non_content =
            self.checkpoint_actions(ActionSet::non_content_metadata(), checkpoint_info, planning)?;

        let content_schema = content.schema().clone();
        let log_root = &self.snapshot.log_segment().log_root;
        let write = WriteMultiFileParquet::try_new(
            content_schema.clone(),
            log_root.join("_sidecars/").map_err(KernelError::from)?,
            FileNamer::for_sidecar(self.snapshot.version()),
            file_aggregates(),
        )?;
        let descriptors = PlanBuilder::write_multi_file_parquet([content], write)?;
        let totals = sidecar_totals(descriptors.clone())?;
        let sidecar_actions = col!(NUM_ADDS) + col!(NUM_REMOVES);

        let manifest = checkpoint_manifest(
            self.version,
            non_content,
            descriptors,
            totals.clone(),
            &content_schema,
            sidecar_actions.clone(),
        )?;
        let root_schema = manifest.schema().clone();
        let write = WriteParquet::new(root_schema.clone(), self.checkpoint_path()?)
            .with_stats_agg(root_aggregates());
        let root = PlanBuilder::write_parquet([manifest], write)?;
        let result = project_checkpoint_result(
            join_rows(root, totals)?,
            col!(NUM_ACTIONS) + sidecar_actions,
            col!("size") + col!(SIDECAR_BYTES),
            col!(NUM_SIDECARS),
        )?;
        Ok((result, root_schema))
    }
}

fn sidecar_totals(descriptors: PlanBuilder) -> KernelResult<PlanBuilder> {
    // SUM skips NULLs. A missing descriptor field must invalidate the required sidecar count
    // even when other descriptors contribute to the totals.
    let counts = ["location", "size", "last_modified", NUM_ADDS, NUM_REMOVES]
        .map(|name| (name, format!("{name}Count")));
    descriptors
        .aggregate_ungrouped(|aggs| {
            let aggs = counts.iter().fold(aggs, |aggs, (name, count)| {
                aggs.aggregate_as(Agg::count(ColumnName::new([*name])), count)
            });
            aggs.aggregate_as(Agg::count_star(), NUM_SIDECARS)
                .aggregate_as(Agg::sum(column_name!("size")), SIDECAR_BYTES)
                .aggregate_as(Agg::sum(column_name!(NUM_ADDS)), NUM_ADDS)
                .aggregate_as(Agg::sum(column_name!(NUM_REMOVES)), NUM_REMOVES)
        })?
        .project_patch(|patch| {
            let complete = Predicate::and_from(
                counts
                    .iter()
                    .map(|(_, count)| Expr::column([count]).eq(col!(NUM_SIDECARS))),
            );
            let patch = counts
                .into_iter()
                .fold(patch, |patch, (_, count)| patch.drop(count));
            let patch = patch.replace_expr(
                NUM_SIDECARS,
                Expr::case_when([(complete, col!(NUM_SIDECARS))], null_lit(DataType::LONG)),
            );
            [SIDECAR_BYTES, NUM_ADDS, NUM_REMOVES]
                .into_iter()
                .fold(patch, |patch, name| {
                    patch.replace_expr(name, Expr::coalesce([Expr::column([name]), lit(0i64)]))
                })
        })
}

fn checkpoint_manifest(
    version: i64,
    non_content: PlanBuilder,
    descriptors: PlanBuilder,
    totals: PlanBuilder,
    content_schema: &SchemaRef,
    sidecar_actions: Expr,
) -> KernelResult<PlanBuilder> {
    let tags_type = MapType::new(DataType::STRING, DataType::STRING, true);
    let sidecar_rows = descriptors.project(
        Expr::struct_from([Expr::struct_from([
            col!("location"),
            col!("size"),
            col!("last_modified"),
            null_lit(tags_type.clone()),
        ])]),
        schema_ref! { (&SIDECAR_FIELD) },
    )?;

    let tags = [
        (CHECKPOINT_NUM_ADD_FILES_TAG, col!(NUM_ADDS)),
        ("sidecarNumActions", sidecar_actions),
        ("sidecarSizeInBytes", col!(SIDECAR_BYTES)),
    ]
    .into_iter()
    .map(|(key, value)| (lit(key), Expr::cast(value, DataType::STRING)))
    .chain(
        checkpoint_schema_json(content_schema)?
            .map(|json| (lit(SIDECAR_FILE_SCHEMA_TAG), lit(json))),
    );
    let metadata = totals.project(
        Expr::struct_from([Expr::struct_from([
            lit(version),
            Expr::map_from_entries(tags_type, tags),
        ])]),
        schema_ref! { (&CHECKPOINT_METADATA_FIELD) },
    )?;

    let root_schema: SchemaRef = non_content
        .schema()
        .add([SIDECAR_FIELD.clone(), CHECKPOINT_METADATA_FIELD.clone()])?
        .into();
    let inputs = [non_content, sidecar_rows, metadata];
    let [non_content, sidecar_rows, metadata] = inputs.map(|input| {
        let expr = Expr::struct_from(root_schema.fields().map(|field| {
            if input.schema().contains(field.name()) {
                Expr::column([field.name()])
            } else {
                null_lit(field.data_type().clone())
            }
        }));
        input.project(expr, root_schema.clone())
    });
    PlanBuilder::union_all([non_content?, sidecar_rows?, metadata?])
}

fn join_rows(left: PlanBuilder, right: PlanBuilder) -> KernelResult<PlanBuilder> {
    fn with_key(input: PlanBuilder, name: &str) -> KernelResult<PlanBuilder> {
        input.project_patch(|patch| {
            patch.append(StructField::not_null(name, DataType::BOOLEAN), lit(true))
        })
    }
    with_key(left, "leftKey")?.inner_join(
        with_key(right, "rightKey")?,
        [column_name!("leftKey")],
        [column_name!("rightKey")],
    )
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::engine::sync::SyncEngine;
    use crate::expressions::Scalar::{self, Long};
    use crate::unit_test_utils::plans::execute_plan;

    #[rstest]
    fn sidecar_totals_reject_incomplete_descriptor(
        #[values("location", "size", "last_modified", NUM_ADDS, NUM_REMOVES)] missing: &str,
    ) -> KernelResult<()> {
        // GIVEN: one complete descriptor and one missing a required value.
        let schema = schema_ref! {
            nullable "location": STRING, nullable "size": LONG, nullable "last_modified": LONG,
            nullable NUM_ADDS: LONG, nullable NUM_REMOVES: LONG,
        };
        let row = |path: &str| vec![path.into(), Long(100), Long(1), Long(1), Long(0)];
        let mut incomplete = row("b.parquet");
        let (index, field) = schema.field_with_index(missing).unwrap();
        incomplete[index] = Scalar::null(field.data_type().clone());

        // WHEN: the executor aggregates both descriptors.
        let descriptors = PlanBuilder::values(schema, vec![row("a.parquet"), incomplete])?;
        let plan = sidecar_totals(descriptors)?.build()?;
        let result = execute_plan(&SyncEngine::in_memory(), plan);

        // THEN: the required sidecar count fails before the hint can be published.
        ::test_utils::assert_result_error_with_message(result, NUM_SIDECARS);
        Ok(())
    }
}
