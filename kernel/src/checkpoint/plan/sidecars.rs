use std::sync::Arc;

use super::{
    CheckpointInfo, CheckpointWriter, NUM_ACTIONS, NUM_ADDS, NUM_REMOVES, NUM_SIDECARS,
    SIDECAR_BYTES, align_schema, checkpoint_result, checkpoint_schema_json, file_aggregates,
    root_aggregates,
};
use crate::action_reconciliation::plan::action_set::ActionSet;
use crate::actions::{
    CHECKPOINT_METADATA_FIELD, CHECKPOINT_NUM_ADD_FILES_TAG, SIDECAR_FIELD, SIDECAR_FILE_SCHEMA_TAG,
};
use crate::expressions::{Expression as Expr, col, column_name, lit, null_lit};
use crate::file_namer::FileNamer;
use crate::metrics::DeclarativeCheckpointWriteReport;
use crate::plans::PlanBuilder;
use crate::plans::ir::nodes::{Agg, WriteMultiFileParquet, WriteParquet};
use crate::schema::{DataType, MapType, SchemaRef, StructField, schema_ref};
use crate::{KernelError, KernelResult, Result};

impl CheckpointWriter {
    pub(super) fn sidecar_checkpoint_plan(
        &self,
        predecessor: Option<Arc<CheckpointInfo>>,
        report: &mut DeclarativeCheckpointWriteReport,
    ) -> Result<(PlanBuilder, SchemaRef)> {
        let content = self.log_replay_plan_for(
            ActionSet::live_adds_with_tombstones(),
            predecessor.clone(),
            report,
        )?;
        let non_content = self.log_replay_plan_for(
            ActionSet {
                live_adds: false,
                include_tombstones: false,
                ..ActionSet::ALL
            },
            predecessor,
            report,
        )?;
        let content_schema = content.schema().clone();
        let (codec, page) = self.parquet_options()?;
        let log_root = &self.snapshot.log_segment().log_root;
        let write = WriteMultiFileParquet::try_new(
            content_schema.clone(),
            log_root.join("_sidecars/").map_err(KernelError::from)?,
            FileNamer::for_sidecar(self.snapshot.version()),
            file_aggregates(),
        )?
        .with_compression_codec(codec)
        .with_data_page_format(page);
        let descriptors = PlanBuilder::write_multi_file_parquet([content], write)?;
        let totals = descriptors
            .clone()
            .aggregate_ungrouped(|aggs| {
                aggs.aggregate_as(Agg::count_star(), NUM_SIDECARS)
                    .aggregate_as(Agg::sum(column_name!("size")), SIDECAR_BYTES)
                    .aggregate_as(Agg::sum(column_name!(NUM_ADDS)), NUM_ADDS)
                    .aggregate_as(Agg::sum(column_name!(NUM_REMOVES)), NUM_REMOVES)
            })?
            .project_patch(|patch| {
                [SIDECAR_BYTES, NUM_ADDS, NUM_REMOVES]
                    .into_iter()
                    .fold(patch, |patch, name| {
                        patch.replace_expr(name, Expr::coalesce([Expr::column([name]), lit(0i64)]))
                    })
            })?;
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
        let sidecar_actions = col!(NUM_ADDS) + col!(NUM_REMOVES);
        let tags = [
            (CHECKPOINT_NUM_ADD_FILES_TAG, col!(NUM_ADDS)),
            ("sidecarNumActions", sidecar_actions.clone()),
            ("sidecarSizeInBytes", col!(SIDECAR_BYTES)),
        ]
        .into_iter()
        .map(|(key, value)| (lit(key), Expr::cast(value, DataType::STRING)))
        .chain(
            checkpoint_schema_json(&content_schema)?
                .map(|json| (lit(SIDECAR_FILE_SCHEMA_TAG), lit(json))),
        );
        let metadata = totals.clone().project(
            Expr::struct_from([Expr::struct_from([
                lit(self.version),
                Expr::map_from_entries(tags_type, tags),
            ])]),
            schema_ref! { (&CHECKPOINT_METADATA_FIELD) },
        )?;
        let root_schema: SchemaRef = non_content
            .schema()
            .add([SIDECAR_FIELD.clone(), CHECKPOINT_METADATA_FIELD.clone()])?
            .into();
        let [non_content, sidecar_rows, metadata] =
            [non_content, sidecar_rows, metadata].map(|input| align_schema(input, &root_schema));
        let manifest = PlanBuilder::union_all([non_content?, sidecar_rows?, metadata?])?;
        let write = WriteParquet::new(root_schema.clone(), self.checkpoint_path()?)
            .with_stats_agg(root_aggregates())
            .with_compression_codec(codec)
            .with_data_page_format(page);
        let root = PlanBuilder::write_parquet([manifest], write)?;
        let result = checkpoint_result(
            join_rows(root, totals)?,
            col!(NUM_ACTIONS) + sidecar_actions,
            col!("size") + col!(SIDECAR_BYTES),
            col!(NUM_SIDECARS),
        )?;
        Ok((result, root_schema))
    }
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
