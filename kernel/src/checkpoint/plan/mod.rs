//! Single-part checkpoint reconstruction using shared metadata planning and action replay.

mod result;
mod write_metadata;

use self::result::{CheckpointResult, RESULT_SCHEMA, ROOT_SCHEMA, STATISTICS_SCHEMA};
use super::metrics::CheckpointMetrics;
use super::{CheckpointWriter, WrittenCheckpointInfo, verify_written_file};
use crate::action_reconciliation::RetentionCalculator as _;
use crate::action_reconciliation::plan::action_set::ActionSet;
use crate::action_reconciliation::plan::{MetadataPlanner, VERSION};
use crate::actions::{Metadata, Protocol};
use crate::expressions::{
    Expression as Expr, Predicate, TryFromStructRows, col, column_name, lit, null_lit,
};
use crate::plans::ir::nodes::{Agg, StatsAgg, WriteParquet};
use crate::plans::{Plan, PlanBuilder, PlanExecutor, PlanResult};
use crate::scan::{PartitionValuesOptions, StatsOptions};
use crate::schema::ToSchema;
use crate::struct_patch::ProjectionStructPatchBuilder;
use crate::{DeltaError, Engine, KernelError, KernelResult, Result};

const NUM_ACTIONS: &str = "numActions";
const NUM_ADDS: &str = "numOfAddFiles";
const NUM_REMOVES: &str = "numOfRemoveFiles";

impl CheckpointWriter {
    /// Builds one plan that writes a classic Parquet V1 checkpoint and computes its hint inputs.
    ///
    /// Returns separate payload rows for statistics (`numActions`, `sizeInBytes`,
    /// `numOfAddFiles`), the root file (`location`, `size`, `lastModified`, `checkpointSchema`,
    /// `numOfRemoveFiles`), `protocol`, and `metaData`. Counts cover the rows written; root metadata
    /// describes the completed file. Execution may overwrite the checkpoint but leaves
    /// `_last_checkpoint` unchanged.
    ///
    /// Use [`crate::Snapshot::checkpoint`] to execute the write and publish `_last_checkpoint`
    /// together. V2 writers are rejected before planning reads.
    pub fn declarative_checkpoint_plan(&self, engine: &dyn Engine) -> KernelResult<Plan> {
        let actions = self.checkpoint_actions(engine)?;
        let checkpoint_schema = serde_json::to_string(actions.schema())?;
        let write = WriteParquet::new(actions.schema().clone(), self.checkpoint_path()?)
            .with_overwrite(true)
            .with_stats_agg([
                StatsAgg::new(NUM_ACTIONS, Agg::count_star()),
                StatsAgg::new(NUM_ADDS, Agg::count(column_name!("add"))),
                StatsAgg::new(NUM_REMOVES, Agg::count(column_name!("remove"))),
            ]);
        let written = PlanBuilder::write_parquet([actions.clone()], write)?;
        let statistics = written.clone().project(
            Expr::struct_from([
                Expr::struct_from([col!(NUM_ACTIONS), col!("size"), col!(NUM_ADDS)]),
                null_lit(ROOT_SCHEMA.clone()),
                null_lit(Protocol::schema_ref().clone()),
                null_lit(Metadata::schema_ref().clone()),
            ]),
            RESULT_SCHEMA.clone(),
        )?;
        let root = written.clone().project(
            Expr::struct_from([
                null_lit(STATISTICS_SCHEMA.clone()),
                Expr::struct_from([
                    col!("location"),
                    col!("size"),
                    col!("last_modified"),
                    lit(checkpoint_schema),
                    col!(NUM_REMOVES),
                ]),
                null_lit(Protocol::schema_ref().clone()),
                null_lit(Metadata::schema_ref().clone()),
            ]),
            RESULT_SCHEMA.clone(),
        )?;
        let protocol = actions
            .clone()
            .filter(col!("protocol").is_not_null())?
            .project(
                Expr::struct_from([
                    null_lit(STATISTICS_SCHEMA.clone()),
                    null_lit(ROOT_SCHEMA.clone()),
                    col!("protocol"),
                    null_lit(Metadata::schema_ref().clone()),
                ]),
                RESULT_SCHEMA.clone(),
            )?;
        let metadata = actions.filter(col!("metaData").is_not_null())?.project(
            Expr::struct_from([
                null_lit(STATISTICS_SCHEMA.clone()),
                null_lit(ROOT_SCHEMA.clone()),
                null_lit(Protocol::schema_ref().clone()),
                col!("metaData"),
            ]),
            RESULT_SCHEMA.clone(),
        )?;
        PlanBuilder::union_all([statistics, root, protocol, metadata])?
            .semi_join(written, [], [])?
            .build()
    }

    /// Builds the rows for a single-part V1 checkpoint.
    ///
    /// Shares source planning and typed metadata conversion with scans. File writing remains
    /// with the caller. Statistics and parsed partition values follow the writer's configuration.
    #[cfg(test)]
    pub(crate) fn declarative_checkpoint_data_plan(
        &self,
        engine: &dyn Engine,
    ) -> KernelResult<Plan> {
        self.checkpoint_actions(engine)?.build()
    }

    pub(super) fn write_declarative_checkpoint(
        &self,
        engine: &dyn Engine,
        executor: &dyn PlanExecutor,
        metrics: &CheckpointMetrics,
    ) -> Result<WrittenCheckpointInfo> {
        let result = executor.execute_plan(self.declarative_checkpoint_plan(engine)?)?;
        let mut info = self.checkpoint_info_from_result(result)?;
        metrics.record_written_bytes(info.file_meta.size);
        info.file_meta = verify_written_file(
            engine,
            &info.file_meta.location,
            info.file_meta.size,
            metrics,
        )?;
        Ok(info)
    }

    fn checkpoint_info_from_result(&self, result: PlanResult) -> Result<WrittenCheckpointInfo> {
        let rows = CheckpointResult::collect_batches(result.into_data()?)?;
        let _ = (rows.protocol, rows.meta_data);
        rows.statistics.validate(self.snapshot.version())?;
        if rows.root.num_of_remove_files < 0
            || rows.root.num_of_remove_files
                > rows.statistics.num_actions - rows.statistics.num_of_add_files - 2
        {
            return Err(DeltaError::log_failed_integrity(
                self.snapshot.version(),
                "Invalid checkpoint Remove count",
            )
            .into());
        }
        let num_remove_files = rows.root.num_of_remove_files as u64;
        let (root, schema) = rows.root.into_parts(self.snapshot.version())?;
        let hint_bytes = self.serialize_checkpoint_hint(&rows.statistics, &root, schema)?;
        Ok(WrittenCheckpointInfo {
            file_meta: root,
            last_checkpoint_stats: rows.statistics,
            num_remove_files,
            num_sidecars: 0,
            hint_bytes: Some(hint_bytes),
        })
    }

    fn checkpoint_actions(&self, engine: &dyn Engine) -> KernelResult<PlanBuilder> {
        if self.schema_context.is_v2 {
            return Err(KernelError::unsupported(
                "This plan requires a V1 checkpoint writer",
            ));
        }
        self.metadata_planner(ActionSet::ALL)?
            .with_checkpoint_info(self.snapshot.checkpoint_info(engine)?)
            .replay()?
            // Retention follows replay so expired removes and deleted domains still
            // suppress older state.
            .filter(Predicate::and(
                file_retention_predicate(self.deleted_file_retention_timestamp()?),
                non_content_retention_predicate(self.get_transaction_expiration_timestamp()?),
            ))?
            .project_patch(checkpoint_file_projection)
    }

    /// Configures metadata replay using this writer's output representations and schemas.
    fn metadata_planner(&self, actions: ActionSet) -> KernelResult<MetadataPlanner<'_>> {
        let context = &self.schema_context;
        let config = self.snapshot.table_configuration();
        let segment = self.snapshot.log_segment();
        let parsed_partitions = context.stats_config.write_stats_as_struct;
        // TODO(#4276): Support Z85-encoded VARIANT bounds in synthesized JSON stats.
        let stats = StatsOptions {
            synthesize_json: context.stats_config.write_stats_as_json,
            #[cfg(feature = "geo-type-in-dev")]
            geometry_min_max: true,
            ..if context.stats_config.write_stats_as_struct {
                StatsOptions::all_struct()
            } else {
                StatsOptions::none()
            }
        };
        let output_stats_schema = context
            .stats_config
            .write_stats_as_struct
            .then(|| context.stats_schema.clone());
        let read_stats_schema = stats
            .json_synthesis_schema(config)?
            .or_else(|| output_stats_schema.clone());
        Ok(
            MetadataPlanner::new(segment, actions, /* use_compactions */ false)
                .with_prefer_reading_json_over_structured_stats()
                .with_stats_schemas(read_stats_schema, output_stats_schema)
                .with_read_collations(stats.synthesize_json && config.has_collations_feature())
                .with_stats(stats)
                .with_partition_values(
                    PartitionValuesOptions {
                        parsed_struct: parsed_partitions,
                        ..Default::default()
                    },
                    context
                        .partition_schema
                        .clone()
                        .filter(|_| parsed_partitions),
                ),
        )
    }
}

// Checkpoint removes carry only tombstone metadata; sparse patches preserve null actions.
fn checkpoint_file_projection(
    patch: ProjectionStructPatchBuilder<'_>,
) -> ProjectionStructPatchBuilder<'_> {
    patch
        .drop_at(["remove"], "stats")
        .drop_at(["remove"], "tags")
        .replace_expr_at(["add"], "dataChange", lit(false))
        .replace_expr_at(["remove"], "dataChange", lit(false))
        .drop(VERSION)
}

fn file_retention_predicate(file_cutoff: i64) -> Predicate {
    Predicate::or(
        col!("remove.path").is_null(),
        Expr::coalesce([col!("remove.deletionTimestamp"), lit(0i64)]).gt(lit(file_cutoff)),
    )
}

fn non_content_retention_predicate(txn_cutoff: Option<i64>) -> Predicate {
    let txn_retained = match txn_cutoff {
        // Replay has already suppressed older versions; missing lastUpdated expires with retention.
        Some(cutoff) => Predicate::or(
            col!("txn.appId").is_null(),
            col!("txn.lastUpdated").gt(lit(cutoff)),
        ),
        None => Predicate::TRUE,
    };
    Predicate::and(
        txn_retained,
        Expr::coalesce([col!("domainMetadata.removed"), lit(false)]).eq(lit(false)),
    )
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod write_tests;
