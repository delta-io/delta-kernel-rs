//! One execution writes a V1 checkpoint and returns typed hint inputs to Kernel.

use super::{
    CheckpointResult, NUM_ACTIONS, NUM_ADDS, RESULT_SCHEMA, ROOT_SCHEMA, STATISTICS_SCHEMA,
};
use crate::actions::{Metadata, Protocol};
use crate::checkpoint::{CheckpointWriter, LastCheckpointHintStats};
use crate::expressions::{Expression as Expr, TryFromStructRows, col, column_name, lit, null_lit};
use crate::plans::ir::nodes::{Agg, StatsAgg, WriteParquet};
use crate::plans::{Plan, PlanBuilder, PlanResult};
use crate::schema::ToSchema;
use crate::{DeltaError, Engine, FileMeta, KernelError, KernelResult, Result};

impl CheckpointWriter {
    /// Builds one plan that writes a classic Parquet V1 checkpoint and computes its hint inputs.
    ///
    /// Counts cover the rows written, and the completed file descriptor supplies the byte size.
    /// Execute once and pass the complete result to [`Self::last_checkpoint_bytes_from_result`],
    /// then atomically publish the returned `_last_checkpoint` bytes. V2 writers are rejected
    /// before planning reads.
    pub fn declarative_checkpoint_plan(&self, engine: &dyn Engine) -> KernelResult<Plan> {
        if self.schema_context.is_v2 {
            return Err(KernelError::unsupported(
                "This plan requires a V1 checkpoint writer",
            ));
        }
        let actions = self.checkpoint_actions(engine)?;
        let checkpoint_schema = serde_json::to_string(actions.schema())?;
        let write = WriteParquet::new(actions.schema().clone(), self.checkpoint_path()?)
            .with_stats_agg([
                StatsAgg::new(NUM_ACTIONS, Agg::count_star()),
                StatsAgg::new(NUM_ADDS, Agg::count(column_name!("add"))),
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

    /// Consumes a complete checkpoint-plan result and serializes the `_last_checkpoint` hint.
    ///
    /// Missing or duplicate required rows, invalid metadata, and late stream errors fail before
    /// bytes are returned. File writes have already completed; publication of these bytes is the
    /// caller's final step. A complete CRC at this snapshot's version validates the Add count.
    pub fn last_checkpoint_bytes_from_result(&self, result: PlanResult) -> Result<Vec<u8>> {
        let (_, _, bytes) = self.checkpoint_info_from_result(result)?;
        Ok(bytes)
    }

    pub(crate) fn checkpoint_info_from_result(
        &self,
        result: PlanResult,
    ) -> Result<(FileMeta, LastCheckpointHintStats, Vec<u8>)> {
        let batches = result.into_data()?.collect::<KernelResult<Vec<_>>>()?;
        let rows = CheckpointResult::collect_batches(batches.into_iter().map(Ok))?;
        let _ = (rows.protocol, rows.meta_data);
        let statistics = rows.statistics;
        if statistics.num_actions < statistics.num_of_add_files
            || statistics.num_of_add_files < 0
            || statistics.size_in_bytes < 0
        {
            return Err(KernelError::checkpoint_write("Invalid checkpoint statistics").into());
        }
        if let Some(expected) = self.snapshot.get_file_stats_if_present()
            && expected.num_files() != statistics.num_of_add_files
        {
            return Err(DeltaError::txn_log_failed_integrity(
                self.snapshot.version(),
                &format!(
                    "Number of files - Expected: {} Computed: {}",
                    expected.num_files(),
                    statistics.num_of_add_files,
                ),
            )
            .into());
        }
        let (root, schema) = rows.root.into_parts()?;
        let bytes = self.serialize_checkpoint_hint(&statistics, &root, schema)?;
        Ok((root, statistics, bytes))
    }
}
