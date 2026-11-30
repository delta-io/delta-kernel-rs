//! One execution writes a single-part checkpoint and returns typed hint inputs to Kernel.

use super::{
    CheckpointResult, NUM_ACTIONS, NUM_ADDS, RESULT_SCHEMA, ROOT_SCHEMA, STATISTICS_SCHEMA,
};
use crate::actions::{
    CheckpointMetadata, DomainMetadata, Metadata, Protocol, SetTransaction, Sidecar,
};
use crate::checkpoint::{CheckpointWriter, LastCheckpointHintStats};
use crate::expressions::{Expression as Expr, col, column_name, lit, null_lit};
use crate::last_checkpoint_hint::LastCheckpointV2;
use crate::plans::ir::nodes::{Agg, StatsAgg, WriteParquet};
use crate::plans::{Plan, PlanBuilder, PlanResult};
use crate::schema::ToSchema;
use crate::{DeltaError, Engine, FileMeta, KernelError, KernelResult, Result};

impl CheckpointWriter {
    /// Builds one plan that writes a classic Parquet checkpoint and computes its hint inputs.
    ///
    /// Table features select V1 or inline V2 content. V2 includes fresh checkpoint metadata.
    /// Counts cover the rows written, and the completed file descriptor supplies the byte size.
    /// Execute once and pass the complete result to [`Self::last_checkpoint_bytes_from_result`],
    /// then atomically publish the returned `_last_checkpoint` bytes.
    /// For V1 tables, `delta.checkpoint.writeStatsAsStruct` must be unset or false.
    pub fn declarative_checkpoint_plan(&self, engine: &dyn Engine) -> KernelResult<Plan> {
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
                null_lit(CheckpointMetadata::schema_ref().clone()),
                null_lit(SetTransaction::schema_ref().clone()),
                null_lit(DomainMetadata::schema_ref().clone()),
                null_lit(Sidecar::schema_ref().clone()),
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
                null_lit(CheckpointMetadata::schema_ref().clone()),
                null_lit(SetTransaction::schema_ref().clone()),
                null_lit(DomainMetadata::schema_ref().clone()),
                null_lit(Sidecar::schema_ref().clone()),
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
                    null_lit(CheckpointMetadata::schema_ref().clone()),
                    null_lit(SetTransaction::schema_ref().clone()),
                    null_lit(DomainMetadata::schema_ref().clone()),
                    null_lit(Sidecar::schema_ref().clone()),
                ]),
                RESULT_SCHEMA.clone(),
            )?;
        let metadata = actions
            .clone()
            .filter(col!("metaData").is_not_null())?
            .project(
                Expr::struct_from([
                    null_lit(STATISTICS_SCHEMA.clone()),
                    null_lit(ROOT_SCHEMA.clone()),
                    null_lit(Protocol::schema_ref().clone()),
                    col!("metaData"),
                    null_lit(CheckpointMetadata::schema_ref().clone()),
                    null_lit(SetTransaction::schema_ref().clone()),
                    null_lit(DomainMetadata::schema_ref().clone()),
                    null_lit(Sidecar::schema_ref().clone()),
                ]),
                RESULT_SCHEMA.clone(),
            )?;
        let checkpoint_metadata = if self.schema_context.is_v2 {
            actions
                .filter(col!("checkpointMetadata").is_not_null())?
                .project(
                    Expr::struct_from([
                        null_lit(STATISTICS_SCHEMA.clone()),
                        null_lit(ROOT_SCHEMA.clone()),
                        null_lit(Protocol::schema_ref().clone()),
                        null_lit(Metadata::schema_ref().clone()),
                        col!("checkpointMetadata"),
                        null_lit(SetTransaction::schema_ref().clone()),
                        null_lit(DomainMetadata::schema_ref().clone()),
                        null_lit(Sidecar::schema_ref().clone()),
                    ]),
                    RESULT_SCHEMA.clone(),
                )?
        } else {
            PlanBuilder::values(RESULT_SCHEMA.clone(), vec![])?
        };
        PlanBuilder::union_all([statistics, root, protocol, metadata, checkpoint_metadata])?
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
        if rows.checkpoint_metadata.is_some() != self.schema_context.is_v2
            || rows
                .checkpoint_metadata
                .as_ref()
                .is_some_and(|metadata| metadata.version != self.version)
        {
            return Err(KernelError::checkpoint_write(
                "Checkpoint metadata does not match this writer",
            )
            .into());
        }
        let _ = (
            rows.protocol,
            rows.meta_data,
            rows.txn,
            rows.domain_metadata,
            rows.sidecar,
        );
        let statistics = rows.statistics;
        statistics.validate()?;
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
        let bytes = self.serialize_checkpoint_hint(
            &statistics,
            &root,
            schema,
            LastCheckpointV2 {
                path: String::new(),
                size_in_bytes: None,
                modification_time: None,
                sidecar_files: None,
                non_file_actions: None,
            },
        )?;
        Ok((root, statistics, bytes))
    }
}
