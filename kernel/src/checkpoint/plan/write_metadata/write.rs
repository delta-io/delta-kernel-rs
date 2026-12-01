//! One execution writes checkpoint files and returns only bounded hint inputs to Kernel.

use url::Url;

use super::*;
use crate::checkpoint::{CheckpointNaming, V2CheckpointConfig};
use crate::plans::ir::nodes::{Agg, StatsAgg, WriteParquet};
use crate::plans::{Plan, PlanResult};
use crate::{DeltaError, Engine, Result};

impl CheckpointWriter {
    /// Chooses root naming for declarative checkpoint plans.
    ///
    /// Classic Parquet is the default. UUID roots require V2.
    pub fn with_checkpoint_naming(mut self, naming: CheckpointNaming) -> Self {
        self.checkpoint_naming = naming;
        self
    }

    /// Selects inline file actions or sidecars for declarative V2 writes.
    ///
    /// Inline file actions are the default. Sidecars require a V2 table. The executor chooses
    /// sidecar grouping; a nonzero file-action hint does not constrain those groups.
    pub fn with_v2_checkpoint_config(mut self, config: V2CheckpointConfig) -> Self {
        self.v2_checkpoint_config = config;
        self
    }

    /// Builds one plan that writes a checkpoint and computes all `_last_checkpoint` inputs.
    ///
    /// V1 and V2 default to a single classic-named Parquet file. V2 supports sidecars through
    /// [`Self::with_v2_checkpoint_config`] and UUID-named Parquet roots through
    /// [`Self::with_checkpoint_naming`]. Counts share the rows used by the writes, and byte totals
    /// use completed file descriptors. All output depends on the
    /// successful root write. Execute once and pass the complete result to
    /// [`Self::last_checkpoint_bytes_from_result`], then atomically publish the returned bytes.
    /// Collation-specific bounds remain in JSON stats, without a separate sampling query.
    /// For V1 tables, `delta.checkpoint.writeStatsAsStruct` must be unset or false.
    pub fn declarative_checkpoint_plan(&self, engine: &dyn Engine) -> KernelResult<Plan> {
        let uuid_root = self.checkpoint_naming == CheckpointNaming::Uuid;
        if uuid_root && !self.schema_context.is_v2 {
            return Err(KernelError::unsupported(
                "UUID-named checkpoints require V2",
            ));
        }
        let with_sidecars = matches!(
            &self.v2_checkpoint_config,
            V2CheckpointConfig::WithSidecar { .. }
        );
        if with_sidecars && !self.schema_context.is_v2 {
            return Err(KernelError::unsupported(
                "Sidecar checkpoint plans require the v2Checkpoint feature",
            ));
        }
        if matches!(
            &self.v2_checkpoint_config,
            V2CheckpointConfig::WithSidecar {
                file_actions_per_sidecar_hint: Some(0)
            }
        ) {
            return Err(KernelError::checkpoint_write(
                "file_actions_per_sidecar_hint must be greater than 0",
            ));
        }
        let root_path = if uuid_root {
            self.snapshot.log_segment().log_root.join(&format!(
                "{:020}.checkpoint.{}.parquet",
                self.version,
                uuid::Uuid::new_v4(),
            ))?
        } else {
            self.checkpoint_path()?
        };
        if !with_sidecars {
            return self.single_part_checkpoint_plan(engine, root_path);
        }
        let (actions, counts, sidecars) = {
            let (content, non_content) = self.v2_checkpoint_actions(engine)?;
            let counts = action_counts(content.clone(), true)?;
            let sidecars = PlanBuilder::write_parquet_files(
                [content.clone()],
                content.schema().clone(),
                self.snapshot.log_segment().log_root.join("_sidecars/")?,
                format!("{:020}.checkpoint.{{uuid}}.parquet", self.version),
            )?
            .project(
                Expr::struct_from([col!("file_name"), col!("size"), col!("last_modified")]),
                Arc::new(schema! {
                    not_null "path": STRING,
                    not_null "size": LONG,
                    not_null "file_modification": LONG,
                }),
            )?;
            let manifest = self.v2_manifest(
                non_content,
                sidecars.clone(),
                counts.clone(),
                content.schema(),
            )?;
            let counts = PlanBuilder::union_all([counts, action_counts(manifest.clone(), false)?])?;
            (manifest, counts, Some(sidecars))
        };
        let checkpoint_schema = serde_json::to_string(actions.schema())?;
        let root = PlanBuilder::write_parquet(
            [actions.clone()],
            WriteParquet::new(actions.schema().clone(), root_path),
        )?;
        let totals = checkpoint_totals(counts, sidecars, Some(root.clone()))?;
        let statistics = totals.project(
            Expr::struct_from([
                Expr::struct_from([col!(NUM_ACTIONS), col!(NUM_BYTES), col!(NUM_ADDS)]),
                null_lit(ROOT_SCHEMA.clone()),
                null_lit(Protocol::schema_ref().clone()),
                null_lit(Metadata::schema_ref().clone()),
                null_lit(CheckpointMetadata::schema_ref().clone()),
                null_lit(SetTransaction::schema_ref().clone()),
                null_lit(DomainMetadata::schema_ref().clone()),
                null_lit(Sidecar::schema_ref().clone()),
                null_lit(HINT_COUNTS_SCHEMA.clone()),
            ]),
            RESULT_SCHEMA.clone(),
        )?;
        let root_result = root.clone().project(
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
                null_lit(HINT_COUNTS_SCHEMA.clone()),
            ]),
            RESULT_SCHEMA.clone(),
        )?;
        let results = [
            statistics,
            root_result,
            self.last_checkpoint_prefetch(actions)?,
        ];
        // EXISTS on the completed root prevents hint inputs escaping before every write succeeds.
        PlanBuilder::union_all(results)?
            .semi_join(root, [], [])?
            .build()
    }

    /// Consumes a complete checkpoint-plan result and serializes the `_last_checkpoint` hint.
    ///
    /// Missing or duplicate statistics/root rows, invalid metadata, and late stream errors fail
    /// before bytes are returned. File writes have already completed; publication of these bytes
    /// is the caller's final step. A complete CRC at this snapshot's version validates the Add
    /// count; a mismatch returns `DELTA_TXN_LOG_FAILED_INTEGRITY` before hint bytes are generated.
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
        let CheckpointResult {
            statistics,
            root,
            protocol,
            meta_data,
            checkpoint_metadata,
            txn,
            domain_metadata,
            sidecar,
            hint_counts,
        } = rows;
        statistics.validate()?;
        if checkpoint_metadata.is_some() != self.schema_context.is_v2
            || checkpoint_metadata
                .as_ref()
                .is_some_and(|metadata| metadata.version != self.version)
        {
            return Err(KernelError::checkpoint_write(
                "Checkpoint metadata does not match this writer",
            )
            .into());
        }
        let non_file_count = usize::try_from(hint_counts.num_non_file_actions)
            .map_err(|_| KernelError::checkpoint_write("Invalid non-file action count"))?;
        let sidecar_count = usize::try_from(hint_counts.num_sidecars)
            .map_err(|_| KernelError::checkpoint_write("Invalid sidecar count"))?;
        let singleton_count = 2 + usize::from(self.schema_context.is_v2);
        if non_file_count < singleton_count
            || hint_counts.num_non_file_actions > statistics.num_actions
            || hint_counts.num_sidecars > statistics.num_actions - hint_counts.num_non_file_actions
        {
            return Err(KernelError::checkpoint_write("Invalid checkpoint hint counts").into());
        }
        let non_file_complete = non_file_count <= LAST_CHECKPOINT_NON_FILE_ACTIONS_THRESHOLD;
        let sidecars_complete = sidecar_count <= LAST_CHECKPOINT_SIDECARS_THRESHOLD;
        if (non_file_complete
            && singleton_count + txn.len() + domain_metadata.len() != non_file_count)
            || (!non_file_complete && (!txn.is_empty() || !domain_metadata.is_empty()))
            || (sidecars_complete && sidecar.len() != sidecar_count)
            || (!sidecars_complete && !sidecar.is_empty())
        {
            return Err(KernelError::checkpoint_write("Incomplete checkpoint hint actions").into());
        }
        let non_file_actions = non_file_complete.then(|| {
            let mut actions = vec![
                HintAction::Protocol(protocol),
                HintAction::Metadata(meta_data),
            ];
            actions.extend(checkpoint_metadata.map(HintAction::CheckpointMetadata));
            actions.extend(txn.into_iter().map(HintAction::Txn));
            actions.extend(domain_metadata.into_iter().map(HintAction::DomainMetadata));
            actions
        });
        let prefetch = LastCheckpointV2 {
            path: String::new(),
            size_in_bytes: None,
            modification_time: None,
            sidecar_files: sidecars_complete.then_some(sidecar),
            non_file_actions,
        };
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
        let (root, schema) = root.into_parts()?;
        let bytes = self.serialize_checkpoint_hint(&statistics, &root, schema, prefetch)?;
        Ok((root, statistics, bytes))
    }

    fn single_part_checkpoint_plan(
        &self,
        engine: &dyn Engine,
        root_path: Url,
    ) -> KernelResult<Plan> {
        let actions = self.checkpoint_actions(engine)?;
        let checkpoint_schema = serde_json::to_string(actions.schema())?;
        let write = WriteParquet::new(actions.schema().clone(), root_path).with_stats_agg([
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
                null_lit(HINT_COUNTS_SCHEMA.clone()),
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
                null_lit(HINT_COUNTS_SCHEMA.clone()),
            ]),
            RESULT_SCHEMA.clone(),
        )?;
        PlanBuilder::union_all([statistics, root, self.last_checkpoint_prefetch(actions)?])?
            .semi_join(written, [], [])?
            .build()
    }
}
