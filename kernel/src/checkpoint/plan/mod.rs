//! Checkpoint reconstruction using shared metadata planning and action replay.

use itertools::Itertools as _;
use url::Url;

use super::CheckpointWriter;
use crate::action_reconciliation::RetentionCalculator as _;
use crate::action_reconciliation::plan::action_set::ActionSet;
use crate::action_reconciliation::plan::{CheckpointSource, MetadataPlanner, VERSION};
use crate::actions::{
    CHECKPOINT_METADATA_FIELD, CHECKPOINT_METADATA_NAME, CheckpointMetadata, Metadata, Protocol,
};
use crate::expressions::{Expression as Expr, Predicate, Scalar, col, column_name, lit, null_lit};
use crate::last_checkpoint_hint::LastCheckpointHint;
use crate::plans::ir::nodes::{Agg, StatsAgg, WriteParquet};
use crate::plans::{IoOperation, Operation, Plan, PlanBuilder, PlanExecutor, PlanExecutorExt};
use crate::scan::{PartitionValuesOptions, StatsOptions};
use crate::schema::{SchemaRef, ToSchema};
use crate::struct_patch::ProjectionStructPatchBuilder;
use crate::{DeltaError, Engine, FileMeta, KernelError, KernelResult, Result, Version};

// Maximum allowed checkpoint schema size in UTF-16 code units.
const CHECKPOINT_SCHEMA_THRESHOLD: usize = 20_000;

const NUM_ACTIONS: &str = "numActions";
const NUM_ADDS: &str = "numOfAddFiles";
const NUM_PROTOCOLS: &str = "numProtocols";
const NUM_METADATA: &str = "numMetadata";
const NUM_CHECKPOINT_METADATA: &str = "numCheckpointMetadata";

impl CheckpointWriter {
    /// Writes and validates a V1 or inline V2 checkpoint, then atomically publishes its hint
    /// unless this writer's snapshot records a newer checkpoint.
    ///
    /// Uses this writer's statistics and partition settings. Fails if the checkpoint file exists.
    /// The executor must write hints atomically and support file-head operations for V2 output.
    /// Inline V2 output uses the root's observed storage size in the hint. If the hint write
    /// fails, the checkpoint remains.
    pub fn write_declarative_checkpoint(&self, engine: &dyn Engine) -> Result<()> {
        let executor = engine.require_plan_executor()?;
        let (plan, checkpoint_schema) = self.checkpoint_plan(engine)?;
        let checkpoint_result: CheckpointResult = executor.execute_plan_into(plan)?;
        let (mut statistics, root) = checkpoint_result.validate(
            self.snapshot.version(),
            &self.checkpoint_path()?,
            self.schema_context.is_v2,
        )?;
        if self.schema_context.is_v2 {
            let metadata = executor
                .execute_op(Operation::IoOperation(IoOperation::head_file(
                    root.location.clone(),
                )))?
                .into_file_meta()?;
            let observed = itertools::process_results(metadata, |files| {
                files.exactly_one().map_err(|error| {
                    KernelError::generic(format!("Expected exactly one checkpoint root: {error}"))
                })
            })??;
            statistics.size_in_bytes = observed.size_as_i64()?;
        }
        self.write_checkpoint_hint(executor.as_ref(), statistics, checkpoint_schema)
    }

    /// Builds separate content and non-content reconstruction plans for a V2 checkpoint.
    /// Returns `(content, non_content)` for sidecar and manifest writes, respectively.
    ///
    /// The non-content plan reads the checkpoint root without resolving sidecars. Sidecar
    /// references, checkpointMetadata, and publication are supplied by the write orchestration.
    pub fn declarative_v2_checkpoint_data_plans(
        &self,
        engine: &dyn Engine,
    ) -> KernelResult<(Plan, Plan)> {
        if !self.schema_context.is_v2 {
            return Err(KernelError::unsupported(
                "V2 checkpoint plans require the v2Checkpoint feature",
            ));
        }
        let content = self
            .metadata_planner(ActionSet::live_adds_with_tombstones())?
            .with_checkpoint_source(CheckpointSource::resolve(
                self.snapshot.log_segment(),
                engine,
            )?)
            .replay()
            .plan?
            .filter(file_retention_predicate(
                self.deleted_file_retention_timestamp()?,
            ))?
            .project_patch(checkpoint_file_projection)?
            .build()?;
        let non_content = MetadataPlanner::new(
            self.snapshot.log_segment(),
            None,
            ActionSet {
                live_adds: false,
                include_tombstones: false,
                ..ActionSet::ALL
            },
            false,
        )
        .replay()
        .plan?
        .filter(non_content_retention_predicate(
            self.get_transaction_expiration_timestamp()?,
        ))?
        .project_patch(|patch| patch.drop(VERSION))?
        .build()?;
        Ok((content, non_content))
    }

    /// Builds rows for a single-part V1 or inline V2 checkpoint, based on the table features.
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

    fn checkpoint_plan(&self, engine: &dyn Engine) -> KernelResult<(Plan, SchemaRef)> {
        let actions = self.checkpoint_actions(engine)?;
        let checkpoint_schema = actions.schema().clone();
        let mut statistics = vec![
            StatsAgg::new(NUM_ACTIONS, Agg::count_star()),
            StatsAgg::new(NUM_ADDS, Agg::count(column_name!("add"))),
            StatsAgg::new("protocol", Agg::first_non_null(column_name!("protocol"))),
            StatsAgg::new("metaData", Agg::first_non_null(column_name!("metaData"))),
            StatsAgg::new(NUM_PROTOCOLS, Agg::count(column_name!("protocol"))),
            StatsAgg::new(NUM_METADATA, Agg::count(column_name!("metaData"))),
        ];
        if self.schema_context.is_v2 {
            statistics.extend([
                StatsAgg::new(
                    CHECKPOINT_METADATA_NAME,
                    Agg::first_non_null(column_name!(CHECKPOINT_METADATA_NAME)),
                ),
                StatsAgg::new(
                    NUM_CHECKPOINT_METADATA,
                    Agg::count(column_name!(CHECKPOINT_METADATA_NAME)),
                ),
            ]);
        }
        let write = WriteParquet::new(checkpoint_schema.clone(), self.checkpoint_path()?)
            .with_stats_agg(statistics);
        let written = PlanBuilder::write_parquet([actions], write)?;
        let plan = written
            .project(
                Expr::struct_from([
                    Expr::struct_from([col!(NUM_ACTIONS), col!("size"), col!(NUM_ADDS)]),
                    Expr::struct_from([col!("location"), col!("size"), col!("last_modified")]),
                    col!("protocol"),
                    col!("metaData"),
                    col!(NUM_PROTOCOLS),
                    col!(NUM_METADATA),
                    if self.schema_context.is_v2 {
                        col!(CHECKPOINT_METADATA_NAME)
                    } else {
                        null_lit(CheckpointMetadata::schema_ref().clone())
                    },
                    if self.schema_context.is_v2 {
                        col!(NUM_CHECKPOINT_METADATA)
                    } else {
                        lit(0i64)
                    },
                ]),
                CheckpointResult::schema_ref().clone(),
            )?
            .build()?;
        Ok((plan, checkpoint_schema))
    }

    fn write_checkpoint_hint(
        &self,
        executor: &dyn PlanExecutor,
        statistics: CheckpointStatistics,
        checkpoint_schema: SchemaRef,
    ) -> Result<()> {
        if self
            .snapshot
            .log_segment()
            .last_checkpoint_version()
            .is_some_and(|version| version > self.snapshot.version())
        {
            return Ok(());
        }
        let hint =
            statistics.into_last_checkpoint_hint(self.snapshot.version(), checkpoint_schema)?;
        let bytes = serde_json::to_vec(&hint).map_err(KernelError::from)?;
        executor
            .execute_op(Operation::IoOperation(IoOperation::write_bytes(
                LastCheckpointHint::path(&self.snapshot.log_segment().log_root)?,
                bytes.into(),
                true,
            )))?
            .into_unit()?;
        // TODO(#4354): Update Snapshot's cached last-checkpoint hint after successful publication.
        Ok(())
    }

    fn checkpoint_actions(&self, engine: &dyn Engine) -> KernelResult<PlanBuilder> {
        let actions = self
            .metadata_planner(ActionSet::ALL)?
            .with_checkpoint_source(CheckpointSource::resolve(
                self.snapshot.log_segment(),
                engine,
            )?)
            .replay()
            .plan?
            // Retention follows replay so expired removes and deleted domains still
            // suppress older state.
            .filter(Predicate::and(
                file_retention_predicate(self.deleted_file_retention_timestamp()?),
                non_content_retention_predicate(self.get_transaction_expiration_timestamp()?),
            ))?
            .project_patch(|patch| {
                let patch = checkpoint_file_projection(patch);
                if self.schema_context.is_v2 {
                    patch.append(
                        CHECKPOINT_METADATA_FIELD.clone(),
                        null_lit(CHECKPOINT_METADATA_FIELD.data_type().clone()),
                    )
                } else {
                    patch
                }
            })?;
        if !self.schema_context.is_v2 {
            return Ok(actions);
        }
        let checkpoint_metadata: Scalar = CheckpointMetadata {
            version: self.version,
            tags: None,
        }
        .into();
        let row = actions
            .schema()
            .fields()
            .map(|field| {
                if field.name() == CHECKPOINT_METADATA_NAME {
                    checkpoint_metadata.clone()
                } else {
                    Scalar::null(field.data_type().clone())
                }
            })
            .collect();
        let metadata = PlanBuilder::values(actions.schema().clone(), vec![row])?;
        PlanBuilder::union_all([actions, metadata])
    }

    /// Configures metadata replay using this writer's output representations and schemas.
    fn metadata_planner(&self, actions: ActionSet) -> KernelResult<MetadataPlanner<'_>> {
        let context = &self.schema_context;
        let config = self.snapshot.table_configuration();
        let segment = self.snapshot.log_segment();
        let parsed_partitions = context.stats_config.write_stats_as_struct;
        // TODO(#4276): Support Z85-encoded VARIANT bounds in synthesized JSON stats.
        if context.is_v2 && parsed_partitions && config.has_collations_feature() {
            return Err(KernelError::unsupported(
                "Declarative checkpoint prototype does not implement collation-stat sampling",
            ));
        }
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
            MetadataPlanner::new(segment, None, actions, /* use_compactions */ false)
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

#[derive(delta_kernel_derive::ToSchema, delta_kernel_derive::TryFromStructData)]
struct FileMetaRaw {
    location: String,
    size: i64,
    last_modified: i64,
}

#[derive(Debug, delta_kernel_derive::ToSchema, delta_kernel_derive::TryFromStructData)]
struct CheckpointStatistics {
    num_actions: i64,
    size_in_bytes: i64,
    num_of_add_files: i64,
}

#[derive(delta_kernel_derive::ToSchema, delta_kernel_derive::TryFromStructData)]
struct CheckpointResult {
    statistics: CheckpointStatistics,
    root: FileMetaRaw,
    protocol: Protocol,
    meta_data: Metadata,
    num_protocols: i64,
    num_metadata: i64,
    checkpoint_metadata: Option<CheckpointMetadata>,
    num_checkpoint_metadata: i64,
}

impl CheckpointResult {
    fn validate(
        self,
        version: Version,
        expected_root: &Url,
        is_v2: bool,
    ) -> Result<(CheckpointStatistics, FileMeta)> {
        let _ = (&self.protocol, &self.meta_data);
        if self.num_protocols != 1 || self.num_metadata != 1 {
            return Err(DeltaError::log_failed_integrity(
                version,
                &format!(
                    "Expected one protocol and one metadata action; received protocol={}, metadata={}",
                    self.num_protocols, self.num_metadata,
                ),
            )
            .into());
        }
        let statistics = self.statistics;
        for (name, value) in [
            ("numActions", statistics.num_actions),
            ("sizeInBytes", statistics.size_in_bytes),
            ("numOfAddFiles", statistics.num_of_add_files),
        ] {
            if value < 0 {
                return Err(DeltaError::log_failed_integrity(
                    version,
                    &format!("{name} must be non-negative, got {value}"),
                )
                .into());
            }
        }
        if statistics.num_of_add_files > statistics.num_actions {
            return Err(DeltaError::log_failed_integrity(
                version,
                &format!(
                    "numOfAddFiles ({}) exceeds numActions ({})",
                    statistics.num_of_add_files, statistics.num_actions,
                ),
            )
            .into());
        }
        let non_add_actions = statistics.num_actions - statistics.num_of_add_files;
        if non_add_actions < 2 {
            return Err(DeltaError::log_failed_integrity(
                version,
                &format!(
                    "At least 2 non-Add actions are required for protocol and metadata; \
                     got {non_add_actions} (numActions={}, numOfAddFiles={})",
                    statistics.num_actions, statistics.num_of_add_files,
                ),
            )
            .into());
        }
        if self.num_checkpoint_metadata != i64::from(is_v2)
            || self.checkpoint_metadata.is_some() != is_v2
            || self
                .checkpoint_metadata
                .as_ref()
                .is_some_and(|metadata| u64::try_from(metadata.version).ok() != Some(version))
        {
            return Err(DeltaError::log_failed_integrity(
                version,
                "Checkpoint metadata does not match this writer",
            )
            .into());
        }
        if is_v2 && non_add_actions < 3 {
            return Err(DeltaError::log_failed_integrity(
                version,
                &format!(
                    "At least 3 non-Add actions are required for protocol, metadata and checkpoint \
                     metadata; got {non_add_actions} (numActions={}, numOfAddFiles={})",
                    statistics.num_actions, statistics.num_of_add_files,
                ),
            )
            .into());
        }
        let root = FileMeta::new(
            Url::parse(&self.root.location).map_err(KernelError::from)?,
            self.root.last_modified,
            self.root
                .size
                .try_into()
                .map_err(|_| DeltaError::log_failed_integrity(version, "Negative root size"))?,
        );
        if root.location != *expected_root {
            return Err(DeltaError::log_failed_integrity(
                version,
                "Checkpoint root does not match this writer",
            )
            .into());
        }
        if statistics.size_in_bytes != self.root.size {
            return Err(DeltaError::log_failed_integrity(
                version,
                "Checkpoint byte count does not match root file",
            )
            .into());
        }
        Ok((statistics, root))
    }
}

impl CheckpointStatistics {
    fn into_last_checkpoint_hint(
        self,
        version: Version,
        checkpoint_schema: SchemaRef,
    ) -> KernelResult<LastCheckpointHint> {
        let schema_json = serde_json::to_string(&checkpoint_schema)?;
        let checkpoint_schema = (schema_json.encode_utf16().count() <= CHECKPOINT_SCHEMA_THRESHOLD)
            .then_some(checkpoint_schema);
        Ok(LastCheckpointHint {
            version,
            size: self.num_actions,
            parts: None,
            size_in_bytes: Some(self.size_in_bytes),
            num_of_add_files: Some(self.num_of_add_files),
            checkpoint_schema,
            checksum: None,
            tags: None,
            v2_checkpoint: None,
            #[cfg(feature = "adaptive-metadata-in-dev")]
            checkpoint_type: None,
            #[cfg(feature = "adaptive-metadata-in-dev")]
            amt_checkpoint: None,
        })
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

#[cfg(test)]
mod result_tests;

#[cfg(test)]
mod hint_tests;

#[cfg(test)]
mod reconstruction_tests;
