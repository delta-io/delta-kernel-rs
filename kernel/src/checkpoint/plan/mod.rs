//! Declarative checkpoint reconstruction and writing using shared metadata planning and replay.

use std::sync::Arc;
use std::time::Instant;

use url::Url;

use super::{CheckpointInfo, CheckpointWriter, SelectedCheckpointType};
use crate::action_reconciliation::RetentionCalculator as _;
use crate::action_reconciliation::plan::action_set::ActionSet;
use crate::action_reconciliation::plan::{MetadataPlanner, VERSION};
use crate::actions::{Metadata, Protocol};
use crate::expressions::{Expression as Expr, Predicate, col, column_name, lit};
use crate::last_checkpoint_hint::LastCheckpointHint;
use crate::metrics::{
    CheckpointHintWriteMetrics, CheckpointPlanningMetrics, CheckpointWriteMetrics,
    DeclarativeCheckpointHintWriteOutcome, DeclarativeCheckpointWriteOutcome,
    DeclarativeCheckpointWriteReport, MetricContext, MetricId,
    emit_declarative_checkpoint_write_completed,
};
use crate::plans::ir::nodes::{Agg, StatsAgg, WriteParquet};
use crate::plans::{IoOperation, Operation, Plan, PlanBuilder, PlanExecutor, PlanExecutorExt};
use crate::scan::{PartitionValuesOptions, StatsOptions};
use crate::schema::{SchemaRef, ToSchema};
use crate::struct_patch::ProjectionStructPatchBuilder;
use crate::{
    DeltaError, Engine, FileMeta, FileMetaRaw, KernelError, KernelResult, Result, Version,
};

// Maximum allowed checkpoint schema size in UTF-16 code units.
const CHECKPOINT_SCHEMA_THRESHOLD: usize = 20_000;

const NUM_ACTIONS: &str = "numActions";
const NUM_ADDS: &str = "numOfAddFiles";
const NUM_PROTOCOLS: &str = "numProtocols";
const NUM_METADATA: &str = "numMetadata";
const NUM_REMOVES: &str = "numRemoves";
const NUM_SIDECARS: &str = "numSidecars";
const SIDECAR_BYTES: &str = "sidecarBytes";

mod sidecars;

impl CheckpointWriter {
    /// Writes and validates a V1 or V2 checkpoint, using Parquet sidecars for V2, then atomically
    /// publishes its `_last_checkpoint` hint unless this writer's snapshot records a newer
    /// checkpoint.
    ///
    /// For V2, this writer defaults `delta.checkpoint.writeStatsAsStruct` to `true`.
    /// With the collations feature, set it to `false` to avoid an `Unsupported` error.
    /// Fails if this version is checkpointed or the target file exists.
    /// If execution or validation fails, readers can still discover the root and its sidecars
    /// without a hint. Failed V2 writes can also leave unreferenced sidecars.
    /// The executor must write hints atomically. If the hint write fails, the checkpoint remains.
    ///
    /// Emits exactly one [`crate::metrics::MetricEvent::DeclarativeCheckpointWriteCompleted`] for
    /// every outcome, with stage timings, validated output and hint outcome, including partial
    /// state on errors.
    #[tracing::instrument(
        name = "checkpoint.write_declarative",
        skip_all,
        fields(enable_call_frame, metric_context, version = self.snapshot.version()),
        err
    )]
    pub fn write_declarative_checkpoint(&self, engine: &dyn Engine) -> Result<()> {
        let start = Instant::now();
        let mut report = self.new_write_report();
        tracing::Span::current().record("metric_context", tracing::field::debug(&report.ctx));
        let result = self.write_declarative_checkpoint_inner(engine, &mut report);
        report.duration_ns = elapsed_ns(start);
        emit_declarative_checkpoint_write_completed(&report);
        result
    }

    /// Builds replayed checkpoint actions, excluding V2 `sidecar` and `checkpointMetadata` rows.
    ///
    /// Shares source planning and typed metadata conversion with scans. File writing remains
    /// with the caller. Statistics and parsed partition values follow the writer's configuration.
    #[cfg(test)]
    pub(crate) fn declarative_checkpoint_data_plan(
        &self,
        engine: &dyn Engine,
    ) -> KernelResult<Plan> {
        let mut planning = CheckpointPlanningMetrics::default();
        let checkpoint_info = self.get_or_load_checkpoint_info(engine, &mut planning)?;
        self.checkpoint_actions(ActionSet::ALL, checkpoint_info, &mut planning)?
            .build()
    }

    fn new_write_report(&self) -> DeclarativeCheckpointWriteReport {
        let metric_context = MetricContext {
            table_id: Some(self.snapshot.table_configuration().metadata().id().into()),
            table_path: Some(self.snapshot.table_root().as_str().into()),
            ..MetricContext::new(MetricId::new())
        };
        DeclarativeCheckpointWriteReport::new(
            metric_context,
            self.snapshot.version(),
            if self.schema_context.is_v2 {
                SelectedCheckpointType::V2
            } else {
                SelectedCheckpointType::V1
            },
        )
    }

    fn write_declarative_checkpoint_inner(
        &self,
        engine: &dyn Engine,
        report: &mut DeclarativeCheckpointWriteReport,
    ) -> Result<()> {
        let executor = engine.require_plan_executor()?;
        self.ensure_no_existing_checkpoint(report)?;
        let (plan, schema) = self.checkpoint_plan(engine, &mut report.planning)?;
        let result = Self::execute_checkpoint_plan(executor.as_ref(), plan, report)?;
        let stats = self.validate_checkpoint_result(result, report)?;
        self.write_checkpoint_hint(executor.as_ref(), stats, schema, report)
    }

    fn ensure_no_existing_checkpoint(
        &self,
        report: &mut DeclarativeCheckpointWriteReport,
    ) -> Result<()> {
        if let Some(checkpoint) = self.snapshot.log_segment().listed.checkpoint_parts.first()
            && checkpoint.version == self.snapshot.version()
        {
            report.outcome = DeclarativeCheckpointWriteOutcome::FileAlreadyExists;
            return Err(
                KernelError::FileAlreadyExists(checkpoint.location.location.to_string()).into(),
            );
        }
        Ok(())
    }

    fn checkpoint_plan(
        &self,
        engine: &dyn Engine,
        planning: &mut CheckpointPlanningMetrics,
    ) -> Result<(Plan, SchemaRef)> {
        let start = Instant::now();
        let planned = self.checkpoint_plan_inner(engine, planning);
        planning.duration_ns = elapsed_ns(start);
        planned
    }

    fn checkpoint_plan_inner(
        &self,
        engine: &dyn Engine,
        planning: &mut CheckpointPlanningMetrics,
    ) -> Result<(Plan, SchemaRef)> {
        if self.schema_context.is_v2
            && self.write_struct_stats()
            && self.snapshot.table_configuration().has_collations_feature()
        {
            return Err(KernelError::unsupported(
                "Structured V2 checkpoint statistics are not supported for tables with collations",
            )
            .into());
        }
        let checkpoint_info = self.get_or_load_checkpoint_info(engine, planning)?;
        let (result, schema) = if self.schema_context.is_v2 {
            self.sidecar_checkpoint_plan(checkpoint_info, planning)?
        } else {
            self.single_part_checkpoint_plan(checkpoint_info, planning)?
        };
        let plan = result.build()?;
        planning.num_plan_nodes = plan.nodes.len() as u64;
        Ok((plan, schema))
    }

    fn single_part_checkpoint_plan(
        &self,
        checkpoint_info: Option<Arc<CheckpointInfo>>,
        planning: &mut CheckpointPlanningMetrics,
    ) -> KernelResult<(PlanBuilder, SchemaRef)> {
        let actions = self.checkpoint_actions(ActionSet::ALL, checkpoint_info, planning)?;
        let checkpoint_schema = actions.schema().clone();
        let stats = root_aggregates().into_iter().chain(file_aggregates());
        let write = WriteParquet::new(checkpoint_schema.clone(), self.checkpoint_path()?)
            .with_stats_agg(stats);
        let written = PlanBuilder::write_parquet([actions], write)?;
        let result =
            project_checkpoint_result(written, col!(NUM_ACTIONS), col!("size"), lit(0i64))?;
        Ok((result, checkpoint_schema))
    }

    fn execute_checkpoint_plan(
        executor: &dyn PlanExecutor,
        plan: Plan,
        report: &mut DeclarativeCheckpointWriteReport,
    ) -> KernelResult<CheckpointResult> {
        let stage = Instant::now();
        let result = executor.execute_plan_into(plan);
        report.execution_duration_ns = elapsed_ns(stage);
        result.inspect_err(|error| {
            report.outcome =
                if matches!(error.without_backtrace(), KernelError::FileAlreadyExists(_)) {
                    DeclarativeCheckpointWriteOutcome::FileAlreadyExists
                } else {
                    DeclarativeCheckpointWriteOutcome::ExecutionError
                };
        })
    }

    fn validate_checkpoint_result(
        &self,
        result: CheckpointResult,
        report: &mut DeclarativeCheckpointWriteReport,
    ) -> Result<CheckpointStatistics> {
        result.validate(self).inspect_err(|_| {
            report.outcome = DeclarativeCheckpointWriteOutcome::ValidationError;
        })
    }

    fn write_checkpoint_hint(
        &self,
        executor: &dyn PlanExecutor,
        statistics: CheckpointStatistics,
        checkpoint_schema: SchemaRef,
        report: &mut DeclarativeCheckpointWriteReport,
    ) -> Result<()> {
        let output = CheckpointWriteMetrics {
            num_actions: statistics.num_actions as u64,
            num_add_files: statistics.num_of_add_files as u64,
            size_in_bytes: statistics.size_in_bytes as u64,
        };
        let mut metrics = CheckpointHintWriteMetrics::default();
        let stage = Instant::now();
        let published =
            self.write_checkpoint_hint_inner(executor, statistics, checkpoint_schema, &mut metrics);
        metrics.duration_ns = elapsed_ns(stage);
        let hint = match &published {
            Ok(false) => DeclarativeCheckpointHintWriteOutcome::SkippedNewer(metrics),
            Ok(true) => DeclarativeCheckpointHintWriteOutcome::Written(metrics),
            Err(_) => DeclarativeCheckpointHintWriteOutcome::Failed(metrics),
        };
        report.outcome = DeclarativeCheckpointWriteOutcome::CheckpointWritten { output, hint };
        published.map(|_| ())
    }

    /// Returns whether the hint was published. A newer checkpoint skips publication.
    fn write_checkpoint_hint_inner(
        &self,
        executor: &dyn PlanExecutor,
        statistics: CheckpointStatistics,
        checkpoint_schema: SchemaRef,
        metrics: &mut CheckpointHintWriteMetrics,
    ) -> Result<bool> {
        if let Some(hint_version) = self.snapshot.log_segment().last_checkpoint_version()
            && hint_version > self.snapshot.version()
        {
            return Ok(false);
        }
        let hint =
            statistics.into_last_checkpoint_hint(self.snapshot.version(), checkpoint_schema)?;
        let bytes = serde_json::to_vec(&hint).map_err(KernelError::from)?;
        metrics.serialized_size_bytes = bytes.len() as u64;
        executor
            .execute_op(Operation::IoOperation(IoOperation::write_bytes(
                LastCheckpointHint::path(&self.snapshot.log_segment().log_root)?,
                bytes.into(),
                /* overwrite */ true,
            )))
            .and_then(|result| result.into_unit())?;
        // TODO(#4354): Update Snapshot's cached last-checkpoint hint after successful
        // publication.
        Ok(true)
    }

    fn get_or_load_checkpoint_info(
        &self,
        engine: &dyn Engine,
        planning: &mut CheckpointPlanningMetrics,
    ) -> KernelResult<Option<Arc<CheckpointInfo>>> {
        self.snapshot
            .checkpoint_info_with_metrics(engine)
            .map(|resolved| {
                planning.input_checkpoint = Some(resolved.metrics);
                resolved.result
            })
            .transpose()
    }

    fn checkpoint_actions(
        &self,
        actions: ActionSet,
        checkpoint_info: Option<Arc<CheckpointInfo>>,
        planning: &mut CheckpointPlanningMetrics,
    ) -> KernelResult<PlanBuilder> {
        let mut planner = self
            .metadata_planner(actions)?
            .with_checkpoint_info(checkpoint_info);
        let result = planner.replay();
        planning.record_replay(planner.report());
        // Retention follows replay so expired removes and deleted domains still
        // suppress older state.
        let plan = result?;
        if actions.contains_content_actions() {
            let file_retention = file_retention_predicate(self.deleted_file_retention_timestamp()?);
            let retention = if actions.contains_non_content_actions() {
                Predicate::and(
                    file_retention,
                    non_content_retention_predicate(self.get_transaction_expiration_timestamp()?),
                )
            } else {
                file_retention
            };
            plan.filter(retention)?
                .project_patch(checkpoint_file_projection)
        } else {
            let plan = if actions.contains_non_content_actions() {
                plan.filter(non_content_retention_predicate(
                    self.get_transaction_expiration_timestamp()?,
                ))?
            } else {
                plan
            };
            plan.project_patch(|patch| patch.drop(VERSION))
        }
    }

    /// Configures metadata replay using this writer's output representations and schemas.
    fn metadata_planner(&self, actions: ActionSet) -> KernelResult<MetadataPlanner<'_>> {
        let context = &self.schema_context;
        let config = self.snapshot.table_configuration();
        let segment = self.snapshot.log_segment();
        if !actions.contains_content_actions() {
            return Ok(MetadataPlanner::new(
                segment, actions, /* use_compactions */ false,
            ));
        }
        let write_struct_stats = self.write_struct_stats();
        // TODO(#4276): Support Z85-encoded VARIANT bounds in synthesized JSON stats.
        let stats = StatsOptions {
            synthesize_json: context.stats_config.write_stats_as_json,
            #[cfg(feature = "geo-type-in-dev")]
            geometry_min_max: true,
            ..if write_struct_stats {
                StatsOptions::all_struct()
            } else {
                StatsOptions::none()
            }
        };
        let output_stats_schema = write_struct_stats.then(|| context.stats_schema.clone());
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
                        parsed_struct: write_struct_stats,
                        ..Default::default()
                    },
                    context
                        .partition_schema
                        .clone()
                        .filter(|_| write_struct_stats),
                ),
        )
    }

    // V2 checkpoints default `writeStatsAsStruct` to true on the declarative path independently of
    // `StatsTransformConfig`'s handler default.
    fn write_struct_stats(&self) -> bool {
        self.table_properties()
            .checkpoint_write_stats_as_struct
            .unwrap_or(self.schema_context.is_v2)
    }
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
    protocol: Option<Protocol>,
    meta_data: Option<Metadata>,
    num_protocols: i64,
    num_metadata: i64,
    num_removes: i64,
    num_sidecars: i64,
}

impl CheckpointResult {
    fn validate(self, writer: &CheckpointWriter) -> Result<CheckpointStatistics> {
        let version = writer.snapshot.version();
        let expected_root = writer.checkpoint_path()?;
        if self.num_protocols != 1
            || self.num_metadata != 1
            || self.protocol.is_none()
            || self.meta_data.is_none()
        {
            return Err(DeltaError::log_failed_integrity(
                version,
                &format!(
                    "Expected one protocol and one metadata action; received protocol={}, metadata={} \
                     (protocol payload present={}, metadata payload present={})",
                    self.num_protocols,
                    self.num_metadata,
                    self.protocol.is_some(),
                    self.meta_data.is_some(),
                ),
            )
            .into());
        }
        let statistics = self.statistics;
        for (name, value) in [
            ("numActions", statistics.num_actions),
            ("sizeInBytes", statistics.size_in_bytes),
            ("numOfAddFiles", statistics.num_of_add_files),
            ("numRemoves", self.num_removes),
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
        let (min_non_add_actions, required_actions) = if writer.schema_context.is_v2 {
            (3, "protocol, metadata and checkpointMetadata")
        } else {
            (2, "protocol and metadata")
        };
        if non_add_actions < min_non_add_actions {
            return Err(DeltaError::log_failed_integrity(
                version,
                &format!(
                    "At least {min_non_add_actions} non-Add actions are required for \
                     {required_actions}; got {non_add_actions} (numActions={}, numOfAddFiles={})",
                    statistics.num_actions, statistics.num_of_add_files,
                ),
            )
            .into());
        }
        let max_removes = non_add_actions - min_non_add_actions;
        if self.num_removes > max_removes {
            return Err(DeltaError::log_failed_integrity(
                version,
                &format!(
                    "Remove count exceeds available checkpoint actions (got {}, max {max_removes})",
                    self.num_removes,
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
        if root.location != expected_root {
            return Err(DeltaError::log_failed_integrity(
                version,
                "Checkpoint root does not match this writer",
            )
            .into());
        }
        let has_sidecars = self.num_sidecars > 0;
        let valid_size = if has_sidecars {
            statistics.size_in_bytes > self.root.size
        } else {
            statistics.size_in_bytes == self.root.size
        };
        if !valid_size {
            return Err(DeltaError::log_failed_integrity(
                version,
                &format!(
                    "Checkpoint byte count does not match root file: statistics={}, root={}",
                    statistics.size_in_bytes, self.root.size,
                ),
            )
            .into());
        }
        if writer.schema_context.is_v2
            && let Some(stats) = writer
                .snapshot
                .crc_at_version()
                .and_then(|crc| crc.file_stats())
            && stats.num_files() != statistics.num_of_add_files
        {
            return Err(DeltaError::log_failed_integrity(
                version,
                &format!(
                    "Checkpoint Add count does not match the CRC (got {}, expected {})",
                    statistics.num_of_add_files,
                    stats.num_files(),
                ),
            )
            .into());
        }
        Ok(statistics)
    }
}

impl CheckpointStatistics {
    fn into_last_checkpoint_hint(
        self,
        version: Version,
        checkpoint_schema: SchemaRef,
    ) -> KernelResult<LastCheckpointHint> {
        let checkpoint_schema =
            checkpoint_schema_json(&checkpoint_schema)?.map(|_| checkpoint_schema);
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
            checkpoint_type: None,
            #[cfg(feature = "adaptive-metadata-in-dev")]
            amt_checkpoint: None,
        })
    }
}

fn project_checkpoint_result(
    written: PlanBuilder,
    num_actions: Expr,
    size_in_bytes: Expr,
    num_sidecars: Expr,
) -> KernelResult<PlanBuilder> {
    written.project(
        Expr::struct_from([
            Expr::struct_from([num_actions, size_in_bytes, col!(NUM_ADDS)]),
            Expr::struct_from([col!("location"), col!("size"), col!("last_modified")]),
            col!("protocol"),
            col!("metaData"),
            col!(NUM_PROTOCOLS),
            col!(NUM_METADATA),
            col!(NUM_REMOVES),
            num_sidecars,
        ]),
        CheckpointResult::schema_ref().clone(),
    )
}

fn root_aggregates() -> [StatsAgg; 5] {
    [
        StatsAgg::new(NUM_ACTIONS, Agg::count_star()),
        StatsAgg::new("protocol", Agg::first_non_null(column_name!("protocol"))),
        StatsAgg::new("metaData", Agg::first_non_null(column_name!("metaData"))),
        StatsAgg::new(NUM_PROTOCOLS, Agg::count(column_name!("protocol"))),
        StatsAgg::new(NUM_METADATA, Agg::count(column_name!("metaData"))),
    ]
}

fn file_aggregates() -> [StatsAgg; 2] {
    [
        StatsAgg::new(NUM_ADDS, Agg::count(column_name!("add"))),
        StatsAgg::new(NUM_REMOVES, Agg::count(column_name!("remove"))),
    ]
}

fn checkpoint_schema_json(schema: &SchemaRef) -> KernelResult<Option<String>> {
    let json = serde_json::to_string(schema)?;
    Ok((json.encode_utf16().count() <= CHECKPOINT_SCHEMA_THRESHOLD).then_some(json))
}

fn elapsed_ns(start: Instant) -> u64 {
    u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX)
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
